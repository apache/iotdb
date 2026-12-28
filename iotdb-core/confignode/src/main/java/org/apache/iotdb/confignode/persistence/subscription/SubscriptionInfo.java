/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.confignode.persistence.subscription;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.agent.plugin.PipePluginAgent;
import org.apache.iotdb.commons.pipe.config.constant.PipeProcessorConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TablePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TreePattern;
import org.apache.iotdb.commons.snapshot.SnapshotProcessor;
import org.apache.iotdb.commons.subscription.config.SubscriptionConfig;
import org.apache.iotdb.commons.subscription.meta.consumer.CommitProgressKeeper;
import org.apache.iotdb.commons.subscription.meta.consumer.ConsumerGroupMeta;
import org.apache.iotdb.commons.subscription.meta.consumer.ConsumerGroupMetaKeeper;
import org.apache.iotdb.commons.subscription.meta.subscription.SubscriptionMeta;
import org.apache.iotdb.commons.subscription.meta.topic.TopicMeta;
import org.apache.iotdb.commons.subscription.meta.topic.TopicMetaKeeper;
import org.apache.iotdb.confignode.conf.ConfigNodeConfig;
import org.apache.iotdb.confignode.conf.ConfigNodeDescriptor;
import org.apache.iotdb.confignode.consensus.request.write.subscription.consumer.AlterConsumerGroupPlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.consumer.runtime.CommitProgressHandleMetaChangePlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.consumer.runtime.ConsumerGroupHandleMetaChangePlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.topic.AlterMultipleTopicsPlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.topic.AlterTopicPlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.topic.CreateTopicPlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.topic.DropTopicPlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.topic.runtime.TopicHandleMetaChangePlan;
import org.apache.iotdb.confignode.consensus.response.subscription.SubscriptionTableResp;
import org.apache.iotdb.confignode.consensus.response.subscription.TopicTableResp;
import org.apache.iotdb.confignode.i18n.ConfigNodeMessages;
import org.apache.iotdb.confignode.i18n.ManagerMessages;
import org.apache.iotdb.confignode.rpc.thrift.TCloseConsumerReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreateConsumerReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreateTopicReq;
import org.apache.iotdb.confignode.rpc.thrift.TSubscribeReq;
import org.apache.iotdb.confignode.rpc.thrift.TUnsubscribeReq;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.consensus.common.DataSet;
import org.apache.iotdb.db.subscription.tagfilter.TagFilterParser;
import org.apache.iotdb.mpp.rpc.thrift.TTopicOwnerLeaseEntry;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.subscription.config.TopicConfig;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;
import org.apache.iotdb.rpc.subscription.config.TopicProperty;
import org.apache.iotdb.rpc.subscription.exception.ConsumerNotExistsException;
import org.apache.iotdb.rpc.subscription.exception.SubscriptionException;
import org.apache.iotdb.rpc.subscription.exception.SubscriptionNotExistsException;

import org.apache.thrift.annotation.Nullable;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import static org.apache.iotdb.commons.schema.table.Audit.TABLE_MODEL_AUDIT_DATABASE;
import static org.apache.iotdb.commons.schema.table.Audit.includeByAuditTreeDB;

public class SubscriptionInfo implements SnapshotProcessor {

  private static final Logger LOGGER = LoggerFactory.getLogger(SubscriptionInfo.class);
  private static final TagFilterParser TAG_FILTER_PARSER = new TagFilterParser();

  private static final ConfigNodeConfig CONF = ConfigNodeDescriptor.getInstance().getConf();

  private static final String SNAPSHOT_FILE_NAME = "subscription_info.bin";
  private static final String DATA_REGION_CONSENSUS_PROTOCOL_CLASS_KEY =
      "data_region_consensus_protocol_class";
  private static final Set<String> CASE_INSENSITIVE_TOPIC_ATTRIBUTE_KEYS =
      Set.of(
          SystemConstant.SQL_DIALECT_KEY,
          TopicConstant.PATH_KEY,
          TopicConstant.PATTERN_KEY,
          TopicConstant.DATABASE_KEY,
          TopicConstant.TABLE_KEY,
          TopicConstant.COLUMN_FILTER_KEY,
          TopicConstant.TAG_FILTER_KEY,
          TopicConstant.RETENTION_BYTES_KEY,
          TopicConstant.RETENTION_MS_KEY,
          TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY,
          TopicConstant.RECYCLE_UNCOMMITTED_EVENT_INTERVAL_MS_KEY,
          TopicConstant.START_TIME_KEY,
          TopicConstant.END_TIME_KEY,
          TopicConstant.MODE_KEY,
          TopicConstant.REALTIME_MODE_KEY,
          PipeSourceConstant.EXTRACTOR_REALTIME_MODE_KEY,
          PipeSourceConstant.SOURCE_REALTIME_MODE_KEY,
          TopicConstant.ORDER_MODE_KEY,
          TopicConstant.FORMAT_KEY,
          TopicConstant.LOOSE_RANGE_KEY,
          TopicConstant.STRICT_KEY,
          TopicConstant.OWNER_ID_KEY,
          TopicConstant.OWNER_EPOCH_KEY,
          TopicConstant.MAX_OWNER_EPOCH_KEY,
          TopicConstant.OWNER_LEASE_DURATION_MS_KEY);
  private static final Set<String> INCREMENTAL_TOPIC_SUPPORTED_ATTRIBUTE_KEYS =
      Set.of(
          SystemConstant.SQL_DIALECT_KEY,
          TopicConstant.PATH_KEY,
          TopicConstant.PATTERN_KEY,
          TopicConstant.DATABASE_KEY,
          TopicConstant.TABLE_KEY,
          TopicConstant.COLUMN_FILTER_KEY,
          TopicConstant.TAG_FILTER_KEY,
          TopicConstant.RETENTION_BYTES_KEY,
          TopicConstant.RETENTION_MS_KEY,
          TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY,
          TopicConstant.RECYCLE_UNCOMMITTED_EVENT_INTERVAL_MS_KEY,
          TopicConstant.MODE_KEY,
          TopicConstant.ORDER_MODE_KEY,
          TopicConstant.FORMAT_KEY,
          TopicConstant.OWNER_ID_KEY,
          TopicConstant.OWNER_EPOCH_KEY,
          TopicConstant.MAX_OWNER_EPOCH_KEY,
          TopicConstant.OWNER_LEASE_DURATION_MS_KEY);

  private final TopicMetaKeeper topicMetaKeeper;
  private final ConsumerGroupMetaKeeper consumerGroupMetaKeeper;
  private final CommitProgressKeeper commitProgressKeeper;

  private final ReentrantReadWriteLock subscriptionInfoLock = new ReentrantReadWriteLock(true);

  // Pure in-memory object, not involved in snapshot serialization and deserialization.
  private final SubscriptionInfoVersion subscriptionInfoVersion;

  public SubscriptionInfo() {
    this.topicMetaKeeper = new TopicMetaKeeper();
    this.consumerGroupMetaKeeper = new ConsumerGroupMetaKeeper();
    this.commitProgressKeeper = new CommitProgressKeeper();
    this.subscriptionInfoVersion = new SubscriptionInfoVersion();
  }

  /////////////////////////////// Lock ///////////////////////////////

  private void acquireReadLock() {
    subscriptionInfoLock.readLock().lock();
  }

  private void releaseReadLock() {
    subscriptionInfoLock.readLock().unlock();
  }

  public void acquireWriteLock() {
    subscriptionInfoLock.writeLock().lock();
    subscriptionInfoVersion.increaseLatestVersion();
  }

  public void releaseWriteLock() {
    subscriptionInfoLock.writeLock().unlock();
  }

  /////////////////////////////// Version ///////////////////////////////

  private class SubscriptionInfoVersion {

    private final AtomicLong latestVersion;
    private volatile long lastSyncedVersion;
    private volatile boolean isLastSyncedSubscriptionInfoEmpty;

    public SubscriptionInfoVersion() {
      this.latestVersion = new AtomicLong(0);
      this.lastSyncedVersion = 0;
      this.isLastSyncedSubscriptionInfoEmpty = false;
    }

    public long getLatestVersion() {
      return latestVersion.get();
    }

    public void increaseLatestVersion() {
      latestVersion.incrementAndGet();
    }

    public void updateLastSyncedVersion() {
      lastSyncedVersion = latestVersion.get();
      isLastSyncedSubscriptionInfoEmpty =
          topicMetaKeeper.isEmpty() && consumerGroupMetaKeeper.isEmpty();
    }

    public boolean tryUpdateLastSyncedVersion(final long expectedVersion) {
      if (latestVersion.get() != expectedVersion) {
        return false;
      }
      lastSyncedVersion = expectedVersion;
      isLastSyncedSubscriptionInfoEmpty =
          topicMetaKeeper.isEmpty() && consumerGroupMetaKeeper.isEmpty();
      return true;
    }

    public boolean canSkipNextSync() {
      return isLastSyncedSubscriptionInfoEmpty
          && topicMetaKeeper.isEmpty()
          && consumerGroupMetaKeeper.isEmpty()
          && lastSyncedVersion == latestVersion.get();
    }
  }

  public long getLatestVersion() {
    acquireReadLock();
    try {
      return subscriptionInfoVersion.getLatestVersion();
    } finally {
      releaseReadLock();
    }
  }

  public void updateLastSyncedVersion() {
    acquireReadLock();
    try {
      subscriptionInfoVersion.updateLastSyncedVersion();
    } finally {
      releaseReadLock();
    }
  }

  public boolean tryUpdateLastSyncedVersion(final long expectedVersion) {
    acquireReadLock();
    try {
      return subscriptionInfoVersion.tryUpdateLastSyncedVersion(expectedVersion);
    } finally {
      releaseReadLock();
    }
  }

  public boolean canSkipNextSync() {
    acquireReadLock();
    try {
      return subscriptionInfoVersion.canSkipNextSync();
    } finally {
      releaseReadLock();
    }
  }

  /////////////////////////////// Topic ///////////////////////////////

  public boolean validateBeforeCreatingTopic(TCreateTopicReq createTopicReq)
      throws SubscriptionException {
    acquireReadLock();
    try {
      return checkBeforeCreateTopicInternal(createTopicReq);
    } finally {
      releaseReadLock();
    }
  }

  private boolean checkBeforeCreateTopicInternal(TCreateTopicReq createTopicReq)
      throws SubscriptionException {
    final Map<String, String> topicAttributes =
        new HashMap<>(safeTopicAttributes(createTopicReq.getTopicAttributes()));
    validateDuplicateTopicAttributes(topicAttributes);
    final TopicConfig topicConfig = new TopicConfig(topicAttributes);
    canonicalizeTopicAttributes(topicAttributes);
    createTopicReq.setTopicAttributes(topicAttributes);
    validateTopicConfig(topicConfig);

    if (!isTopicExisted(createTopicReq.getTopicName(), topicConfig.isTableTopic())) {
      return true;
    }

    if (createTopicReq.isSetIfNotExistsCondition() && createTopicReq.isIfNotExistsCondition()) {
      return false;
    }

    final String exceptionMessage =
        String.format(
            ManagerMessages
                .EXCEPTION_FAILED_TO_CREATE_TOPIC_ARG_THE_TOPIC_WITH_THE_SAME_NAME_HAS_BEEN_CREATED_E20FE8BF,
            createTopicReq.getTopicName());
    LOGGER.warn(exceptionMessage);
    throw new SubscriptionException(exceptionMessage);
  }

  public void validateBeforeDroppingTopic(String topicName) throws SubscriptionException {
    validateBeforeDroppingTopic(topicName, false);
  }

  public void validateBeforeDroppingTopic(String topicName, boolean isTableModel)
      throws SubscriptionException {
    acquireReadLock();
    try {
      checkBeforeDropTopicInternal(topicName, isTableModel);
    } finally {
      releaseReadLock();
    }
  }

  private void checkBeforeDropTopicInternal(String topicName, boolean isTableModel)
      throws SubscriptionException {
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(
          ConfigNodeMessages.CHECK_BEFORE_DROPPING_TOPIC_TOPIC_EXISTS,
          topicName,
          isTopicExisted(topicName, isTableModel));
    }

    TopicMeta topicMeta = topicMetaKeeper.getTopicMeta(topicName, isTableModel);
    if (Objects.isNull(topicMeta)) {
      // DO NOTHING HERE!
      // No matter whether the topic exists, we allow the drop operation
      // executed on all nodes to ensure the consistency.
      return;
    } else {
      if (!consumerGroupMetaKeeper.isTopicSubscribedByConsumerGroup(topicName, isTableModel)) {
        return;
      }
    }

    final String exceptionMessage =
        String.format(
            ManagerMessages
                .EXCEPTION_FAILED_TO_DROP_TOPIC_ARG_THE_TOPIC_IS_SUBSCRIBED_BY_SOME_CONSUMERS_94D34E76,
            topicMeta.getTopicName());
    LOGGER.warn(exceptionMessage);
    throw new SubscriptionException(exceptionMessage);
  }

  public void validatePipePluginUsageByTopic(String pipePluginName) throws SubscriptionException {
    acquireReadLock();
    try {
      validatePipePluginUsageByTopicInternal(pipePluginName);
    } finally {
      releaseReadLock();
    }
  }

  private void validatePipePluginUsageByTopicInternal(String pipePluginName)
      throws SubscriptionException {
    topicMetaKeeper
        .getAllTopicMeta()
        .forEach(
            meta -> {
              final String topicProcessorName =
                  PipePluginAgent.normalizeProcessorParameters(
                          new PipeParameters(meta.generateProcessorAttributes()))
                      .getString(PipeProcessorConstant.PROCESSOR_KEY);
              if (pipePluginName.equals(topicProcessorName)) {
                final String exceptionMessage =
                    String.format(
                        ManagerMessages
                            .EXCEPTION_PIPEPLUGIN_ARG_IS_ALREADY_USED_BY_TOPIC_ARG_AS_A_PROCESSOR_02306DD3,
                        pipePluginName,
                        meta.getTopicName());
                LOGGER.warn(exceptionMessage);
                throw new SubscriptionException(exceptionMessage);
              }
            });
  }

  public void validateBeforeAlteringTopic(TopicMeta topicMeta) throws SubscriptionException {
    validateBeforeAlteringTopic(topicMeta, false);
  }

  public void validateBeforeAlteringTopic(
      TopicMeta topicMeta, final boolean hasExistingSubscriptionPipe) throws SubscriptionException {
    acquireReadLock();
    try {
      checkBeforeAlteringTopicInternal(topicMeta, hasExistingSubscriptionPipe);
    } finally {
      releaseReadLock();
    }
  }

  public void validateUpdatedTopicAttributes(final Map<String, String> updatedAttributes)
      throws SubscriptionException {
    validateDuplicateTopicAttributes(safeTopicAttributes(updatedAttributes));
  }

  private void checkBeforeAlteringTopicInternal(
      TopicMeta topicMeta, final boolean hasExistingSubscriptionPipe) throws SubscriptionException {
    final boolean isTableModel = topicMeta.visibleUnderTableModel();
    if (isTopicExisted(topicMeta.getTopicName(), isTableModel)) {
      final TopicMeta existedTopicMeta =
          topicMetaKeeper.getTopicMeta(topicMeta.getTopicName(), isTableModel);
      validateTopicConfig(topicMeta.getConfig());
      validateUnsupportedHotUpdatedTopicConfig(
          topicMeta.getTopicName(),
          existedTopicMeta.getConfig(),
          topicMeta.getConfig(),
          hasExistingSubscriptionPipe);
      return;
    }

    validateTopicConfig(topicMeta.getConfig());

    final String exceptionMessage =
        String.format(
            ManagerMessages.FAILED_TO_ALTER_TOPIC_THE_TOPIC_IS_NOT_EXISTED,
            topicMeta.getTopicName());
    LOGGER.warn(exceptionMessage);
    throw new SubscriptionException(exceptionMessage);
  }

  private Map<String, String> safeTopicAttributes(@Nullable final Map<String, String> attributes) {
    return Objects.nonNull(attributes) ? attributes : Collections.emptyMap();
  }

  private void canonicalizeTopicAttributes(final Map<String, String> attributes) {
    final Map<String, String> canonicalAttributes = new HashMap<>();
    attributes.forEach(
        (key, value) -> canonicalAttributes.put(TopicProperty.canonicalizeKey(key), value));
    attributes.clear();
    attributes.putAll(canonicalAttributes);
  }

  private void validateTopicConfig(final TopicConfig topicConfig) throws SubscriptionException {
    validateDuplicateTopicAttributes(topicConfig.getAttribute());
    validateTopicDoesNotOnlySelectAuditDatabase(topicConfig);

    final String mode = topicConfig.getMode();
    if (!TopicConfig.isValidMode(mode)) {
      final String exceptionMessage =
          String.format(
              ManagerMessages
                  .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_TOPIC_UNSUPPORTED_ARG_ARG_EXPECTED_ONE_OF_ARG_ARG_ARG_9016126E,
              TopicConstant.MODE_KEY,
              mode,
              TopicConstant.MODE_SNAPSHOT_VALUE,
              TopicConstant.MODE_INITIAL_VALUE,
              TopicConstant.MODE_INCREMENTAL_VALUE);
      LOGGER.warn(exceptionMessage);
      throw new SubscriptionException(exceptionMessage);
    }

    validateIncrementalTopicAttributes(topicConfig);
    validateIncrementalProtocolSupport(topicConfig);
    validateRealtimeMode(topicConfig);

    if (topicConfig.isIncrementalMode() && !topicConfig.isRecordFormat()) {
      final String exceptionMessage =
          String.format(
              ManagerMessages
                  .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_TOPIC_ARG_ARG_ONLY_SUPPORTS_ARG_ARG_93A39567,
              TopicConstant.MODE_KEY,
              TopicConstant.MODE_INCREMENTAL_VALUE,
              TopicConstant.FORMAT_KEY,
              TopicConstant.FORMAT_RECORD_HANDLER_VALUE);
      LOGGER.warn(exceptionMessage);
      throw new SubscriptionException(exceptionMessage);
    }

    final String orderMode = topicConfig.getOrderMode();
    if (!TopicConfig.isValidOrderMode(orderMode)) {
      final String exceptionMessage =
          String.format(
              ManagerMessages
                  .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_TOPIC_UNSUPPORTED_ARG_ARG_EXPECTED_ONE_OF_ARG_ARG_ARG_9016126E,
              TopicConstant.ORDER_MODE_KEY,
              orderMode,
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              TopicConstant.ORDER_MODE_MULTI_WRITER_VALUE,
              TopicConstant.ORDER_MODE_PER_WRITER_VALUE);
      LOGGER.warn(exceptionMessage);
      throw new SubscriptionException(exceptionMessage);
    }

    validateColumnFilter(topicConfig);
    validateTagFilter(topicConfig);
    validateIncrementalTopicRetentionConfig(topicConfig);
    validateRetainProgressAfterUnsubscribe(topicConfig);
    validateRecycleUncommittedEventInterval(topicConfig);

    final Long ownerLeaseDurationMs =
        topicConfig.getLong(TopicConstant.OWNER_LEASE_DURATION_MS_KEY);
    final long ownerLeaseDurationMsMin =
        SubscriptionConfig.getInstance().getSubscriptionOwnerLeaseDurationMsMin();
    if (Objects.nonNull(ownerLeaseDurationMs) && ownerLeaseDurationMs < ownerLeaseDurationMsMin) {
      final String exceptionMessage =
          String.format(
              ManagerMessages.OWNER_LEASE_DURATION_BELOW_MIN,
              ownerLeaseDurationMs,
              ownerLeaseDurationMsMin);
      LOGGER.warn(exceptionMessage);
      throw new SubscriptionException(exceptionMessage);
    }
  }

  private void validateRealtimeMode(final TopicConfig topicConfig) throws SubscriptionException {
    final String realtimeMode = topicConfig.getRealtimeMode();
    validateRealtimeModeValue(realtimeMode);

    for (final Map.Entry<String, String> entry : topicConfig.getAttribute().entrySet()) {
      final String key = entry.getKey();
      if (Objects.isNull(key)
          || (!PipeSourceConstant.EXTRACTOR_REALTIME_MODE_KEY.equalsIgnoreCase(key.trim())
              && !PipeSourceConstant.SOURCE_REALTIME_MODE_KEY.equalsIgnoreCase(key.trim()))) {
        continue;
      }

      final String aliasMode = TopicConfig.normalizeRealtimeMode(entry.getValue());
      validateRealtimeModeValue(aliasMode);
      if (!Objects.equals(realtimeMode, aliasMode)) {
        final String exceptionMessage =
            String.format(
                ManagerMessages
                    .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_TOPIC_REALTIME_MODE_ARG_CONFLICTS_WITH_ARG_ARG_D08CF59B,
                realtimeMode,
                key.trim(),
                aliasMode);
        LOGGER.warn(exceptionMessage);
        throw new SubscriptionException(exceptionMessage);
      }
    }
  }

  private void validateRealtimeModeValue(final String realtimeMode) throws SubscriptionException {
    if (TopicConfig.isValidRealtimeMode(realtimeMode)) {
      return;
    }

    final String exceptionMessage =
        String.format(
            ManagerMessages
                .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_TOPIC_UNSUPPORTED_REALTIME_MODE_ARG_EXPECTED_ONE_OF_STREAM_BATCH_79399284,
            realtimeMode);
    LOGGER.warn(exceptionMessage);
    throw new SubscriptionException(exceptionMessage);
  }

  private void validateTopicDoesNotOnlySelectAuditDatabase(final TopicConfig topicConfig)
      throws SubscriptionException {
    final boolean onlySelectsAuditDatabase =
        topicConfig.isTableTopic()
            ? onlySelectsAuditTableDatabase(topicConfig)
            : onlySelectsAuditTreePaths(topicConfig);

    if (onlySelectsAuditDatabase) {
      final String exceptionMessage =
          ConfigNodeMessages
              .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_TOPIC_SUBSCRIBING_ONLY_TO_THE_AUDIT_DATABASE_OR_PATHS_UNDER_IT_IS_NOT_ALLOWED_3E96A6BA;
      LOGGER.warn(exceptionMessage);
      throw new SubscriptionException(exceptionMessage);
    }
  }

  private static boolean onlySelectsAuditTableDatabase(final TopicConfig topicConfig) {
    final Map<String, String> sourceAttributes =
        new HashMap<>(topicConfig.getAttributesWithSourceDatabaseAndTableName());
    mergeSourcePrefixAttributes(sourceAttributes, topicConfig.getAttributesWithSourcePrefix());

    try {
      return TABLE_MODEL_AUDIT_DATABASE.equalsIgnoreCase(
          TablePattern.parsePipePatternFromSourceParameters(new TopicConfig(sourceAttributes))
              .getDatabasePattern());
    } catch (final PipeException ignored) {
      // Invalid patterns are reported by the existing Pipe source validation path.
      return false;
    }
  }

  private static boolean isAuditTreePath(final PartialPath path) {
    return includeByAuditTreeDB(path);
  }

  private static boolean onlySelectsAuditTreePaths(final TopicConfig topicConfig) {
    final Map<String, String> sourceAttributes =
        new HashMap<>(topicConfig.getAttributesWithSourcePathOrPattern());
    mergeSourcePrefixAttributes(sourceAttributes, topicConfig.getAttributesWithSourcePrefix());

    try {
      final TreePattern treePattern =
          TreePattern.parsePipePatternFromSourceParameters(new TopicConfig(sourceAttributes));
      try {
        return onlySelectsAuditTreePaths(treePattern);
      } catch (final UnsupportedOperationException ignored) {
        // Exclusions can only narrow the selected paths. Inspect the inclusion paths when the
        // effective pattern cannot expose a finite base path list.
        sourceAttributes.keySet().removeIf(SubscriptionInfo::isTreeExclusionAttribute);
        return onlySelectsAuditTreePaths(
            TreePattern.parsePipePatternFromSourceParameters(new TopicConfig(sourceAttributes)));
      }
    } catch (final PipeException ignored) {
      // Invalid patterns are reported by the existing Pipe source validation path.
      return false;
    }
  }

  private static boolean onlySelectsAuditTreePaths(final TreePattern treePattern) {
    final List<PartialPath> inclusionPaths = treePattern.getBaseInclusionPaths();
    return !inclusionPaths.isEmpty()
        && inclusionPaths.stream().allMatch(SubscriptionInfo::isAuditTreePath);
  }

  private static boolean isTreeExclusionAttribute(final String key) {
    if (key == null) {
      return false;
    }
    final String reducedKey = PipeParameters.KeyReducer.reduce(key.trim().toLowerCase(Locale.ROOT));
    return reducedKey.equals(
            PipeParameters.KeyReducer.reduce(PipeSourceConstant.SOURCE_PATTERN_EXCLUSION_KEY))
        || reducedKey.equals(
            PipeParameters.KeyReducer.reduce(PipeSourceConstant.SOURCE_PATH_EXCLUSION_KEY));
  }

  private static void mergeSourcePrefixAttributes(
      final Map<String, String> sourceAttributes, final Map<String, String> overrides) {
    overrides.forEach(
        (key, value) -> {
          // Generated pattern keys are bare. Keep the normalized source prefix for exclusions.
          final String normalizedKey = key.trim().toLowerCase(Locale.ROOT);
          sourceAttributes.remove(PipeParameters.KeyReducer.reduce(normalizedKey));
          sourceAttributes.put(normalizedKey, value);
        });
  }

  private void validateIncrementalTopicAttributes(final TopicConfig topicConfig)
      throws SubscriptionException {
    if (!topicConfig.isIncrementalMode()) {
      return;
    }

    final List<String> unsupportedAttributes =
        topicConfig.getAttribute().keySet().stream()
            .filter(
                key ->
                    Objects.isNull(key)
                        || !INCREMENTAL_TOPIC_SUPPORTED_ATTRIBUTE_KEYS.contains(
                            key.trim().toLowerCase(Locale.ROOT)))
            .map(String::valueOf)
            .sorted()
            .collect(Collectors.toList());
    if (unsupportedAttributes.isEmpty()) {
      return;
    }

    final String exceptionMessage =
        String.format(
            ConfigNodeMessages
                .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_TOPIC_MODE_INCREMENTAL_DOES_NOT_SUPPORT_TOPIC_ATTRIBUTES_ARG_1A72326A,
            unsupportedAttributes);
    LOGGER.warn(exceptionMessage);
    throw new SubscriptionException(exceptionMessage);
  }

  private void validateIncrementalProtocolSupport(final TopicConfig topicConfig)
      throws SubscriptionException {
    if (!topicConfig.isIncrementalMode()) {
      return;
    }

    final String actualProtocol = String.valueOf(CONF.getDataRegionConsensusProtocolClass());
    if (ConsensusFactory.IOT_CONSENSUS.equals(actualProtocol)) {
      return;
    }

    final String exceptionMessage =
        String.format(
            ManagerMessages
                .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_TOPIC_ARG_ARG_IS_ONLY_SUPPORTED_WHEN_ARG_ARG_BUT_CURRENT_VALUE_IS_ARG_7C765172,
            TopicConstant.MODE_KEY,
            TopicConstant.MODE_INCREMENTAL_VALUE,
            DATA_REGION_CONSENSUS_PROTOCOL_CLASS_KEY,
            ConsensusFactory.IOT_CONSENSUS,
            actualProtocol);
    LOGGER.warn(exceptionMessage);
    throw new SubscriptionException(exceptionMessage);
  }

  private void validateDuplicateTopicAttributes(final Map<String, String> attributes)
      throws SubscriptionException {
    final Set<String> seenKeys = new HashSet<>();
    for (final String key : attributes.keySet()) {
      if (Objects.isNull(key)) {
        continue;
      }
      final String normalizedKey = key.trim().toLowerCase(Locale.ROOT);
      if (!CASE_INSENSITIVE_TOPIC_ATTRIBUTE_KEYS.contains(normalizedKey)) {
        continue;
      }
      if (!seenKeys.add(normalizedKey)) {
        final String exceptionMessage =
            String.format(
                ConfigNodeMessages
                    .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_TOPIC_DUPLICATE_ARG_ATTRIBUTES_ARE_NOT_ALLOWED_27315578,
                normalizedKey);
        LOGGER.warn(exceptionMessage);
        throw new SubscriptionException(exceptionMessage);
      }
    }
    final String duplicatePipeAttributeKey = TopicProperty.getDuplicatePipeAttributeKey(attributes);
    if (duplicatePipeAttributeKey != null) {
      final String exceptionMessage =
          String.format(
              ConfigNodeMessages
                  .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_TOPIC_DUPLICATE_ARG_ATTRIBUTES_ARE_NOT_ALLOWED_27315578,
              duplicatePipeAttributeKey);
      LOGGER.warn(exceptionMessage);
      throw new SubscriptionException(exceptionMessage);
    }
  }

  private void validateColumnFilter(final TopicConfig topicConfig) throws SubscriptionException {
    validateTableOnlyFilter(
        topicConfig,
        TopicConstant.COLUMN_FILTER_KEY,
        topicConfig.hasColumnFilter(),
        topicConfig.getColumnFilter());
  }

  private void validateTagFilter(final TopicConfig topicConfig) throws SubscriptionException {
    validateTableOnlyFilter(
        topicConfig,
        TopicConstant.TAG_FILTER_KEY,
        topicConfig.hasTagFilter(),
        topicConfig.getTagFilter());
    if (topicConfig.hasTagFilter()) {
      TAG_FILTER_PARSER.parseAndValidate(topicConfig.getTagFilter());
    }
  }

  private void validateTableOnlyFilter(
      final TopicConfig topicConfig,
      final String filterKey,
      final boolean hasFilter,
      final String filter)
      throws SubscriptionException {
    if (!hasFilter) {
      return;
    }

    if (!topicConfig.isTableTopic()) {
      final String exceptionMessage =
          String.format(
              ConfigNodeMessages
                  .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_TOPIC_ARG_IS_ONLY_SUPPORTED_FOR_TABLE_TOPICS_A5126607,
              filterKey);
      LOGGER.warn(exceptionMessage);
      throw new SubscriptionException(exceptionMessage);
    }

    if (filter.trim().isEmpty()) {
      final String exceptionMessage =
          String.format(
              ConfigNodeMessages
                  .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_TOPIC_ARG_SHOULD_NOT_BE_EMPTY_767B1148,
              filterKey);
      LOGGER.warn(exceptionMessage);
      throw new SubscriptionException(exceptionMessage);
    }
  }

  private boolean isIncrementalTopicConfig(final TopicConfig topicConfig) {
    return topicConfig.isIncrementalMode();
  }

  private void validateRecycleUncommittedEventInterval(final TopicConfig topicConfig)
      throws SubscriptionException {
    try {
      topicConfig.getRecycleUncommittedEventIntervalMs();
      return;
    } catch (final NumberFormatException ignored) {
      // Non-positive values disable automatic recycling; only malformed values are rejected.
    }
    final String exceptionMessage =
        String.format(
            ConfigNodeMessages
                .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_TOPIC_ILLEGAL_ARG_ARG_EXPECTED_A_LONG_VALUE_IN_MILLISECONDS_F79736B2,
            TopicConstant.RECYCLE_UNCOMMITTED_EVENT_INTERVAL_MS_KEY,
            topicConfig.getAttribute().entrySet().stream()
                .filter(
                    entry ->
                        TopicConstant.RECYCLE_UNCOMMITTED_EVENT_INTERVAL_MS_KEY.equalsIgnoreCase(
                            entry.getKey()))
                .map(entry -> String.valueOf(entry.getValue()))
                .findFirst()
                .orElse(""));
    LOGGER.warn(exceptionMessage);
    throw new SubscriptionException(exceptionMessage);
  }

  private void validateIncrementalTopicRetentionConfig(final TopicConfig topicConfig)
      throws SubscriptionException {
    if (!hasTopicAttributeIgnoreCase(topicConfig, TopicConstant.RETENTION_BYTES_KEY)
        && !hasTopicAttributeIgnoreCase(topicConfig, TopicConstant.RETENTION_MS_KEY)) {
      return;
    }

    if (!isIncrementalTopicConfig(topicConfig)) {
      final String exceptionMessage =
          String.format(
              ConfigNodeMessages
                  .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_TOPIC_ATTRIBUTES_ARG_ARE_ONLY_SUPPORTED_FOR_INCREMENTAL_TOPICS_55CB0BF2,
              List.of(TopicConstant.RETENTION_BYTES_KEY, TopicConstant.RETENTION_MS_KEY));
      LOGGER.warn(exceptionMessage);
      throw new SubscriptionException(exceptionMessage);
    }

    validateRetentionValue(topicConfig, TopicConstant.RETENTION_BYTES_KEY);
    validateRetentionValue(topicConfig, TopicConstant.RETENTION_MS_KEY);
  }

  private void validateRetainProgressAfterUnsubscribe(final TopicConfig topicConfig)
      throws SubscriptionException {
    if (!hasTopicAttributeIgnoreCase(
        topicConfig, TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY)) {
      return;
    }
    final String value =
        getTopicAttributeIgnoreCase(
            topicConfig, TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY);
    if (Objects.isNull(value)
        || (!Boolean.TRUE.toString().equalsIgnoreCase(value.trim())
            && !Boolean.FALSE.toString().equalsIgnoreCase(value.trim()))) {
      throw new SubscriptionException(
          String.format(
              ConfigNodeMessages
                  .EXCEPTION_FAILED_CREATE_ALTER_TOPIC_ILLEGAL_ARG_ARG_EXPECTED_TRUE_OR_FALSE_855A6926,
              TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY,
              value));
    }
  }

  private void validateRetentionValue(final TopicConfig topicConfig, final String key)
      throws SubscriptionException {
    if (!hasTopicAttributeIgnoreCase(topicConfig, key)) {
      return;
    }

    final String rawValue = getTopicAttributeIgnoreCase(topicConfig, key);
    try {
      final long parsedValue = Long.parseLong(rawValue);
      if (parsedValue == 0 || parsedValue < -1) {
        throw new SubscriptionException(
            String.format(
                ConfigNodeMessages
                    .EXCEPTION_FAILED_CREATE_ALTER_TOPIC_ILLEGAL_ARG_ARG_EXPECTED_1_POSITIVE_A33070FB,
                key,
                rawValue));
      }
    } catch (final NumberFormatException e) {
      final String exceptionMessage =
          String.format(
              ManagerMessages
                  .EXCEPTION_FAILED_TO_CREATE_OR_ALTER_TOPIC_ILLEGAL_ARG_ARG_EXPECTED_A_LONG_VALUE_BFF2A1CF,
              key,
              rawValue);
      LOGGER.warn(exceptionMessage, e);
      throw new SubscriptionException(exceptionMessage);
    } catch (final SubscriptionException e) {
      LOGGER.warn(e.getMessage());
      throw e;
    }
  }

  private static boolean hasTopicAttributeIgnoreCase(
      final TopicConfig topicConfig, final String expectedKey) {
    return topicConfig.getAttribute().keySet().stream()
        .filter(Objects::nonNull)
        .anyMatch(expectedKey::equalsIgnoreCase);
  }

  private static String getTopicAttributeIgnoreCase(
      final TopicConfig topicConfig, final String expectedKey) {
    return topicConfig.getAttribute().entrySet().stream()
        .filter(entry -> Objects.nonNull(entry.getKey()))
        .filter(entry -> expectedKey.equalsIgnoreCase(entry.getKey()))
        .map(Map.Entry::getValue)
        .findFirst()
        .orElse(null);
  }

  private void validateUnsupportedHotUpdatedTopicConfig(
      final String topicName,
      final TopicConfig existedConfig,
      final TopicConfig updatedConfig,
      final boolean hasExistingSubscriptionPipe)
      throws SubscriptionException {
    final String existedMode = existedConfig.getMode();
    final String updatedMode = updatedConfig.getMode();
    if (!Objects.equals(existedMode, updatedMode)) {
      final String exceptionMessage =
          String.format(
              ManagerMessages
                  .EXCEPTION_FAILED_TO_ALTER_TOPIC_ARG_CHANGING_ARG_IS_NOT_SUPPORTED_BECAUSE_EXISTING_SUBSCRIPTION_RUNTIMES_DO_NOT_HOT_REFRESH_SOURCE_MODE_F27410E6,
              topicName,
              TopicConstant.MODE_KEY);
      LOGGER.warn(exceptionMessage);
      throw new SubscriptionException(exceptionMessage);
    }

    if (hasExistingSubscriptionPipe
        && !Objects.equals(
            existedConfig.getEffectiveRealtimeMode(), updatedConfig.getEffectiveRealtimeMode())) {
      final String exceptionMessage =
          String.format(
              ManagerMessages
                  .EXCEPTION_FAILED_TO_ALTER_TOPIC_ARG_CHANGING_ARG_IS_NOT_SUPPORTED_BECAUSE_EXISTING_SUBSCRIPTION_RUNTIMES_DO_NOT_HOT_REFRESH_SOURCE_MODE_F27410E6,
              topicName,
              TopicConstant.REALTIME_MODE_KEY);
      LOGGER.warn(exceptionMessage);
      throw new SubscriptionException(exceptionMessage);
    }

    validateUnsupportedHotUpdatedRetentionConfig(
        topicName,
        existedConfig,
        updatedConfig,
        TopicConstant.RETENTION_BYTES_KEY,
        TopicConstant.RETENTION_MS_KEY);
  }

  private void validateUnsupportedHotUpdatedRetentionConfig(
      final String topicName,
      final TopicConfig existedConfig,
      final TopicConfig updatedConfig,
      final String... retentionKeys)
      throws SubscriptionException {
    for (final String retentionKey : retentionKeys) {
      final String existedValue = getTopicAttributeIgnoreCase(existedConfig, retentionKey);
      final String updatedValue = getTopicAttributeIgnoreCase(updatedConfig, retentionKey);
      if (!Objects.equals(existedValue, updatedValue)) {
        final String exceptionMessage =
            String.format(
                ManagerMessages
                    .EXCEPTION_FAILED_TO_ALTER_TOPIC_ARG_CHANGING_ARG_IS_NOT_SUPPORTED_BECAUSE_EXISTING_CONSENSUS_QUEUES_DO_NOT_HOT_REFRESH_RETENTION_STATE_B84442B9,
                topicName,
                retentionKey);
        LOGGER.warn(exceptionMessage);
        throw new SubscriptionException(exceptionMessage);
      }
    }
  }

  public boolean isTopicExisted(String topicName) {
    acquireReadLock();
    try {
      return topicMetaKeeper.containsTopicMeta(topicName);
    } finally {
      releaseReadLock();
    }
  }

  public boolean isTopicExisted(String topicName, boolean isTableModel) {
    acquireReadLock();
    try {
      return topicMetaKeeper.containsTopicMeta(topicName, isTableModel);
    } finally {
      releaseReadLock();
    }
  }

  public TopicMeta getTopicMeta(String topicName) {
    acquireReadLock();
    try {
      return topicMetaKeeper.getTopicMeta(topicName);
    } finally {
      releaseReadLock();
    }
  }

  public TopicMeta getTopicMeta(String topicName, boolean isTableModel) {
    acquireReadLock();
    try {
      return topicMetaKeeper.getTopicMeta(topicName, isTableModel);
    } finally {
      releaseReadLock();
    }
  }

  public Iterable<TopicMeta> getAllTopicMeta() {
    acquireReadLock();
    try {
      return topicMetaKeeper.getAllTopicMeta();
    } finally {
      releaseReadLock();
    }
  }

  public TopicMeta deepCopyTopicMeta(String topicName) {
    acquireReadLock();
    try {
      return topicMetaKeeper.containsTopicMeta(topicName)
          ? topicMetaKeeper.getTopicMeta(topicName).deepCopy()
          : null;
    } finally {
      releaseReadLock();
    }
  }

  public TopicMeta deepCopyTopicMeta(String topicName, boolean isTableModel) {
    acquireReadLock();
    try {
      return topicMetaKeeper.containsTopicMeta(topicName, isTableModel)
          ? topicMetaKeeper.getTopicMeta(topicName, isTableModel).deepCopy()
          : null;
    } finally {
      releaseReadLock();
    }
  }

  public TopicMeta deepCopyTopicMetaWithUpdatedAttributes(
      String topicName, Map<String, String> updatedAttributes) {
    final boolean isTableModel =
        new TopicConfig(safeTopicAttributes(updatedAttributes)).isTableTopic();
    return deepCopyTopicMetaWithUpdatedAttributes(topicName, updatedAttributes, isTableModel);
  }

  public TopicMeta deepCopyTopicMetaWithUpdatedAttributes(
      String topicName, Map<String, String> updatedAttributes, boolean isTableModel) {
    acquireReadLock();
    try {
      return topicMetaKeeper.containsTopicMeta(topicName, isTableModel)
          ? topicMetaKeeper
              .getTopicMeta(topicName, isTableModel)
              .deepCopyWithUpdatedAttributes(updatedAttributes)
          : null;
    } finally {
      releaseReadLock();
    }
  }

  /**
   * Collect owner-lease entries to push via the dedicated subscription owner heartbeat. Each entry
   * carries a relative remaining duration (the configured lease duration); the DataNode derives the
   * local expire time on its own clock. Topics undergoing an owner transfer ({@code
   * blockedTopicNames}) are skipped so their lease drains. This is read-only on ConfigNode: no
   * absolute expire timestamp is ever stored or compared across nodes.
   */
  public List<TTopicOwnerLeaseEntry> collectTopicOwnerLeaseEntries(
      final Set<String> blockedTopicNames) {
    return collectTopicOwnerLeaseEntries(blockedTopicNames, blockedTopicNames);
  }

  public List<TTopicOwnerLeaseEntry> collectTopicOwnerLeaseEntries(
      final Set<String> blockedTreeTopicNames, final Set<String> blockedTableTopicNames) {
    acquireReadLock();
    try {
      final List<TTopicOwnerLeaseEntry> entries = new ArrayList<>();
      for (final TopicMeta topicMeta : topicMetaKeeper.getAllTopicMeta()) {
        if (!topicMeta.isOwnerFencingEnabled()
            || Objects.isNull(topicMeta.getOwnerLeaseDurationMs())
            || (topicMeta.visibleUnderTableModel() ? blockedTableTopicNames : blockedTreeTopicNames)
                .contains(topicMeta.getTopicName())) {
          continue;
        }
        entries.add(
            new TTopicOwnerLeaseEntry(
                    topicMeta.getTopicName(),
                    topicMeta.getOwnerId(),
                    topicMeta.getOwnerEpoch(),
                    topicMeta.getOwnerLeaseDurationMs())
                .setIsTableModel(topicMeta.visibleUnderTableModel()));
      }
      return entries;
    } finally {
      releaseReadLock();
    }
  }

  public DataSet showTopics() {
    acquireReadLock();
    try {
      return new TopicTableResp(
          new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
          StreamSupport.stream(topicMetaKeeper.getAllTopicMeta().spliterator(), false)
              .collect(Collectors.toList()));
    } finally {
      releaseReadLock();
    }
  }

  public TSStatus createTopic(CreateTopicPlan plan) {
    acquireWriteLock();
    try {
      topicMetaKeeper.addTopicMeta(plan.getTopicMeta().getTopicName(), plan.getTopicMeta());
      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } finally {
      releaseWriteLock();
    }
  }

  public TSStatus alterTopic(AlterTopicPlan plan) {
    acquireWriteLock();
    try {
      return alterTopicInternal(plan);
    } finally {
      releaseWriteLock();
    }
  }

  private TSStatus alterTopicInternal(final AlterTopicPlan plan) {
    final boolean isTableModel = plan.getTopicMeta().visibleUnderTableModel();
    final TopicMeta oldTopicMeta =
        topicMetaKeeper.getTopicMeta(plan.getTopicMeta().getTopicName(), isTableModel);
    try {
      TopicMeta.validateOwnerProgression(oldTopicMeta, plan.getTopicMeta());
    } catch (final IllegalArgumentException e) {
      return new TSStatus(TSStatusCode.SUBSCRIPTION_OWNER_EPOCH_CONFLICT.getStatusCode())
          .setMessage(e.getMessage());
    }

    if (Objects.nonNull(oldTopicMeta)
        && oldTopicMeta.getConfig().isProgressRetainedAfterUnsubscribe()
        && !plan.getTopicMeta().getConfig().isProgressRetainedAfterUnsubscribe()) {
      for (final ConsumerGroupMeta consumerGroupMeta :
          consumerGroupMetaKeeper.getAllConsumerGroupMeta()) {
        if (consumerGroupMeta.visibleUnder(isTableModel)
            && !consumerGroupMeta.isTopicSubscribedByConsumerGroup(
                plan.getTopicMeta().getTopicName())) {
          if (consumerGroupMeta
              .getRetainedTopicNames()
              .contains(plan.getTopicMeta().getTopicName())) {
            // The AlterTopicProcedure drops the retained Pipe before clearing this marker.
            continue;
          }
          commitProgressKeeper.removeTopicProgress(
              consumerGroupMeta.getConsumerGroupId(), plan.getTopicMeta().getTopicName());
          removeEmptyConsumerGroupWithoutProgress(consumerGroupMeta);
        }
      }
    }

    topicMetaKeeper.removeTopicMeta(plan.getTopicMeta().getTopicName(), isTableModel);
    topicMetaKeeper.addTopicMeta(plan.getTopicMeta().getTopicName(), plan.getTopicMeta());
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  public TSStatus alterMultipleTopics(final AlterMultipleTopicsPlan plan) {
    acquireWriteLock();
    try {
      final TSStatus status = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
      status.setSubStatus(new ArrayList<>());
      for (final AlterTopicPlan subPlan : plan.getSubPlans()) {
        final TSStatus innerStatus = alterTopicInternal(subPlan);
        status.getSubStatus().add(innerStatus);
        if (innerStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
          status.setCode(TSStatusCode.ALTER_TOPIC_ERROR.getStatusCode());
          break;
        }
      }

      // If all sub-plans are successful, set the sub-status to null
      // Otherwise, keep the sub-status to indicate the failing plan's index
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        status.setSubStatus(null);
      }
      return status;
    } finally {
      releaseWriteLock();
    }
  }

  public TSStatus dropTopic(DropTopicPlan plan) {
    acquireWriteLock();
    try {
      final TopicMeta topicMeta =
          plan.isTableModelSet()
              ? topicMetaKeeper.getTopicMeta(plan.getTopicName(), plan.isTableModel())
              : topicMetaKeeper.getTopicMeta(plan.getTopicName());
      final boolean isTableModel =
          plan.isTableModelSet()
              ? plan.isTableModel()
              : Objects.nonNull(topicMeta) && topicMeta.visibleUnderTableModel();
      final boolean isModelScoped = plan.isTableModelSet() || Objects.nonNull(topicMeta);
      for (final ConsumerGroupMeta consumerGroupMeta :
          consumerGroupMetaKeeper.getAllConsumerGroupMeta()) {
        if (!isModelScoped || consumerGroupMeta.visibleUnder(isTableModel)) {
          if (isModelScoped
              && consumerGroupMeta.getRetainedTopicNames().contains(plan.getTopicName())) {
            // The DropTopicProcedure drops the retained Pipe before clearing this marker.
            continue;
          }
          commitProgressKeeper.removeTopicProgress(
              consumerGroupMeta.getConsumerGroupId(), plan.getTopicName());
          removeEmptyConsumerGroupWithoutProgress(consumerGroupMeta);
        }
      }
      topicMetaKeeper.removeTopicMeta(plan.getTopicName(), isTableModel);
      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } finally {
      releaseWriteLock();
    }
  }

  public List<ConsumerGroupMeta> getConsumerGroupsRetainingTopic(
      final String topicName, final boolean isTableModel) {
    acquireReadLock();
    try {
      final List<ConsumerGroupMeta> consumerGroupMetas = new ArrayList<>();
      for (final ConsumerGroupMeta meta : consumerGroupMetaKeeper.getAllConsumerGroupMeta()) {
        if (meta.visibleUnder(isTableModel) && meta.getRetainedTopicNames().contains(topicName)) {
          consumerGroupMetas.add(meta.deepCopy());
        }
      }
      return consumerGroupMetas;
    } finally {
      releaseReadLock();
    }
  }

  public boolean shouldRetainSubscriptionPipe(
      final String consumerGroupId, final String topicName, final boolean isTableModel) {
    acquireReadLock();
    try {
      final ConsumerGroupMeta consumerGroupMeta =
          consumerGroupMetaKeeper.getConsumerGroupMeta(consumerGroupId);
      if (Objects.isNull(consumerGroupMeta) || !consumerGroupMeta.visibleUnder(isTableModel)) {
        return false;
      }
      if (consumerGroupMeta.getRetainedTopicNames().contains(topicName)) {
        return true;
      }
      // A snapshot may complete before the last unsubscribe creates the retained marker. Keep
      // its Pipe while subscribed as well, so resubscribing cannot recreate and replay it.
      final TopicMeta topicMeta = topicMetaKeeper.getTopicMeta(topicName, isTableModel);
      return consumerGroupMeta.isTopicSubscribedByConsumerGroup(topicName)
          && Objects.nonNull(topicMeta)
          && topicMeta.getConfig().isSnapshotMode()
          && topicMeta.getConfig().isProgressRetainedAfterUnsubscribe();
    } finally {
      releaseReadLock();
    }
  }

  public TSStatus handleTopicMetaChanges(TopicHandleMetaChangePlan plan) {
    acquireWriteLock();
    try {
      LOGGER.info(ConfigNodeMessages.HANDLING_TOPIC_META_CHANGES);

      topicMetaKeeper.clear();

      plan.getTopicMetaList()
          .forEach(
              topicMeta -> {
                topicMetaKeeper.addTopicMeta(topicMeta.getTopicName(), topicMeta);
                LOGGER.info(ConfigNodeMessages.RECORDING_TOPIC_META, topicMeta);
              });

      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } finally {
      releaseWriteLock();
    }
  }

  /////////////////////////////////  Consumer  /////////////////////////////////

  public void validateBeforeCreatingConsumer(TCreateConsumerReq createConsumerReq)
      throws SubscriptionException {
    acquireReadLock();
    try {
      checkBeforeCreateConsumerInternal(createConsumerReq);
    } finally {
      releaseReadLock();
    }
  }

  private void checkBeforeCreateConsumerInternal(TCreateConsumerReq createConsumerReq)
      throws SubscriptionException {
    if (!isConsumerGroupExisted(createConsumerReq.getConsumerGroupId())
        || !isConsumerExisted(
            createConsumerReq.getConsumerGroupId(), createConsumerReq.getConsumerId())) {
      return;
    }

    // A consumer with same consumerId and consumerGroupId has already existed,
    // we should end the procedure
    final String exceptionMessage =
        String.format(
            ManagerMessages
                .EXCEPTION_FAILED_TO_CREATE_PIPE_CONSUMER_ARG_IN_CONSUMER_GROUP_ARG_THE_CONSUMER_WITH_THE_SAME_NAME_HAS_BEEN_CREATED_40DD2127,
            createConsumerReq.getConsumerId(),
            createConsumerReq.getConsumerGroupId());
    LOGGER.warn(exceptionMessage);
    throw new SubscriptionException(exceptionMessage);
  }

  public void validateBeforeDroppingConsumer(TCloseConsumerReq dropConsumerReq)
      throws SubscriptionNotExistsException {
    acquireReadLock();
    try {
      checkBeforeDropConsumerInternal(dropConsumerReq);
    } finally {
      releaseReadLock();
    }
  }

  private void checkBeforeDropConsumerInternal(TCloseConsumerReq dropConsumerReq)
      throws SubscriptionNotExistsException {
    if (isConsumerExisted(dropConsumerReq.getConsumerGroupId(), dropConsumerReq.getConsumerId())) {
      return;
    }

    // There is no consumer with the same consumerId and consumerGroupId, we should end the
    // procedure
    final String exceptionMessage =
        String.format(
            ManagerMessages
                .EXCEPTION_FAILED_TO_DROP_PIPE_CONSUMER_ARG_IN_CONSUMER_GROUP_ARG_THE_CONSUMER_DOES_NOT_EXIST_5C5F241B,
            dropConsumerReq.getConsumerId(),
            dropConsumerReq.getConsumerGroupId());
    LOGGER.warn(exceptionMessage);
    throw new SubscriptionNotExistsException(exceptionMessage);
  }

  public void validateBeforeAlterConsumerGroup(ConsumerGroupMeta consumerGroupMeta)
      throws SubscriptionException {
    acquireReadLock();
    try {
      checkBeforeAlterConsumerGroupInternal(consumerGroupMeta);
    } finally {
      releaseReadLock();
    }
  }

  public void checkBeforeAlterConsumerGroupInternal(ConsumerGroupMeta consumerGroupMeta)
      throws SubscriptionException {
    if (isConsumerGroupExisted(consumerGroupMeta.getConsumerGroupId())) {
      return;
    }

    // Consumer group not exist, not allowed to alter
    final String exceptionMessage =
        String.format(
            ManagerMessages
                .EXCEPTION_FAILED_TO_ALTER_CONSUMER_GROUP_BECAUSE_THE_CONSUMER_GROUP_ARG_DOES_NOT_EXIST_AEB27705,
            consumerGroupMeta.getConsumerGroupId());
    LOGGER.warn(exceptionMessage);
    throw new SubscriptionException(exceptionMessage);
  }

  public boolean isConsumerGroupExisted(String consumerGroupName) {
    acquireReadLock();
    try {
      return consumerGroupMetaKeeper.containsConsumerGroupMeta(consumerGroupName);
    } finally {
      releaseReadLock();
    }
  }

  public boolean isConsumerExisted(String consumerGroupName, String consumerId) {
    acquireReadLock();
    try {
      final ConsumerGroupMeta consumerGroupMeta =
          consumerGroupMetaKeeper.getConsumerGroupMeta(consumerGroupName);
      return consumerGroupMeta != null && consumerGroupMeta.containsConsumer(consumerId);
    } finally {
      releaseReadLock();
    }
  }

  public ConsumerGroupMeta getConsumerGroupMeta(String consumerGroupName) {
    acquireReadLock();
    try {
      return consumerGroupMetaKeeper.getConsumerGroupMeta(consumerGroupName);
    } finally {
      releaseReadLock();
    }
  }

  public ConsumerGroupMeta deepCopyConsumerGroupMeta(String consumerGroupName) {
    acquireReadLock();
    try {
      return consumerGroupMetaKeeper.containsConsumerGroupMeta(consumerGroupName)
          ? consumerGroupMetaKeeper.getConsumerGroupMeta(consumerGroupName).deepCopy()
          : null;
    } finally {
      releaseReadLock();
    }
  }

  public boolean isTopicSubscribedByConsumerGroup(
      final String topicName, final String consumerGroupId) {
    acquireReadLock();
    try {
      return consumerGroupMetaKeeper.isTopicSubscribedByConsumerGroup(topicName, consumerGroupId);
    } finally {
      releaseReadLock();
    }
  }

  public TSStatus alterConsumerGroup(AlterConsumerGroupPlan plan) {
    acquireWriteLock();
    try {
      final ConsumerGroupMeta consumerGroupMeta = plan.getConsumerGroupMeta();
      if (Objects.nonNull(consumerGroupMeta)) {
        final String consumerGroupId = consumerGroupMeta.getConsumerGroupId();
        final ConsumerGroupMeta currentConsumerGroupMeta =
            consumerGroupMetaKeeper.containsConsumerGroupMeta(consumerGroupId)
                ? consumerGroupMetaKeeper.getConsumerGroupMeta(consumerGroupId)
                : null;
        if (Objects.nonNull(currentConsumerGroupMeta)) {
          final Set<String> removedRetainedTopics =
              new HashSet<>(currentConsumerGroupMeta.getRetainedTopicNames());
          removedRetainedTopics.removeAll(consumerGroupMeta.getRetainedTopicNames());
          removedRetainedTopics.removeAll(consumerGroupMeta.getSubscribedTopicNames());
          removedRetainedTopics.forEach(
              topicName -> commitProgressKeeper.removeTopicProgress(consumerGroupId, topicName));
          ConsumerGroupMeta.getTopicsUnsubByGroup(currentConsumerGroupMeta, consumerGroupMeta)
              .forEach(
                  topicName -> {
                    final TopicMeta topicMeta =
                        topicMetaKeeper.getTopicMeta(
                            topicName, currentConsumerGroupMeta.visibleUnder(true));
                    if (Objects.isNull(topicMeta)
                        || !topicMeta.getConfig().isProgressRetainedAfterUnsubscribe()) {
                      commitProgressKeeper.removeTopicProgress(consumerGroupId, topicName);
                    }
                  });
          if (consumerGroupMeta.isEmpty() && !currentConsumerGroupMeta.isEmpty()) {
            final Set<String> retainedTopicNames = new HashSet<>();
            for (final TopicMeta topicMeta : topicMetaKeeper.getAllTopicMeta()) {
              if (topicMeta.visibleUnderTableModel() == currentConsumerGroupMeta.visibleUnder(true)
                  && topicMeta.getConfig().isProgressRetainedAfterUnsubscribe()) {
                retainedTopicNames.add(topicMeta.getTopicName());
              }
            }
            commitProgressKeeper.removeConsumerGroupProgressExceptTopics(
                consumerGroupId, retainedTopicNames);
          }
        }
        consumerGroupMetaKeeper.removeConsumerGroupMeta(consumerGroupId);
        if (!consumerGroupMeta.isEmpty()
            || !consumerGroupMeta.getRetainedTopicNames().isEmpty()
            || commitProgressKeeper.hasConsumerGroupProgress(consumerGroupId)) {
          consumerGroupMetaKeeper.addConsumerGroupMeta(consumerGroupId, consumerGroupMeta);
        }
      }
      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } finally {
      releaseWriteLock();
    }
  }

  private void removeEmptyConsumerGroupWithoutProgress(final ConsumerGroupMeta consumerGroupMeta) {
    if (consumerGroupMeta.isEmpty()
        && consumerGroupMeta.getRetainedTopicNames().isEmpty()
        && !commitProgressKeeper.hasConsumerGroupProgress(consumerGroupMeta.getConsumerGroupId())) {
      consumerGroupMetaKeeper.removeConsumerGroupMeta(consumerGroupMeta.getConsumerGroupId());
    }
  }

  public void retainSubscriptionProgress(
      final ConsumerGroupMeta existingMeta, final ConsumerGroupMeta updatedMeta) {
    if (Objects.isNull(existingMeta)) {
      return;
    }
    acquireReadLock();
    try {
      for (final String topicName :
          ConsumerGroupMeta.getTopicsUnsubByGroup(existingMeta, updatedMeta)) {
        final TopicMeta topicMeta =
            topicMetaKeeper.getTopicMeta(topicName, existingMeta.visibleUnder(true));
        if (Objects.nonNull(topicMeta)
            && !topicMeta.getConfig().isIncrementalMode()
            && topicMeta.getConfig().isProgressRetainedAfterUnsubscribe()) {
          updatedMeta.retainTopic(topicName);
        }
      }
      updatedMeta.getSubscribedTopicNames().forEach(updatedMeta::removeRetainedTopic);
    } finally {
      releaseReadLock();
    }
  }

  public TSStatus handleConsumerGroupMetaChanges(ConsumerGroupHandleMetaChangePlan plan) {
    acquireWriteLock();
    try {
      LOGGER.info(ConfigNodeMessages.HANDLING_CONSUMER_GROUP_META_CHANGES);

      consumerGroupMetaKeeper.clear();

      plan.getConsumerGroupMetaList()
          .forEach(
              consumerGroupMeta -> {
                consumerGroupMetaKeeper.addConsumerGroupMeta(
                    consumerGroupMeta.getConsumerGroupId(), consumerGroupMeta);
                LOGGER.info(ConfigNodeMessages.RECORDING_CONSUMER_GROUP_META, consumerGroupMeta);
              });

      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } finally {
      releaseWriteLock();
    }
  }

  public TSStatus handleCommitProgressChanges(CommitProgressHandleMetaChangePlan plan) {
    acquireWriteLock();
    try {
      LOGGER.info(ConfigNodeMessages.LOG_HANDLING_COMMIT_PROGRESS_META_CHANGES_FA21A080);
      commitProgressKeeper.replaceAll(plan.getRegionProgressMap());
      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } finally {
      releaseWriteLock();
    }
  }

  public CommitProgressKeeper getCommitProgressKeeper() {
    return commitProgressKeeper;
  }

  /////////////////////////////////  Subscription  /////////////////////////////////

  public void validateBeforeSubscribe(TSubscribeReq subscribeReq) throws SubscriptionException {
    acquireReadLock();
    try {
      checkBeforeSubscribeInternal(subscribeReq);
    } finally {
      releaseReadLock();
    }
  }

  private void checkBeforeSubscribeInternal(TSubscribeReq subscribeReq)
      throws SubscriptionException {
    String consumerId = subscribeReq.getConsumerId();
    String consumerGroupId = subscribeReq.getConsumerGroupId();

    // 1. Check if the consumer exists
    if (!isConsumerExisted(consumerGroupId, consumerId)) {
      // There is no consumer with the same consumerId and consumerGroupId,
      // we should end the procedure
      final String exceptionMessage =
          String.format(
              ManagerMessages
                  .EXCEPTION_FAILED_TO_SUBSCRIBE_BECAUSE_THE_CONSUMER_ARG_IN_CONSUMER_GROUP_ARG_DOES_NOT_EXIST_FA5503BB,
              consumerId,
              consumerGroupId);
      LOGGER.warn(exceptionMessage);
      throw new SubscriptionException(exceptionMessage);
    }

    ConsumerGroupMeta consumerGroupMeta = getConsumerGroupMeta(consumerGroupId);

    // 2. Check all topics will be subscribed
    for (String topicName : subscribeReq.getTopicNames()) {
      // 2.1. check if exist
      if (!isTopicExisted(topicName, subscribeReq.isTableModel)) {
        final String exceptionMessage =
            String.format(
                ManagerMessages
                    .EXCEPTION_FAILED_TO_SUBSCRIBE_BECAUSE_THE_TOPIC_ARG_DOES_NOT_EXIST_557114A7,
                topicName);
        LOGGER.warn(exceptionMessage);
        throw new SubscriptionException(exceptionMessage);
      }

      // 2.2. check consumer membership
      if (!consumerGroupMeta.allowSubscribeTopicForConsumer(topicName, consumerId)) {
        final String exceptionMessage =
            String.format(
                ManagerMessages
                    .EXCEPTION_FAILED_TO_SUBSCRIBE_TOPIC_ARG_FOR_CONSUMER_ARG_CONSUMER_DOES_NOT_EXIST_IN_CONSUMER_GROUP_BFF68F12,
                topicName,
                consumerId);
        LOGGER.warn(exceptionMessage);
        throw new SubscriptionException(exceptionMessage);
      }
    }
  }

  public void validateBeforeUnsubscribe(TUnsubscribeReq unsubscribeReq)
      throws SubscriptionNotExistsException {
    acquireReadLock();
    try {
      checkBeforeUnsubscribeInternal(unsubscribeReq);
    } finally {
      releaseReadLock();
    }
  }

  private void checkBeforeUnsubscribeInternal(TUnsubscribeReq unsubscribeReq)
      throws SubscriptionNotExistsException {
    // 1. Check if the consumer exists
    // NOTE: consumer id may be null if drop subscription by session
    if (Objects.nonNull(unsubscribeReq.getConsumerId())) {
      if (!isConsumerExisted(unsubscribeReq.getConsumerGroupId(), unsubscribeReq.getConsumerId())) {
        // There is no consumer with the same consumerId and consumerGroupId,
        // we should end the procedure
        final String exceptionMessage =
            String.format(
                ManagerMessages
                    .EXCEPTION_FAILED_TO_UNSUBSCRIBE_BECAUSE_THE_CONSUMER_ARG_IN_CONSUMER_GROUP_ARG_DOES_NOT_EXIST_C4E1530D,
                unsubscribeReq.getConsumerId(),
                unsubscribeReq.getConsumerGroupId());
        LOGGER.warn(exceptionMessage);
        throw new ConsumerNotExistsException(exceptionMessage);
      }
    }

    // 2. Check if all topics exist. No need to check if already subscribed.
    for (String topic : unsubscribeReq.getTopicNames()) {
      if (!isTopicExisted(topic, unsubscribeReq.isTableModel)) {
        final String exceptionMessage =
            String.format(
                ManagerMessages
                    .EXCEPTION_FAILED_TO_UNSUBSCRIBE_BECAUSE_THE_TOPIC_ARG_DOES_NOT_EXIST_DA0E75DD,
                topic);
        LOGGER.warn(exceptionMessage);
        throw new SubscriptionNotExistsException(exceptionMessage);
      }
    }
  }

  public DataSet showSubscriptions() {
    acquireReadLock();
    try {
      return new SubscriptionTableResp(
          new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
          getAllSubscriptionMeta(),
          getAllConsumerGroupMeta());
    } finally {
      releaseReadLock();
    }
  }

  private List<SubscriptionMeta> getAllSubscriptionMeta() {
    return getAllSubscriptionMetaInternal(null);
  }

  private List<SubscriptionMeta> getAllSubscriptionMetaInternal(
      @Nullable Predicate<TopicMeta> predicate) {
    List<SubscriptionMeta> allSubscriptions = new ArrayList<>();
    for (TopicMeta topicMeta : topicMetaKeeper.getAllTopicMeta()) {
      if (Objects.nonNull(predicate) && !predicate.test(topicMeta)) {
        continue;
      }
      for (String consumerGroupId :
          consumerGroupMetaKeeper.getSubscribedConsumerGroupIds(
              topicMeta.getTopicName(), topicMeta.visibleUnderTableModel())) {
        Set<String> subscribedConsumerIDs =
            consumerGroupMetaKeeper.getConsumersSubscribingTopic(
                consumerGroupId, topicMeta.getTopicName());
        Optional<Long> creationTime =
            consumerGroupMetaKeeper.getSubscriptionCreationTime(
                consumerGroupId, topicMeta.getTopicName());
        if (!subscribedConsumerIDs.isEmpty()) {
          allSubscriptions.add(
              new SubscriptionMeta(
                  topicMeta, consumerGroupId, subscribedConsumerIDs, creationTime.orElse(null)));
        }
      }
    }
    return allSubscriptions;
  }

  public List<ConsumerGroupMeta> getAllConsumerGroupMeta() {
    return StreamSupport.stream(
            consumerGroupMetaKeeper.getAllConsumerGroupMeta().spliterator(), false)
        .collect(Collectors.toList());
  }

  public Optional<Pair<String, String>> parseSubscriptionId(
      String subscriptionId, boolean isTableModel) {
    acquireReadLock();
    try {
      List<SubscriptionMeta> allSubscriptions =
          getAllSubscriptionMetaInternal(topicMeta -> topicMeta.visibleUnder(isTableModel));
      for (SubscriptionMeta subscriptionMeta : allSubscriptions) {
        if (Objects.equals(subscriptionId, subscriptionMeta.getSubscriptionId())) {
          return Optional.of(
              new Pair<>(
                  subscriptionMeta.getTopicMeta().getTopicName(),
                  subscriptionMeta.getConsumerGroupId()));
        }
      }
      return Optional.empty();
    } finally {
      releaseReadLock();
    }
  }

  /////////////////////////////////  Snapshot  /////////////////////////////////

  @Override
  public boolean processTakeSnapshot(File snapshotDir) throws IOException {
    acquireReadLock();
    try {
      final File snapshotFile = new File(snapshotDir, SNAPSHOT_FILE_NAME);
      if (snapshotFile.exists() && snapshotFile.isFile()) {
        LOGGER.error(
            ConfigNodeMessages
                .FAILED_TO_TAKE_SUBSCRIPTION_SNAPSHOT_BECAUSE_SNAPSHOT_FILE_IS_ALREADY,
            snapshotFile.getAbsolutePath());
        return false;
      }

      try (final FileOutputStream fileOutputStream = new FileOutputStream(snapshotFile)) {
        topicMetaKeeper.processTakeSnapshot(fileOutputStream);
        consumerGroupMetaKeeper.processTakeSnapshot(fileOutputStream);
        commitProgressKeeper.processTakeSnapshot(fileOutputStream);
        fileOutputStream.getFD().sync();
      }

      return true;
    } finally {
      releaseReadLock();
    }
  }

  @Override
  public void processLoadSnapshot(File snapshotDir) throws IOException {
    acquireWriteLock();
    try {
      final File snapshotFile = new File(snapshotDir, SNAPSHOT_FILE_NAME);
      if (!snapshotFile.exists() || !snapshotFile.isFile()) {
        LOGGER.error(
            ConfigNodeMessages.FAILED_TO_LOAD_SUBSCRIPTION_SNAPSHOT_SNAPSHOT_FILE_IS_NOT_EXIST,
            snapshotFile.getAbsolutePath());
        return;
      }

      try (final FileInputStream fileInputStream = new FileInputStream(snapshotFile)) {
        topicMetaKeeper.processLoadSnapshot(fileInputStream);
        consumerGroupMetaKeeper.processLoadSnapshot(fileInputStream);
        commitProgressKeeper.processLoadSnapshot(fileInputStream);
      }
    } finally {
      releaseWriteLock();
    }
  }
}
