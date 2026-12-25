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

package org.apache.iotdb.db.subscription.agent;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.auth.entity.PrivilegeType;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.agent.plugin.PipePluginAgent;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TablePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TreePattern;
import org.apache.iotdb.commons.subscription.config.SubscriptionConfig;
import org.apache.iotdb.commons.subscription.meta.topic.TopicMeta;
import org.apache.iotdb.commons.subscription.meta.topic.TopicMetaKeeper;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.subscription.broker.consensus.ConsensusSubscriptionSetupHandler;
import org.apache.iotdb.mpp.rpc.thrift.TPushTopicMetaRespExceptionMessage;
import org.apache.iotdb.mpp.rpc.thrift.TTopicOwnerLeaseEntry;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.subscription.config.ConsumerConfig;
import org.apache.iotdb.rpc.subscription.config.TopicConfig;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;

import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

public class SubscriptionTopicAgent {

  private static final Logger LOGGER = LoggerFactory.getLogger(SubscriptionTopicAgent.class);

  private final TopicMetaKeeper topicMetaKeeper;

  // Queue operations read this derived runtime config without acquiring the topic-meta lock.
  // Topic-meta updates can wake queues while holding that lock, so taking it from a queue operation
  // would reverse the lock order. The data model is part of the key to isolate same-name topics.
  private final Map<Pair<String, Boolean>, Long> topicRecycleIntervalsMs =
      new ConcurrentHashMap<>();

  public SubscriptionTopicAgent() {
    this.topicMetaKeeper = new TopicMetaKeeper();
  }

  ////////////////////////// TopicMeta Lock Control //////////////////////////

  protected void acquireReadLock() {
    topicMetaKeeper.acquireReadLock();
  }

  protected void releaseReadLock() {
    topicMetaKeeper.releaseReadLock();
  }

  protected void acquireWriteLock() {
    topicMetaKeeper.acquireWriteLock();
  }

  protected void releaseWriteLock() {
    topicMetaKeeper.releaseWriteLock();
  }

  ////////////////////////// Topic Management Entry //////////////////////////

  public TPushTopicMetaRespExceptionMessage handleSingleTopicMetaChanges(
      final TopicMeta topicMetaFromCoordinator) {
    acquireWriteLock();
    try {
      handleSingleTopicMetaChangesInternal(topicMetaFromCoordinator);
      return null;
    } catch (final Exception e) {
      final String topicName = topicMetaFromCoordinator.getTopicName();
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_EXCEPTION_OCCURRED_WHEN_HANDLING_SINGLE_TOPIC_META_CHANGES_43434FC4,
          topicName,
          e);
      final String exceptionMessage =
          String.format(
              DataNodePipeMessages
                  .EXCEPTION_SUBSCRIPTION_FAILED_TO_HANDLE_SINGLE_TOPIC_META_CHANGES_FOR_TOPIC_ARG_BECAUSE_ARG_5244F7D4,
              topicName,
              e);
      return new TPushTopicMetaRespExceptionMessage(
          topicName, exceptionMessage, System.currentTimeMillis());
    } finally {
      releaseWriteLock();
    }
  }

  private void handleSingleTopicMetaChangesInternal(final TopicMeta metaFromCoordinator) {
    final String topicName = metaFromCoordinator.getTopicName();
    final boolean isTableModel = metaFromCoordinator.visibleUnderTableModel();
    final TopicMeta currentMeta = topicMetaKeeper.getTopicMeta(topicName, isTableModel);
    final boolean isNewTopicInstance =
        Objects.nonNull(currentMeta)
            && metaFromCoordinator.getCreationTime() > currentMeta.getCreationTime();
    final TopicMeta oldMeta = isNewTopicInstance ? null : currentMeta;
    TopicMeta.validateOwnerProgression(oldMeta, metaFromCoordinator);
    metaFromCoordinator
        .getConfig()
        .inheritFilterVersion(Objects.isNull(oldMeta) ? null : oldMeta.getConfig());
    final Long recycleIntervalMs =
        metaFromCoordinator.getConfig().getRecycleUncommittedEventIntervalMs();
    if (isNewTopicInstance) {
      ConsensusSubscriptionSetupHandler.cleanupRetainedProgressForDroppedTopic(
          topicName, isTableModel);
    }
    topicMetaKeeper.removeTopicMeta(topicName, isTableModel);
    topicMetaKeeper.addTopicMeta(topicName, metaFromCoordinator);
    final Pair<String, Boolean> topicKey = new Pair<>(topicName, isTableModel);
    final Long oldRecycleIntervalMs =
        Objects.isNull(recycleIntervalMs)
            ? topicRecycleIntervalsMs.remove(topicKey)
            : topicRecycleIntervalsMs.put(topicKey, recycleIntervalMs);
    if (!Objects.equals(oldRecycleIntervalMs, recycleIntervalMs)) {
      SubscriptionAgent.broker().wakeUpConsensusPrefetchingQueues(topicName, isTableModel);
    }
    if (shouldRefreshColumnFilter(oldMeta, metaFromCoordinator)) {
      SubscriptionAgent.broker().refreshColumnFilter(topicName, metaFromCoordinator.getConfig());
    }
    if (shouldRefreshTagFilter(oldMeta, metaFromCoordinator)) {
      SubscriptionAgent.broker().refreshTagFilter(topicName, metaFromCoordinator.getConfig());
    }
    if (!metaFromCoordinator.getConfig().isTableTopic()
        && !topicMetaKeeper.containsTopicMeta(topicName, true)) {
      // ConfigNode rejects column-filter on tree topics. Drop defensively in case stale or replayed
      // topic metadata reaches this DataNode after a table-topic to tree-topic transition.
      SubscriptionAgent.broker().dropColumnFilter(topicName);
      SubscriptionAgent.broker().dropTagFilter(topicName);
    }
    SubscriptionAgent.broker()
        .refreshConsensusQueueOrderMode(
            topicName, isTableModel, metaFromCoordinator.getConfig().getOrderMode());
    ConsensusSubscriptionSetupHandler.refreshDetachedRetentionsForTopic(
        topicName, isTableModel, metaFromCoordinator.getConfig());
  }

  static boolean shouldRefreshColumnFilter(final TopicMeta oldMeta, final TopicMeta newMeta) {
    if (Objects.isNull(newMeta) || !newMeta.getConfig().isTableTopic()) {
      return false;
    }
    if (Objects.isNull(oldMeta) || !oldMeta.getConfig().isTableTopic()) {
      return true;
    }

    final TopicConfig oldConfig = oldMeta.getConfig();
    final TopicConfig newConfig = newMeta.getConfig();
    return !Objects.equals(
            normalizeColumnFilterBindingValue(oldConfig.getColumnFilter()),
            normalizeColumnFilterBindingValue(newConfig.getColumnFilter()))
        || !Objects.equals(
            normalizeColumnFilterBindingValue(
                getAttributeIgnoreCase(
                    oldConfig, TopicConstant.DATABASE_KEY, TopicConstant.DATABASE_DEFAULT_VALUE)),
            normalizeColumnFilterBindingValue(
                getAttributeIgnoreCase(
                    newConfig, TopicConstant.DATABASE_KEY, TopicConstant.DATABASE_DEFAULT_VALUE)))
        || !Objects.equals(
            normalizeColumnFilterBindingValue(
                getAttributeIgnoreCase(
                    oldConfig, TopicConstant.TABLE_KEY, TopicConstant.TABLE_DEFAULT_VALUE)),
            normalizeColumnFilterBindingValue(
                getAttributeIgnoreCase(
                    newConfig, TopicConstant.TABLE_KEY, TopicConstant.TABLE_DEFAULT_VALUE)));
  }

  static boolean shouldRefreshTagFilter(final TopicMeta oldMeta, final TopicMeta newMeta) {
    if (Objects.isNull(newMeta) || !newMeta.getConfig().isTableTopic()) {
      return false;
    }
    if (Objects.isNull(oldMeta) || !oldMeta.getConfig().isTableTopic()) {
      return true;
    }

    final TopicConfig oldConfig = oldMeta.getConfig();
    final TopicConfig newConfig = newMeta.getConfig();
    return !Objects.equals(
            trimFilterBindingValue(oldConfig.getTagFilter()),
            trimFilterBindingValue(newConfig.getTagFilter()))
        || !Objects.equals(
            trimFilterBindingValue(
                getAttributeIgnoreCase(
                    oldConfig, TopicConstant.DATABASE_KEY, TopicConstant.DATABASE_DEFAULT_VALUE)),
            trimFilterBindingValue(
                getAttributeIgnoreCase(
                    newConfig, TopicConstant.DATABASE_KEY, TopicConstant.DATABASE_DEFAULT_VALUE)))
        || !Objects.equals(
            trimFilterBindingValue(
                getAttributeIgnoreCase(
                    oldConfig, TopicConstant.TABLE_KEY, TopicConstant.TABLE_DEFAULT_VALUE)),
            trimFilterBindingValue(
                getAttributeIgnoreCase(
                    newConfig, TopicConstant.TABLE_KEY, TopicConstant.TABLE_DEFAULT_VALUE)));
  }

  private static String getAttributeIgnoreCase(
      final TopicConfig topicConfig, final String key, final String defaultValue) {
    return topicConfig.getAttribute().entrySet().stream()
        .filter(entry -> key.equalsIgnoreCase(entry.getKey()))
        .map(Map.Entry::getValue)
        .filter(Objects::nonNull)
        .findFirst()
        .orElse(defaultValue);
  }

  private static String normalizeColumnFilterBindingValue(final String value) {
    return Objects.nonNull(value) ? value.trim().toLowerCase(Locale.ROOT) : "";
  }

  private static String trimFilterBindingValue(final String value) {
    return Objects.nonNull(value) ? value.trim() : "";
  }

  public TPushTopicMetaRespExceptionMessage handleTopicMetaChanges(
      final List<TopicMeta> topicMetasFromCoordinator) {
    acquireWriteLock();
    try {
      final Set<Pair<String, Boolean>> currentTopics = new HashSet<>();
      for (final TopicMeta topicMetaFromCoordinator : topicMetasFromCoordinator) {
        try {
          handleSingleTopicMetaChangesInternal(topicMetaFromCoordinator);
          currentTopics.add(
              new Pair<>(
                  topicMetaFromCoordinator.getTopicName(),
                  topicMetaFromCoordinator.visibleUnderTableModel()));
        } catch (final Exception e) {
          final String topicName = topicMetaFromCoordinator.getTopicName();
          LOGGER.warn(
              DataNodePipeMessages
                  .PIPE_LOG_EXCEPTION_OCCURRED_WHEN_HANDLING_SINGLE_TOPIC_META_CHANGES_43434FC4,
              topicName,
              e);
          final String exceptionMessage =
              String.format(
                  DataNodePipeMessages
                      .EXCEPTION_SUBSCRIPTION_FAILED_TO_HANDLE_SINGLE_TOPIC_META_CHANGES_FOR_TOPIC_ARG_BECAUSE_ARG_5244F7D4,
                  topicName,
                  e);
          return new TPushTopicMetaRespExceptionMessage(
              topicName, exceptionMessage, System.currentTimeMillis());
        }
      }
      // Remove absent topics only after applying the full snapshot. Clearing first would let queue
      // operations temporarily use the global timeout and could recycle an event prematurely.
      final Set<Pair<String, Boolean>> absentTopics = new HashSet<>();
      for (final TopicMeta topicMeta : topicMetaKeeper.getAllTopicMeta()) {
        final Pair<String, Boolean> topicKey =
            new Pair<>(topicMeta.getTopicName(), topicMeta.visibleUnderTableModel());
        if (!currentTopics.contains(topicKey)) {
          absentTopics.add(topicKey);
        }
      }
      final Set<Pair<String, Boolean>> absentTopicRecycleIntervals = new HashSet<>();
      for (final Pair<String, Boolean> topicKey : topicRecycleIntervalsMs.keySet()) {
        if (!currentTopics.contains(topicKey)) {
          absentTopicRecycleIntervals.add(topicKey);
        }
      }
      for (final Pair<String, Boolean> topicKey : absentTopics) {
        final TPushTopicMetaRespExceptionMessage exceptionMessage =
            handleDropTopic(topicKey.left, topicKey.right);
        if (Objects.nonNull(exceptionMessage)) {
          return exceptionMessage;
        }
        if (absentTopicRecycleIntervals.remove(topicKey)) {
          SubscriptionAgent.broker()
              .wakeUpConsensusPrefetchingQueues(topicKey.left, topicKey.right);
        }
      }
      for (final Pair<String, Boolean> topicKey : absentTopicRecycleIntervals) {
        topicRecycleIntervalsMs.remove(topicKey);
        SubscriptionAgent.broker().wakeUpConsensusPrefetchingQueues(topicKey.left, topicKey.right);
      }
      return null;
    } finally {
      releaseWriteLock();
    }
  }

  public TPushTopicMetaRespExceptionMessage handleDropTopic(final String topicName) {
    return handleDropTopic(topicName, null);
  }

  public TPushTopicMetaRespExceptionMessage handleDropTopic(
      final String topicName, final boolean isTableModel) {
    return handleDropTopic(topicName, Boolean.valueOf(isTableModel));
  }

  private TPushTopicMetaRespExceptionMessage handleDropTopic(
      final String topicName, final Boolean isTableModel) {
    acquireWriteLock();
    try {
      handleDropTopicInternal(topicName, isTableModel);
      return null;
    } catch (final Exception e) {
      LOGGER.warn(DataNodeMiscMessages.EXCEPTION_DROPPING_TOPIC, topicName, e);
      final String exceptionMessage =
          String.format(
              DataNodePipeMessages
                  .EXCEPTION_SUBSCRIPTION_FAILED_TO_DROP_TOPIC_ARG_BECAUSE_ARG_F48512CF,
              topicName,
              e);
      return new TPushTopicMetaRespExceptionMessage(
          topicName, exceptionMessage, System.currentTimeMillis());
    } finally {
      releaseWriteLock();
    }
  }

  private void handleDropTopicInternal(final String topicName, final Boolean isTableModel) {
    final TopicMeta topicMeta =
        Objects.isNull(isTableModel)
            ? topicMetaKeeper.getTopicMeta(topicName)
            : topicMetaKeeper.getTopicMeta(topicName, isTableModel);
    ConsensusSubscriptionSetupHandler.cleanupRetainedProgressForDroppedTopic(
        topicName, Objects.nonNull(topicMeta) ? topicMeta.visibleUnderTableModel() : isTableModel);
    if (Objects.isNull(isTableModel)) {
      topicMetaKeeper.removeTopicMeta(topicName);
    } else {
      topicMetaKeeper.removeTopicMeta(topicName, isTableModel);
    }
    if (Objects.nonNull(topicMeta) && topicMeta.visibleUnderTableModel()) {
      SubscriptionAgent.broker().dropColumnFilter(topicName);
      SubscriptionAgent.broker().dropTagFilter(topicName);
    }
    if (Objects.nonNull(topicMeta) || Objects.nonNull(isTableModel)) {
      topicRecycleIntervalsMs.remove(
          new Pair<>(
              topicName,
              Objects.nonNull(isTableModel) ? isTableModel : topicMeta.visibleUnderTableModel()));
    }
  }

  public long getTopicRecycleUncommittedEventIntervalMs(
      final String topicName, final boolean isTableModel) {
    return topicRecycleIntervalsMs.getOrDefault(
        new Pair<>(topicName, isTableModel),
        (long) SubscriptionConfig.getInstance().getSubscriptionRecycleUncommittedEventIntervalMs());
  }

  public boolean isTopicExisted(final String topicName) {
    acquireReadLock();
    try {
      return topicMetaKeeper.containsTopicMeta(topicName);
    } finally {
      releaseReadLock();
    }
  }

  public String getTopicFormat(final String topicName) {
    return getTopicFormat(topicName, false);
  }

  public String getTopicFormat(final String topicName, final boolean isTableModel) {
    acquireReadLock();
    try {
      return topicMetaKeeper.containsTopicMeta(topicName, isTableModel)
          ? topicMetaKeeper
              .getTopicMeta(topicName, isTableModel)
              .getConfig()
              .getStringOrDefault(TopicConstant.FORMAT_KEY, TopicConstant.FORMAT_DEFAULT_VALUE)
          : null;
    } finally {
      releaseReadLock();
    }
  }

  public String getTopicMode(final String topicName) {
    return getTopicMode(topicName, false);
  }

  public String getTopicMode(final String topicName, final boolean isTableModel) {
    acquireReadLock();
    try {
      return topicMetaKeeper.containsTopicMeta(topicName, isTableModel)
          ? topicMetaKeeper.getTopicMeta(topicName, isTableModel).getConfig().getMode()
          : null;
    } finally {
      releaseReadLock();
    }
  }

  public String getTopicOrderMode(final String topicName) {
    return getTopicOrderMode(topicName, false);
  }

  public String getTopicOrderMode(final String topicName, final boolean isTableModel) {
    acquireReadLock();
    try {
      return topicMetaKeeper.getTopicMeta(topicName, isTableModel).getConfig().getOrderMode();
    } finally {
      releaseReadLock();
    }
  }

  public Map<String, TopicConfig> getTopicConfigs(final Set<String> topicNames) {
    return getTopicConfigs(topicNames, false);
  }

  public TopicConfig getTopicConfig(final String topicName, final boolean isTableModel) {
    acquireReadLock();
    try {
      final TopicMeta topicMeta = topicMetaKeeper.getTopicMeta(topicName, isTableModel);
      return Objects.isNull(topicMeta) ? null : topicMeta.getConfig();
    } finally {
      releaseReadLock();
    }
  }

  public Map<String, TopicConfig> getTopicConfigs(
      final Set<String> topicNames, final boolean isTableModel) {
    acquireReadLock();
    try {
      return topicNames.stream()
          .filter(topicName -> topicMetaKeeper.containsTopicMeta(topicName, isTableModel))
          .collect(
              Collectors.toMap(
                  topicName -> topicName,
                  topicName -> topicMetaKeeper.getTopicMeta(topicName, isTableModel).getConfig()));
    } finally {
      releaseReadLock();
    }
  }

  public TSStatus checkTopicOwner(final ConsumerConfig consumerConfig, final String topicName) {
    acquireReadLock();
    try {
      final TopicMeta topicMeta =
          topicMetaKeeper.getTopicMeta(topicName, isTableModel(consumerConfig));
      if (Objects.isNull(topicMeta) || !topicMeta.isOwnerFencingEnabled()) {
        return RpcUtils.SUCCESS_STATUS;
      }

      final String requestOwnerId = consumerConfig.getOwnerId();
      if (Objects.isNull(requestOwnerId)) {
        return RpcUtils.getStatus(
            TSStatusCode.SUBSCRIPTION_OWNER_REQUIRED,
            String.format(
                DataNodePipeMessages
                    .MESSAGE_SUBSCRIPTION_TOPIC_ARG_ENABLES_OWNER_FENCING_BUT_CONSUMER_ARG_DOES_NOT_CARRY_OWNER_ID_6662E002,
                topicName,
                consumerConfig));
      }

      final Long requestOwnerEpoch = consumerConfig.getOwnerEpoch();
      if (Objects.isNull(requestOwnerEpoch)) {
        return RpcUtils.getStatus(
            TSStatusCode.SUBSCRIPTION_OWNER_EPOCH_REQUIRED,
            String.format(
                DataNodePipeMessages
                    .MESSAGE_SUBSCRIPTION_TOPIC_ARG_ENABLES_OWNER_FENCING_BUT_CONSUMER_ARG_DOES_NOT_CARRY_OWNER_EPOCH_199193C0,
                topicName,
                consumerConfig));
      }

      if (Objects.nonNull(topicMeta.getOwnerLeaseExpireTimeMs())
          && System.currentTimeMillis() > topicMeta.getOwnerLeaseExpireTimeMs()) {
        return RpcUtils.getStatus(
            TSStatusCode.SUBSCRIPTION_OWNER_LEASE_EXPIRED,
            String.format(
                DataNodePipeMessages
                    .MESSAGE_SUBSCRIPTION_OWNER_LEASE_FOR_TOPIC_ARG_HAS_EXPIRED_OWNER_ID_ARG_OWNER_EPOCH_ARG_B9D7A369,
                topicName,
                topicMeta.getOwnerId(),
                topicMeta.getOwnerEpoch()));
      }

      if (!topicMeta.matchesOwner(requestOwnerId, requestOwnerEpoch)) {
        return RpcUtils.getStatus(
            TSStatusCode.SUBSCRIPTION_OWNER_FENCED,
            String.format(
                DataNodePipeMessages
                    .MESSAGE_SUBSCRIPTION_CONSUMER_OWNER_IS_FENCED_FOR_TOPIC_ARG_REQUEST_OWNER_ID_ARG_REQUEST_OWNER_EPOCH_ARG_CURRENT_OWNER_ID_ARG_CURRENT_OWNER_EPOCH_ARG_7C442275,
                topicName,
                requestOwnerId,
                requestOwnerEpoch,
                topicMeta.getOwnerId(),
                topicMeta.getOwnerEpoch()));
      }

      return RpcUtils.SUCCESS_STATUS;
    } finally {
      releaseReadLock();
    }
  }

  public TSStatus checkTopicOwners(
      final ConsumerConfig consumerConfig, final Iterable<String> topicNames) {
    for (final String topicName : topicNames) {
      final TSStatus status = checkTopicOwner(consumerConfig, topicName);
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }
    }
    return RpcUtils.SUCCESS_STATUS;
  }

  /**
   * Check that the authenticated session can read all data covered by the requested topics.
   * ConsumerConfig is client-controlled and therefore must not be used as the authorization
   * identity.
   */
  public TSStatus checkTopicReadPermissions(
      final String username,
      final ConsumerConfig consumerConfig,
      final Iterable<String> topicNames) {
    if (Objects.isNull(username)) {
      return RpcUtils.getStatus(TSStatusCode.NO_PERMISSION);
    }

    acquireReadLock();
    try {
      for (final String topicName : topicNames) {
        final TopicMeta topicMeta =
            topicMetaKeeper.getTopicMeta(topicName, isTableModel(consumerConfig));
        if (Objects.isNull(topicMeta)) {
          continue;
        }

        final TSStatus status =
            topicMeta.getConfig().isTableTopic()
                ? checkTableTopicReadPermission(username, topicMeta)
                : checkTreeTopicReadPermission(username, topicMeta);
        if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
          return status;
        }
      }
      return RpcUtils.SUCCESS_STATUS;
    } finally {
      releaseReadLock();
    }
  }

  private TSStatus checkTreeTopicReadPermission(final String username, final TopicMeta topicMeta) {
    for (final PartialPath path : getTopicReadPermissionPaths(topicMeta)) {
      if (!AuthorityChecker.checkFullPathOrPatternPermission(
          username, path, PrivilegeType.READ_DATA)) {
        return AuthorityChecker.getTSStatus(false, path, PrivilegeType.READ_DATA);
      }
    }
    return RpcUtils.SUCCESS_STATUS;
  }

  static List<PartialPath> getTopicReadPermissionPaths(final TopicMeta topicMeta) {
    final PipeParameters rawSourceParameters =
        topicMeta.getConfig().isIncrementalMode()
            ? new PipeParameters(
                    new HashMap<>(topicMeta.getConfig().getAttributesWithSourcePathOrPattern()))
                .addOrReplaceEquivalentAttributes(
                    new PipeParameters(topicMeta.getConfig().getAttributesWithSourcePrefix()))
            : new PipeParameters(topicMeta.generateExtractorAttributes(null));
    final PipeParameters sourceParameters =
        PipePluginAgent.normalizeSourceParameters(rawSourceParameters);
    final TreePattern treePattern =
        TreePattern.parsePipePatternFromSourceParameters(sourceParameters);
    try {
      return treePattern.getBaseInclusionPaths();
    } catch (final UnsupportedOperationException ignored) {
      final Map<String, String> inclusionOnlyAttributes =
          new HashMap<>(sourceParameters.getAttribute());
      inclusionOnlyAttributes.keySet().removeIf(SubscriptionTopicAgent::isTreeExclusionAttribute);
      return TreePattern.parsePipePatternFromSourceParameters(
              new PipeParameters(inclusionOnlyAttributes))
          .getBaseInclusionPaths();
    }
  }

  private TSStatus checkTableTopicReadPermission(final String username, final TopicMeta topicMeta) {
    if (AuthorityChecker.SUPER_USER.equals(username)) {
      return RpcUtils.SUCCESS_STATUS;
    }
    final TablePattern tablePattern = getTableTopicReadPermissionPattern(topicMeta);
    final String database = tablePattern.getDatabasePattern();
    final String table = tablePattern.getTablePattern();

    // A database-level SELECT grant covers all tables in one database. For a topic whose
    // database/table is a regular expression, only an any-scope SELECT grant is broad enough to
    // cover every object matched by the topic.
    final boolean databasePattern = isRegexPattern(database);
    final boolean tablePatternMatchesRegex = isRegexPattern(table);
    final boolean allowed =
        (databasePattern
            ? AuthorityChecker.checkDBPermission(
                username, AuthorityChecker.ANY_SCOPE, PrivilegeType.SELECT)
            : AuthorityChecker.checkDBPermission(username, database, PrivilegeType.SELECT)
                || (!tablePatternMatchesRegex
                    && AuthorityChecker.checkTablePermission(
                        username, database, table, PrivilegeType.SELECT)));
    return allowed
        ? RpcUtils.SUCCESS_STATUS
        : AuthorityChecker.getTSStatus(false, PrivilegeType.SELECT, database, table);
  }

  static TablePattern getTableTopicReadPermissionPattern(final TopicMeta topicMeta) {
    final PipeParameters rawSourceParameters =
        topicMeta.getConfig().isIncrementalMode()
            ? new PipeParameters(
                    new HashMap<>(
                        topicMeta.getConfig().getAttributesWithSourceDatabaseAndTableName()))
                .addOrReplaceEquivalentAttributes(
                    new PipeParameters(topicMeta.getConfig().getAttributesWithSourcePrefix()))
            : new PipeParameters(topicMeta.generateExtractorAttributes(null));
    final PipeParameters sourceParameters =
        PipePluginAgent.normalizeSourceParameters(rawSourceParameters);
    return TablePattern.parsePipePatternFromSourceParameters(sourceParameters);
  }

  private static boolean isTreeExclusionAttribute(final String key) {
    if (key == null) {
      return false;
    }
    final String reducedKey = PipeParameters.KeyReducer.reduce(key.trim().toLowerCase(Locale.ROOT));
    return reducedKey.equals(
            PipeParameters.KeyReducer.reduce(PipeSourceConstant.SOURCE_PATH_EXCLUSION_KEY))
        || reducedKey.equals(
            PipeParameters.KeyReducer.reduce(PipeSourceConstant.SOURCE_PATTERN_EXCLUSION_KEY));
  }

  private static boolean isRegexPattern(final String value) {
    return value.indexOf('.') >= 0
        || value.indexOf('*') >= 0
        || value.indexOf('+') >= 0
        || value.indexOf('?') >= 0
        || value.indexOf('[') >= 0
        || value.indexOf(']') >= 0
        || value.indexOf('(') >= 0
        || value.indexOf(')') >= 0
        || value.indexOf('{') >= 0
        || value.indexOf('}') >= 0
        || value.indexOf('|') >= 0
        || value.indexOf('^') >= 0
        || value.indexOf('$') >= 0
        || value.indexOf('\\') >= 0;
  }

  /**
   * Apply owner lease renewals pushed by ConfigNode via the dedicated subscription owner heartbeat.
   * The pushed remaining duration is converted to a DataNode-local expire time on the local clock,
   * so no absolute timestamp is compared across nodes. Owner identity/epoch changes are delivered
   * via the topic-meta push path; here we only refresh the lease for the matching current owner.
   */
  public void handleTopicOwnerLeases(final List<TTopicOwnerLeaseEntry> ownerLeases) {
    if (Objects.isNull(ownerLeases) || ownerLeases.isEmpty()) {
      return;
    }
    acquireWriteLock();
    try {
      for (final TTopicOwnerLeaseEntry lease : ownerLeases) {
        final TopicMeta topicMeta =
            lease.isSetIsTableModel()
                ? topicMetaKeeper.getTopicMeta(lease.getTopicName(), lease.isIsTableModel())
                : topicMetaKeeper.getTopicMeta(lease.getTopicName());
        if (Objects.isNull(topicMeta)) {
          continue;
        }
        topicMeta.applyOwnerLeaseFromHeartbeat(
            lease.getOwnerId(), lease.getOwnerEpoch(), lease.getLeaseRemainingMs());
      }
    } finally {
      releaseWriteLock();
    }
  }

  private static boolean isTableModel(final ConsumerConfig consumerConfig) {
    return SystemConstant.SQL_DIALECT_TABLE_VALUE.equalsIgnoreCase(consumerConfig.getSqlDialect());
  }
}
