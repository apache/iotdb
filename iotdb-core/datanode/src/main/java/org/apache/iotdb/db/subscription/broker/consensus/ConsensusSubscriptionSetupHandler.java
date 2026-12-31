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

package org.apache.iotdb.db.subscription.broker.consensus;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.commons.consensus.ConsensusGroupId;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TablePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TreePattern;
import org.apache.iotdb.commons.subscription.config.SubscriptionConfig;
import org.apache.iotdb.commons.subscription.meta.topic.TopicTreePatternUtils;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.consensus.IConsensus;
import org.apache.iotdb.consensus.iot.IoTConsensus;
import org.apache.iotdb.consensus.iot.IoTConsensusServerImpl;
import org.apache.iotdb.consensus.iot.SubscriptionWalRetentionPolicy;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.consensus.DataRegionConsensusImpl;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.subscription.agent.SubscriptionAgent;
import org.apache.iotdb.rpc.subscription.config.TopicConfig;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;
import org.apache.iotdb.rpc.subscription.exception.SubscriptionException;
import org.apache.iotdb.rpc.subscription.payload.poll.RegionProgress;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static org.apache.iotdb.commons.schema.table.Audit.isAuditDatabase;
import static org.apache.iotdb.commons.utils.PathUtils.isTableModelDatabase;

/**
 * Handles setup and teardown of consensus-based subscription queues on DataNode.
 *
 * <p>For each incremental-mode topic subscribed by a consumer group, this handler discovers
 * matching local IoTConsensus DataRegions, builds the appropriate log-to-tablet converter, and
 * binds one queue per region to the consensus subscription broker.
 */
public class ConsensusSubscriptionSetupHandler {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(ConsensusSubscriptionSetupHandler.class);

  private static final IoTDBConfig IOTDB_CONFIG = IoTDBDescriptor.getInstance().getConfig();

  /** A point-in-time result that all matching local Region queues are bound for a subscription. */
  public record QueueReadiness(String topicName, String consumerGroupId, boolean tableModel) {}

  /** Last-known preferred writer node ID per region, used to detect routing changes. */
  private static final ConcurrentHashMap<TConsensusGroupId, Integer> lastKnownPreferredWriter =
      new ConcurrentHashMap<>();

  /**
   * Per-region routing runtime version. Uses the routing-broadcast timestamp from ConfigNode so all
   * DataNodes derive the same ordering version for the same routing change without local
   * persistence.
   */
  private static final ConcurrentHashMap<TConsensusGroupId, Long> regionRuntimeVersion =
      new ConcurrentHashMap<>();

  /** Per-region active writer node IDs for subscription runtime control. */
  private static final ConcurrentHashMap<TConsensusGroupId, Set<Integer>>
      regionActiveWriterNodeIds = new ConcurrentHashMap<>();

  static RegionProgress resolveFallbackCommittedRegionProgress(
      final ConsensusSubscriptionCommitManager commitManager,
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId groupId) {
    if (!commitManager.hasPersistedState(consumerGroupId, topicName, groupId)) {
      return null;
    }
    final RegionProgress committedRegionProgress =
        commitManager.getCommittedRegionProgress(consumerGroupId, topicName, groupId);
    return committedRegionProgress != null
        ? committedRegionProgress
        : new RegionProgress(Collections.emptyMap());
  }

  private ConsensusSubscriptionSetupHandler() {
    // utility class
  }

  /**
   * Ensures that the IoTConsensus new-peer and peer-removed callbacks are set, so that when a new
   * DataRegion is created, all active consensus subscriptions are automatically bound to the new
   * region, and when a DataRegion is removed, all subscription queues are properly cleaned up.
   */
  public static void ensureNewRegionListenerRegistered() {
    if (IoTConsensus.onPeerRecovering == null) {
      IoTConsensus.onPeerRecovering = ConsensusSubscriptionSetupHandler::onRecoveredRegionCreated;
    }
    if (IoTConsensus.onNewPeerCreated == null) {
      IoTConsensus.onNewPeerCreated = ConsensusSubscriptionSetupHandler::onNewRegionCreated;
      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_SET_IOTCONSENSUS_ONNEWPEERCREATED_CALLBACK_FOR_CONSENSUS_0766CE68);
    }
    if (IoTConsensus.onPeerRemoved == null) {
      IoTConsensus.onPeerRemoved = ConsensusSubscriptionSetupHandler::onRegionRemoved;
      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_SET_IOTCONSENSUS_ONPEERREMOVED_CALLBACK_FOR_CONSENSUS_SUBSCRIPTION_21D4D6AC);
    }
  }

  private static void onRecoveredRegionCreated(
      final ConsensusGroupId groupId, final IoTConsensusServerImpl serverImpl) {
    if (!(groupId instanceof DataRegionId)) {
      return;
    }
    registerStartupDetachedRetentions(
        groupId, serverImpl, ConsensusSubscriptionCommitManager.getInstance());
  }

  static void registerStartupDetachedRetentions(
      final ConsensusGroupId groupId,
      final IoTConsensusServerImpl serverImpl,
      final ConsensusSubscriptionCommitManager commitManager) {
    for (final ConsensusSubscriptionCommitManager.PersistedStateKey stateKey :
        commitManager.getPersistedStateKeys()) {
      if (!groupId.toString().equals(stateKey.getRegionId())) {
        continue;
      }
      ConsensusSubscriptionWalRetention.registerDetached(
          stateKey.getConsumerGroupId(),
          stateKey.getTopicName(),
          groupId,
          serverImpl,
          new SubscriptionWalRetentionPolicy(
              stateKey.getTopicName(),
              SubscriptionWalRetentionPolicy.UNBOUNDED,
              SubscriptionWalRetentionPolicy.UNBOUNDED),
          commitManager);
    }
  }

  /** Binds active consensus subscriptions when a local DataRegion is created or recovered. */
  static void onNewRegionCreated(
      final ConsensusGroupId groupId, final IoTConsensusServerImpl serverImpl) {
    if (!(groupId instanceof DataRegionId)) {
      return;
    }

    // Query existing metadata keepers for all active subscriptions
    final Map<String, java.util.Set<String>> allSubscriptions =
        SubscriptionAgent.consumer().getAllSubscriptions();
    if (allSubscriptions.isEmpty()) {
      return;
    }

    final ConsensusSubscriptionCommitManager commitManager =
        ConsensusSubscriptionCommitManager.getInstance();

    LOGGER.info(
        DataNodePipeMessages
            .PIPE_LOG_NEW_DATAREGION_CREATED_CHECKING_CONSUMER_GROUP_S_FOR_AUTO_787C16E9,
        groupId,
        allSubscriptions.size(),
        serverImpl.getSearchIndex());

    for (final String consumerGroupId : allSubscriptions.keySet()) {
      // Serialize binding with metadata repair and its rollback. Re-read the group's topics after
      // acquiring the lock so an unsubscribe while this callback was waiting cannot be undone.
      SubscriptionAgent.consumer()
          .executeWithConsumerGroupLock(
              consumerGroupId,
              () ->
                  bindNewRegionForConsumerGroup(
                      consumerGroupId, groupId, serverImpl, commitManager));
    }
  }

  static void bindNewRegionForConsumerGroup(
      final String consumerGroupId,
      final ConsensusGroupId groupId,
      final IoTConsensusServerImpl serverImpl,
      final ConsensusSubscriptionCommitManager commitManager) {
    final boolean isTableModel = SubscriptionAgent.consumer().isTableModel(consumerGroupId);
    for (final String topicName :
        SubscriptionAgent.consumer().getTopicNamesSubscribedByConsumerGroup(consumerGroupId)) {
      if (!isConsensusBasedTopic(topicName, isTableModel)) {
        continue;
      }
      if (SubscriptionAgent.broker()
          .hasConsensusQueueForRegion(consumerGroupId, topicName, groupId.toString())) {
        continue;
      }
      try {
        final Map<String, TopicConfig> topicConfigs =
            SubscriptionAgent.topic()
                .getTopicConfigs(java.util.Collections.singleton(topicName), isTableModel);
        final TopicConfig topicConfig = topicConfigs.get(topicName);
        if (topicConfig == null) {
          continue;
        }

        // Resolve the new DataRegion's actual database name
        final DataRegion dataRegion =
            StorageEngine.getInstance().getDataRegion((DataRegionId) groupId);
        if (dataRegion == null) {
          continue;
        }
        final String dbRaw = dataRegion.getDatabaseName();
        final String dbTableModel = dbRaw.startsWith("root.") ? dbRaw.substring(5) : dbRaw;

        if (!matchesTopicDataRegion(dbRaw, topicConfig, isTableModel)) {
          continue;
        }

        final String actualDbName = topicConfig.isTableTopic() ? dbTableModel : null;
        final ConsensusLogToTabletConverter converter =
            buildConverter(topicName, topicConfig, actualDbName);
        final SubscriptionWalRetentionPolicy retentionPolicy =
            buildSubscriptionWalRetentionPolicy(topicName, topicConfig, serverImpl);

        // A region created after this topic was initialized starts from its first WAL entry.
        // Persist the topic-relative start before exposing the queue.
        final long initialSearchIndex =
            commitManager.getOrCreateInitialSearchIndex(
                consumerGroupId, topicName, groupId, serverImpl.getSearchIndex(), false);
        final boolean startFromBeginningWhenProgressIsAbsent =
            commitManager.shouldStartFromBeginningWhenProgressIsAbsent(
                consumerGroupId, topicName, groupId);
        final RegionProgress committedRegionProgress =
            resolveFallbackCommittedRegionProgress(
                commitManager, consumerGroupId, topicName, groupId);
        final boolean hasLocalPersistedState =
            commitManager.hasPersistedState(consumerGroupId, topicName, groupId);
        // Keep the live queue tail separate from the persisted subscription boundary.
        final long tailStartSearchIndex = serverImpl.getSearchIndex() + 1L;
        final long initialRuntimeVersion =
            regionRuntimeVersion.getOrDefault(groupId.convertToTConsensusGroupId(), 0L);
        final boolean initialActive =
            lastKnownPreferredWriter.getOrDefault(groupId.convertToTConsensusGroupId(), -1)
                == IOTDB_CONFIG.getDataNodeId();
        final Set<Integer> initialActiveWriterNodeIds =
            regionActiveWriterNodeIds.getOrDefault(
                groupId.convertToTConsensusGroupId(),
                initialActive
                    ? Collections.singleton(IOTDB_CONFIG.getDataNodeId())
                    : Collections.emptySet());
        final ConsensusRegionRuntimeState initialRuntimeState =
            new ConsensusRegionRuntimeState(
                initialRuntimeVersion,
                lastKnownPreferredWriter.getOrDefault(groupId.convertToTConsensusGroupId(), -1),
                initialActive,
                initialActiveWriterNodeIds);

        LOGGER.info(
            DataNodePipeMessages
                .PIPE_LOG_AUTO_BINDING_CONSENSUS_QUEUE_FOR_TOPIC_IN_GROUP_TO_NEW_REGION_86F21649,
            topicName,
            consumerGroupId,
            groupId,
            dbTableModel,
            tailStartSearchIndex,
            hasLocalPersistedState,
            committedRegionProgress,
            initialRuntimeVersion,
            initialActive);

        final ConsensusPrefetchingQueue queue =
            SubscriptionAgent.broker()
                .bindConsensusPrefetchingQueue(
                    consumerGroupId,
                    topicName,
                    topicConfig.getOrderMode(),
                    groupId,
                    serverImpl,
                    retentionPolicy,
                    converter,
                    commitManager,
                    committedRegionProgress,
                    tailStartSearchIndex,
                    initialRuntimeVersion,
                    false,
                    hasLocalPersistedState,
                    startFromBeginningWhenProgressIsAbsent);
        if (startFromBeginningWhenProgressIsAbsent) {
          commitManager.initializeStateWithoutTailProposal(consumerGroupId, topicName, groupId);
        } else {
          commitManager.initializeStateFromTailProposal(
              consumerGroupId,
              topicName,
              groupId,
              queue.computeTailRegionProgress(IOTDB_CONFIG.getDataNodeId(), tailStartSearchIndex),
              initialSearchIndex);
        }
        SubscriptionAgent.broker().applyRuntimeStateForRegion(groupId, initialRuntimeState);
      } catch (final Exception e) {
        LOGGER.error(
            DataNodePipeMessages.PIPE_LOG_FAILED_TO_AUTO_BIND_TOPIC_IN_GROUP_TO_NEW_REGION_5BFD0E7D,
            topicName,
            consumerGroupId,
            groupId,
            e);
      }
    }
  }

  /**
   * Callback invoked before a DataRegion (IoTConsensusServerImpl) is deleted locally. Unbinds and
   * cleans up all subscription prefetching queues associated with the removed region across all
   * consumer groups.
   */
  private static void onRegionRemoved(final ConsensusGroupId groupId) {
    if (!(groupId instanceof DataRegionId)) {
      return;
    }
    lastKnownPreferredWriter.remove(groupId.convertToTConsensusGroupId());
    regionRuntimeVersion.remove(groupId.convertToTConsensusGroupId());
    regionActiveWriterNodeIds.remove(groupId.convertToTConsensusGroupId());
    LOGGER.info(
        DataNodePipeMessages
            .PIPE_LOG_DATAREGION_BEING_REMOVED_UNBINDING_ALL_CONSENSUS_SUBSCRIPTION_848A29F0,
        groupId);
    try {
      SubscriptionAgent.broker().unbindByRegion(groupId);
      final IConsensus dataRegionConsensus = DataRegionConsensusImpl.getInstance();
      if (dataRegionConsensus instanceof IoTConsensus) {
        final IoTConsensusServerImpl serverImpl =
            ((IoTConsensus) dataRegionConsensus).getImpl(groupId);
        if (Objects.nonNull(serverImpl)) {
          for (final ConsensusSubscriptionCommitManager.PersistedStateKey stateKey :
              ConsensusSubscriptionCommitManager.getInstance().getPersistedStateKeys()) {
            if (groupId.toString().equals(stateKey.getRegionId())) {
              ConsensusSubscriptionWalRetention.unregisterDetached(
                  stateKey.getConsumerGroupId(), stateKey.getTopicName(), groupId, serverImpl);
            }
          }
        }
      }
      ConsensusSubscriptionCommitManager.getInstance().removeAllStatesForRegion(groupId);
    } catch (final Exception e) {
      LOGGER.error(
          DataNodePipeMessages
              .PIPE_LOG_FAILED_TO_UNBIND_CONSENSUS_SUBSCRIPTION_QUEUES_FOR_REMOVED_7086F70A,
          groupId,
          e);
    }
  }

  public static boolean isConsensusBasedTopic(final String topicName) {
    return isConsensusBasedTopic(topicName, false);
  }

  public static boolean isConsensusBasedTopic(final String topicName, final boolean isTableModel) {
    try {
      final String topicMode = SubscriptionAgent.topic().getTopicMode(topicName, isTableModel);
      final boolean result = TopicConstant.MODE_INCREMENTAL_VALUE.equalsIgnoreCase(topicMode);
      LOGGER.debug(
          DataNodePipeMessages.PIPE_LOG_ISCONSENSUSBASEDTOPIC_CHECK_FOR_TOPIC_MODE_RESULT_19EFA0F9,
          topicName,
          topicMode,
          result);
      return result;
    } catch (final Exception e) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_FAILED_TO_CHECK_IF_TOPIC_IS_CONSENSUS_BASED_DEFAULTING_TO_ECCE1509,
          topicName,
          e);
      return false;
    }
  }

  public static Set<QueueReadiness> getQueueReadiness() {
    final Set<QueueReadiness> readySubscriptions = new LinkedHashSet<>();
    for (final String consumerGroupId :
        SubscriptionAgent.consumer().getAllSubscriptions().keySet()) {
      SubscriptionAgent.consumer()
          .executeWithConsumerGroupLock(
              consumerGroupId,
              () -> {
                final boolean isTableModel =
                    SubscriptionAgent.consumer().isTableModel(consumerGroupId);
                for (final String topicName :
                    SubscriptionAgent.consumer()
                        .getTopicNamesSubscribedByConsumerGroup(consumerGroupId)) {
                  if (!isConsensusBasedTopic(topicName, isTableModel)) {
                    continue;
                  }
                  try {
                    if (!areAllLocalQueuesBound(consumerGroupId, topicName, isTableModel)) {
                      continue;
                    }
                    readySubscriptions.add(
                        new QueueReadiness(topicName, consumerGroupId, isTableModel));
                  } catch (final RuntimeException ignored) {
                    // An uncertain readiness probe must not suppress the normal progress snapshot.
                  }
                }
              });
    }
    return readySubscriptions;
  }

  static boolean isQueueBindingComplete(
      final Set<String> matchingRegionIds,
      final Set<String> boundRegionIds,
      final boolean hasPendingPeerCreationCallback,
      final boolean regionSetStable) {
    return !hasPendingPeerCreationCallback
        && regionSetStable
        && boundRegionIds.containsAll(matchingRegionIds);
  }

  private static boolean areAllLocalQueuesBound(
      final String consumerGroupId, final String topicName, final boolean isTableModel) {
    final IConsensus dataRegionConsensus = DataRegionConsensusImpl.getInstance();
    if (!(dataRegionConsensus instanceof IoTConsensus)) {
      return false;
    }

    final Map<String, TopicConfig> topicConfigs =
        SubscriptionAgent.topic().getTopicConfigs(Collections.singleton(topicName), isTableModel);
    final TopicConfig topicConfig = topicConfigs.get(topicName);
    if (topicConfig == null) {
      return false;
    }

    final IoTConsensus ioTConsensus = (IoTConsensus) dataRegionConsensus;
    final Set<String> regionIdsBeforeCheck = getLocalDataRegionIds(ioTConsensus);
    final Set<String> matchingRegionIds = new LinkedHashSet<>();
    boolean hasPendingPeerCreationCallback = false;
    for (final ConsensusGroupId groupId : ioTConsensus.getAllConsensusGroupIds()) {
      if (!(groupId instanceof DataRegionId)) {
        continue;
      }
      final IoTConsensusServerImpl serverImpl = ioTConsensus.getImpl(groupId);
      final DataRegion dataRegion =
          StorageEngine.getInstance().getDataRegion((DataRegionId) groupId);
      if (serverImpl == null || dataRegion == null) {
        return false;
      }
      if (matchesTopicDataRegion(dataRegion.getDatabaseName(), topicConfig, isTableModel)) {
        // A pending callback may still be responsible for binding this matching queue.
        hasPendingPeerCreationCallback |= ioTConsensus.isPeerCreationCallbackPending(groupId);
        matchingRegionIds.add(groupId.toString());
      }
    }

    final Set<String> boundRegionIds =
        SubscriptionAgent.broker()
            .getConsensusQueueRegionIds(consumerGroupId, Collections.singleton(topicName))
            .getOrDefault(topicName, Collections.emptySet());
    final boolean regionSetStable =
        regionIdsBeforeCheck.equals(getLocalDataRegionIds(ioTConsensus));
    return isQueueBindingComplete(
        matchingRegionIds, boundRegionIds, hasPendingPeerCreationCallback, regionSetStable);
  }

  private static Set<String> getLocalDataRegionIds(final IoTConsensus ioTConsensus) {
    final Set<String> regionIds = new LinkedHashSet<>();
    for (final ConsensusGroupId groupId : ioTConsensus.getAllConsensusGroupIds()) {
      if (groupId instanceof DataRegionId) {
        regionIds.add(groupId.toString());
      }
    }
    return regionIds;
  }

  private static boolean isConsensusBasedTopicRequired(
      final String topicName, final boolean isTableModel) {
    final String topicMode = SubscriptionAgent.topic().getTopicMode(topicName, isTableModel);
    if (Objects.isNull(topicMode)) {
      throw new SubscriptionException(
          String.format(
              DataNodePipeMessages
                  .EXCEPTION_TOPIC_METADATA_FOR_ARG_IS_UNAVAILABLE_DURING_CONSENSUS_SUBSCRIPTION_SETUP_A1949F20,
              topicName));
    }
    return TopicConstant.MODE_INCREMENTAL_VALUE.equalsIgnoreCase(topicMode);
  }

  public static void setupConsensusSubscriptions(
      final String consumerGroupId, final Set<String> topicNames) {
    setupConsensusSubscriptions(
        consumerGroupId, topicNames, SubscriptionAgent.consumer().isTableModel(consumerGroupId));
  }

  public static void setupConsensusSubscriptions(
      final String consumerGroupId, final Set<String> topicNames, final boolean isTableModel) {
    SubscriptionAgent.consumer()
        .executeWithConsumerGroupLock(
            consumerGroupId,
            () -> setupConsensusSubscriptionsInternal(consumerGroupId, topicNames, isTableModel));
  }

  private static void setupConsensusSubscriptionsInternal(
      final String consumerGroupId, final Set<String> topicNames, final boolean isTableModel) {
    final IConsensus dataRegionConsensus = DataRegionConsensusImpl.getInstance();
    if (!(dataRegionConsensus instanceof IoTConsensus)) {
      final String configuredProtocol = IOTDB_CONFIG.getDataRegionConsensusProtocolClass();
      final String runtimeConsensusImplementation =
          Objects.nonNull(dataRegionConsensus) ? dataRegionConsensus.getClass().getName() : "null";
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_SKIPPING_SETUP_OF_CONSENSUS_BASED_SUBSCRIPTIONS_FOR_CONSUMER_46BEE6E4,
          consumerGroupId,
          ConsensusFactory.IOT_CONSENSUS,
          configuredProtocol,
          runtimeConsensusImplementation);
      return;
    }

    // Ensure the new-region listener is registered (idempotent)
    ensureNewRegionListenerRegistered();

    final IoTConsensus ioTConsensus = (IoTConsensus) dataRegionConsensus;
    final ConsensusSubscriptionCommitManager commitManager =
        ConsensusSubscriptionCommitManager.getInstance();

    LOGGER.info(
        DataNodePipeMessages
            .PIPE_LOG_SETTING_UP_CONSENSUS_SUBSCRIPTIONS_FOR_CONSUMER_GROUP_TOPICS_204374A2,
        consumerGroupId,
        topicNames,
        ioTConsensus.getAllConsensusGroupIds().size());

    // Recovery also visits topics with live queues. Roll back only newly bound regions so a
    // failure on another topic cannot discard their in-flight events or committed progress.
    final Map<String, Set<String>> existingQueueRegionIds =
        SubscriptionAgent.broker().getConsensusQueueRegionIds(consumerGroupId, topicNames);
    final ConsensusSubscriptionCommitManager.SetupSnapshot setupSnapshot =
        commitManager.captureSetupSnapshot(consumerGroupId, topicNames);
    setupConsensusTopics(
        consumerGroupId,
        topicNames,
        topicName -> isConsensusBasedTopicRequired(topicName, isTableModel),
        topicName ->
            setupConsensusQueueForTopic(
                consumerGroupId, topicName, isTableModel, ioTConsensus, commitManager),
        attemptedTopicNames ->
            rollbackConsensusSubscriptionSetup(
                consumerGroupId,
                attemptedTopicNames,
                commitManager,
                setupSnapshot,
                existingQueueRegionIds));
  }

  private static void rollbackConsensusSubscriptionSetup(
      final String consumerGroupId,
      final Set<String> attemptedTopicNames,
      final ConsensusSubscriptionCommitManager commitManager,
      final ConsensusSubscriptionCommitManager.SetupSnapshot setupSnapshot,
      final Map<String, Set<String>> existingQueueRegionIds) {
    RuntimeException rollbackFailure = null;
    for (final String topicName : attemptedTopicNames) {
      try {
        SubscriptionAgent.broker()
            .rollbackConsensusPrefetchingQueues(
                consumerGroupId,
                topicName,
                existingQueueRegionIds.getOrDefault(topicName, Collections.emptySet()));
      } catch (final RuntimeException e) {
        if (Objects.isNull(rollbackFailure)) {
          rollbackFailure = e;
        } else {
          rollbackFailure.addSuppressed(e);
        }
      }
    }
    try {
      commitManager.restoreSetupSnapshot(
          setupSnapshot, attemptedTopicNames, existingQueueRegionIds);
      restoreStartupDetachedRetentions(
          consumerGroupId,
          attemptedTopicNames,
          setupSnapshot,
          commitManager,
          existingQueueRegionIds);
    } catch (final RuntimeException e) {
      if (Objects.isNull(rollbackFailure)) {
        rollbackFailure = e;
      } else {
        rollbackFailure.addSuppressed(e);
      }
    }
    if (Objects.nonNull(rollbackFailure)) {
      throw rollbackFailure;
    }
  }

  private static void restoreStartupDetachedRetentions(
      final String consumerGroupId,
      final Set<String> attemptedTopicNames,
      final ConsensusSubscriptionCommitManager.SetupSnapshot setupSnapshot,
      final ConsensusSubscriptionCommitManager commitManager,
      final Map<String, Set<String>> existingQueueRegionIds) {
    final IConsensus dataRegionConsensus = DataRegionConsensusImpl.getInstance();
    if (!(dataRegionConsensus instanceof IoTConsensus)) {
      return;
    }
    final IoTConsensus ioTConsensus = (IoTConsensus) dataRegionConsensus;
    for (final String topicName : attemptedTopicNames) {
      for (final String regionId : setupSnapshot.getRegionIds(topicName)) {
        if (existingQueueRegionIds
            .getOrDefault(topicName, Collections.emptySet())
            .contains(regionId)) {
          continue;
        }
        final ConsensusGroupId groupId = ConsensusGroupId.Factory.createFromString(regionId);
        final IoTConsensusServerImpl serverImpl = ioTConsensus.getImpl(groupId);
        if (Objects.nonNull(serverImpl)) {
          ConsensusSubscriptionWalRetention.registerDetached(
              consumerGroupId,
              topicName,
              groupId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  topicName,
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              commitManager);
        }
      }
    }
  }

  static void setupConsensusTopics(
      final String consumerGroupId,
      final Set<String> topicNames,
      final Predicate<String> consensusTopicPredicate,
      final ConsensusTopicSetup topicSetup,
      final Consumer<Set<String>> topicRollback) {
    final Set<String> attemptedTopicNames = new LinkedHashSet<>();
    for (final String topicName : topicNames) {
      try {
        if (!consensusTopicPredicate.test(topicName)) {
          continue;
        }
        attemptedTopicNames.add(topicName);
        topicSetup.setup(topicName);
      } catch (final Exception e) {
        try {
          topicRollback.accept(new LinkedHashSet<>(attemptedTopicNames));
        } catch (final RuntimeException rollbackException) {
          e.addSuppressed(rollbackException);
        }
        LOGGER.error(
            DataNodePipeMessages
                .PIPE_LOG_FAILED_TO_SET_UP_CONSENSUS_SUBSCRIPTION_FOR_TOPIC_IN_CONSUMER_1A30001B,
            topicName,
            consumerGroupId,
            e);
        throw new SubscriptionException(
            String.format(
                DataNodePipeMessages
                    .EXCEPTION_FAILED_TO_SET_UP_CONSENSUS_SUBSCRIPTION_FOR_TOPIC_ARG_IN_CONSUMER_GROUP_ARG_ARG_A7FA88F3,
                topicName,
                consumerGroupId,
                e.getMessage()),
            e);
      }
    }
  }

  @FunctionalInterface
  interface ConsensusTopicSetup {

    void setup(String topicName) throws Exception;
  }

  /**
   * Sets up consensus queues for a single topic.
   *
   * <p>This method discovers local DataRegion consensus groups that match the topic filter and
   * binds one consensus subscription queue to each matching region.
   *
   * <p>Only regions whose database names identify the same data model as the consumer group are
   * candidates. A database name with the {@code root.} prefix identifies a tree-model region. For
   * table-model topics, the candidate region's database must also match the topic's {@code
   * DATABASE_KEY} filter. Additionally, the {@link #onNewRegionCreated} callback ensures that
   * regions created after this method runs are also automatically bound.
   */
  static void setupConsensusQueueForTopic(
      final String consumerGroupId,
      final String topicName,
      final boolean isTableModel,
      final IoTConsensus ioTConsensus,
      final ConsensusSubscriptionCommitManager commitManager)
      throws IOException {
    final int myNodeId = IOTDB_CONFIG.getDataNodeId();

    // Get topic config for building the converter
    final Map<String, TopicConfig> topicConfigs =
        SubscriptionAgent.topic()
            .getTopicConfigs(java.util.Collections.singleton(topicName), isTableModel);
    final TopicConfig topicConfig = topicConfigs.get(topicName);
    if (topicConfig == null) {
      throw new SubscriptionException(
          String.format(
              DataNodePipeMessages
                  .EXCEPTION_TOPIC_CONFIG_FOR_ARG_IS_UNAVAILABLE_DURING_CONSENSUS_SUBSCRIPTION_SETUP_B94404EE,
              topicName));
    }

    // Build the converter from the currently supported topic filters.
    LOGGER.info(
        DataNodePipeMessages
            .PIPE_LOG_SETTING_UP_CONSENSUS_QUEUE_FOR_TOPIC_ISTABLETOPIC_ORDERMODE_4F1CDC66,
        topicName,
        topicConfig.isTableTopic(),
        topicConfig.getOrderMode(),
        topicConfig.getAttribute());

    final List<ConsensusGroupId> allGroupIds = ioTConsensus.getAllConsensusGroupIds();
    LOGGER.info(
        DataNodePipeMessages
            .PIPE_LOG_DISCOVERED_CONSENSUS_GROUP_S_FOR_TOPIC_IN_CONSUMER_GROUP_012EE420,
        allGroupIds.size(),
        topicName,
        consumerGroupId,
        allGroupIds);
    final Map<String, Long> initialRegionSearchIndexes = new LinkedHashMap<>();
    final Set<String> pendingInitialRegionIds = new LinkedHashSet<>();
    for (final ConsensusGroupId groupId : allGroupIds) {
      if (!(groupId instanceof DataRegionId)) {
        continue;
      }
      final DataRegion dataRegion =
          StorageEngine.getInstance().getDataRegion((DataRegionId) groupId);
      if (Objects.isNull(dataRegion)
          || !matchesTopicDataRegion(dataRegion.getDatabaseName(), topicConfig, isTableModel)) {
        continue;
      }
      if (ioTConsensus.isPeerCreationCallbackPending(groupId)) {
        pendingInitialRegionIds.add(groupId.toString());
        continue;
      }
      final IoTConsensusServerImpl serverImpl = ioTConsensus.getImpl(groupId);
      if (Objects.nonNull(serverImpl)) {
        initialRegionSearchIndexes.put(groupId.toString(), serverImpl.getSearchIndex());
      }
    }
    final boolean firstTopicSubscription =
        commitManager.initializeTopicSubscription(
            consumerGroupId, topicName, initialRegionSearchIndexes, pendingInitialRegionIds);
    boolean bound = false;

    for (final ConsensusGroupId groupId : allGroupIds) {
      if (!(groupId instanceof DataRegionId)) {
        continue;
      }
      if (ioTConsensus.isPeerCreationCallbackPending(groupId)
          && SubscriptionAgent.consumer()
              .isTopicSubscribedByConsumerGroup(consumerGroupId, topicName)) {
        // The new-region callback binds this peer from its first WAL index. Binding it here from
        // the current tail could skip writes replicated before the callback finishes.
        bound = true;
        continue;
      }
      if (SubscriptionAgent.broker()
          .hasConsensusQueueForRegion(consumerGroupId, topicName, groupId.toString())) {
        // In particular, a queue created by onNewRegionCreated must keep its initialization from
        // the beginning of the region instead of being reinitialized from a local tail proposal.
        // Check the live broker as well because a region callback can finish after the setup
        // snapshot was captured.
        bound = true;
        continue;
      }

      final IoTConsensusServerImpl serverImpl = ioTConsensus.getImpl(groupId);
      if (serverImpl == null) {
        continue;
      }

      // Resolve the DataRegion's actual database name
      final DataRegion dataRegion =
          StorageEngine.getInstance().getDataRegion((DataRegionId) groupId);
      if (dataRegion == null) {
        continue;
      }
      final String dbRaw = dataRegion.getDatabaseName();
      final String dbTableModel = dbRaw.startsWith("root.") ? dbRaw.substring(5) : dbRaw;
      final boolean dataRegionIsTableModel = isTableModelDatabase(dbRaw);

      if (!matchesTopicDataRegion(dbRaw, topicConfig, isTableModel)) {
        if (isTableModel && dataRegionIsTableModel && topicConfig.isTableTopic()) {
          LOGGER.info(
              DataNodePipeMessages
                  .PIPE_LOG_SKIPPING_REGION_DATABASE_FOR_TABLE_TOPIC_DATABASE_KEY_2DA27A84,
              groupId,
              dbTableModel,
              topicName,
              topicConfig.getStringOrDefault(
                  TopicConstant.DATABASE_KEY, TopicConstant.DATABASE_DEFAULT_VALUE));
        }
        continue;
      }

      final String actualDbName = topicConfig.isTableTopic() ? dbTableModel : null;
      final ConsensusLogToTabletConverter converter =
          buildConverter(topicName, topicConfig, actualDbName);
      final SubscriptionWalRetentionPolicy retentionPolicy =
          buildSubscriptionWalRetentionPolicy(topicName, topicConfig, serverImpl);

      // Recover from persisted per-writer region progress when available. The queue will resolve a
      // replay start from that progress on first poll via the region-level locator.
      final RegionProgress committedRegionProgress =
          resolveFallbackCommittedRegionProgress(
              commitManager, consumerGroupId, topicName, groupId);
      final boolean hasLocalPersistedState =
          commitManager.hasPersistedState(consumerGroupId, topicName, groupId);
      final long initialSearchIndex =
          commitManager.getOrCreateInitialSearchIndex(
              consumerGroupId,
              topicName,
              groupId,
              serverImpl.getSearchIndex(),
              firstTopicSubscription);
      final boolean startFromBeginningWhenProgressIsAbsent =
          commitManager.shouldStartFromBeginningWhenProgressIsAbsent(
              consumerGroupId, topicName, groupId);
      final long tailStartSearchIndex = serverImpl.getSearchIndex() + 1;
      final long initialRuntimeVersion =
          regionRuntimeVersion.getOrDefault(groupId.convertToTConsensusGroupId(), 0L);
      final boolean initialActive =
          lastKnownPreferredWriter.getOrDefault(groupId.convertToTConsensusGroupId(), -1)
              == myNodeId;
      final Set<Integer> initialActiveWriterNodeIds =
          regionActiveWriterNodeIds.getOrDefault(
              groupId.convertToTConsensusGroupId(),
              initialActive
                  ? Collections.singleton(IOTDB_CONFIG.getDataNodeId())
                  : Collections.emptySet());
      final ConsensusRegionRuntimeState initialRuntimeState =
          new ConsensusRegionRuntimeState(
              initialRuntimeVersion,
              lastKnownPreferredWriter.getOrDefault(groupId.convertToTConsensusGroupId(), -1),
              initialActive,
              initialActiveWriterNodeIds);

      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_BINDING_CONSENSUS_PREFETCHING_QUEUE_FOR_TOPIC_IN_CONSUMER_45239EEA,
          topicName,
          consumerGroupId,
          groupId,
          dbTableModel,
          tailStartSearchIndex,
          hasLocalPersistedState,
          committedRegionProgress,
          initialRuntimeVersion,
          initialActive);

      final ConsensusPrefetchingQueue queue =
          SubscriptionAgent.broker()
              .bindConsensusPrefetchingQueue(
                  consumerGroupId,
                  topicName,
                  topicConfig.getOrderMode(),
                  groupId,
                  serverImpl,
                  retentionPolicy,
                  converter,
                  commitManager,
                  committedRegionProgress,
                  tailStartSearchIndex,
                  initialRuntimeVersion,
                  false,
                  hasLocalPersistedState,
                  startFromBeginningWhenProgressIsAbsent);
      if (startFromBeginningWhenProgressIsAbsent) {
        commitManager.initializeStateWithoutTailProposal(consumerGroupId, topicName, groupId);
      } else {
        commitManager.initializeStateFromTailProposal(
            consumerGroupId,
            topicName,
            groupId,
            queue.computeTailRegionProgress(myNodeId, tailStartSearchIndex),
            initialSearchIndex);
      }

      SubscriptionAgent.broker().applyRuntimeStateForRegion(groupId, initialRuntimeState);

      bound = true;
    }

    if (!bound) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_NO_LOCAL_IOTCONSENSUS_DATA_REGION_FOUND_FOR_TOPIC_IN_CONSUMER_6FD0600E,
          topicName,
          consumerGroupId);
    }
  }

  private static ConsensusLogToTabletConverter buildConverter(
      final String topicName, final TopicConfig topicConfig, final String actualDatabaseName) {
    // Determine tree or table model
    final boolean isTableTopic = topicConfig.isTableTopic();

    TreePattern treePattern = null;
    TablePattern tablePattern = null;

    if (isTableTopic) {
      SubscriptionAgent.broker().refreshColumnFilter(topicName, topicConfig);
      SubscriptionAgent.broker().refreshTagFilter(topicName, topicConfig);
      // Table model: database + table name pattern
      tablePattern = buildTablePattern(topicConfig);
      return new ConsensusLogToTabletConverter(
          null, tablePattern, topicName, null, actualDatabaseName);
    } else {
      // Tree model: path or pattern, including union and exclusion path syntax.
      treePattern = TopicTreePatternUtils.parsePatternFromTopicConfig(topicConfig);
    }

    return new ConsensusLogToTabletConverter(treePattern, tablePattern, null, actualDatabaseName);
  }

  static boolean matchesTopicDatabase(
      final TopicConfig topicConfig, final String actualDatabaseName) {
    return !isAuditDatabase(actualDatabaseName)
        && (!topicConfig.isTableTopic()
            || buildTablePattern(topicConfig).matchesDatabase(actualDatabaseName));
  }

  static boolean matchesTopicDataRegion(
      final String databaseName, final TopicConfig topicConfig, final boolean isTableModel) {
    if (databaseName == null
        || topicConfig == null
        || isTableModelDatabase(databaseName) != isTableModel
        || topicConfig.isTableTopic() != isTableModel) {
      return false;
    }
    final String actualDatabaseName =
        databaseName.startsWith("root.") ? databaseName.substring(5) : databaseName;
    return matchesTopicDatabase(topicConfig, actualDatabaseName);
  }

  private static TablePattern buildTablePattern(final TopicConfig topicConfig) {
    return new TablePattern(
        true,
        topicConfig.getStringOrDefault(
            TopicConstant.DATABASE_KEY, TopicConstant.DATABASE_DEFAULT_VALUE),
        topicConfig.getStringOrDefault(TopicConstant.TABLE_KEY, TopicConstant.TABLE_DEFAULT_VALUE));
  }

  private static SubscriptionWalRetentionPolicy buildSubscriptionWalRetentionPolicy(
      final String topicName,
      final TopicConfig topicConfig,
      final IoTConsensusServerImpl serverImpl) {
    return new SubscriptionWalRetentionPolicy(
        topicName,
        resolveRetentionValue(
            topicConfig,
            TopicConstant.RETENTION_BYTES_KEY,
            serverImpl.getConfig().getReplication().getSubscriptionWalRetentionSizeInBytes()),
        resolveRetentionValue(
            topicConfig,
            TopicConstant.RETENTION_MS_KEY,
            serverImpl.getConfig().getReplication().getSubscriptionWalRetentionTimeMs()));
  }

  private static long resolveRetentionValue(
      final TopicConfig topicConfig, final String key, final long defaultValue) {
    final String rawValue =
        topicConfig.getAttribute().entrySet().stream()
            .filter(entry -> Objects.nonNull(entry.getKey()))
            .filter(entry -> key.equalsIgnoreCase(entry.getKey()))
            .map(Map.Entry::getValue)
            .findFirst()
            .orElse(null);
    if (Objects.isNull(rawValue)) {
      return normalizeRetentionValue(defaultValue);
    }
    final long parsedValue = Long.parseLong(rawValue);
    if (parsedValue == 0 || parsedValue < SubscriptionWalRetentionPolicy.UNBOUNDED) {
      throw new IllegalArgumentException(
          String.format(DataNodePipeMessages.PIPE_EXCEPTION_ILLEGAL_S_S_72D743AA, key, rawValue));
    }
    return normalizeRetentionValue(parsedValue);
  }

  private static long normalizeRetentionValue(final long retentionValue) {
    return retentionValue <= 0 ? SubscriptionWalRetentionPolicy.UNBOUNDED : retentionValue;
  }

  public static void teardownConsensusSubscriptions(
      final String consumerGroupId, final Set<String> topicNames) {
    teardownConsensusSubscriptions(consumerGroupId, topicNames, true);
  }

  public static void teardownConsensusSubscriptions(
      final String consumerGroupId,
      final Set<String> topicNames,
      final boolean retainConfiguredProgress) {
    for (final String topicName : topicNames) {
      try {
        final boolean isTableModel = SubscriptionAgent.consumer().isTableModel(consumerGroupId);
        final TopicConfig topicConfig =
            SubscriptionAgent.topic()
                .getTopicConfigs(Collections.singleton(topicName), isTableModel)
                .get(topicName);
        final boolean retainProgressAfterUnsubscribe =
            retainConfiguredProgress
                && Objects.nonNull(topicConfig)
                && topicConfig.isProgressRetainedAfterUnsubscribe();
        SubscriptionAgent.broker()
            .unbindConsensusPrefetchingQueue(
                consumerGroupId, topicName, retainProgressAfterUnsubscribe);

        if (!retainProgressAfterUnsubscribe) {
          final ConsensusSubscriptionCommitManager commitManager =
              ConsensusSubscriptionCommitManager.getInstance();
          commitManager.removeAllStatesForTopic(consumerGroupId, topicName);
          commitManager.removeTopicStartIndexes(consumerGroupId, topicName);
        }

        LOGGER.info(
            DataNodePipeMessages
                .PIPE_LOG_TORE_DOWN_CONSENSUS_SUBSCRIPTION_FOR_TOPIC_IN_CONSUMER_GROUP_80B84227,
            topicName,
            consumerGroupId);
      } catch (final Exception e) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_FAILED_TO_TEAR_DOWN_CONSENSUS_SUBSCRIPTION_FOR_TOPIC_IN_F59E8B7C,
            topicName,
            consumerGroupId,
            e);
      }
    }
  }

  public static void restoreDetachedRetentions() {
    final IConsensus dataRegionConsensus = DataRegionConsensusImpl.getInstance();
    if (!(dataRegionConsensus instanceof IoTConsensus)) {
      return;
    }

    ensureNewRegionListenerRegistered();
    restoreDetachedRetentions(
        (IoTConsensus) dataRegionConsensus, ConsensusSubscriptionCommitManager.getInstance());
  }

  static void restoreDetachedRetentions(
      final IoTConsensus ioTConsensus, final ConsensusSubscriptionCommitManager commitManager) {
    for (final ConsensusSubscriptionCommitManager.PersistedStateKey stateKey :
        commitManager.getPersistedStateKeys()) {
      try {
        final String consumerGroupId = stateKey.getConsumerGroupId();
        final String topicName = stateKey.getTopicName();
        final ConsensusGroupId groupId =
            ConsensusGroupId.Factory.createFromString(stateKey.getRegionId());

        final IoTConsensusServerImpl serverImpl = ioTConsensus.getImpl(groupId);
        if (!SubscriptionAgent.consumer().containsConsumerGroup(consumerGroupId)) {
          if (Objects.nonNull(serverImpl)) {
            ConsensusSubscriptionWalRetention.unregisterDetached(
                consumerGroupId, topicName, groupId, serverImpl);
          }
          commitManager.removeState(consumerGroupId, topicName, groupId);
          commitManager.removeTopicStartIndexes(consumerGroupId, topicName);
          continue;
        }

        final boolean isTableModel = SubscriptionAgent.consumer().isTableModel(consumerGroupId);
        final TopicConfig topicConfig =
            SubscriptionAgent.topic()
                .getTopicConfigs(Collections.singleton(topicName), isTableModel)
                .get(topicName);
        // Active queues may still be waiting for their peers to recover. Their checkpoints are
        // independent of the topic's retention policy after unsubscribe.
        final boolean incremental = Objects.nonNull(topicConfig) && topicConfig.isIncrementalMode();
        if (incremental
            && SubscriptionAgent.consumer()
                .isTopicSubscribedByConsumerGroup(consumerGroupId, topicName)) {
          continue;
        }
        if (!incremental || !topicConfig.isProgressRetainedAfterUnsubscribe()) {
          if (Objects.nonNull(serverImpl)) {
            ConsensusSubscriptionWalRetention.unregisterDetached(
                consumerGroupId, topicName, groupId, serverImpl);
          }
          commitManager.removeState(consumerGroupId, topicName, groupId);
          commitManager.removeTopicStartIndexes(consumerGroupId, topicName);
          continue;
        }

        if (Objects.isNull(serverImpl)) {
          // The region may be temporarily unavailable during startup. Keep its initial replay
          // position with the topic snapshot so it can be restored when the peer becomes ready.
          commitManager.removeState(consumerGroupId, topicName, groupId);
          continue;
        }

        ConsensusSubscriptionWalRetention.registerDetached(
            consumerGroupId,
            topicName,
            groupId,
            serverImpl,
            buildSubscriptionWalRetentionPolicy(topicName, topicConfig, serverImpl),
            commitManager);
      } catch (final Exception e) {
        LOGGER.warn(
            DataNodePipeMessages
                .LOG_FAILED_TO_RESTORE_DETACHED_CONSENSUS_SUBSCRIPTION_WAL_RETENTION_FOR_CONSUMER_GROUP_ARG_TOPIC_ARG_REGION_ARG_296129FE,
            stateKey.getConsumerGroupId(),
            stateKey.getTopicName(),
            stateKey.getRegionId(),
            e);
      }
    }
  }

  public static void cleanupRetainedProgressForDroppedTopic(
      final String topicName, final Boolean isTableModel) {
    final IConsensus dataRegionConsensus = DataRegionConsensusImpl.getInstance();
    final IoTConsensus ioTConsensus =
        dataRegionConsensus instanceof IoTConsensus ? (IoTConsensus) dataRegionConsensus : null;
    final ConsensusSubscriptionCommitManager commitManager =
        ConsensusSubscriptionCommitManager.getInstance();
    for (final ConsensusSubscriptionCommitManager.PersistedStateKey stateKey :
        commitManager.getPersistedStateKeys()) {
      if (!topicName.equals(stateKey.getTopicName())) {
        continue;
      }
      final String consumerGroupId = stateKey.getConsumerGroupId();
      if (Objects.nonNull(isTableModel)
          && SubscriptionAgent.consumer().containsConsumerGroup(consumerGroupId)
          && SubscriptionAgent.consumer().isTableModel(consumerGroupId) != isTableModel) {
        continue;
      }
      final ConsensusGroupId groupId =
          ConsensusGroupId.Factory.createFromString(stateKey.getRegionId());
      if (Objects.nonNull(ioTConsensus)) {
        final IoTConsensusServerImpl serverImpl = ioTConsensus.getImpl(groupId);
        if (Objects.nonNull(serverImpl)) {
          ConsensusSubscriptionWalRetention.unregisterDetached(
              consumerGroupId, topicName, groupId, serverImpl);
        }
      }
      commitManager.removeState(consumerGroupId, topicName, groupId);
    }
    for (final ConsensusSubscriptionCommitManager.PersistedTopicKey topicKey :
        commitManager.getPersistedTopicStartIndexKeys()) {
      if (!topicName.equals(topicKey.getTopicName())) {
        continue;
      }
      final String consumerGroupId = topicKey.getConsumerGroupId();
      if (Objects.nonNull(isTableModel)
          && SubscriptionAgent.consumer().containsConsumerGroup(consumerGroupId)
          && SubscriptionAgent.consumer().isTableModel(consumerGroupId) != isTableModel) {
        continue;
      }
      commitManager.removeTopicStartIndexes(consumerGroupId, topicName);
    }
  }

  public static void cleanupRetainedProgressForConsumerGroup(final String consumerGroupId) {
    cleanupConsumerGroupProgressExceptTopics(consumerGroupId, Collections.emptySet());
  }

  public static boolean retainConfiguredProgressForConsumerGroup(
      final String consumerGroupId, final boolean isTableModel) {
    final Set<String> topicNames = new LinkedHashSet<>();
    for (final ConsensusSubscriptionCommitManager.PersistedStateKey stateKey :
        ConsensusSubscriptionCommitManager.getInstance().getPersistedStateKeys()) {
      if (consumerGroupId.equals(stateKey.getConsumerGroupId())) {
        topicNames.add(stateKey.getTopicName());
      }
    }
    for (final ConsensusSubscriptionCommitManager.PersistedTopicKey topicKey :
        ConsensusSubscriptionCommitManager.getInstance().getPersistedTopicStartIndexKeys()) {
      if (consumerGroupId.equals(topicKey.getConsumerGroupId())) {
        topicNames.add(topicKey.getTopicName());
      }
    }
    final Set<String> retainedTopicNames = new LinkedHashSet<>();
    SubscriptionAgent.topic()
        .getTopicConfigs(topicNames, isTableModel)
        .forEach(
            (topicName, topicConfig) -> {
              if (topicConfig.isIncrementalMode()
                  && topicConfig.isProgressRetainedAfterUnsubscribe()) {
                retainedTopicNames.add(topicName);
              }
            });
    cleanupConsumerGroupProgressExceptTopics(consumerGroupId, retainedTopicNames);
    return !retainedTopicNames.isEmpty();
  }

  private static void cleanupConsumerGroupProgressExceptTopics(
      final String consumerGroupId, final Set<String> retainedTopicNames) {
    final IConsensus dataRegionConsensus = DataRegionConsensusImpl.getInstance();
    final IoTConsensus ioTConsensus =
        dataRegionConsensus instanceof IoTConsensus ? (IoTConsensus) dataRegionConsensus : null;
    final ConsensusSubscriptionCommitManager commitManager =
        ConsensusSubscriptionCommitManager.getInstance();
    for (final ConsensusSubscriptionCommitManager.PersistedStateKey stateKey :
        commitManager.getPersistedStateKeys()) {
      if (!consumerGroupId.equals(stateKey.getConsumerGroupId())
          || retainedTopicNames.contains(stateKey.getTopicName())) {
        continue;
      }
      final ConsensusGroupId groupId =
          ConsensusGroupId.Factory.createFromString(stateKey.getRegionId());
      if (Objects.nonNull(ioTConsensus)) {
        final IoTConsensusServerImpl serverImpl = ioTConsensus.getImpl(groupId);
        if (Objects.nonNull(serverImpl)) {
          ConsensusSubscriptionWalRetention.unregisterDetached(
              consumerGroupId, stateKey.getTopicName(), groupId, serverImpl);
        }
      }
      commitManager.removeState(consumerGroupId, stateKey.getTopicName(), groupId);
    }
    commitManager.removeTopicStartIndexesForConsumerGroupExceptTopics(
        consumerGroupId, retainedTopicNames);
    if (retainedTopicNames.isEmpty()) {
      commitManager.removeAllStatesForConsumerGroup(consumerGroupId);
    }
  }

  public static void refreshDetachedRetentionsForTopic(
      final String topicName, final boolean isTableModel, final TopicConfig topicConfig) {
    final IConsensus dataRegionConsensus = DataRegionConsensusImpl.getInstance();
    final IoTConsensus ioTConsensus =
        dataRegionConsensus instanceof IoTConsensus ? (IoTConsensus) dataRegionConsensus : null;
    final ConsensusSubscriptionCommitManager commitManager =
        ConsensusSubscriptionCommitManager.getInstance();
    for (final ConsensusSubscriptionCommitManager.PersistedStateKey stateKey :
        commitManager.getPersistedStateKeys()) {
      if (!topicName.equals(stateKey.getTopicName())) {
        continue;
      }
      final String consumerGroupId = stateKey.getConsumerGroupId();
      if (!SubscriptionAgent.consumer().containsConsumerGroup(consumerGroupId)) {
        continue;
      }
      if (SubscriptionAgent.consumer().isTableModel(consumerGroupId) != isTableModel) {
        continue;
      }
      if (SubscriptionAgent.consumer()
          .isTopicSubscribedByConsumerGroup(consumerGroupId, topicName)) {
        continue;
      }
      final ConsensusGroupId groupId =
          ConsensusGroupId.Factory.createFromString(stateKey.getRegionId());
      final IoTConsensusServerImpl serverImpl =
          Objects.nonNull(ioTConsensus) ? ioTConsensus.getImpl(groupId) : null;
      if (topicConfig.isIncrementalMode()
          && topicConfig.isProgressRetainedAfterUnsubscribe()
          && Objects.nonNull(serverImpl)) {
        ConsensusSubscriptionWalRetention.registerDetached(
            consumerGroupId,
            topicName,
            groupId,
            serverImpl,
            buildSubscriptionWalRetentionPolicy(topicName, topicConfig, serverImpl),
            commitManager);
      } else {
        if (Objects.nonNull(serverImpl)) {
          ConsensusSubscriptionWalRetention.unregisterDetached(
              consumerGroupId, topicName, groupId, serverImpl);
        }
        commitManager.removeState(consumerGroupId, topicName, groupId);
      }
    }
    for (final ConsensusSubscriptionCommitManager.PersistedTopicKey topicKey :
        commitManager.getPersistedTopicStartIndexKeys()) {
      if (!topicName.equals(topicKey.getTopicName())
          || !SubscriptionAgent.consumer().containsConsumerGroup(topicKey.getConsumerGroupId())
          || SubscriptionAgent.consumer().isTableModel(topicKey.getConsumerGroupId())
              != isTableModel
          || SubscriptionAgent.consumer()
              .isTopicSubscribedByConsumerGroup(topicKey.getConsumerGroupId(), topicName)) {
        continue;
      }
      if (!topicConfig.isIncrementalMode() || !topicConfig.isProgressRetainedAfterUnsubscribe()) {
        commitManager.removeTopicStartIndexes(topicKey.getConsumerGroupId(), topicName);
      }
    }
  }

  public static void handleNewSubscriptions(
      final String consumerGroupId, final Set<String> newTopicNames) {
    if (newTopicNames == null || newTopicNames.isEmpty()) {
      return;
    }

    LOGGER.info(
        DataNodePipeMessages
            .PIPE_LOG_CHECKING_NEW_SUBSCRIPTIONS_IN_CONSUMER_GROUP_FOR_CONSENSUS_4A56D78A,
        consumerGroupId,
        newTopicNames);

    setupConsensusSubscriptions(consumerGroupId, newTopicNames);
  }

  public static void applyRuntimeState(
      final TConsensusGroupId groupId, final ConsensusRegionRuntimeState runtimeState) {
    if (!SubscriptionConfig.getInstance().getSubscriptionEnabled()
        || !PipeDataNodeAgent.isSubscriptionFeatureEnabled()) {
      return;
    }

    final int newPreferredNodeId = runtimeState.getPreferredWriterNodeId();
    final Integer oldPreferredBoxed = lastKnownPreferredWriter.put(groupId, newPreferredNodeId);
    final int oldPreferredNodeId = (oldPreferredBoxed != null) ? oldPreferredBoxed : -1;
    final ConsensusGroupId regionId = ConsensusGroupId.Factory.createFromTConsensusGroupId(groupId);
    final long oldRuntimeVersion = regionRuntimeVersion.getOrDefault(groupId, 0L);
    if (runtimeState.getRuntimeVersion() < oldRuntimeVersion) {
      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSSUBSCRIPTIONSETUPHANDLER_IGNORE_STALE_RUNTIME_STATE_6C36B250,
          regionId,
          runtimeState.getRuntimeVersion(),
          oldRuntimeVersion,
          runtimeState);
      return;
    }
    regionRuntimeVersion.put(groupId, runtimeState.getRuntimeVersion());
    regionActiveWriterNodeIds.put(groupId, runtimeState.getActiveWriterNodeIds());
    LOGGER.info(
        DataNodePipeMessages
            .PIPE_LOG_CONSENSUSSUBSCRIPTIONSETUPHANDLER_APPLYING_RUNTIME_STATE_1FB8937E,
        regionId,
        oldPreferredNodeId,
        newPreferredNodeId,
        oldRuntimeVersion,
        runtimeState.getRuntimeVersion(),
        runtimeState);
    SubscriptionAgent.broker().applyRuntimeStateForRegion(regionId, runtimeState);
  }

  public static void onRegionRouteChanged(
      final Map<TConsensusGroupId, TRegionReplicaSet> newMap, final long routingTimestamp) {
    if (!SubscriptionConfig.getInstance().getSubscriptionEnabled()
        || !PipeDataNodeAgent.isSubscriptionFeatureEnabled()) {
      return;
    }

    final int myNodeId = IOTDB_CONFIG.getDataNodeId();

    for (final Map.Entry<TConsensusGroupId, TRegionReplicaSet> newEntry : newMap.entrySet()) {
      final TConsensusGroupId groupId = newEntry.getKey();
      final TRegionReplicaSet newReplicaSet = newEntry.getValue();

      final int newPreferredNodeId = getPreferredNodeId(newReplicaSet);
      final Integer oldPreferredBoxed = lastKnownPreferredWriter.put(groupId, newPreferredNodeId);
      final int oldPreferredNodeId = (oldPreferredBoxed != null) ? oldPreferredBoxed : -1;

      if (oldPreferredNodeId == newPreferredNodeId) {
        continue;
      }

      final ConsensusGroupId regionId =
          ConsensusGroupId.Factory.createFromTConsensusGroupId(groupId);
      final long oldRuntimeVersion = regionRuntimeVersion.getOrDefault(groupId, 0L);
      final long newRuntimeVersion = Math.max(routingTimestamp, oldRuntimeVersion);
      regionRuntimeVersion.put(groupId, newRuntimeVersion);

      final LinkedHashSet<Integer> activeWriterNodeIds =
          new LinkedHashSet<>(
              regionActiveWriterNodeIds.getOrDefault(groupId, Collections.emptySet()));
      activeWriterNodeIds.add(newPreferredNodeId);
      final Set<Integer> runtimeActiveWriterNodeIds =
          Collections.unmodifiableSet(activeWriterNodeIds);
      regionActiveWriterNodeIds.put(groupId, runtimeActiveWriterNodeIds);

      final ConsensusRegionRuntimeState runtimeState =
          new ConsensusRegionRuntimeState(
              newRuntimeVersion,
              newPreferredNodeId,
              newPreferredNodeId == myNodeId,
              runtimeActiveWriterNodeIds);

      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSSUBSCRIPTIONSETUPHANDLER_REGION_PREFERRED_WRITER_46C1A894,
          regionId,
          oldPreferredNodeId,
          newPreferredNodeId,
          oldRuntimeVersion,
          newRuntimeVersion,
          runtimeState);

      SubscriptionAgent.broker().applyRuntimeStateForRegion(regionId, runtimeState);
    }
  }

  private static int getPreferredNodeId(final TRegionReplicaSet replicaSet) {
    final List<TDataNodeLocation> locations = replicaSet.getDataNodeLocations();
    if (locations == null || locations.isEmpty()) {
      return -1;
    }
    return locations.get(0).getDataNodeId();
  }
}
