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

import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.commons.client.ClientPoolFactory;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.client.sync.SyncDataNodeInternalServiceClient;
import org.apache.iotdb.commons.concurrent.IoTDBThreadPoolFactory;
import org.apache.iotdb.commons.concurrent.ThreadName;
import org.apache.iotdb.commons.consensus.ConfigRegionId;
import org.apache.iotdb.commons.consensus.ConsensusGroupId;
import org.apache.iotdb.commons.subscription.config.SubscriptionConfig;
import org.apache.iotdb.commons.subscription.meta.consumer.CommitProgressKeeper;
import org.apache.iotdb.confignode.rpc.thrift.TGetCommitProgressReq;
import org.apache.iotdb.confignode.rpc.thrift.TGetCommitProgressResp;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.protocol.client.ConfigNodeClient;
import org.apache.iotdb.db.protocol.client.ConfigNodeClientManager;
import org.apache.iotdb.db.protocol.client.ConfigNodeInfo;
import org.apache.iotdb.db.queryengine.plan.analyze.ClusterPartitionFetcher;
import org.apache.iotdb.mpp.rpc.thrift.TSyncSubscriptionProgressReq;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.subscription.payload.poll.RegionProgress;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterId;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterProgress;

import org.apache.thrift.TException;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Manages committed progress for consensus-based subscriptions.
 *
 * <p>State is maintained per {@code (consumerGroup, topic, region)} so each DataRegion can recover
 * independently.
 *
 * <p>Committed progress is represented in per-writer terms via {@link WriterId} and {@link
 * WriterProgress}. Outstanding deliveries are tracked by writer-local slots, while commit
 * advancement is computed with ordered progress keys derived from {@code physicalTime}, {@code
 * writerNodeId}, and {@code localSeq}. {@code searchIndex} is not the committed frontier here; it
 * only remains an implementation aid for WAL positioning elsewhere.
 *
 * <p>Key responsibilities:
 *
 * <ul>
 *   <li>Track dispatched but uncommitted mappings per writer
 *   <li>Advance committed progress idempotently and contiguously on ack/commit
 *   <li>Persist, recover, and broadcast committed region progress
 * </ul>
 */
public class ConsensusSubscriptionCommitManager {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(ConsensusSubscriptionCommitManager.class);

  private static final String PROGRESS_FILE_PREFIX = "consensus_subscription_progress_";
  private static final String PROGRESS_META_FILE_SUFFIX = ".meta";
  private static final String LEGACY_PROGRESS_INDEX_FILE_SUFFIX = ".meta.index";
  private static final String PROGRESS_TMP_FILE_SUFFIX = ".tmp";
  private static final int TOPIC_PROGRESS_FILE_VERSION = 1;
  private static final String START_INDEX_FILE_PREFIX = "consensus_subscription_start_index_";
  private static final String START_INDEX_FILE_SUFFIX = ".meta";
  private static final int START_INDEX_FILE_VERSION = 2;
  private static final long FIRST_CONSENSUS_SEARCH_INDEX = 1L;

  private static final IClientManager<ConfigRegionId, ConfigNodeClient> CONFIG_NODE_CLIENT_MANAGER =
      ConfigNodeClientManager.getInstance();

  /** Client manager for DataNode-to-DataNode RPC (progress broadcast). */
  private static final IClientManager<TEndPoint, SyncDataNodeInternalServiceClient>
      SYNC_DN_CLIENT_MANAGER =
          new IClientManager.Factory<TEndPoint, SyncDataNodeInternalServiceClient>()
              .createClientManager(
                  new ClientPoolFactory.SyncDataNodeInternalServiceClientPoolFactory());

  /** Minimum interval (ms) between broadcasts for the same (consumerGroup, topic, region). */
  private static final long MIN_BROADCAST_INTERVAL_MS = 5000;

  /** Rate-limiting: last broadcast timestamp per key. */
  private final Map<String, Long> lastBroadcastTime = new ConcurrentHashMap<>();

  /** At most one scheduled broadcast per writer and commit-state generation. */
  private final Map<String, ConsensusSubscriptionCommitState> pendingBroadcasts =
      new ConcurrentHashMap<>();

  private final ScheduledExecutorService broadcastExecutor;
  private final LongSupplier broadcastClock;

  /** Key: versioned, encoded (consumerGroupId, topicName, regionId) -> progress tracking state. */
  private final Map<String, ConsensusSubscriptionCommitState> commitStates =
      new ConcurrentHashMap<>();

  /** Key: encoded commit-state key -> decoded (consumerGroupId, topicName, regionId) fields. */
  private final Map<String, CommitStateKey> commitStateKeys = new ConcurrentHashMap<>();

  private final Set<String> recoveredTopicKeys = ConcurrentHashMap.newKeySet();

  private final Map<String, Object> topicPersistLocks = new ConcurrentHashMap<>();

  // Runtime random-write index. The outer key is the topic file key
  // "base64(consumerGroupId).base64(topicName)"; the inner key is regionId. The on-disk .meta
  // file is the only source of truth, and this map is rebuilt from .meta during recovery.
  private final Map<String, Map<String, ProgressIndexEntry>> topicProgressIndexes =
      new ConcurrentHashMap<>();

  /**
   * Persisted first replay positions. The outer key is a topic file key formed as {@code
   * base64url(UTF-8 consumerGroupId)##base64url(UTF-8 topicName)}. Both Base64 URL-safe components
   * omit padding. The inner key is {@code ConsensusGroupId.toString()}. The start-index file is
   * stored under {@code systemDir/subscription/consensus_progress} and named {@code
   * consensus_subscription_start_index_<topicFileKey>.meta}.
   */
  private final Map<String, Map<String, InitialSearchPosition>> topicInitialSearchIndexes =
      new ConcurrentHashMap<>();

  /** Topics whose initial region positions have been captured as one durable batch. */
  private final Set<String> initializedTopicSearchIndexKeys = ConcurrentHashMap.newKeySet();

  /** Regions whose first-subscription boundary is waiting for an in-progress peer callback. */
  private final Map<String, Set<String>> pendingTopicSearchIndexRegionIds =
      new ConcurrentHashMap<>();

  private final Set<String> recoveredTopicSearchIndexKeys = ConcurrentHashMap.newKeySet();

  /** Fresh local-tail proposals waiting for ConfigNode to publish an explicit per-region entry. */
  private final Set<String> pendingInitialProgressKeys = ConcurrentHashMap.newKeySet();

  /** Broadcast progress received while a fresh local-tail proposal awaits ConfigNode resolution. */
  private final Map<String, RegionProgress> pendingInitialBroadcastProgress =
      new ConcurrentHashMap<>();

  /** Explicit seeks take precedence over stale, higher progress retained by ConfigNode. */
  private final Set<String> explicitSeekResetKeys = ConcurrentHashMap.newKeySet();

  /**
   * Regions whose latest initialization/refresh obtained an authoritative ConfigNode resolution.
   * This includes an explicitly present field and explicit absence for a newly-created region.
   */
  private final Set<String> configNodeProgressAvailableKeys = ConcurrentHashMap.newKeySet();

  /** Prevents duplicate queue binding from proposing a second local tail in the same process. */
  private final Set<String> tailProposalInitializedKeys = ConcurrentHashMap.newKeySet();

  private final ConfigNodeProgressFetcher configNodeProgressFetcher;

  private final String persistDir;

  private ConsensusSubscriptionCommitManager() {
    this(null);
  }

  ConsensusSubscriptionCommitManager(final ConfigNodeProgressFetcher configNodeProgressFetcher) {
    this(
        configNodeProgressFetcher,
        IoTDBThreadPoolFactory.newSingleThreadScheduledExecutor(
            ThreadName.SUBSCRIPTION_CONSENSUS_PROGRESS_BROADCASTER.getName()),
        System::currentTimeMillis);
  }

  ConsensusSubscriptionCommitManager(
      final ConfigNodeProgressFetcher configNodeProgressFetcher,
      final ScheduledExecutorService broadcastExecutor,
      final LongSupplier broadcastClock) {
    this.broadcastExecutor = broadcastExecutor;
    this.broadcastClock = broadcastClock;
    this.configNodeProgressFetcher =
        Objects.nonNull(configNodeProgressFetcher)
            ? configNodeProgressFetcher
            : this::queryCommitProgressFromConfigNode;
    this.persistDir =
        IoTDBDescriptor.getInstance().getConfig().getSystemDir()
            + File.separator
            + "subscription"
            + File.separator
            + "consensus_progress";
    final File dir = new File(persistDir);
    if (!dir.exists()) {
      dir.mkdirs();
    }
  }

  /**
   * Gets or creates the commit state for a specific (consumerGroup, topic, region) triple.
   *
   * @param consumerGroupId the consumer group ID
   * @param topicName the topic name
   * @param regionId the consensus group / data region ID
   * @return the commit state
   */
  public ConsensusSubscriptionCommitState getOrCreateState(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    final String regionIdString = regionId.toString();
    final CommitStateKey stateKey = getCommitStateKey(consumerGroupId, topicName, regionIdString);
    final ConsensusSubscriptionCommitState existing = commitStates.get(stateKey.encodedStateKey);
    if (Objects.nonNull(existing)) {
      return existing;
    }
    recoverTopicStatesIfNeeded(stateKey);
    final ConsensusSubscriptionCommitState recovered = commitStates.get(stateKey.encodedStateKey);
    if (Objects.nonNull(recovered)) {
      return recovered;
    }
    return commitStates.computeIfAbsent(
        stateKey.encodedStateKey,
        k -> {
          final ConfigNodeProgressQueryResult queryResult =
              configNodeProgressFetcher.fetch(consumerGroupId, topicName, regionId);
          final ConsensusSubscriptionCommitState state =
              new ConsensusSubscriptionCommitState(
                  regionIdString, new SubscriptionConsensusProgress());
          if (queryResult.isAvailable()) {
            state.resetForSeek(queryResult.getRegionProgress());
            configNodeProgressAvailableKeys.add(stateKey.encodedStateKey);
          }
          return state;
        });
  }

  public boolean hasPersistedState(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    final CommitStateKey stateKey =
        getCommitStateKey(consumerGroupId, topicName, regionId.toString());
    recoverTopicStatesIfNeeded(stateKey);
    return topicProgressIndexes
        .getOrDefault(stateKey.topicFileKey, Collections.emptyMap())
        .containsKey(stateKey.regionIdStr);
  }

  /**
   * Persists the first-subscription boundary for all currently matching regions in one atomic
   * replacement. A topic becomes initialized only in the same file replacement that stores every
   * captured region boundary.
   *
   * @return whether this call completed the topic's first-subscription initialization
   */
  public boolean initializeTopicSubscription(
      final String consumerGroupId,
      final String topicName,
      final Map<String, Long> regionSearchIndexes)
      throws IOException {
    return initializeTopicSubscription(
        consumerGroupId, topicName, regionSearchIndexes, Collections.emptySet());
  }

  /**
   * Persists current boundaries and records peer callbacks that still need to capture their
   * boundary. The initialization marker is complete only when those callbacks have persisted their
   * positions.
   */
  public boolean initializeTopicSubscription(
      final String consumerGroupId,
      final String topicName,
      final Map<String, Long> regionSearchIndexes,
      final Set<String> pendingRegionIds)
      throws IOException {
    final String topicFileKey = generateTopicFileKey(consumerGroupId, topicName);
    recoverTopicSearchIndexesIfNeeded(topicFileKey, consumerGroupId, topicName);
    synchronized (getTopicPersistLock(topicFileKey)) {
      if (initializedTopicSearchIndexKeys.contains(topicFileKey)) {
        return false;
      }
      final Map<String, InitialSearchPosition> previousRegionIndexes =
          topicInitialSearchIndexes.get(topicFileKey);
      final Map<String, InitialSearchPosition> regionIndexes =
          new LinkedHashMap<>(
              Objects.nonNull(previousRegionIndexes)
                  ? previousRegionIndexes
                  : Collections.emptyMap());
      for (final Map.Entry<String, Long> entry : regionSearchIndexes.entrySet()) {
        regionIndexes.putIfAbsent(
            entry.getKey(),
            new InitialSearchPosition(
                Math.max(FIRST_CONSENSUS_SEARCH_INDEX, entry.getValue() + 1L), false));
      }
      final Set<String> previousPendingRegionIds =
          pendingTopicSearchIndexRegionIds.get(topicFileKey);
      final boolean wasPreviouslyInitialized =
          initializedTopicSearchIndexKeys.contains(topicFileKey);
      final Set<String> unresolvedRegionIds = new LinkedHashSet<>(pendingRegionIds);
      unresolvedRegionIds.removeAll(regionIndexes.keySet());
      topicInitialSearchIndexes.put(topicFileKey, regionIndexes);
      if (unresolvedRegionIds.isEmpty()) {
        pendingTopicSearchIndexRegionIds.remove(topicFileKey);
        initializedTopicSearchIndexKeys.add(topicFileKey);
      } else {
        pendingTopicSearchIndexRegionIds.put(topicFileKey, unresolvedRegionIds);
        initializedTopicSearchIndexKeys.remove(topicFileKey);
      }
      try {
        persistTopicSearchIndexesUnderLock(topicFileKey);
      } catch (final IOException e) {
        if (Objects.isNull(previousRegionIndexes)) {
          topicInitialSearchIndexes.remove(topicFileKey);
        } else {
          topicInitialSearchIndexes.put(topicFileKey, previousRegionIndexes);
        }
        if (Objects.isNull(previousPendingRegionIds)) {
          pendingTopicSearchIndexRegionIds.remove(topicFileKey);
        } else {
          pendingTopicSearchIndexRegionIds.put(topicFileKey, previousPendingRegionIds);
        }
        if (wasPreviouslyInitialized) {
          initializedTopicSearchIndexKeys.add(topicFileKey);
        } else {
          initializedTopicSearchIndexKeys.remove(topicFileKey);
        }
        throw e;
      }
      return true;
    }
  }

  /** Gets or records a region's initial replay position for this topic. */
  public long getOrCreateInitialSearchIndex(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final long currentSearchIndex,
      final boolean firstTopicSubscription)
      throws IOException {
    final String topicFileKey = generateTopicFileKey(consumerGroupId, topicName);
    recoverTopicSearchIndexesIfNeeded(topicFileKey, consumerGroupId, topicName);
    synchronized (getTopicPersistLock(topicFileKey)) {
      final Map<String, InitialSearchPosition> regionIndexes =
          topicInitialSearchIndexes.computeIfAbsent(topicFileKey, ignored -> new LinkedHashMap<>());
      final String regionIdString = regionId.toString();
      final InitialSearchPosition existing = regionIndexes.get(regionIdString);
      if (Objects.nonNull(existing)) {
        return existing.searchIndex;
      }
      final Set<String> pendingRegionIds = pendingTopicSearchIndexRegionIds.get(topicFileKey);
      final boolean wasPendingRegion =
          Objects.nonNull(pendingRegionIds) && pendingRegionIds.remove(regionIdString);
      final boolean wasInitialized = initializedTopicSearchIndexKeys.contains(topicFileKey);
      final long initialSearchIndex =
          wasPendingRegion || firstTopicSubscription
              ? Math.max(FIRST_CONSENSUS_SEARCH_INDEX, currentSearchIndex + 1L)
              : FIRST_CONSENSUS_SEARCH_INDEX;
      regionIndexes.put(
          regionIdString,
          new InitialSearchPosition(
              initialSearchIndex, !wasPendingRegion && !firstTopicSubscription));
      if (wasPendingRegion && pendingRegionIds.isEmpty()) {
        pendingTopicSearchIndexRegionIds.remove(topicFileKey);
        initializedTopicSearchIndexKeys.add(topicFileKey);
      }
      try {
        persistTopicSearchIndexesUnderLock(topicFileKey);
      } catch (final IOException e) {
        regionIndexes.remove(regionIdString);
        if (wasPendingRegion) {
          pendingTopicSearchIndexRegionIds
              .computeIfAbsent(topicFileKey, ignored -> new LinkedHashSet<>())
              .add(regionIdString);
        }
        if (!wasInitialized) {
          initializedTopicSearchIndexKeys.remove(topicFileKey);
        }
        throw e;
      }
      return initialSearchIndex;
    }
  }

  public boolean shouldStartFromBeginningWhenProgressIsAbsent(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    final String topicFileKey = generateTopicFileKey(consumerGroupId, topicName);
    recoverTopicSearchIndexesIfNeeded(topicFileKey, consumerGroupId, topicName);
    synchronized (getTopicPersistLock(topicFileKey)) {
      final InitialSearchPosition position =
          topicInitialSearchIndexes
              .getOrDefault(topicFileKey, Collections.emptyMap())
              .get(regionId.toString());
      return Objects.nonNull(position) && position.startFromBeginningWhenProgressIsAbsent;
    }
  }

  public void removeTopicStartIndexes(final String consumerGroupId, final String topicName) {
    final String topicFileKey = generateTopicFileKey(consumerGroupId, topicName);
    recoverTopicSearchIndexesIfNeeded(topicFileKey, consumerGroupId, topicName);
    removeTopicStartIndexes(topicFileKey);
  }

  public void removeTopicStartIndexesForConsumerGroupExceptTopics(
      final String consumerGroupId, final Set<String> retainedTopicNames) {
    recoverAllTopicSearchIndexesIfNeeded();
    for (final String topicFileKey : new HashSet<>(topicInitialSearchIndexes.keySet())) {
      final String[] decodedTopicKey = decodeTopicFileKey(topicFileKey);
      if (Objects.nonNull(decodedTopicKey)
          && Objects.equals(decodedTopicKey[0], consumerGroupId)
          && !retainedTopicNames.contains(decodedTopicKey[1])) {
        removeTopicStartIndexes(topicFileKey);
      }
    }
  }

  /**
   * Returns decoded consumer-group and topic pairs that have a persisted first replay position.
   * Each pair corresponds to a start-index file named {@code
   * consensus_subscription_start_index_<encodedConsumerGroup>##<encodedTopic>.meta}.
   */
  public List<PersistedTopicKey> getPersistedTopicStartIndexKeys() {
    recoverAllTopicSearchIndexesIfNeeded();
    final List<PersistedTopicKey> result = new ArrayList<>();
    for (final String topicFileKey : topicInitialSearchIndexes.keySet()) {
      final String[] decodedTopicKey = decodeTopicFileKey(topicFileKey);
      if (Objects.nonNull(decodedTopicKey)) {
        result.add(new PersistedTopicKey(decodedTopicKey[0], decodedTopicKey[1]));
      }
    }
    return result;
  }

  /** Captures all local commit state that setup may replace for the requested topics. */
  SetupSnapshot captureSetupSnapshot(final String consumerGroupId, final Set<String> topicNames) {
    final Map<String, TopicSetupSnapshot> topicSnapshots = new LinkedHashMap<>();
    for (final String topicName : topicNames) {
      final String topicFileKey = generateTopicFileKey(consumerGroupId, topicName);
      recoverTopicStatesIfNeeded(topicFileKey, consumerGroupId, topicName);
      recoverTopicSearchIndexesIfNeeded(topicFileKey, consumerGroupId, topicName);
      synchronized (getTopicPersistLock(topicFileKey)) {
        final Map<String, StateSetupSnapshot> stateSnapshots = new LinkedHashMap<>();
        for (final Map.Entry<String, CommitStateKey> entry : commitStateKeys.entrySet()) {
          final CommitStateKey stateKey = entry.getValue();
          if (!stateKey.sameTopic(consumerGroupId, topicName)) {
            continue;
          }
          final ConsensusSubscriptionCommitState state = commitStates.get(entry.getKey());
          if (Objects.isNull(state)) {
            continue;
          }
          stateSnapshots.put(
              stateKey.regionIdStr,
              new StateSetupSnapshot(
                  state.copyProgress(),
                  pendingInitialProgressKeys.contains(entry.getKey()),
                  configNodeProgressAvailableKeys.contains(entry.getKey()),
                  tailProposalInitializedKeys.contains(entry.getKey()),
                  explicitSeekResetKeys.contains(entry.getKey()),
                  copyPendingInitialBroadcastProgress(entry.getKey())));
        }
        topicSnapshots.put(
            topicName,
            new TopicSetupSnapshot(
                topicFileKey,
                stateSnapshots,
                initializedTopicSearchIndexKeys.contains(topicFileKey),
                new LinkedHashMap<>(
                    topicInitialSearchIndexes.getOrDefault(topicFileKey, Collections.emptyMap())),
                new LinkedHashSet<>(
                    pendingTopicSearchIndexRegionIds.getOrDefault(
                        topicFileKey, Collections.emptySet()))));
      }
    }
    return new SetupSnapshot(consumerGroupId, topicSnapshots);
  }

  /** Restores only attempted topics to their exact state before setup began. */
  void restoreSetupSnapshot(
      final SetupSnapshot setupSnapshot, final Set<String> attemptedTopicNames) {
    restoreSetupSnapshot(setupSnapshot, attemptedTopicNames, Collections.emptyMap());
  }

  void restoreSetupSnapshot(
      final SetupSnapshot setupSnapshot,
      final Set<String> attemptedTopicNames,
      final Map<String, Set<String>> existingQueueRegionIds) {
    for (final String topicName : attemptedTopicNames) {
      final TopicSetupSnapshot topicSnapshot = setupSnapshot.topicSnapshots.get(topicName);
      if (Objects.isNull(topicSnapshot)) {
        continue;
      }
      synchronized (getTopicPersistLock(topicSnapshot.topicFileKey)) {
        restoreTopicStartIndexSnapshot(topicSnapshot);
        final Set<String> preservedRegionIds =
            existingQueueRegionIds.getOrDefault(topicName, Collections.emptySet());
        // Existing queues can commit while setup is running. Keep their state objects, progress,
        // and initialization markers instead of rewinding them to the setup snapshot.
        removeTopicStateFromMemory(setupSnapshot.consumerGroupId, topicName, preservedRegionIds);

        CommitStateKey stateKeyForRewrite = null;
        if (!preservedRegionIds.isEmpty()) {
          stateKeyForRewrite =
              getCommitStateKey(
                  setupSnapshot.consumerGroupId, topicName, preservedRegionIds.iterator().next());
        }
        for (final Map.Entry<String, StateSetupSnapshot> entry :
            topicSnapshot.stateSnapshots.entrySet()) {
          if (preservedRegionIds.contains(entry.getKey())) {
            continue;
          }
          final CommitStateKey stateKey =
              getCommitStateKey(setupSnapshot.consumerGroupId, topicName, entry.getKey());
          final StateSetupSnapshot stateSnapshot = entry.getValue();
          replaceCommitState(
              stateKey.encodedStateKey,
              new ConsensusSubscriptionCommitState(
                  stateKey.regionIdStr, stateSnapshot.progress.copy()));
          restoreSetupMarker(
              pendingInitialProgressKeys,
              stateKey.encodedStateKey,
              stateSnapshot.initialProgressPending);
          restoreSetupMarker(
              configNodeProgressAvailableKeys,
              stateKey.encodedStateKey,
              stateSnapshot.configNodeProgressAvailable);
          restoreSetupMarker(
              tailProposalInitializedKeys,
              stateKey.encodedStateKey,
              stateSnapshot.tailProposalInitialized);
          restoreSetupMarker(
              explicitSeekResetKeys, stateKey.encodedStateKey, stateSnapshot.explicitSeekReset);
          restorePendingInitialBroadcastProgress(
              stateKey.encodedStateKey, stateSnapshot.pendingInitialBroadcastProgress);
          stateKeyForRewrite = stateKey;
        }

        if (Objects.isNull(stateKeyForRewrite)) {
          deleteTopicProgressFiles(topicSnapshot.topicFileKey);
          topicProgressIndexes.remove(topicSnapshot.topicFileKey);
          recoveredTopicKeys.add(topicSnapshot.topicFileKey);
          continue;
        }
        try {
          rewriteTopicProgressFilesUnderLock(stateKeyForRewrite);
        } catch (final IOException e) {
          LOGGER.warn(
              DataNodePipeMessages
                  .PIPE_LOG_FAILED_TO_REWRITE_CONSENSUS_SUBSCRIPTION_PROGRESS_FOR_CONSUMERGROUPID_8B230D50,
              setupSnapshot.consumerGroupId,
              topicName,
              e);
        }
      }
    }
  }

  private void restoreTopicStartIndexSnapshot(final TopicSetupSnapshot topicSnapshot) {
    final boolean hasStartIndexState =
        topicSnapshot.startIndexInitialized
            || !topicSnapshot.initialSearchIndexes.isEmpty()
            || !topicSnapshot.pendingInitialRegionIds.isEmpty();
    if (hasStartIndexState) {
      topicInitialSearchIndexes.put(
          topicSnapshot.topicFileKey, new LinkedHashMap<>(topicSnapshot.initialSearchIndexes));
      if (topicSnapshot.startIndexInitialized) {
        initializedTopicSearchIndexKeys.add(topicSnapshot.topicFileKey);
      } else {
        initializedTopicSearchIndexKeys.remove(topicSnapshot.topicFileKey);
      }
      if (topicSnapshot.pendingInitialRegionIds.isEmpty()) {
        pendingTopicSearchIndexRegionIds.remove(topicSnapshot.topicFileKey);
      } else {
        pendingTopicSearchIndexRegionIds.put(
            topicSnapshot.topicFileKey, new LinkedHashSet<>(topicSnapshot.pendingInitialRegionIds));
      }
      try {
        persistTopicSearchIndexesUnderLock(topicSnapshot.topicFileKey);
      } catch (final IOException e) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_FAILED_TO_REWRITE_CONSENSUS_SUBSCRIPTION_PROGRESS_FOR_CONSUMERGROUPID_8B230D50,
            decodeTopicFileKey(topicSnapshot.topicFileKey)[0],
            decodeTopicFileKey(topicSnapshot.topicFileKey)[1],
            e);
      }
      return;
    }
    deleteFileIfExists(getStartIndexFile(topicSnapshot.topicFileKey));
    topicInitialSearchIndexes.remove(topicSnapshot.topicFileKey);
    initializedTopicSearchIndexKeys.remove(topicSnapshot.topicFileKey);
    pendingTopicSearchIndexRegionIds.remove(topicSnapshot.topicFileKey);
    recoveredTopicSearchIndexKeys.add(topicSnapshot.topicFileKey);
  }

  private void removeTopicStateFromMemory(
      final String consumerGroupId, final String topicName, final Set<String> preservedRegionIds) {
    final Iterator<Map.Entry<String, CommitStateKey>> keyIterator =
        commitStateKeys.entrySet().iterator();
    while (keyIterator.hasNext()) {
      final Map.Entry<String, CommitStateKey> entry = keyIterator.next();
      if (!entry.getValue().sameTopic(consumerGroupId, topicName)
          || preservedRegionIds.contains(entry.getValue().regionIdStr)) {
        continue;
      }
      removeCommitState(entry.getKey());
      pendingInitialProgressKeys.remove(entry.getKey());
      configNodeProgressAvailableKeys.remove(entry.getKey());
      tailProposalInitializedKeys.remove(entry.getKey());
      explicitSeekResetKeys.remove(entry.getKey());
      pendingInitialBroadcastProgress.remove(entry.getKey());
      keyIterator.remove();
    }
  }

  private static void restoreSetupMarker(
      final Set<String> markerSet, final String stateKey, final boolean present) {
    if (present) {
      markerSet.add(stateKey);
    } else {
      markerSet.remove(stateKey);
    }
  }

  private RegionProgress copyPendingInitialBroadcastProgress(final String stateKey) {
    final RegionProgress progress = pendingInitialBroadcastProgress.get(stateKey);
    return copyRegionProgress(progress);
  }

  private void restorePendingInitialBroadcastProgress(
      final String stateKey, final RegionProgress progress) {
    if (Objects.isNull(progress) || progress.getWriterPositions().isEmpty()) {
      pendingInitialBroadcastProgress.remove(stateKey);
    } else {
      pendingInitialBroadcastProgress.put(stateKey, copyRegionProgress(progress));
    }
  }

  private RegionProgress takePendingInitialBroadcastProgress(final String stateKey) {
    return pendingInitialBroadcastProgress.remove(stateKey);
  }

  private void recordPendingInitialBroadcastProgress(
      final String stateKey,
      final WriterId writerId,
      final WriterProgress writerProgress,
      final long seekEpoch) {
    if (!pendingInitialProgressKeys.contains(stateKey)
        || Objects.isNull(writerId)
        || Objects.isNull(writerProgress)) {
      return;
    }
    pendingInitialBroadcastProgress.compute(
        stateKey,
        (ignored, current) -> {
          final RegionProgress candidate =
              new RegionProgress(Collections.singletonMap(writerId, writerProgress))
                  .withSeekEpoch(seekEpoch);
          return Objects.isNull(current)
                  || RegionProgress.normalizeSeekEpoch(candidate.getSeekEpoch())
                      > RegionProgress.normalizeSeekEpoch(current.getSeekEpoch())
              ? candidate
              : mergeRegionProgress(current, candidate);
        });
  }

  private boolean hasPendingInitialBroadcastProgress(final String stateKey) {
    final RegionProgress progress = pendingInitialBroadcastProgress.get(stateKey);
    return Objects.nonNull(progress) && !progress.getWriterPositions().isEmpty();
  }

  private void setExplicitSeekReset(
      final String stateKey,
      final ConsensusSubscriptionCommitState state,
      final boolean explicitSeekReset) {
    if (explicitSeekReset) {
      explicitSeekResetKeys.add(stateKey);
    } else {
      explicitSeekResetKeys.remove(stateKey);
    }
    state.getProgress().setExplicitSeekReset(explicitSeekReset);
  }

  private void setEmptyReplayStartModeIfUnset(
      final ConsensusSubscriptionCommitState state, final boolean startsFromBeginning) {
    state.setEmptyReplayStartModeIfUnset(startsFromBeginning);
  }

  private RegionProgress resolveInitialProgress(
      final String stateKey,
      final ConsensusSubscriptionCommitState state,
      final RegionProgress authoritativeProgress) {
    final RegionProgress pendingBroadcastProgress = takePendingInitialBroadcastProgress(stateKey);
    if (explicitSeekResetKeys.contains(stateKey)) {
      final RegionProgress refreshedProgress =
          mergeRegionProgress(state.getCommittedRegionProgress(), pendingBroadcastProgress);
      setExplicitSeekReset(
          stateKey, state, !isRegionProgressAtLeast(refreshedProgress, authoritativeProgress));
      return refreshedProgress;
    }
    setExplicitSeekReset(stateKey, state, false);
    return mergeRegionProgress(
        mergeRegionProgress(state.getCommittedRegionProgress(), authoritativeProgress),
        pendingBroadcastProgress);
  }

  /** Registers a local WAL-tail proposal while keeping it separate from the committed frontier. */
  public void initializeStateFromTailProposal(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final RegionProgress tailProposal) {
    initializeStateFromTailProposal(consumerGroupId, topicName, regionId, tailProposal, -1L);
  }

  public void initializeStateFromTailProposal(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final RegionProgress tailProposal,
      final long tailStartSearchIndex) {
    final CommitStateKey stateKey =
        getCommitStateKey(consumerGroupId, topicName, regionId.toString());
    recoverTopicStatesIfNeeded(stateKey);
    synchronized (getTopicPersistLock(stateKey.topicFileKey)) {
      if (!tailProposalInitializedKeys.add(stateKey.encodedStateKey)) {
        return;
      }
      final ConsensusSubscriptionCommitState localState =
          commitStates.computeIfAbsent(
              stateKey.encodedStateKey,
              ignored ->
                  new ConsensusSubscriptionCommitState(
                      stateKey.regionIdStr, new SubscriptionConsensusProgress()));
      synchronized (localState) {
        // Existing regions are created from the local tail. Persist that policy separately from
        // the empty committed frontier so a restart cannot mistake the checkpoint for a fresh
        // region and replay all retained WAL records.
        setEmptyReplayStartModeIfUnset(localState, false);
        if (localState.getProgress().hasEmptyReplayStartMode()
            && !localState.getProgress().isEmptyReplayStartsFromBeginning()) {
          localState.setEmptyReplayStartAnchorIfUnset(tailProposal, tailStartSearchIndex);
        }
        if (!pendingInitialProgressKeys.contains(stateKey.encodedStateKey)) {
          pendingInitialBroadcastProgress.remove(stateKey.encodedStateKey);
        }
        pendingInitialProgressKeys.add(stateKey.encodedStateKey);
        final ConfigNodeProgressQueryResult queryResult =
            configNodeProgressFetcher.fetch(consumerGroupId, topicName, regionId);
        if (queryResult.isAvailable()) {
          localState.resetForSeek(
              resolveInitialProgress(
                  stateKey.encodedStateKey, localState, queryResult.getRegionProgress()));
          localState.setAwaitingInitialConfigNodeProgress(false);
          pendingInitialProgressKeys.remove(stateKey.encodedStateKey);
          configNodeProgressAvailableKeys.add(stateKey.encodedStateKey);
        } else {
          // A local WAL tail is only a proposal. Keep the committed state empty until an
          // authoritative or client-confirmed checkpoint is available.
          configNodeProgressAvailableKeys.remove(stateKey.encodedStateKey);
        }
      }
      persistRegionProgress(stateKey, localState);
    }
  }

  /** Initializes a new or recovered peer without proposing the current local tail. */
  public void initializeStateWithoutTailProposal(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    final CommitStateKey stateKey =
        getCommitStateKey(consumerGroupId, topicName, regionId.toString());
    recoverTopicStatesIfNeeded(stateKey);
    synchronized (getTopicPersistLock(stateKey.topicFileKey)) {
      final boolean hasLocalPersistedState = hasPersistedStateUnderLock(stateKey);
      final ConsensusSubscriptionCommitState localState =
          commitStates.computeIfAbsent(
              stateKey.encodedStateKey,
              ignored ->
                  new ConsensusSubscriptionCommitState(
                      stateKey.regionIdStr, new SubscriptionConsensusProgress()));
      synchronized (localState) {
        // New regions must retain the beginning-of-region policy across queue deactivation and
        // DataNode restart. The mode is installed before querying ConfigNode, but is persisted
        // only after the initialization has a usable ConfigNode result below.
        setEmptyReplayStartModeIfUnset(localState, true);
        // The replay mode survives publication and explicit seeks. Only a fresh region can
        // accept an absent entry until its first ConfigNode checkpoint is observed.
        if (!hasLocalPersistedState) {
          localState.setAwaitingInitialConfigNodeProgress(true);
        }
        if (!pendingInitialProgressKeys.contains(stateKey.encodedStateKey)) {
          pendingInitialBroadcastProgress.remove(stateKey.encodedStateKey);
        }
        pendingInitialProgressKeys.add(stateKey.encodedStateKey);
        final ConfigNodeProgressQueryResult queryResult =
            configNodeProgressFetcher.fetch(consumerGroupId, topicName, regionId);
        if (queryResult.isAvailable()) {
          localState.resetForSeek(
              resolveInitialProgress(
                  stateKey.encodedStateKey, localState, queryResult.getRegionProgress()));
          pendingInitialProgressKeys.remove(stateKey.encodedStateKey);
          localState.setAwaitingInitialConfigNodeProgress(false);
          configNodeProgressAvailableKeys.add(stateKey.encodedStateKey);
          persistRegionProgress(stateKey, localState);
        } else if (queryResult.getAvailability() == ConfigNodeProgressAvailability.ABSENT
            && localState.getProgress().isAwaitingInitialConfigNodeProgress()) {
          localState.resetForSeek(
              resolveInitialProgress(
                  stateKey.encodedStateKey,
                  localState,
                  new RegionProgress(Collections.emptyMap())));
          pendingInitialProgressKeys.remove(stateKey.encodedStateKey);
          configNodeProgressAvailableKeys.add(stateKey.encodedStateKey);
          persistRegionProgress(stateKey, localState);
        } else {
          configNodeProgressAvailableKeys.remove(stateKey.encodedStateKey);
        }
      }
    }
  }

  /**
   * Retries a pending fresh proposal. Returns {@code false} while ConfigNode still has no explicit
   * entry or cannot be queried, so the first poll can stay dormant.
   */
  public boolean refreshPendingInitialProgress(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    final CommitStateKey stateKey =
        getCommitStateKey(consumerGroupId, topicName, regionId.toString());
    if (!pendingInitialProgressKeys.contains(stateKey.encodedStateKey)) {
      return true;
    }
    synchronized (getTopicPersistLock(stateKey.topicFileKey)) {
      if (!pendingInitialProgressKeys.contains(stateKey.encodedStateKey)) {
        return true;
      }
      final ConsensusSubscriptionCommitState state =
          commitStates.computeIfAbsent(
              stateKey.encodedStateKey,
              ignored ->
                  new ConsensusSubscriptionCommitState(
                      stateKey.regionIdStr, new SubscriptionConsensusProgress()));
      synchronized (state) {
        final ConfigNodeProgressQueryResult queryResult =
            configNodeProgressFetcher.fetch(consumerGroupId, topicName, regionId);
        final boolean startNewRegionFromBeginning =
            queryResult.getAvailability() == ConfigNodeProgressAvailability.ABSENT
                && state.getProgress().isAwaitingInitialConfigNodeProgress();
        final boolean hasConfirmedPendingProgress =
            hasPendingInitialBroadcastProgress(stateKey.encodedStateKey);
        final boolean hasPersistedCommittedProgress =
            !state.getCommittedRegionProgress().getWriterPositions().isEmpty();
        if (!queryResult.isAvailable()
            && !startNewRegionFromBeginning
            && !hasConfirmedPendingProgress
            && !hasPersistedCommittedProgress) {
          return false;
        }
        final RegionProgress authoritativeProgress =
            queryResult.isAvailable()
                ? queryResult.getRegionProgress()
                : new RegionProgress(Collections.emptyMap());
        state.resetForSeek(
            resolveInitialProgress(stateKey.encodedStateKey, state, authoritativeProgress));
        pendingInitialProgressKeys.remove(stateKey.encodedStateKey);
        // A failed fetch says nothing about whether ConfigNode has learned about this region.
        if (queryResult.isAvailable()) {
          state.setAwaitingInitialConfigNodeProgress(false);
        }
        if (queryResult.isAvailable() || startNewRegionFromBeginning) {
          configNodeProgressAvailableKeys.add(stateKey.encodedStateKey);
        } else {
          configNodeProgressAvailableKeys.remove(stateKey.encodedStateKey);
        }
      }
      persistRegionProgress(stateKey, state);
      return true;
    }
  }

  /** Reads the ConfigNode frontier without changing the local commit state. */
  ConfigNodeProgressQueryResult queryAuthoritativeProgress(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    return configNodeProgressFetcher.fetch(consumerGroupId, topicName, regionId);
  }

  /** Returns whether a user seek has intentionally reset the local committed frontier. */
  boolean isExplicitSeekReset(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    return explicitSeekResetKeys.contains(generateKey(consumerGroupId, topicName, regionId));
  }

  void setEmptyReplayStartMode(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final boolean startsFromBeginning,
      final RegionProgress regionProgress,
      final long searchIndex) {
    final CommitStateKey stateKey =
        getCommitStateKey(consumerGroupId, topicName, regionId.toString());
    recoverTopicStatesIfNeeded(stateKey);
    synchronized (getTopicPersistLock(stateKey.topicFileKey)) {
      final ConsensusSubscriptionCommitState state = commitStates.get(stateKey.encodedStateKey);
      if (Objects.isNull(state)) {
        return;
      }
      synchronized (state) {
        state.setEmptyReplayStartMode(startsFromBeginning);
        if (!startsFromBeginning
            && (Objects.isNull(regionProgress) || regionProgress.getWriterPositions().isEmpty())) {
          state.setEmptyReplayStartAnchor(regionProgress, searchIndex);
        }
      }
      persistRegionProgress(stateKey, state);
    }
  }

  /** Refreshes the activation frontier without regressing newer locally replicated progress. */
  public ConfigNodeProgressQueryResult refreshAuthoritativeProgress(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    final ConfigNodeProgressQueryResult queryResult =
        configNodeProgressFetcher.fetch(consumerGroupId, topicName, regionId);
    return refreshAuthoritativeProgress(consumerGroupId, topicName, regionId, queryResult);
  }

  ConfigNodeProgressQueryResult refreshAuthoritativeProgress(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final ConfigNodeProgressQueryResult queryResult) {
    final CommitStateKey stateKey =
        getCommitStateKey(consumerGroupId, topicName, regionId.toString());
    if (!queryResult.isAvailable()
        && queryResult.getAvailability() != ConfigNodeProgressAvailability.ABSENT) {
      return queryResult;
    }

    recoverTopicStatesIfNeeded(stateKey);
    synchronized (getTopicPersistLock(stateKey.topicFileKey)) {
      final ConsensusSubscriptionCommitState state =
          commitStates.computeIfAbsent(
              stateKey.encodedStateKey,
              ignored ->
                  new ConsensusSubscriptionCommitState(
                      stateKey.regionIdStr, new SubscriptionConsensusProgress()));
      if (!queryResult.isAvailable()) {
        if (!state.getProgress().isAwaitingInitialConfigNodeProgress()) {
          return queryResult;
        }
        setEmptyReplayStartModeIfUnset(state, true);
      }
      final RegionProgress authoritativeProgress =
          queryResult.isAvailable()
              ? queryResult.getRegionProgress()
              : new RegionProgress(Collections.emptyMap());
      final RegionProgress refreshedProgress;
      synchronized (state) {
        final RegionProgress localProgress = state.getCommittedRegionProgress();
        if (explicitSeekResetKeys.contains(stateKey.encodedStateKey)) {
          // Explicit seek is an intentional reset; ConfigNode can retain a higher pre-seek
          // checkpoint until every DataNode has reported the replayed progress.
          refreshedProgress =
              mergeRegionProgress(
                  localProgress, takePendingInitialBroadcastProgress(stateKey.encodedStateKey));
          setExplicitSeekReset(
              stateKey.encodedStateKey,
              state,
              !isRegionProgressAtLeast(refreshedProgress, authoritativeProgress));
        } else if (pendingInitialProgressKeys.contains(stateKey.encodedStateKey)) {
          // The local WAL-tail proposal is not a committed checkpoint. Merge only persisted
          // committed state, ConfigNode state, and progress confirmed by a replica or client.
          refreshedProgress =
              mergeRegionProgress(
                  mergeRegionProgress(localProgress, authoritativeProgress),
                  takePendingInitialBroadcastProgress(stateKey.encodedStateKey));
        } else {
          refreshedProgress = mergeRegionProgress(localProgress, authoritativeProgress);
        }
        // Keep the snapshot, merge, and reset atomic with respect to progress broadcasts and ACKs.
        state.resetForSeek(refreshedProgress);
        if (queryResult.isAvailable()) {
          state.setAwaitingInitialConfigNodeProgress(false);
        }
        if (!explicitSeekResetKeys.contains(stateKey.encodedStateKey)) {
          setExplicitSeekReset(stateKey.encodedStateKey, state, false);
        }
        pendingInitialProgressKeys.remove(stateKey.encodedStateKey);
      }
      persistRegionProgress(stateKey, state);
      configNodeProgressAvailableKeys.add(stateKey.encodedStateKey);
      tailProposalInitializedKeys.add(stateKey.encodedStateKey);
      return ConfigNodeProgressQueryResult.available(refreshedProgress);
    }
  }

  public boolean isConfigNodeProgressAvailable(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    return configNodeProgressAvailableKeys.contains(
        generateKey(consumerGroupId, topicName, regionId));
  }

  boolean isInitialProgressPending(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    return pendingInitialProgressKeys.contains(generateKey(consumerGroupId, topicName, regionId));
  }

  private boolean hasPersistedStateUnderLock(final CommitStateKey stateKey) {
    return topicProgressIndexes
        .getOrDefault(stateKey.topicFileKey, Collections.emptyMap())
        .containsKey(stateKey.regionIdStr);
  }

  void claimTransientInFlightState(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final Object owner) {
    getOrCreateState(consumerGroupId, topicName, regionId).claimTransientInFlightState(owner);
  }

  void clearTransientInFlightState(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final Object owner) {
    final ConsensusSubscriptionCommitState state =
        commitStates.get(generateKey(consumerGroupId, topicName, regionId));
    if (Objects.nonNull(state)) {
      state.clearTransientInFlightStateIfOwner(owner);
    }
  }

  boolean isSupersededTransientOwner(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final Object owner) {
    final ConsensusSubscriptionCommitState state =
        commitStates.get(generateKey(consumerGroupId, topicName, regionId));
    return Objects.nonNull(state) && state.isSupersededTransientOwner(owner);
  }

  public void recordMapping(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final WriterId writerId,
      final WriterProgress writerProgress) {
    recordMapping(consumerGroupId, topicName, regionId, writerId, writerProgress, null);
  }

  boolean recordMapping(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final WriterId writerId,
      final WriterProgress writerProgress,
      final Object owner) {
    final ConsensusSubscriptionCommitState state =
        getOrCreateState(consumerGroupId, topicName, regionId);
    return state.recordMapping(writerId, writerProgress, owner);
  }

  public boolean commit(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final WriterId writerId,
      final WriterProgress writerProgress) {
    return commit(consumerGroupId, topicName, regionId, writerId, writerProgress, null);
  }

  boolean commit(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final WriterId writerId,
      final WriterProgress writerProgress,
      final Object owner) {
    final CommitStateKey stateKey =
        getCommitStateKey(consumerGroupId, topicName, regionId.toString());
    final ConsensusSubscriptionCommitState state = commitStates.get(stateKey.encodedStateKey);
    if (state == null) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSSUBSCRIPTIONCOMMITMANAGER_CANNOT_COMMIT_FOR_UNKNOWN_751BD2A9,
          consumerGroupId,
          topicName,
          regionId,
          writerId,
          writerProgress);
      return false;
    }
    final CommitOperationResult result = state.commitAndGetResult(writerId, writerProgress, owner);
    if (result.isHandled()) {
      // Periodically persist progress
      persistProgressIfNeeded(stateKey, state);
      if (result.hasAdvancedWriter()) {
        maybeBroadcast(
            stateKey.encodedStateKey,
            consumerGroupId,
            topicName,
            regionId,
            result.getAdvancedWriterProgress(),
            result.getAdvancedWriterId());
      }
    }
    return result.isHandled();
  }

  public boolean commitWithoutOutstanding(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final WriterId writerId,
      final WriterProgress writerProgress) {
    return commitWithoutOutstanding(
        consumerGroupId, topicName, regionId, writerId, writerProgress, null);
  }

  boolean commitWithoutOutstanding(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final WriterId writerId,
      final WriterProgress writerProgress,
      final Object owner) {
    final CommitStateKey stateKey =
        getCommitStateKey(consumerGroupId, topicName, regionId.toString());
    final ConsensusSubscriptionCommitState state = commitStates.get(stateKey.encodedStateKey);
    if (state == null) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSSUBSCRIPTIONCOMMITMANAGER_CANNOT_DIRECT_COMMIT_D6AD7D96,
          consumerGroupId,
          topicName,
          regionId,
          writerId,
          writerProgress);
      return false;
    }
    final CommitOperationResult result =
        state.commitWithoutOutstandingAndGetResult(writerId, writerProgress, owner);
    if (result.isHandled()) {
      persistProgressIfNeeded(stateKey, state);
      if (result.hasAdvancedWriter()) {
        maybeBroadcast(
            stateKey.encodedStateKey,
            consumerGroupId,
            topicName,
            regionId,
            result.getAdvancedWriterProgress(),
            result.getAdvancedWriterId());
      }
    }
    return result.isHandled();
  }

  public long getCommittedPhysicalTime(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    final String key = generateKey(consumerGroupId, topicName, regionId);
    final ConsensusSubscriptionCommitState state = commitStates.get(key);
    return state != null ? state.getCommittedPhysicalTime() : 0L;
  }

  public long getCommittedLocalSeq(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    final String key = generateKey(consumerGroupId, topicName, regionId);
    final ConsensusSubscriptionCommitState state = commitStates.get(key);
    return state != null ? state.getCommittedLocalSeq() : -1L;
  }

  public int getCommittedWriterNodeId(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    final String key = generateKey(consumerGroupId, topicName, regionId);
    final ConsensusSubscriptionCommitState state = commitStates.get(key);
    return state != null ? state.getCommittedWriterNodeId() : -1;
  }

  public WriterId getCommittedWriterId(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    final String key = generateKey(consumerGroupId, topicName, regionId);
    final ConsensusSubscriptionCommitState state = commitStates.get(key);
    return state != null ? state.getCommittedWriterId() : null;
  }

  public WriterProgress getCommittedWriterProgress(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    final String key = generateKey(consumerGroupId, topicName, regionId);
    final ConsensusSubscriptionCommitState state = commitStates.get(key);
    return state != null ? state.getCommittedWriterProgress() : null;
  }

  public RegionProgress getCommittedRegionProgress(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    final String key = generateKey(consumerGroupId, topicName, regionId);
    final ConsensusSubscriptionCommitState state = commitStates.get(key);
    if (state == null) {
      return new RegionProgress(Collections.emptyMap());
    }
    return state.getCommittedRegionProgress();
  }

  CommittedProgressSnapshot getCommittedProgressSnapshot(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    final ConsensusSubscriptionCommitState state =
        getOrCreateState(consumerGroupId, topicName, regionId);
    synchronized (state) {
      return new CommittedProgressSnapshot(
          state.getCommittedRegionProgress(),
          state.getCommittedProgressRevision(),
          state.getProgress().hasEmptyReplayStartMode(),
          state.getProgress().isEmptyReplayStartsFromBeginning(),
          state.getProgress().hasEmptyReplayStartAnchor(),
          state.getProgress().getEmptyReplayStartRegionProgress(),
          state.getProgress().getEmptyReplayStartSearchIndex());
    }
  }

  boolean runIfCommittedProgressUnchanged(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final long expectedRevision,
      final Runnable action) {
    final ConsensusSubscriptionCommitState state =
        getOrCreateState(consumerGroupId, topicName, regionId);
    synchronized (state) {
      if (state.getCommittedProgressRevision() != expectedRevision) {
        return false;
      }
      action.run();
      return true;
    }
  }

  /** Merges progress reported by successful client commit responses on a per-writer basis. */
  public void mergeClientCommittedProgress(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final RegionProgress clientCommittedProgress) {
    mergeConfirmedProgress(consumerGroupId, topicName, regionId, clientCommittedProgress);
  }

  void mergeConfirmedProgress(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final RegionProgress confirmedProgress) {
    if (Objects.isNull(confirmedProgress)) {
      return;
    }
    final CommitStateKey stateKey =
        getCommitStateKey(consumerGroupId, topicName, regionId.toString());
    recoverTopicStatesIfNeeded(stateKey);
    synchronized (getTopicPersistLock(stateKey.topicFileKey)) {
      final ConsensusSubscriptionCommitState state =
          commitStates.computeIfAbsent(
              stateKey.encodedStateKey,
              ignored ->
                  new ConsensusSubscriptionCommitState(
                      stateKey.regionIdStr, new SubscriptionConsensusProgress()));
      synchronized (state) {
        // A pre-seek checkpoint can arrive long after ConfigNode has caught up and the temporary
        // reset marker has cleared. Legacy, untagged progress belongs to the initial epoch only.
        final long epoch = state.getProgress().getSeekEpoch();
        final long confirmedEpoch =
            RegionProgress.normalizeSeekEpoch(confirmedProgress.getSeekEpoch());
        if (confirmedEpoch < epoch
            || (confirmedProgress.getSeekEpoch() == RegionProgress.UNKNOWN_SEEK_EPOCH
                && epoch > 0L)) {
          return;
        }
        if (!state.mergeConfirmedProgress(confirmedProgress)) {
          return;
        }
        if (pendingInitialProgressKeys.contains(stateKey.encodedStateKey)) {
          confirmedProgress
              .getWriterPositions()
              .forEach(
                  (writerId, position) -> {
                    if (Objects.nonNull(writerId)
                        && Objects.nonNull(position)
                        && stateKey.regionIdStr.equals(writerId.getRegionId())) {
                      recordPendingInitialBroadcastProgress(
                          stateKey.encodedStateKey,
                          writerId,
                          position,
                          state.getProgress().getSeekEpoch());
                    }
                  });
        }
      }
      persistRegionProgress(stateKey, state);
    }
  }

  /**
   * Removes state for a specific (consumerGroup, topic, region) triple.
   *
   * @param consumerGroupId the consumer group ID
   * @param topicName the topic name
   * @param regionId the consensus group / data region ID
   */
  public void removeState(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    final CommitStateKey stateKey =
        getCommitStateKey(consumerGroupId, topicName, regionId.toString());
    recoverTopicStatesIfNeeded(stateKey);
    removeCommitState(stateKey.encodedStateKey);
    commitStateKeys.remove(stateKey.encodedStateKey);
    pendingInitialProgressKeys.remove(stateKey.encodedStateKey);
    configNodeProgressAvailableKeys.remove(stateKey.encodedStateKey);
    tailProposalInitializedKeys.remove(stateKey.encodedStateKey);
    explicitSeekResetKeys.remove(stateKey.encodedStateKey);
    pendingInitialBroadcastProgress.remove(stateKey.encodedStateKey);
    rewriteTopicProgressFiles(stateKey);
  }

  /**
   * Removes all states for a given (consumerGroup, topic) pair across all regions. Used during
   * subscription teardown when the individual regionIds may not be readily available.
   *
   * @param consumerGroupId the consumer group ID
   * @param topicName the topic name
   */
  public void removeAllStatesForTopic(final String consumerGroupId, final String topicName) {
    final String topicFileKey = generateTopicFileKey(consumerGroupId, topicName);
    final Iterator<Map.Entry<String, CommitStateKey>> keyIterator =
        commitStateKeys.entrySet().iterator();
    while (keyIterator.hasNext()) {
      final Map.Entry<String, CommitStateKey> entry = keyIterator.next();
      if (entry.getValue().sameTopic(consumerGroupId, topicName)) {
        removeCommitState(entry.getKey());
        pendingInitialProgressKeys.remove(entry.getKey());
        configNodeProgressAvailableKeys.remove(entry.getKey());
        tailProposalInitializedKeys.remove(entry.getKey());
        explicitSeekResetKeys.remove(entry.getKey());
        pendingInitialBroadcastProgress.remove(entry.getKey());
        keyIterator.remove();
      }
    }
    synchronized (getTopicPersistLock(topicFileKey)) {
      deleteTopicProgressFiles(topicFileKey);
      topicProgressIndexes.remove(topicFileKey);
      recoveredTopicKeys.remove(topicFileKey);
    }
  }

  public void removeAllStatesForConsumerGroup(final String consumerGroupId) {
    recoverAllTopicStatesIfNeeded();
    final Set<String> topicNames = new HashSet<>();
    for (final CommitStateKey stateKey : commitStateKeys.values()) {
      if (Objects.equals(stateKey.consumerGroupId, consumerGroupId)) {
        topicNames.add(stateKey.topicName);
      }
    }
    for (final String topicName : topicNames) {
      removeAllStatesForTopic(consumerGroupId, topicName);
    }
  }

  public void removeAllStatesForRegion(final ConsensusGroupId regionId) {
    final String regionIdStr = regionId.toString();
    for (final PersistedStateKey stateKey : getPersistedStateKeys()) {
      if (Objects.equals(stateKey.regionId, regionIdStr)) {
        removeState(
            stateKey.consumerGroupId,
            stateKey.topicName,
            ConsensusGroupId.Factory.createFromString(stateKey.regionId));
      }
    }
    recoverAllTopicSearchIndexesIfNeeded();
    for (final String topicFileKey : new HashSet<>(topicInitialSearchIndexes.keySet())) {
      synchronized (getTopicPersistLock(topicFileKey)) {
        final Map<String, InitialSearchPosition> regionIndexes =
            topicInitialSearchIndexes.get(topicFileKey);
        final Set<String> pendingRegionIds = pendingTopicSearchIndexRegionIds.get(topicFileKey);
        final boolean removedRegionIndex =
            Objects.nonNull(regionIndexes) && Objects.nonNull(regionIndexes.remove(regionIdStr));
        final boolean removedPendingRegion =
            Objects.nonNull(pendingRegionIds) && pendingRegionIds.remove(regionIdStr);
        if (removedPendingRegion && pendingRegionIds.isEmpty()) {
          pendingTopicSearchIndexRegionIds.remove(topicFileKey);
          initializedTopicSearchIndexKeys.add(topicFileKey);
        }
        if (removedRegionIndex || removedPendingRegion) {
          try {
            persistTopicSearchIndexesUnderLock(topicFileKey);
          } catch (final IOException e) {
            LOGGER.warn(
                DataNodePipeMessages
                    .PIPE_LOG_FAILED_TO_REWRITE_CONSENSUS_SUBSCRIPTION_PROGRESS_FOR_CONSUMERGROUPID_8B230D50,
                decodeTopicFileKey(topicFileKey)[0],
                decodeTopicFileKey(topicFileKey)[1],
                e);
          }
        }
      }
    }
  }

  public List<PersistedStateKey> getPersistedStateKeys() {
    recoverAllTopicStatesIfNeeded();
    final List<PersistedStateKey> result = new java.util.ArrayList<>();
    for (final CommitStateKey stateKey : commitStateKeys.values()) {
      if (topicProgressIndexes
          .getOrDefault(stateKey.topicFileKey, Collections.emptyMap())
          .containsKey(stateKey.regionIdStr)) {
        result.add(
            new PersistedStateKey(
                stateKey.consumerGroupId, stateKey.topicName, stateKey.regionIdStr));
      }
    }
    return Collections.unmodifiableList(result);
  }

  public void resetState(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final RegionProgress regionProgress) {
    resetState(consumerGroupId, topicName, regionId, regionProgress, true);
  }

  RegionProgress resetState(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final RegionProgress regionProgress,
      final boolean explicitSeek) {
    return resetState(
        consumerGroupId, topicName, regionId, regionProgress, explicitSeek, ignored -> {});
  }

  RegionProgress resetState(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final RegionProgress regionProgress,
      final boolean explicitSeek,
      final Consumer<RegionProgress> afterReset) {
    return resetState(
        consumerGroupId, topicName, regionId, regionProgress, explicitSeek, afterReset, null);
  }

  RegionProgress resetState(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final RegionProgress regionProgress,
      final boolean explicitSeek,
      final Consumer<RegionProgress> afterReset,
      final Object owner) {
    final CommitStateKey stateKey =
        getCommitStateKey(consumerGroupId, topicName, regionId.toString());
    synchronized (getTopicPersistLock(stateKey.topicFileKey)) {
      final ConsensusSubscriptionCommitState state = commitStates.get(stateKey.encodedStateKey);
      if (state == null) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_CONSENSUSSUBSCRIPTIONCOMMITMANAGER_CANNOT_RESET_UNKNOWN_C469052F,
            consumerGroupId,
            topicName,
            regionId);
        final RegionProgress resetProgress = copyRegionProgress(regionProgress);
        afterReset.accept(resetProgress);
        return resetProgress;
      }
      RegionProgress resetProgress;
      if (explicitSeek) {
        // Broadcast tasks acquire these locks in this order before reading state. Keep the same
        // order here so a seek cannot deadlock with a task that is already preparing a broadcast.
        synchronized (state.broadcastLifecycleLock) {
          synchronized (lastBroadcastTime) {
            resetProgress =
                resetStateUnderLock(stateKey, state, regionProgress, true, afterReset, owner);
          }
        }
      } else {
        resetProgress =
            resetStateUnderLock(stateKey, state, regionProgress, false, afterReset, owner);
      }
      if (Objects.isNull(resetProgress)) {
        return null;
      }
      persistRegionProgress(stateKey, state);
      return resetProgress;
    }
  }

  private RegionProgress resetStateUnderLock(
      final CommitStateKey stateKey,
      final ConsensusSubscriptionCommitState state,
      final RegionProgress regionProgress,
      final boolean explicitSeek,
      final Consumer<RegionProgress> afterReset,
      final Object owner) {
    synchronized (state) {
      if (state.isSupersededTransientOwner(owner)) {
        return null;
      }
      if (Objects.nonNull(owner)) {
        state.claimTransientInFlightState(owner);
      }
      // Activation applies its seek asynchronously, after the authoritative refresh. Preserve
      // committed progress received since that refresh; only a user seek may rewind it.
      RegionProgress resetProgress =
          explicitSeek
              ? copyRegionProgress(regionProgress)
              : mergeRegionProgress(state.getCommittedRegionProgress(), regionProgress);
      state.resetForSeek(resetProgress);
      if (explicitSeek) {
        state.getProgress().advanceSeekEpoch();
        state.setAwaitingInitialConfigNodeProgress(false);
        pendingInitialBroadcastProgress.remove(stateKey.encodedStateKey);
        clearBroadcastStateUnderLock(stateKey.encodedStateKey);
        setExplicitSeekReset(stateKey.encodedStateKey, state, true);
        state.setEmptyReplayStartMode(true);
      }
      resetProgress = resetProgress.withSeekEpoch(state.getProgress().getSeekEpoch());
      afterReset.accept(resetProgress);
      return resetProgress;
    }
  }

  /** Persists all states. Should be called during graceful shutdown. */
  public void persistAll() {
    final Map<String, CommitStateKey> topicKeys = new LinkedHashMap<>();
    for (final Map.Entry<String, ConsensusSubscriptionCommitState> entry :
        commitStates.entrySet()) {
      final CommitStateKey stateKey = commitStateKeys.get(entry.getKey());
      if (Objects.nonNull(stateKey)) {
        topicKeys.putIfAbsent(stateKey.topicFileKey, stateKey);
      }
    }
    for (final CommitStateKey stateKey : topicKeys.values()) {
      rewriteTopicProgressFiles(stateKey);
    }
  }

  public Map<String, ByteBuffer> collectAllRegionProgress(final int dataNodeId) {
    return collectAllRegionProgress(dataNodeId, null, Collections.emptySet());
  }

  public Map<String, ByteBuffer> collectAllRegionProgress(
      final int dataNodeId,
      final String initialConsumerGroupId,
      final Set<String> initialTopicNames) {
    recoverAllTopicStatesIfNeeded();
    final Map<String, ByteBuffer> result = new ConcurrentHashMap<>();
    for (final Map.Entry<String, ConsensusSubscriptionCommitState> entry :
        commitStates.entrySet()) {
      final CommitStateKey stateKey = commitStateKeys.get(entry.getKey());
      if (Objects.isNull(stateKey)) {
        continue;
      }
      final ConsensusSubscriptionCommitState state = entry.getValue();
      RegionProgress regionProgress;
      synchronized (state) {
        regionProgress = state.getCommittedRegionProgress();
        if (Objects.equals(initialConsumerGroupId, stateKey.consumerGroupId)
            && initialTopicNames.contains(stateKey.topicName)) {
          final SubscriptionConsensusProgress progress = state.getProgress();
          if (regionProgress.getWriterPositions().isEmpty()
              && isInitialTailBoundaryEligible(progress)
              && progress.hasEmptyReplayStartAnchor()) {
            final WriterId localWriterId = new WriterId(stateKey.regionIdStr, dataNodeId);
            final WriterProgress localWriterProgress =
                progress
                    .getEmptyReplayStartRegionProgress()
                    .getWriterPositions()
                    .get(localWriterId);
            final long tailStartSearchIndex = progress.getEmptyReplayStartSearchIndex();
            if (Objects.nonNull(localWriterProgress)
                && tailStartSearchIndex >= 1L
                && localWriterProgress.getLocalSeq() < tailStartSearchIndex) {
              regionProgress =
                  new RegionProgress(Collections.singletonMap(localWriterId, localWriterProgress));
            }
          }
        }
      }
      final ByteBuffer serialized = serializeRegionProgress(regionProgress);
      if (Objects.nonNull(serialized)) {
        result.put(
            CommitProgressKeeper.generateKey(
                stateKey.consumerGroupId, stateKey.topicName, stateKey.regionIdStr, dataNodeId),
            serialized);
        if (CommitProgressKeeper.isLegacyKeyUnambiguous(
            stateKey.consumerGroupId, stateKey.topicName, stateKey.regionIdStr)) {
          result.put(
              CommitProgressKeeper.generateLegacyKey(
                  stateKey.consumerGroupId, stateKey.topicName, stateKey.regionIdStr, dataNodeId),
              serialized.duplicate());
        }
      }
    }
    return result;
  }

  private static boolean isInitialTailBoundaryEligible(
      final SubscriptionConsensusProgress progress) {
    return progress.hasEmptyReplayStartMode()
        && !progress.isEmptyReplayStartsFromBeginning()
        && !progress.isExplicitSeekReset()
        && progress.getSeekEpoch() == 0L;
  }

  // ======================== Progress Broadcast (Leader → Follower) ========================

  /**
   * Coalesces committed progress while throttling broadcasts. The latest ACK is sent even when no
   * further writes or ACKs arrive after the throttle window.
   */
  private void maybeBroadcast(
      final String key,
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final WriterProgress committedWriterProgress,
      final WriterId committedWriterId) {
    if (Objects.isNull(committedWriterId) || Objects.isNull(committedWriterProgress)) {
      return;
    }
    final String broadcastKey = buildBroadcastKey(key, committedWriterId);
    final ConsensusSubscriptionCommitState state = commitStates.get(key);
    if (Objects.isNull(state)) {
      return;
    }
    synchronized (lastBroadcastTime) {
      if (commitStates.get(key) != state) {
        return;
      }
      if (pendingBroadcasts.get(broadcastKey) == state) {
        return;
      }
      final Long last = lastBroadcastTime.get(broadcastKey);
      final long delay =
          Objects.isNull(last)
              ? 0L
              : Math.max(0L, MIN_BROADCAST_INTERVAL_MS - (broadcastClock.getAsLong() - last));
      pendingBroadcasts.put(broadcastKey, state);
      try {
        broadcastExecutor.schedule(
            () -> {
              synchronized (state.broadcastLifecycleLock) {
                final WriterProgress latestProgress;
                final long latestSeekEpoch;
                synchronized (lastBroadcastTime) {
                  if (!pendingBroadcasts.remove(broadcastKey, state)
                      || commitStates.get(key) != state) {
                    return;
                  }
                  lastBroadcastTime.put(broadcastKey, broadcastClock.getAsLong());
                  final RegionProgress latestRegionProgress = state.getCommittedRegionProgress();
                  latestProgress = latestRegionProgress.getWriterPositions().get(committedWriterId);
                  latestSeekEpoch = latestRegionProgress.getSeekEpoch();
                }
                if (Objects.nonNull(latestProgress)) {
                  doBroadcast(
                      consumerGroupId,
                      topicName,
                      regionId,
                      latestProgress,
                      committedWriterId,
                      latestSeekEpoch);
                }
              }
            },
            delay,
            TimeUnit.MILLISECONDS);
      } catch (final RuntimeException e) {
        pendingBroadcasts.remove(broadcastKey, state);
        throw e;
      }
    }
  }

  private void removeCommitState(final String stateKey) {
    while (true) {
      final ConsensusSubscriptionCommitState state = commitStates.get(stateKey);
      if (Objects.isNull(state)) {
        return;
      }
      synchronized (state.broadcastLifecycleLock) {
        synchronized (lastBroadcastTime) {
          if (commitStates.remove(stateKey, state)) {
            clearBroadcastStateUnderLock(stateKey);
            return;
          }
        }
      }
    }
  }

  private void replaceCommitState(
      final String stateKey, final ConsensusSubscriptionCommitState replacement) {
    while (true) {
      final ConsensusSubscriptionCommitState state = commitStates.get(stateKey);
      if (Objects.isNull(state)) {
        if (Objects.isNull(commitStates.putIfAbsent(stateKey, replacement))) {
          return;
        }
        continue;
      }
      synchronized (state.broadcastLifecycleLock) {
        synchronized (lastBroadcastTime) {
          if (commitStates.replace(stateKey, state, replacement)) {
            clearBroadcastStateUnderLock(stateKey);
            return;
          }
        }
      }
    }
  }

  /** Clears scheduled work and throttle history for one subscription state generation. */
  private void clearBroadcastStateUnderLock(final String stateKey) {
    final String broadcastKeyPrefix = stateKey + KEY_SEPARATOR;
    pendingBroadcasts.keySet().removeIf(key -> key.startsWith(broadcastKeyPrefix));
    lastBroadcastTime.keySet().removeIf(key -> key.startsWith(broadcastKeyPrefix));
  }

  /**
   * Sends committed progress to all follower replicas of the given region. Uses the partition cache
   * to discover replica endpoints and skips the local DataNode.
   */
  void doBroadcast(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final WriterProgress writerProgress,
      final WriterId writerId) {
    doBroadcast(
        consumerGroupId,
        topicName,
        regionId,
        writerProgress,
        writerId,
        RegionProgress.UNKNOWN_SEEK_EPOCH);
  }

  void doBroadcast(
      final String consumerGroupId,
      final String topicName,
      final ConsensusGroupId regionId,
      final WriterProgress writerProgress,
      final WriterId writerId,
      final long seekEpoch) {
    final int localDataNodeId = IoTDBDescriptor.getInstance().getConfig().getDataNodeId();
    try {
      final List<TRegionReplicaSet> replicaSets =
          ClusterPartitionFetcher.getInstance()
              .getRegionReplicaSet(
                  Collections.singletonList(regionId.convertToTConsensusGroupId()));
      if (replicaSets.isEmpty()) {
        return;
      }
      final String regionIdStr = regionId.toString();
      final int writerNodeId =
          Objects.nonNull(writerId) && writerId.getNodeId() >= 0 ? writerId.getNodeId() : -1;
      final TSyncSubscriptionProgressReq req =
          new TSyncSubscriptionProgressReq(
              consumerGroupId,
              topicName,
              regionIdStr,
              Objects.nonNull(writerProgress) ? writerProgress.getPhysicalTime() : 0L,
              writerNodeId,
              Objects.nonNull(writerProgress) ? writerProgress.getLocalSeq() : -1L);
      if (seekEpoch != RegionProgress.UNKNOWN_SEEK_EPOCH) {
        req.setSeekEpoch(seekEpoch);
      }

      for (final TDataNodeLocation location : replicaSets.get(0).getDataNodeLocations()) {
        if (location.getDataNodeId() == localDataNodeId) {
          continue; // skip self
        }
        final TEndPoint endpoint = location.getInternalEndPoint();
        try (final SyncDataNodeInternalServiceClient client =
            SYNC_DN_CLIENT_MANAGER.borrowClient(endpoint)) {
          client.syncSubscriptionProgress(req);
        } catch (final ClientManagerException | TException e) {
          LOGGER.debug(
              DataNodePipeMessages
                  .PIPE_LOG_FAILED_TO_BROADCAST_SUBSCRIPTION_PROGRESS_TO_DATANODE_AT_7024F5B2,
              location.getDataNodeId(),
              endpoint,
              e.getMessage());
        }
      }
    } catch (final Exception e) {
      LOGGER.debug(
          DataNodePipeMessages
              .PIPE_LOG_FAILED_TO_BROADCAST_SUBSCRIPTION_PROGRESS_FOR_REGION_DE9074BD,
          regionId,
          e.getMessage());
    }
  }

  /**
   * Receives a committed progress broadcast from another DataNode (Leader). Updates local state if
   * the broadcast progress is ahead of the current local progress.
   */
  public void receiveProgressBroadcast(
      final String consumerGroupId,
      final String topicName,
      final String regionIdStr,
      final long physicalTime,
      final int writerNodeId,
      final long localSeq) {
    receiveProgressBroadcast(
        consumerGroupId,
        topicName,
        regionIdStr,
        physicalTime,
        writerNodeId,
        localSeq,
        RegionProgress.UNKNOWN_SEEK_EPOCH);
  }

  public void receiveProgressBroadcast(
      final String consumerGroupId,
      final String topicName,
      final String regionIdStr,
      final long physicalTime,
      final int writerNodeId,
      final long localSeq,
      final long seekEpoch) {
    receiveProgressBroadcast(
        consumerGroupId,
        topicName,
        regionIdStr,
        buildWriterId(regionIdStr, writerNodeId),
        new WriterProgress(physicalTime, localSeq),
        seekEpoch);
  }

  public void receiveProgressBroadcast(
      final String consumerGroupId,
      final String topicName,
      final String regionIdStr,
      final WriterId writerId,
      final WriterProgress writerProgress) {
    receiveProgressBroadcast(
        consumerGroupId,
        topicName,
        regionIdStr,
        writerId,
        writerProgress,
        RegionProgress.UNKNOWN_SEEK_EPOCH);
  }

  public void receiveProgressBroadcast(
      final String consumerGroupId,
      final String topicName,
      final String regionIdStr,
      final WriterId writerId,
      final WriterProgress writerProgress,
      final long seekEpoch) {
    if (Objects.isNull(writerId) || Objects.isNull(writerProgress)) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSSUBSCRIPTIONCOMMITMANAGER_IGNORE_BROADCAST_WITHOUT_211DE477,
          consumerGroupId,
          topicName,
          regionIdStr,
          writerId,
          writerProgress);
      return;
    }
    final CommitStateKey stateKey = getCommitStateKey(consumerGroupId, topicName, regionIdStr);
    recoverTopicStatesIfNeeded(stateKey);
    ConsensusSubscriptionCommitState state = commitStates.get(stateKey.encodedStateKey);
    boolean createdState = false;
    if (Objects.isNull(state)) {
      final ConsensusSubscriptionCommitState newState =
          new ConsensusSubscriptionCommitState(regionIdStr, new SubscriptionConsensusProgress());
      final ConsensusSubscriptionCommitState existingState =
          commitStates.putIfAbsent(stateKey.encodedStateKey, newState);
      state = Objects.nonNull(existingState) ? existingState : newState;
      createdState = Objects.isNull(existingState);
    }
    synchronized (state) {
      state.updateFromBroadcast(writerId, writerProgress, seekEpoch);
      final long localSeekEpoch = state.getProgress().getSeekEpoch();
      if (RegionProgress.normalizeSeekEpoch(seekEpoch) >= localSeekEpoch) {
        recordPendingInitialBroadcastProgress(
            stateKey.encodedStateKey, writerId, writerProgress, localSeekEpoch);
      }
    }
    // A newly observed region must be durable immediately. Subsequent broadcasts use the configured
    // persistence throttle.
    if (createdState) {
      persistRegionProgress(stateKey, state);
    } else {
      persistProgressIfNeeded(stateKey, state);
    }
    LOGGER.debug(
        DataNodePipeMessages
            .PIPE_LOG_RECEIVED_SUBSCRIPTION_PROGRESS_BROADCAST_CONSUMERGROUPID_CDAEF839,
        consumerGroupId,
        topicName,
        regionIdStr,
        writerProgress != null ? writerProgress.getPhysicalTime() : 0L,
        writerProgress != null ? writerProgress.getLocalSeq() : -1L);
  }

  // ======================== Helper Methods ========================

  // Used for encoded topic file keys and writer-scoped broadcast throttle keys.
  private static final String KEY_SEPARATOR = "##";

  private String generateKey(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    return generateKey(consumerGroupId, topicName, regionId.toString());
  }

  private String generateKey(
      final String consumerGroupId, final String topicName, final String regionIdStr) {
    return CommitProgressKeeper.generateRegionKey(consumerGroupId, topicName, regionIdStr);
  }

  private CommitStateKey getCommitStateKey(
      final String consumerGroupId, final String topicName, final String regionIdStr) {
    final String stateKey = generateKey(consumerGroupId, topicName, regionIdStr);
    return commitStateKeys.computeIfAbsent(
        stateKey,
        ignored ->
            new CommitStateKey(
                consumerGroupId,
                topicName,
                regionIdStr,
                stateKey,
                generateTopicFileKey(consumerGroupId, topicName)));
  }

  private String generateTopicFileKey(final String consumerGroupId, final String topicName) {
    return encodeFileNameComponent(consumerGroupId)
        + KEY_SEPARATOR
        + encodeFileNameComponent(topicName);
  }

  private static String encodeFileNameComponent(final String value) {
    return Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(String.valueOf(value).getBytes(StandardCharsets.UTF_8));
  }

  private static String decodeFileNameComponent(final String value) {
    switch (value.length() & 3) {
      case 0:
        return new String(Base64.getUrlDecoder().decode(value), StandardCharsets.UTF_8);
      case 2:
        return new String(Base64.getUrlDecoder().decode(value + "=="), StandardCharsets.UTF_8);
      case 3:
        return new String(Base64.getUrlDecoder().decode(value + "="), StandardCharsets.UTF_8);
      default:
        throw new IllegalArgumentException(
            DataNodePipeMessages.PIPE_EXCEPTION_INVALID_BASE64_URL_COMPONENT_LENGTH_F1F1B6BA);
    }
  }

  private static String[] decodeTopicFileKey(final String topicFileKey) {
    final int separatorIndex = topicFileKey.indexOf(KEY_SEPARATOR);
    if (separatorIndex < 0) {
      return null;
    }
    try {
      return new String[] {
        decodeFileNameComponent(topicFileKey.substring(0, separatorIndex)),
        decodeFileNameComponent(topicFileKey.substring(separatorIndex + KEY_SEPARATOR.length()))
      };
    } catch (final IllegalArgumentException e) {
      return null;
    }
  }

  private Object getTopicPersistLock(final String topicFileKey) {
    return topicPersistLocks.computeIfAbsent(topicFileKey, ignored -> new Object());
  }

  private File getMetaFile(final String topicFileKey) {
    return new File(persistDir, PROGRESS_FILE_PREFIX + topicFileKey + PROGRESS_META_FILE_SUFFIX);
  }

  private File getLegacyIndexFile(final String topicFileKey) {
    return new File(
        persistDir, PROGRESS_FILE_PREFIX + topicFileKey + LEGACY_PROGRESS_INDEX_FILE_SUFFIX);
  }

  private File getStartIndexFile(final String topicFileKey) {
    // The key is base64url(consumerGroupId)##base64url(topicName), without padding.
    return new File(persistDir, START_INDEX_FILE_PREFIX + topicFileKey + START_INDEX_FILE_SUFFIX);
  }

  private void recoverAllTopicStatesIfNeeded() {
    final File dir = new File(persistDir);
    final File[] metaFiles =
        dir.listFiles(
            (ignored, name) ->
                name.startsWith(PROGRESS_FILE_PREFIX) && name.endsWith(PROGRESS_META_FILE_SUFFIX));
    if (Objects.isNull(metaFiles)) {
      return;
    }
    for (final File metaFile : metaFiles) {
      final String topicFileKey = extractTopicFileKey(metaFile.getName());
      if (Objects.isNull(topicFileKey) || recoveredTopicKeys.contains(topicFileKey)) {
        continue;
      }
      final String[] decodedTopicKey = decodeTopicFileKey(topicFileKey);
      if (Objects.isNull(decodedTopicKey)) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_SKIP_MALFORMED_CONSENSUS_SUBSCRIPTION_PROGRESS_FILE_NAME_BB4D75F0,
            metaFile.getName());
        continue;
      }
      recoverTopicStatesIfNeeded(topicFileKey, decodedTopicKey[0], decodedTopicKey[1]);
    }
  }

  private void recoverAllTopicSearchIndexesIfNeeded() {
    final File dir = new File(persistDir);
    final File[] startIndexFiles =
        dir.listFiles(
            (ignored, name) ->
                name.startsWith(START_INDEX_FILE_PREFIX) && name.endsWith(START_INDEX_FILE_SUFFIX));
    if (Objects.isNull(startIndexFiles)) {
      return;
    }
    for (final File startIndexFile : startIndexFiles) {
      final String topicFileKey =
          startIndexFile
              .getName()
              .substring(
                  START_INDEX_FILE_PREFIX.length(),
                  startIndexFile.getName().length() - START_INDEX_FILE_SUFFIX.length());
      if (recoveredTopicSearchIndexKeys.contains(topicFileKey)) {
        continue;
      }
      final String[] decodedTopicKey = decodeTopicFileKey(topicFileKey);
      if (Objects.isNull(decodedTopicKey)) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_SKIP_MALFORMED_CONSENSUS_SUBSCRIPTION_PROGRESS_FILE_NAME_BB4D75F0,
            startIndexFile.getName());
        continue;
      }
      recoverTopicSearchIndexesIfNeeded(topicFileKey, decodedTopicKey[0], decodedTopicKey[1]);
    }
  }

  private void recoverTopicSearchIndexesIfNeeded(
      final String topicFileKey, final String consumerGroupId, final String topicName) {
    if (recoveredTopicSearchIndexKeys.contains(topicFileKey)) {
      return;
    }
    synchronized (getTopicPersistLock(topicFileKey)) {
      if (recoveredTopicSearchIndexKeys.contains(topicFileKey)) {
        return;
      }
      try {
        final TopicStartIndexSnapshot snapshot = readTopicStartIndexSnapshot(topicFileKey);
        topicInitialSearchIndexes.put(topicFileKey, snapshot.regionIndexes);
        if (!snapshot.pendingRegionIds.isEmpty()) {
          pendingTopicSearchIndexRegionIds.put(topicFileKey, snapshot.pendingRegionIds);
        }
        if (snapshot.initialized) {
          initializedTopicSearchIndexKeys.add(topicFileKey);
        }
      } catch (final IOException e) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_FAILED_TO_RECOVER_CONSENSUS_SUBSCRIPTION_PROGRESS_FOR_CONSUMERGROUPID_DF30716B,
            consumerGroupId,
            topicName,
            e);
        topicInitialSearchIndexes.put(topicFileKey, new LinkedHashMap<>());
        pendingTopicSearchIndexRegionIds.remove(topicFileKey);
      } finally {
        recoveredTopicSearchIndexKeys.add(topicFileKey);
      }
    }
  }

  private TopicStartIndexSnapshot readTopicStartIndexSnapshot(final String topicFileKey)
      throws IOException {
    final File startIndexFile = getStartIndexFile(topicFileKey);
    if (!startIndexFile.exists()) {
      return TopicStartIndexSnapshot.empty();
    }
    try {
      final ByteBuffer buffer = ByteBuffer.wrap(Files.readAllBytes(startIndexFile.toPath()));
      final int version = ReadWriteIOUtils.readInt(buffer);
      if (version != START_INDEX_FILE_VERSION) {
        throw new IOException(
            String.format(
                DataNodeMiscMessages.SUBSCRIPTION_UNSUPPORTED_CONSENSUS_PROGRESS_FILE_VERSION_FMT,
                version));
      }
      final int initialized = ReadWriteIOUtils.readInt(buffer);
      final int regionCount = ReadWriteIOUtils.readInt(buffer);
      if ((initialized != 0 && initialized != 1) || regionCount < 0) {
        throw new IOException(
            String.format(
                DataNodePipeMessages
                    .PIPE_EXCEPTION_MALFORMED_CONSENSUS_SUBSCRIPTION_PROGRESS_FILE_S_83042847,
                startIndexFile));
      }
      final Map<String, InitialSearchPosition> regionIndexes = new LinkedHashMap<>();
      for (int i = 0; i < regionCount; i++) {
        final String regionId = ReadWriteIOUtils.readString(buffer);
        final long searchIndex = ReadWriteIOUtils.readLong(buffer);
        final int startFromBeginning = ReadWriteIOUtils.readInt(buffer);
        if (Objects.isNull(regionId)
            || regionId.isEmpty()
            || searchIndex < FIRST_CONSENSUS_SEARCH_INDEX
            || (startFromBeginning != 0 && startFromBeginning != 1)
            || regionIndexes.put(
                    regionId, new InitialSearchPosition(searchIndex, startFromBeginning == 1))
                != null) {
          throw new IOException(
              String.format(
                  DataNodePipeMessages
                      .PIPE_EXCEPTION_MALFORMED_CONSENSUS_SUBSCRIPTION_PROGRESS_FILE_S_83042847,
                  startIndexFile));
        }
      }
      final int pendingRegionCount = ReadWriteIOUtils.readInt(buffer);
      if (pendingRegionCount < 0) {
        throw new IOException(
            String.format(
                DataNodePipeMessages
                    .PIPE_EXCEPTION_MALFORMED_CONSENSUS_SUBSCRIPTION_PROGRESS_FILE_S_83042847,
                startIndexFile));
      }
      final Set<String> pendingRegionIds = new LinkedHashSet<>();
      for (int i = 0; i < pendingRegionCount; i++) {
        final String regionId = ReadWriteIOUtils.readString(buffer);
        if (Objects.isNull(regionId)
            || regionId.isEmpty()
            || regionIndexes.containsKey(regionId)
            || !pendingRegionIds.add(regionId)) {
          throw new IOException(
              String.format(
                  DataNodePipeMessages
                      .PIPE_EXCEPTION_MALFORMED_CONSENSUS_SUBSCRIPTION_PROGRESS_FILE_S_83042847,
                  startIndexFile));
        }
      }
      if (initialized == 1 && !pendingRegionIds.isEmpty()) {
        throw new IOException(
            String.format(
                DataNodePipeMessages
                    .PIPE_EXCEPTION_MALFORMED_CONSENSUS_SUBSCRIPTION_PROGRESS_FILE_S_83042847,
                startIndexFile));
      }
      if (buffer.hasRemaining()) {
        throw new IOException(
            String.format(
                DataNodePipeMessages
                    .PIPE_EXCEPTION_MALFORMED_CONSENSUS_SUBSCRIPTION_PROGRESS_FILE_S_83042847,
                startIndexFile));
      }
      return new TopicStartIndexSnapshot(initialized == 1, regionIndexes, pendingRegionIds);
    } catch (final RuntimeException e) {
      throw new IOException(
          String.format(
              DataNodePipeMessages
                  .PIPE_EXCEPTION_MALFORMED_CONSENSUS_SUBSCRIPTION_PROGRESS_FILE_S_83042847,
              startIndexFile),
          e);
    }
  }

  private void persistTopicSearchIndexesUnderLock(final String topicFileKey) throws IOException {
    final Map<String, InitialSearchPosition> regionIndexes =
        topicInitialSearchIndexes.getOrDefault(topicFileKey, Collections.emptyMap());
    final Set<String> pendingRegionIds =
        pendingTopicSearchIndexRegionIds.getOrDefault(topicFileKey, Collections.emptySet());
    final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (final DataOutputStream output = new DataOutputStream(bytes)) {
      ReadWriteIOUtils.write(START_INDEX_FILE_VERSION, output);
      ReadWriteIOUtils.write(
          initializedTopicSearchIndexKeys.contains(topicFileKey) ? 1 : 0, output);
      ReadWriteIOUtils.write(regionIndexes.size(), output);
      for (final Map.Entry<String, InitialSearchPosition> entry :
          new TreeMap<>(regionIndexes).entrySet()) {
        ReadWriteIOUtils.write(entry.getKey(), output);
        ReadWriteIOUtils.write(entry.getValue().searchIndex, output);
        ReadWriteIOUtils.write(
            entry.getValue().startFromBeginningWhenProgressIsAbsent ? 1 : 0, output);
      }
      ReadWriteIOUtils.write(pendingRegionIds.size(), output);
      for (final String regionId : new TreeSet<>(pendingRegionIds)) {
        ReadWriteIOUtils.write(regionId, output);
      }
      writeFileAtomically(getStartIndexFile(topicFileKey), bytes.toByteArray());
      recoveredTopicSearchIndexKeys.add(topicFileKey);
    }
  }

  private void removeTopicStartIndexes(final String topicFileKey) {
    synchronized (getTopicPersistLock(topicFileKey)) {
      deleteFileIfExists(getStartIndexFile(topicFileKey));
      topicInitialSearchIndexes.remove(topicFileKey);
      initializedTopicSearchIndexKeys.remove(topicFileKey);
      pendingTopicSearchIndexRegionIds.remove(topicFileKey);
      recoveredTopicSearchIndexKeys.remove(topicFileKey);
    }
  }

  private String extractTopicFileKey(final String metaFileName) {
    if (!metaFileName.startsWith(PROGRESS_FILE_PREFIX)
        || !metaFileName.endsWith(PROGRESS_META_FILE_SUFFIX)) {
      return null;
    }
    return metaFileName.substring(
        PROGRESS_FILE_PREFIX.length(), metaFileName.length() - PROGRESS_META_FILE_SUFFIX.length());
  }

  private void recoverTopicStatesIfNeeded(final CommitStateKey stateKey) {
    recoverTopicStatesIfNeeded(stateKey.topicFileKey, stateKey.consumerGroupId, stateKey.topicName);
  }

  private void recoverTopicStatesIfNeeded(
      final String topicFileKey, final String consumerGroupId, final String topicName) {
    if (recoveredTopicKeys.contains(topicFileKey)) {
      return;
    }
    synchronized (getTopicPersistLock(topicFileKey)) {
      if (recoveredTopicKeys.contains(topicFileKey)) {
        return;
      }
      try {
        final TopicProgressSnapshot snapshot = readTopicProgressSnapshot(topicFileKey);
        for (final Map.Entry<String, ConsensusSubscriptionCommitState> entry :
            snapshot.states.entrySet()) {
          final CommitStateKey recoveredStateKey =
              getCommitStateKey(consumerGroupId, topicName, entry.getKey());
          commitStates.putIfAbsent(recoveredStateKey.encodedStateKey, entry.getValue());
          final SubscriptionConsensusProgress progress =
              commitStates.get(recoveredStateKey.encodedStateKey).getProgress();
          if (progress.isExplicitSeekReset()) {
            explicitSeekResetKeys.add(recoveredStateKey.encodedStateKey);
          }
        }
        topicProgressIndexes.put(topicFileKey, snapshot.indexEntries);
      } catch (final IOException e) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_FAILED_TO_RECOVER_CONSENSUS_SUBSCRIPTION_PROGRESS_FOR_CONSUMERGROUPID_DF30716B,
            consumerGroupId,
            topicName,
            e);
        topicProgressIndexes.put(topicFileKey, Collections.emptyMap());
      } finally {
        recoveredTopicKeys.add(topicFileKey);
      }
    }
  }

  // Recovery reads .meta sequentially and rebuilds the runtime offset index.
  private TopicProgressSnapshot readTopicProgressSnapshot(final String topicFileKey)
      throws IOException {
    final File metaFile = getMetaFile(topicFileKey);
    if (!metaFile.exists()) {
      return TopicProgressSnapshot.empty();
    }
    try {
      final ByteBuffer buffer = ByteBuffer.wrap(Files.readAllBytes(metaFile.toPath()));
      final int version = ReadWriteIOUtils.readInt(buffer);
      if (version != TOPIC_PROGRESS_FILE_VERSION) {
        throw new IOException(
            String.format(
                DataNodeMiscMessages.SUBSCRIPTION_UNSUPPORTED_CONSENSUS_PROGRESS_FILE_VERSION_FMT,
                version));
      }
      final int regionCount = ReadWriteIOUtils.readInt(buffer);
      if (regionCount < 0) {
        throw new IOException(
            String.format(
                DataNodePipeMessages
                    .PIPE_EXCEPTION_INVALID_CONSENSUS_SUBSCRIPTION_PROGRESS_REGION_COUNT_S_7CE4FD8E,
                regionCount));
      }
      final Map<String, ConsensusSubscriptionCommitState> states = new LinkedHashMap<>();
      final Map<String, ProgressIndexEntry> indexEntries = new LinkedHashMap<>();
      for (int i = 0; i < regionCount; i++) {
        final String regionId = ReadWriteIOUtils.readString(buffer);
        final int payloadLength = ReadWriteIOUtils.readInt(buffer);
        if (payloadLength < 0 || payloadLength > buffer.remaining()) {
          throw new IOException(
              String.format(
                  DataNodePipeMessages
                      .PIPE_EXCEPTION_INVALID_CONSENSUS_SUBSCRIPTION_PROGRESS_PAYLOAD_LENGTH_S_8C145986,
                  payloadLength));
        }
        final long payloadOffset = buffer.position();
        final byte[] payload = new byte[payloadLength];
        buffer.get(payload);
        states.put(
            regionId,
            ConsensusSubscriptionCommitState.deserialize(regionId, ByteBuffer.wrap(payload)));
        indexEntries.put(regionId, new ProgressIndexEntry(payloadOffset, payloadLength));
      }
      return new TopicProgressSnapshot(states, indexEntries);
    } catch (final RuntimeException e) {
      throw new IOException(
          String.format(
              DataNodePipeMessages
                  .PIPE_EXCEPTION_MALFORMED_CONSENSUS_SUBSCRIPTION_PROGRESS_FILE_S_83042847,
              metaFile),
          e);
    }
  }

  private void deleteTopicProgressFiles(final String topicFileKey) {
    deleteFileIfExists(getMetaFile(topicFileKey));
    deleteFileIfExists(getLegacyIndexFile(topicFileKey));
    deleteFileIfExists(
        new File(getMetaFile(topicFileKey).getAbsolutePath() + PROGRESS_TMP_FILE_SUFFIX));
    deleteFileIfExists(
        new File(getLegacyIndexFile(topicFileKey).getAbsolutePath() + PROGRESS_TMP_FILE_SUFFIX));
  }

  private static void deleteFileIfExists(final File file) {
    if (file.exists() && !org.apache.iotdb.commons.utils.FileUtils.deleteFileIfExist(file)) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_FAILED_TO_DELETE_CONSENSUS_SUBSCRIPTION_PROGRESS_FILE_51C57096,
          file);
    }
  }

  private static WriterId buildWriterId(final String regionIdStr, final int writerNodeId) {
    return writerNodeId >= 0 ? new WriterId(regionIdStr, writerNodeId) : null;
  }

  static String buildBroadcastKey(final String key, final WriterId writerId) {
    return key + KEY_SEPARATOR + (Objects.nonNull(writerId) ? writerId.getNodeId() : -1);
  }

  private byte[] serializeCommitState(final ConsensusSubscriptionCommitState state)
      throws IOException {
    try (final ByteArrayOutputStream baos = new ByteArrayOutputStream();
        final DataOutputStream dos = new DataOutputStream(baos)) {
      state.serialize(dos);
      return baos.toByteArray();
    }
  }

  private void persistProgressIfNeeded(
      final CommitStateKey stateKey, final ConsensusSubscriptionCommitState state) {
    final int interval =
        SubscriptionConfig.getInstance().getSubscriptionConsensusCommitPersistInterval();
    if (interval > 0 && state.getProgress().getPersistenceThrottleCounter() % interval == 0) {
      persistRegionProgress(stateKey, state);
    }
  }

  private void persistRegionProgress(
      final CommitStateKey stateKey, final ConsensusSubscriptionCommitState state) {
    recoverTopicStatesIfNeeded(stateKey);
    synchronized (getTopicPersistLock(stateKey.topicFileKey)) {
      try {
        final byte[] payload = serializeCommitState(state);
        final Map<String, ProgressIndexEntry> indexEntries =
            topicProgressIndexes.getOrDefault(stateKey.topicFileKey, Collections.emptyMap());
        final ProgressIndexEntry indexEntry = indexEntries.get(stateKey.regionIdStr);
        final File metaFile = getMetaFile(stateKey.topicFileKey);
        if (Objects.nonNull(indexEntry)
            && indexEntry.payloadLength == payload.length
            && metaFile.exists()
            && metaFile.length() >= indexEntry.payloadOffset + indexEntry.payloadLength) {
          overwriteRegionPayload(metaFile, indexEntry.payloadOffset, payload);
          return;
        }
        rewriteTopicProgressFilesUnderLock(stateKey);
      } catch (final IOException e) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_FAILED_TO_PERSIST_CONSENSUS_SUBSCRIPTION_PROGRESS_FOR_CONSUMERGROUPID_4EA71236,
            stateKey.consumerGroupId,
            stateKey.topicName,
            stateKey.regionIdStr,
            e);
      }
    }
  }

  private void overwriteRegionPayload(
      final File metaFile, final long payloadOffset, final byte[] payload) throws IOException {
    try (final FileChannel channel =
        FileChannel.open(metaFile.toPath(), StandardOpenOption.WRITE)) {
      channel.position(payloadOffset);
      final ByteBuffer payloadBuffer = ByteBuffer.wrap(payload);
      while (payloadBuffer.hasRemaining()) {
        channel.write(payloadBuffer);
      }
      if (SubscriptionConfig.getInstance().isSubscriptionConsensusCommitFsyncEnabled()) {
        channel.force(true);
      }
    }
  }

  private void rewriteTopicProgressFiles(final CommitStateKey stateKey) {
    synchronized (getTopicPersistLock(stateKey.topicFileKey)) {
      try {
        rewriteTopicProgressFilesUnderLock(stateKey);
      } catch (final IOException e) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_FAILED_TO_REWRITE_CONSENSUS_SUBSCRIPTION_PROGRESS_FOR_CONSUMERGROUPID_8B230D50,
            stateKey.consumerGroupId,
            stateKey.topicName,
            e);
      }
    }
  }

  private void rewriteTopicProgressFilesUnderLock(final CommitStateKey stateKey)
      throws IOException {
    final Map<String, ConsensusSubscriptionCommitState> topicStates =
        collectTopicStates(stateKey.topicFileKey);
    if (topicStates.isEmpty()) {
      deleteTopicProgressFiles(stateKey.topicFileKey);
      topicProgressIndexes.remove(stateKey.topicFileKey);
      return;
    }

    final ByteArrayOutputStream metaBytes = new ByteArrayOutputStream();
    final Map<String, ProgressIndexEntry> indexEntries = new LinkedHashMap<>();
    try (final DataOutputStream metaStream = new DataOutputStream(metaBytes)) {
      ReadWriteIOUtils.write(TOPIC_PROGRESS_FILE_VERSION, metaStream);
      ReadWriteIOUtils.write(topicStates.size(), metaStream);
      for (final Map.Entry<String, ConsensusSubscriptionCommitState> entry :
          topicStates.entrySet()) {
        final byte[] payload = serializeCommitState(entry.getValue());
        ReadWriteIOUtils.write(entry.getKey(), metaStream);
        ReadWriteIOUtils.write(payload.length, metaStream);
        final long payloadOffset = metaBytes.size();
        metaStream.write(payload);
        final ProgressIndexEntry indexEntry = new ProgressIndexEntry(payloadOffset, payload.length);
        indexEntries.put(entry.getKey(), indexEntry);
      }
    }
    writeFileAtomically(getMetaFile(stateKey.topicFileKey), metaBytes.toByteArray());
    topicProgressIndexes.put(stateKey.topicFileKey, indexEntries);
    recoveredTopicKeys.add(stateKey.topicFileKey);
  }

  private Map<String, ConsensusSubscriptionCommitState> collectTopicStates(
      final String topicFileKey) {
    final Map<String, ConsensusSubscriptionCommitState> topicStates = new TreeMap<>();
    for (final Map.Entry<String, CommitStateKey> entry : commitStateKeys.entrySet()) {
      final CommitStateKey candidate = entry.getValue();
      if (!candidate.topicFileKey.equals(topicFileKey)) {
        continue;
      }
      final ConsensusSubscriptionCommitState state = commitStates.get(entry.getKey());
      if (Objects.nonNull(state)) {
        topicStates.put(candidate.regionIdStr, state);
      }
    }
    return topicStates;
  }

  private void writeFileAtomically(final File targetFile, final byte[] bytes) throws IOException {
    final File parent = targetFile.getParentFile();
    if (Objects.nonNull(parent) && !parent.exists()) {
      parent.mkdirs();
    }
    final File tmpFile = new File(targetFile.getAbsolutePath() + PROGRESS_TMP_FILE_SUFFIX);
    try (final FileOutputStream fos = new FileOutputStream(tmpFile)) {
      fos.write(bytes);
      fos.flush();
      if (SubscriptionConfig.getInstance().isSubscriptionConsensusCommitFsyncEnabled()) {
        fos.getFD().sync();
      }
    }
    try {
      Files.move(
          tmpFile.toPath(),
          targetFile.toPath(),
          StandardCopyOption.REPLACE_EXISTING,
          StandardCopyOption.ATOMIC_MOVE);
    } catch (final AtomicMoveNotSupportedException e) {
      try {
        Files.move(tmpFile.toPath(), targetFile.toPath(), StandardCopyOption.REPLACE_EXISTING);
      } catch (final IOException fallbackException) {
        deleteFileIfExists(tmpFile);
        throw fallbackException;
      }
    } catch (final IOException e) {
      deleteFileIfExists(tmpFile);
      throw e;
    }
  }

  private ConfigNodeProgressQueryResult queryCommitProgressFromConfigNode(
      final String consumerGroupId, final String topicName, final ConsensusGroupId regionId) {
    try (final ConfigNodeClient configNodeClient =
        CONFIG_NODE_CLIENT_MANAGER.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      final TGetCommitProgressReq req =
          new TGetCommitProgressReq(
              consumerGroupId,
              topicName,
              regionId.getId(),
              IoTDBDescriptor.getInstance().getConfig().getDataNodeId());
      final TGetCommitProgressResp resp = configNodeClient.getCommitProgress(req);
      if (resp.status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_CONSENSUSSUBSCRIPTIONCOMMITMANAGER_FAILED_TO_QUERY_COMMIT_31E47F21,
            consumerGroupId,
            topicName,
            regionId,
            resp.status);
        return ConfigNodeProgressQueryResult.unavailable();
      }
      if (resp.isSetCommittedRegionProgress()) {
        final RegionProgress committedRegionProgress =
            deserializeRegionProgress(
                ByteBuffer.wrap(resp.getCommittedRegionProgress()).asReadOnlyBuffer());
        final RegionProgress availableProgress =
            Objects.nonNull(committedRegionProgress)
                ? committedRegionProgress
                : new RegionProgress(Collections.emptyMap());
        if (!availableProgress.getWriterPositions().isEmpty()) {
          LOGGER.info(
              DataNodePipeMessages
                  .PIPE_LOG_CONSENSUSSUBSCRIPTIONCOMMITMANAGER_RECOVERED_COMMITTEDREGIONPROGRESS_F6B92C6B,
              availableProgress,
              consumerGroupId,
              topicName,
              regionId);
        }
        return ConfigNodeProgressQueryResult.available(availableProgress);
      }
      return ConfigNodeProgressQueryResult.absent();
    } catch (final ClientManagerException | TException | RuntimeException e) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSSUBSCRIPTIONCOMMITMANAGER_FAILED_TO_QUERY_COMMIT_16CFDCD9,
          consumerGroupId,
          topicName,
          regionId,
          e);
      return ConfigNodeProgressQueryResult.unavailable();
    }
  }

  private static ByteBuffer serializeRegionProgress(final RegionProgress regionProgress) {
    if (Objects.isNull(regionProgress)) {
      return null;
    }
    try (final PublicBAOS baos = new PublicBAOS();
        final DataOutputStream dos = new DataOutputStream(baos)) {
      regionProgress.serialize(dos);
      return ByteBuffer.wrap(baos.getBuf(), 0, baos.size());
    } catch (final IOException e) {
      LOGGER.warn(
          DataNodePipeMessages.PIPE_LOG_FAILED_TO_SERIALIZE_COMMITTED_REGION_PROGRESS_0D8D2129,
          regionProgress,
          e);
      return null;
    }
  }

  private static RegionProgress deserializeRegionProgress(final ByteBuffer buffer) {
    if (Objects.isNull(buffer)) {
      return null;
    }
    final ByteBuffer duplicate = buffer.asReadOnlyBuffer();
    duplicate.rewind();
    return RegionProgress.deserialize(duplicate);
  }

  private static RegionProgress copyRegionProgress(final RegionProgress regionProgress) {
    if (Objects.isNull(regionProgress)) {
      return new RegionProgress(Collections.emptyMap());
    }
    return new RegionProgress(new LinkedHashMap<>(regionProgress.getWriterPositions()))
        .withSeekEpoch(regionProgress.getSeekEpoch());
  }

  static RegionProgress mergeRegionProgress(
      final RegionProgress currentProgress, final RegionProgress refreshedProgress) {
    if (Objects.isNull(currentProgress)) {
      return copyRegionProgress(refreshedProgress);
    }
    if (Objects.isNull(refreshedProgress)) {
      return copyRegionProgress(currentProgress);
    }
    final long currentEpoch = RegionProgress.normalizeSeekEpoch(currentProgress.getSeekEpoch());
    final long refreshedEpoch = RegionProgress.normalizeSeekEpoch(refreshedProgress.getSeekEpoch());
    if (refreshedEpoch > currentEpoch) {
      return copyRegionProgress(refreshedProgress);
    }
    if (currentEpoch > refreshedEpoch) {
      return copyRegionProgress(currentProgress);
    }
    final Map<WriterId, WriterProgress> mergedWriterPositions = new LinkedHashMap<>();
    mergeWriterPositions(mergedWriterPositions, currentProgress);
    mergeWriterPositions(mergedWriterPositions, refreshedProgress);
    final long mergedEpoch =
        currentProgress.getSeekEpoch() != RegionProgress.UNKNOWN_SEEK_EPOCH
            ? currentProgress.getSeekEpoch()
            : refreshedProgress.getSeekEpoch();
    return new RegionProgress(mergedWriterPositions).withSeekEpoch(mergedEpoch);
  }

  private static boolean isRegionProgressAtLeast(
      final RegionProgress candidateProgress, final RegionProgress baselineProgress) {
    if (Objects.isNull(baselineProgress)) {
      return true;
    }
    if (Objects.nonNull(candidateProgress)) {
      final long candidateEpoch =
          RegionProgress.normalizeSeekEpoch(candidateProgress.getSeekEpoch());
      final long baselineEpoch = RegionProgress.normalizeSeekEpoch(baselineProgress.getSeekEpoch());
      if (candidateEpoch < baselineEpoch) {
        return false;
      }
    }
    final Map<WriterId, WriterProgress> candidatePositions =
        Objects.nonNull(candidateProgress)
            ? candidateProgress.getWriterPositions()
            : Collections.emptyMap();
    for (final Map.Entry<WriterId, WriterProgress> entry :
        baselineProgress.getWriterPositions().entrySet()) {
      if (Objects.isNull(entry.getKey()) || Objects.isNull(entry.getValue())) {
        continue;
      }
      final WriterProgress candidate = candidatePositions.get(entry.getKey());
      if (Objects.isNull(candidate)
          || new ProgressKey(entry.getKey(), candidate)
                  .compareTo(new ProgressKey(entry.getKey(), entry.getValue()))
              < 0) {
        return false;
      }
    }
    return true;
  }

  private static void mergeWriterPositions(
      final Map<WriterId, WriterProgress> mergedWriterPositions,
      final RegionProgress regionProgress) {
    if (Objects.isNull(regionProgress)) {
      return;
    }
    regionProgress
        .getWriterPositions()
        .forEach(
            (writerId, writerProgress) -> {
              if (Objects.isNull(writerId) || Objects.isNull(writerProgress)) {
                return;
              }
              mergedWriterPositions.merge(
                  writerId,
                  writerProgress,
                  (current, refreshed) ->
                      new ProgressKey(writerId, refreshed)
                                  .compareTo(new ProgressKey(writerId, current))
                              > 0
                          ? refreshed
                          : current);
            });
  }

  @FunctionalInterface
  interface ConfigNodeProgressFetcher {

    ConfigNodeProgressQueryResult fetch(
        String consumerGroupId, String topicName, ConsensusGroupId regionId);
  }

  enum ConfigNodeProgressAvailability {
    AVAILABLE,
    ABSENT,
    UNAVAILABLE
  }

  static final class ConfigNodeProgressQueryResult {

    private static final ConfigNodeProgressQueryResult ABSENT =
        new ConfigNodeProgressQueryResult(
            ConfigNodeProgressAvailability.ABSENT, new RegionProgress(Collections.emptyMap()));

    private static final ConfigNodeProgressQueryResult UNAVAILABLE =
        new ConfigNodeProgressQueryResult(
            ConfigNodeProgressAvailability.UNAVAILABLE, new RegionProgress(Collections.emptyMap()));

    private final ConfigNodeProgressAvailability availability;

    private final RegionProgress regionProgress;

    private ConfigNodeProgressQueryResult(
        final ConfigNodeProgressAvailability availability, final RegionProgress regionProgress) {
      this.availability = availability;
      this.regionProgress = copyRegionProgress(regionProgress);
    }

    static ConfigNodeProgressQueryResult available(final RegionProgress regionProgress) {
      return new ConfigNodeProgressQueryResult(
          ConfigNodeProgressAvailability.AVAILABLE, regionProgress);
    }

    static ConfigNodeProgressQueryResult absent() {
      return ABSENT;
    }

    static ConfigNodeProgressQueryResult unavailable() {
      return UNAVAILABLE;
    }

    boolean isAvailable() {
      return availability == ConfigNodeProgressAvailability.AVAILABLE;
    }

    ConfigNodeProgressAvailability getAvailability() {
      return availability;
    }

    RegionProgress getRegionProgress() {
      return copyRegionProgress(regionProgress);
    }
  }

  static final class CommittedProgressSnapshot {

    private final RegionProgress regionProgress;

    private final long revision;

    private final boolean emptyReplayStartModeSet;

    private final boolean emptyReplayStartsFromBeginning;

    private final boolean emptyReplayStartAnchorSet;

    private final RegionProgress emptyReplayStartRegionProgress;

    private final long emptyReplayStartSearchIndex;

    private CommittedProgressSnapshot(
        final RegionProgress regionProgress,
        final long revision,
        final boolean emptyReplayStartModeSet,
        final boolean emptyReplayStartsFromBeginning,
        final boolean emptyReplayStartAnchorSet,
        final RegionProgress emptyReplayStartRegionProgress,
        final long emptyReplayStartSearchIndex) {
      this.regionProgress = regionProgress;
      this.revision = revision;
      this.emptyReplayStartModeSet = emptyReplayStartModeSet;
      this.emptyReplayStartsFromBeginning = emptyReplayStartsFromBeginning;
      this.emptyReplayStartAnchorSet = emptyReplayStartAnchorSet;
      this.emptyReplayStartRegionProgress = copyRegionProgress(emptyReplayStartRegionProgress);
      this.emptyReplayStartSearchIndex = emptyReplayStartSearchIndex;
    }

    RegionProgress getRegionProgress() {
      return regionProgress;
    }

    long getRevision() {
      return revision;
    }

    boolean hasEmptyReplayStartMode() {
      return emptyReplayStartModeSet;
    }

    boolean isEmptyReplayStartsFromBeginning() {
      return emptyReplayStartsFromBeginning;
    }

    boolean hasEmptyReplayStartAnchor() {
      return emptyReplayStartAnchorSet;
    }

    RegionProgress getEmptyReplayStartRegionProgress() {
      return copyRegionProgress(emptyReplayStartRegionProgress);
    }

    long getEmptyReplayStartSearchIndex() {
      return emptyReplayStartSearchIndex;
    }
  }

  static final class SetupSnapshot {

    private final String consumerGroupId;

    private final Map<String, TopicSetupSnapshot> topicSnapshots;

    private SetupSnapshot(
        final String consumerGroupId, final Map<String, TopicSetupSnapshot> topicSnapshots) {
      this.consumerGroupId = consumerGroupId;
      this.topicSnapshots = topicSnapshots;
    }

    Set<String> getRegionIds(final String topicName) {
      final TopicSetupSnapshot topicSnapshot = topicSnapshots.get(topicName);
      return Objects.isNull(topicSnapshot)
          ? Collections.emptySet()
          : Collections.unmodifiableSet(topicSnapshot.stateSnapshots.keySet());
    }
  }

  private static final class TopicSetupSnapshot {

    private final String topicFileKey;

    private final Map<String, StateSetupSnapshot> stateSnapshots;

    private final boolean startIndexInitialized;

    private final Map<String, InitialSearchPosition> initialSearchIndexes;

    private final Set<String> pendingInitialRegionIds;

    private TopicSetupSnapshot(
        final String topicFileKey,
        final Map<String, StateSetupSnapshot> stateSnapshots,
        final boolean startIndexInitialized,
        final Map<String, InitialSearchPosition> initialSearchIndexes,
        final Set<String> pendingInitialRegionIds) {
      this.topicFileKey = topicFileKey;
      this.stateSnapshots = stateSnapshots;
      this.startIndexInitialized = startIndexInitialized;
      this.initialSearchIndexes = initialSearchIndexes;
      this.pendingInitialRegionIds = pendingInitialRegionIds;
    }
  }

  private static final class StateSetupSnapshot {

    private final SubscriptionConsensusProgress progress;

    private final boolean initialProgressPending;

    private final boolean configNodeProgressAvailable;

    private final boolean tailProposalInitialized;

    private final boolean explicitSeekReset;

    private final RegionProgress pendingInitialBroadcastProgress;

    private StateSetupSnapshot(
        final SubscriptionConsensusProgress progress,
        final boolean initialProgressPending,
        final boolean configNodeProgressAvailable,
        final boolean tailProposalInitialized,
        final boolean explicitSeekReset,
        final RegionProgress pendingInitialBroadcastProgress) {
      this.progress = progress;
      this.initialProgressPending = initialProgressPending;
      this.configNodeProgressAvailable = configNodeProgressAvailable;
      this.tailProposalInitialized = tailProposalInitialized;
      this.explicitSeekReset = explicitSeekReset;
      this.pendingInitialBroadcastProgress = pendingInitialBroadcastProgress;
    }
  }

  private static final class CommitStateKey {

    private final String consumerGroupId;

    private final String topicName;

    private final String regionIdStr;

    private final String encodedStateKey;

    private final String topicFileKey;

    private CommitStateKey(
        final String consumerGroupId,
        final String topicName,
        final String regionIdStr,
        final String encodedStateKey,
        final String topicFileKey) {
      this.consumerGroupId = consumerGroupId;
      this.topicName = topicName;
      this.regionIdStr = regionIdStr;
      this.encodedStateKey = encodedStateKey;
      this.topicFileKey = topicFileKey;
    }

    private boolean sameTopic(final String consumerGroupId, final String topicName) {
      return Objects.equals(this.consumerGroupId, consumerGroupId)
          && Objects.equals(this.topicName, topicName);
    }
  }

  public static final class PersistedStateKey {

    private final String consumerGroupId;

    private final String topicName;

    private final String regionId;

    private PersistedStateKey(
        final String consumerGroupId, final String topicName, final String regionId) {
      this.consumerGroupId = consumerGroupId;
      this.topicName = topicName;
      this.regionId = regionId;
    }

    public String getConsumerGroupId() {
      return consumerGroupId;
    }

    public String getTopicName() {
      return topicName;
    }

    public String getRegionId() {
      return regionId;
    }
  }

  /** Decoded consumer-group and topic identifiers for one persisted start-index file. */
  public static final class PersistedTopicKey {

    private final String consumerGroupId;

    private final String topicName;

    private PersistedTopicKey(final String consumerGroupId, final String topicName) {
      this.consumerGroupId = consumerGroupId;
      this.topicName = topicName;
    }

    public String getConsumerGroupId() {
      return consumerGroupId;
    }

    public String getTopicName() {
      return topicName;
    }
  }

  private static final class TopicStartIndexSnapshot {

    private final boolean initialized;

    private final Map<String, InitialSearchPosition> regionIndexes;

    private final Set<String> pendingRegionIds;

    private TopicStartIndexSnapshot(
        final boolean initialized,
        final Map<String, InitialSearchPosition> regionIndexes,
        final Set<String> pendingRegionIds) {
      this.initialized = initialized;
      this.regionIndexes = regionIndexes;
      this.pendingRegionIds = pendingRegionIds;
    }

    private static TopicStartIndexSnapshot empty() {
      return new TopicStartIndexSnapshot(false, new LinkedHashMap<>(), Collections.emptySet());
    }
  }

  private static final class InitialSearchPosition {

    private final long searchIndex;

    private final boolean startFromBeginningWhenProgressIsAbsent;

    private InitialSearchPosition(
        final long searchIndex, final boolean startFromBeginningWhenProgressIsAbsent) {
      this.searchIndex = searchIndex;
      this.startFromBeginningWhenProgressIsAbsent = startFromBeginningWhenProgressIsAbsent;
    }
  }

  private static final class TopicProgressSnapshot {

    private final Map<String, ConsensusSubscriptionCommitState> states;

    private final Map<String, ProgressIndexEntry> indexEntries;

    private TopicProgressSnapshot(
        final Map<String, ConsensusSubscriptionCommitState> states,
        final Map<String, ProgressIndexEntry> indexEntries) {
      this.states = states;
      this.indexEntries = indexEntries;
    }

    private static TopicProgressSnapshot empty() {
      return new TopicProgressSnapshot(Collections.emptyMap(), Collections.emptyMap());
    }
  }

  private static final class ProgressIndexEntry {

    private final long payloadOffset;

    private final int payloadLength;

    private ProgressIndexEntry(final long payloadOffset, final int payloadLength) {
      this.payloadOffset = payloadOffset;
      this.payloadLength = payloadLength;
    }
  }

  // ======================== Inner State Class ========================

  /**
   * Tracks commit state for a single (consumerGroup, topic, region) triple using (physicalTime,
   * localSeq) pairs for cross-leader-migration consistency. Outstanding and committed positions are
   * tracked as ProgressKey objects rather than raw searchIndex values.
   */
  public static class ConsensusSubscriptionCommitState {

    private final Object broadcastLifecycleLock = new Object();

    private final String regionId;

    private final SubscriptionConsensusProgress progress;

    private final AtomicLong committedProgressRevision = new AtomicLong();

    /** LRU set of recently committed keys for idempotent re-commit detection. */
    private static final int RECENTLY_COMMITTED_CAPACITY = 1024;

    private final Set<ProgressKey> recentlyCommittedKeys =
        Collections.newSetFromMap(
            new LinkedHashMap<ProgressKey, Boolean>() {
              @Override
              protected boolean removeEldestEntry(final Map.Entry<ProgressKey, Boolean> eldest) {
                return size() > RECENTLY_COMMITTED_CAPACITY;
              }
            });

    /** Real committed checkpoint per writer. */
    private final Map<WriterId, WriterProgress> committedWriterPositions = new LinkedHashMap<>();

    /** Tracks dispatched but not-yet-committed events by writer-local slot. */
    private final Map<ProgressSlot, ProgressKey> outstandingKeys = new ConcurrentHashMap<>();

    // Exact ACK lookup uses the slot map above. Successor lookup must not scan the entire backlog
    // on every ACK or every step of a contiguous advance. Both indexes use ProgressKey's existing
    // physical-time/node/sequence ordering and are guarded by the same state monitor as the maps.
    private final Map<Integer, NavigableSet<ProgressKey>> outstandingKeysByWriter = new HashMap<>();

    /** Tracks ACKed entries blocked by earlier outstanding progress from the same writer. */
    private final Map<Integer, NavigableSet<ProgressKey>> committedPendingKeysByWriter =
        new HashMap<>();

    /**
     * Lightweight opaque token identifying the active queue owning transient in-flight mappings so
     * delayed async cleanup or late prefetch/commit/seek calls from a superseded queue cannot
     * corrupt a replacement queue without retaining strong references to closed queue instances.
     */
    private Object transientOwner;

    public ConsensusSubscriptionCommitState(
        final String regionId, final SubscriptionConsensusProgress progress) {
      this.regionId = regionId;
      this.progress = progress;
      committedWriterPositions.putAll(progress.getCommittedRegionProgress().getWriterPositions());
      syncPersistedProgress();
    }

    public void clearTransientInFlightState() {
      synchronized (this) {
        clearTransientInFlightStateUnderLock();
        transientOwner = null;
      }
    }

    void claimTransientInFlightState(final Object owner) {
      synchronized (this) {
        clearTransientInFlightStateUnderLock();
        transientOwner = owner;
      }
    }

    boolean clearTransientInFlightStateIfOwner(final Object owner) {
      synchronized (this) {
        if (Objects.nonNull(transientOwner) && transientOwner != owner) {
          return false;
        }
        clearTransientInFlightStateUnderLock();
        transientOwner = null;
        return true;
      }
    }

    boolean isSupersededTransientOwner(final Object owner) {
      synchronized (this) {
        return isSupersededTransientOwnerUnderLock(owner);
      }
    }

    private boolean isSupersededTransientOwnerUnderLock(final Object owner) {
      return Objects.nonNull(owner) && Objects.nonNull(transientOwner) && transientOwner != owner;
    }

    private void clearTransientInFlightStateUnderLock() {
      outstandingKeys.clear();
      outstandingKeysByWriter.clear();
      committedPendingKeysByWriter.clear();
      // Keep already-committed keys for idempotent re-commit while pruning uncommitted out-of-order
      // ACKs so replayed re-batched events cannot bypass outstandingKey removal.
      recentlyCommittedKeys.removeIf(
          key -> {
            final WriterId writerId = key.toWriterId(regionId);
            if (Objects.isNull(writerId)) {
              return true;
            }
            final ProgressKey committedKey =
                new ProgressKey(writerId, getCommittedWriterProgressForWriter(writerId));
            return key.compareTo(committedKey) > 0;
          });
    }

    public SubscriptionConsensusProgress getProgress() {
      return progress;
    }

    private synchronized SubscriptionConsensusProgress copyProgress() {
      return progress.copy();
    }

    boolean setEmptyReplayStartModeIfUnset(final boolean startsFromBeginning) {
      synchronized (this) {
        if (progress.hasEmptyReplayStartMode()) {
          return false;
        }
        progress.setEmptyReplayStartMode(startsFromBeginning);
        committedProgressRevision.incrementAndGet();
        syncPersistedProgress();
        return true;
      }
    }

    void setEmptyReplayStartMode(final boolean startsFromBeginning) {
      synchronized (this) {
        if (progress.hasEmptyReplayStartMode()
            && progress.isEmptyReplayStartsFromBeginning() == startsFromBeginning
            && !(startsFromBeginning && progress.hasEmptyReplayStartAnchor())) {
          return;
        }
        progress.setEmptyReplayStartMode(startsFromBeginning);
        committedProgressRevision.incrementAndGet();
        syncPersistedProgress();
      }
    }

    void setAwaitingInitialConfigNodeProgress(final boolean awaiting) {
      synchronized (this) {
        if (progress.isAwaitingInitialConfigNodeProgress() == awaiting) {
          return;
        }
        progress.setAwaitingInitialConfigNodeProgress(awaiting);
        committedProgressRevision.incrementAndGet();
        syncPersistedProgress();
      }
    }

    boolean setEmptyReplayStartAnchorIfUnset(
        final RegionProgress regionProgress, final long searchIndex) {
      synchronized (this) {
        if (progress.hasEmptyReplayStartAnchor()
            || ((Objects.isNull(regionProgress) || regionProgress.getWriterPositions().isEmpty())
                && searchIndex < 0L)) {
          return false;
        }
        progress.setEmptyReplayStartAnchor(regionProgress, searchIndex);
        committedProgressRevision.incrementAndGet();
        syncPersistedProgress();
        return true;
      }
    }

    void setEmptyReplayStartAnchor(final RegionProgress regionProgress, final long searchIndex) {
      synchronized (this) {
        if (progress.hasEmptyReplayStartAnchor()
            && progress.getEmptyReplayStartSearchIndex() == searchIndex
            && Objects.equals(
                progress.getEmptyReplayStartRegionProgress(), copyRegionProgress(regionProgress))) {
          return;
        }
        progress.setEmptyReplayStartAnchor(regionProgress, searchIndex);
        committedProgressRevision.incrementAndGet();
        syncPersistedProgress();
      }
    }

    public long getCommittedPhysicalTime() {
      return getDerivedCommittedFrontierKey().physicalTime;
    }

    public long getCommittedLocalSeq() {
      return getDerivedCommittedFrontierKey().localSeq;
    }

    public int getCommittedWriterNodeId() {
      final WriterId committedWriterId = getCommittedWriterId();
      return Objects.nonNull(committedWriterId) ? committedWriterId.getNodeId() : -1;
    }

    public WriterId getCommittedWriterId() {
      return getDerivedCommittedFrontierKey().toWriterId(regionId);
    }

    public WriterProgress getCommittedWriterProgress() {
      return getDerivedCommittedFrontierKey().toWriterProgress();
    }

    public RegionProgress getCommittedRegionProgress() {
      synchronized (this) {
        return new RegionProgress(committedWriterPositions).withSeekEpoch(progress.getSeekEpoch());
      }
    }

    long getCommittedProgressRevision() {
      return committedProgressRevision.get();
    }

    /** Threshold for warning about outstanding (uncommitted) entries accumulation. */
    private static final int OUTSTANDING_SIZE_WARN_THRESHOLD = 10000;

    public void recordMapping(final WriterId writerId, final WriterProgress writerProgress) {
      recordMapping(writerId, writerProgress, null);
    }

    boolean recordMapping(
        final WriterId writerId, final WriterProgress writerProgress, final Object owner) {
      if (Objects.isNull(writerId) || Objects.isNull(writerProgress)) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_CONSENSUSSUBSCRIPTIONCOMMITSTATE_IGNORE_MAPPING_WITHOUT_3E66A74D,
            writerId,
            writerProgress);
        return false;
      }
      final ProgressKey key = new ProgressKey(writerId, writerProgress);
      final ProgressSlot slot = ProgressSlot.from(key);
      synchronized (this) {
        if (Objects.nonNull(owner)) {
          if (Objects.isNull(transientOwner)) {
            transientOwner = owner;
          } else if (transientOwner != owner) {
            return false;
          }
        }
        final ProgressKey previous = outstandingKeys.put(slot, key);
        if (Objects.nonNull(previous)) {
          removeFromWriterIndex(outstandingKeysByWriter, previous);
        }
        addToWriterIndex(outstandingKeysByWriter, key);
        if (Objects.nonNull(previous) && !previous.equals(key)) {
          LOGGER.warn(
              DataNodePipeMessages
                  .PIPE_LOG_CONSENSUSSUBSCRIPTIONCOMMITSTATE_DUPLICATE_OUTSTANDING_MAPPING_B5B34891,
              slot,
              previous,
              key);
        }
        final int size = outstandingKeys.size();
        if (size > OUTSTANDING_SIZE_WARN_THRESHOLD && size % OUTSTANDING_SIZE_WARN_THRESHOLD == 1) {
          LOGGER.warn(
              DataNodePipeMessages
                  .PIPE_LOG_CONSENSUSSUBSCRIPTIONCOMMITSTATE_OUTSTANDING_SIZE_EXCEEDS_1463BF02,
              size,
              OUTSTANDING_SIZE_WARN_THRESHOLD,
              getCommittedPhysicalTime(),
              getCommittedLocalSeq(),
              getCommittedWriterNodeId());
        }
      }
      return true;
    }

    /**
     * Commits the specified event and advances the committed position contiguously.
     *
     * @param writerProgress the writer progress of the event to commit
     * @return true if successfully committed
     */
    public boolean commit(final WriterId writerId, final WriterProgress writerProgress) {
      return commitAndGetResult(writerId, writerProgress).isHandled();
    }

    CommitOperationResult commitAndGetResult(
        final WriterId writerId, final WriterProgress writerProgress) {
      return commitAndGetResult(writerId, writerProgress, null);
    }

    CommitOperationResult commitAndGetResult(
        final WriterId writerId, final WriterProgress writerProgress, final Object owner) {
      if (Objects.isNull(writerId) || Objects.isNull(writerProgress)) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_CONSENSUSSUBSCRIPTIONCOMMITSTATE_MISSING_WRITER_IDENTITY_01040357,
            writerId,
            writerProgress);
        return CommitOperationResult.unhandled();
      }
      final ProgressKey key = new ProgressKey(writerId, writerProgress);

      synchronized (this) {
        if (isSupersededTransientOwnerUnderLock(owner)) {
          return CommitOperationResult.unhandled();
        }
        final ProgressKey recordedKey = removeOutstandingKey(key);
        if (recordedKey == null) {
          if (recentlyCommittedKeys.contains(key)) {
            LOGGER.debug(
                DataNodePipeMessages
                    .PIPE_LOG_CONSENSUSSUBSCRIPTIONCOMMITSTATE_IDEMPOTENT_RE_COMMIT_FOR_30464FC4,
                key.physicalTime,
                key.writerNodeId,
                key.localSeq);
            progress.incrementPersistenceThrottleCounter();
            return CommitOperationResult.handledWithoutAdvance();
          }
          LOGGER.warn(
              DataNodePipeMessages
                  .PIPE_LOG_CONSENSUSSUBSCRIPTIONCOMMITSTATE_UNKNOWN_KEY_FOR_COMMIT_5F699CFD,
              key.physicalTime,
              key.writerNodeId,
              key.localSeq);
          return CommitOperationResult.unhandled();
        }
        final ProgressKey effectiveKey = recordedKey.resolveMissingFields(writerId, writerProgress);
        final WriterId effectiveWriterId = effectiveKey.toWriterId(regionId);
        final WriterProgress before = getCommittedWriterProgressForWriter(effectiveWriterId);
        recentlyCommittedKeys.add(effectiveKey);
        stageCommittedAndAdvance(effectiveKey);
        progress.incrementPersistenceThrottleCounter();
        committedProgressRevision.incrementAndGet();
        syncPersistedProgress();
        return buildCommitOperationResult(
            effectiveWriterId, before, getCommittedWriterProgressForWriter(effectiveWriterId));
      }
    }

    public boolean commitWithoutOutstanding(
        final WriterId writerId, final WriterProgress writerProgress) {
      return commitWithoutOutstandingAndGetResult(writerId, writerProgress).isHandled();
    }

    CommitOperationResult commitWithoutOutstandingAndGetResult(
        final WriterId writerId, final WriterProgress writerProgress) {
      return commitWithoutOutstandingAndGetResult(writerId, writerProgress, null);
    }

    CommitOperationResult commitWithoutOutstandingAndGetResult(
        final WriterId writerId, final WriterProgress writerProgress, final Object owner) {
      if (Objects.isNull(writerId) || Objects.isNull(writerProgress)) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_CONSENSUSSUBSCRIPTIONCOMMITSTATE_MISSING_WRITER_IDENTITY_BB10A3B1,
            writerId,
            writerProgress);
        return CommitOperationResult.unhandled();
      }
      final ProgressKey incomingKey = new ProgressKey(writerId, writerProgress);

      synchronized (this) {
        if (isSupersededTransientOwnerUnderLock(owner)) {
          return CommitOperationResult.unhandled();
        }
        if (recentlyCommittedKeys.contains(incomingKey)) {
          LOGGER.debug(
              DataNodePipeMessages
                  .PIPE_LOG_CONSENSUSSUBSCRIPTIONCOMMITSTATE_IDEMPOTENT_DIRECT_COMMIT_B093AC01,
              incomingKey.physicalTime,
              incomingKey.writerNodeId,
              incomingKey.localSeq);
          progress.incrementPersistenceThrottleCounter();
          return CommitOperationResult.handledWithoutAdvance();
        }

        final ProgressKey outstandingKey = removeOutstandingKey(incomingKey);
        if (Objects.isNull(outstandingKey)) {
          // Late or duplicate ACKs are reported by the queue or summarized by the receiver. Logging
          // every missing mapping at WARN would amplify one commit request by its context count.
          LOGGER.debug(
              DataNodePipeMessages
                  .PIPE_LOG_CONSENSUSSUBSCRIPTIONCOMMITSTATE_REJECT_DIRECT_COMMIT_WITHOUT_5B975E49,
              incomingKey.physicalTime,
              incomingKey.writerNodeId,
              incomingKey.localSeq);
          return CommitOperationResult.unhandled();
        }
        final ProgressKey effectiveKey =
            outstandingKey.resolveMissingFields(writerId, writerProgress);
        final WriterId effectiveWriterId = effectiveKey.toWriterId(regionId);
        final WriterProgress before = getCommittedWriterProgressForWriter(effectiveWriterId);
        recentlyCommittedKeys.add(effectiveKey);
        stageCommittedAndAdvance(effectiveKey);
        progress.incrementPersistenceThrottleCounter();
        committedProgressRevision.incrementAndGet();
        syncPersistedProgress();
        return buildCommitOperationResult(
            effectiveWriterId, before, getCommittedWriterProgressForWriter(effectiveWriterId));
      }
    }

    public void resetForSeek(final RegionProgress regionProgress) {
      synchronized (this) {
        outstandingKeys.clear();
        outstandingKeysByWriter.clear();
        committedPendingKeysByWriter.clear();
        recentlyCommittedKeys.clear();
        if (Objects.nonNull(regionProgress)
            && regionProgress.getSeekEpoch() != RegionProgress.UNKNOWN_SEEK_EPOCH) {
          progress.setSeekEpochAtLeast(regionProgress.getSeekEpoch());
        }
        committedWriterPositions.clear();
        if (Objects.nonNull(regionProgress)) {
          for (final Map.Entry<WriterId, WriterProgress> entry :
              regionProgress.getWriterPositions().entrySet()) {
            if (Objects.nonNull(entry.getKey()) && Objects.nonNull(entry.getValue())) {
              committedWriterPositions.put(entry.getKey(), entry.getValue());
            }
          }
        }
        committedProgressRevision.incrementAndGet();
        syncPersistedProgress();
      }
    }

    /**
     * Updates committed progress from a Leader broadcast. Only advances if the broadcast position
     * is ahead of the current local position.
     */
    public void updateFromBroadcast(final WriterId writerId, final WriterProgress writerProgress) {
      updateFromBroadcast(writerId, writerProgress, RegionProgress.UNKNOWN_SEEK_EPOCH);
    }

    public void updateFromBroadcast(
        final WriterId writerId, final WriterProgress writerProgress, final long seekEpoch) {
      if (Objects.isNull(writerId) || Objects.isNull(writerProgress)) {
        return;
      }
      synchronized (this) {
        final long incomingEpoch = RegionProgress.normalizeSeekEpoch(seekEpoch);
        if (incomingEpoch < progress.getSeekEpoch()) {
          return;
        }
        boolean changed = false;
        if (incomingEpoch > progress.getSeekEpoch()) {
          resetTransientStateForEpoch();
          committedWriterPositions.clear();
          progress.setSeekEpochAtLeast(incomingEpoch);
          changed = true;
        }
        if (mergeWriterProgress(writerId, writerProgress)) {
          changed = true;
        }
        if (changed) {
          committedProgressRevision.incrementAndGet();
          syncPersistedProgress();
        }
      }
    }

    private synchronized boolean mergeConfirmedProgress(final RegionProgress confirmedProgress) {
      boolean changed = false;
      final long incomingEpoch =
          RegionProgress.normalizeSeekEpoch(confirmedProgress.getSeekEpoch());
      if (incomingEpoch < progress.getSeekEpoch()) {
        return false;
      }
      if (incomingEpoch > progress.getSeekEpoch()) {
        resetTransientStateForEpoch();
        committedWriterPositions.clear();
        progress.setSeekEpochAtLeast(incomingEpoch);
        changed = true;
      }
      for (final Map.Entry<WriterId, WriterProgress> entry :
          confirmedProgress.getWriterPositions().entrySet()) {
        if (Objects.nonNull(entry.getKey())
            && Objects.nonNull(entry.getValue())
            && regionId.equals(entry.getKey().getRegionId())) {
          changed |= mergeWriterProgress(entry.getKey(), entry.getValue());
        }
      }
      if (changed) {
        committedProgressRevision.incrementAndGet();
        syncPersistedProgress();
      }
      return changed;
    }

    private void resetTransientStateForEpoch() {
      outstandingKeys.clear();
      outstandingKeysByWriter.clear();
      committedPendingKeysByWriter.clear();
      recentlyCommittedKeys.clear();
    }

    private boolean mergeWriterProgress(
        final WriterId writerId, final WriterProgress writerProgress) {
      final ProgressKey candidate = new ProgressKey(writerId, writerProgress);
      final WriterId writer = candidate.toWriterId(regionId);
      if (Objects.isNull(writer)
          || candidate.compareTo(
                  new ProgressKey(writer, getCommittedWriterProgressForWriter(writer)))
              <= 0) {
        return false;
      }
      committedWriterPositions.put(writer, writerProgress);
      progress.incrementPersistenceThrottleCounter();
      return true;
    }

    private void advanceCommitted(final ProgressKey key) {
      final WriterId writerId = key.toWriterId(regionId);
      if (Objects.isNull(writerId)) {
        return;
      }
      committedWriterPositions.put(writerId, key.toWriterProgress());
    }

    private WriterProgress getCommittedWriterProgressForWriter(final WriterId writerId) {
      return Objects.nonNull(writerId)
          ? committedWriterPositions.getOrDefault(writerId, new WriterProgress(0L, -1L))
          : new WriterProgress(0L, -1L);
    }

    private void stageCommittedAndAdvance(final ProgressKey key) {
      addToWriterIndex(committedPendingKeysByWriter, key);
      final WriterId writerId = key.toWriterId(regionId);
      if (Objects.isNull(writerId)) {
        removeCommittedPendingKey(key);
        return;
      }
      ProgressKey current =
          new ProgressKey(writerId, getCommittedWriterProgressForWriter(writerId));
      while (true) {
        final ProgressKey nextCommitted = findNextCommittedKey(writerId, current);
        if (Objects.isNull(nextCommitted)) {
          return;
        }
        final ProgressKey nextOutstanding = findNextOutstandingKey(writerId, current);
        if (Objects.nonNull(nextOutstanding) && nextOutstanding.compareTo(nextCommitted) < 0) {
          return;
        }
        removeCommittedPendingKey(nextCommitted);
        advanceCommitted(nextCommitted);
        current = nextCommitted;
      }
    }

    private void advanceCommittedIfAhead(final ProgressKey key) {
      final WriterId writerId = key.toWriterId(regionId);
      if (Objects.isNull(writerId)) {
        return;
      }
      final WriterProgress currentWriterProgress = getCommittedWriterProgressForWriter(writerId);
      final ProgressKey currentKey = new ProgressKey(writerId, currentWriterProgress);
      if (key.compareTo(currentKey) > 0) {
        advanceCommitted(key);
      }
    }

    private ProgressKey findNextCommittedKey(final WriterId writerId, final ProgressKey current) {
      return findNextKey(committedPendingKeysByWriter, writerId, current);
    }

    private ProgressKey findNextOutstandingKey(final WriterId writerId, final ProgressKey current) {
      return findNextKey(outstandingKeysByWriter, writerId, current);
    }

    private ProgressKey removeOutstandingKey(final ProgressKey key) {
      final ProgressKey removed = outstandingKeys.remove(ProgressSlot.from(key));
      if (Objects.nonNull(removed)) {
        removeFromWriterIndex(outstandingKeysByWriter, removed);
      }
      return removed;
    }

    private void removeCommittedPendingKey(final ProgressKey key) {
      removeFromWriterIndex(committedPendingKeysByWriter, key);
    }

    private static void addToWriterIndex(
        final Map<Integer, NavigableSet<ProgressKey>> index, final ProgressKey key) {
      index.computeIfAbsent(key.writerNodeId, ignored -> new TreeSet<>()).add(key);
    }

    private static void removeFromWriterIndex(
        final Map<Integer, NavigableSet<ProgressKey>> index, final ProgressKey key) {
      final NavigableSet<ProgressKey> writerKeys = index.get(key.writerNodeId);
      if (Objects.nonNull(writerKeys)) {
        writerKeys.remove(key);
        if (writerKeys.isEmpty()) {
          index.remove(key.writerNodeId);
        }
      }
    }

    private static ProgressKey findNextKey(
        final Map<Integer, NavigableSet<ProgressKey>> index,
        final WriterId writerId,
        final ProgressKey current) {
      if (Objects.isNull(writerId)) {
        return null;
      }
      final NavigableSet<ProgressKey> writerKeys = index.get(writerId.getNodeId());
      return Objects.nonNull(writerKeys) ? writerKeys.higher(current) : null;
    }

    private CommitOperationResult buildCommitOperationResult(
        final WriterId writerId, final WriterProgress before, final WriterProgress after) {
      if (Objects.isNull(writerId)) {
        return CommitOperationResult.handledWithoutAdvance();
      }
      final ProgressKey beforeKey = new ProgressKey(writerId, before);
      final ProgressKey afterKey = new ProgressKey(writerId, after);
      return afterKey.compareTo(beforeKey) > 0
          ? CommitOperationResult.handledWithAdvance(writerId, after)
          : CommitOperationResult.handledWithoutAdvance();
    }

    private ProgressKey getDerivedCommittedFrontierKey() {
      ProgressKey maxKey = null;
      synchronized (this) {
        for (final Map.Entry<WriterId, WriterProgress> entry :
            committedWriterPositions.entrySet()) {
          final ProgressKey candidate = new ProgressKey(entry.getKey(), entry.getValue());
          if (Objects.isNull(maxKey) || candidate.compareTo(maxKey) > 0) {
            maxKey = candidate;
          }
        }
      }
      return Objects.nonNull(maxKey) ? maxKey : new ProgressKey(0L, -1, -1L);
    }

    private void syncPersistedProgress() {
      progress.setCommittedRegionProgress(
          new RegionProgress(new LinkedHashMap<>(committedWriterPositions))
              .withSeekEpoch(progress.getSeekEpoch()));
    }

    public void serialize(final DataOutputStream stream) throws IOException {
      synchronized (this) {
        syncPersistedProgress();
        progress.serialize(stream);
      }
    }

    public static ConsensusSubscriptionCommitState deserialize(
        final String regionId, final ByteBuffer buffer) {
      final SubscriptionConsensusProgress progress =
          SubscriptionConsensusProgress.deserialize(buffer);
      return new ConsensusSubscriptionCommitState(regionId, progress);
    }
  }

  private static final class CommitOperationResult {

    private static final CommitOperationResult UNHANDLED =
        new CommitOperationResult(false, null, null);

    private static final CommitOperationResult HANDLED_WITHOUT_ADVANCE =
        new CommitOperationResult(true, null, null);

    private final boolean handled;

    private final WriterId advancedWriterId;

    private final WriterProgress advancedWriterProgress;

    private CommitOperationResult(
        final boolean handled,
        final WriterId advancedWriterId,
        final WriterProgress advancedWriterProgress) {
      this.handled = handled;
      this.advancedWriterId = advancedWriterId;
      this.advancedWriterProgress = advancedWriterProgress;
    }

    private static CommitOperationResult unhandled() {
      return UNHANDLED;
    }

    private static CommitOperationResult handledWithoutAdvance() {
      return HANDLED_WITHOUT_ADVANCE;
    }

    private static CommitOperationResult handledWithAdvance(
        final WriterId advancedWriterId, final WriterProgress advancedWriterProgress) {
      return new CommitOperationResult(true, advancedWriterId, advancedWriterProgress);
    }

    private boolean isHandled() {
      return handled;
    }

    private boolean hasAdvancedWriter() {
      return Objects.nonNull(advancedWriterId) && Objects.nonNull(advancedWriterProgress);
    }

    private WriterId getAdvancedWriterId() {
      return advancedWriterId;
    }

    private WriterProgress getAdvancedWriterProgress() {
      return advancedWriterProgress;
    }
  }

  static final class ProgressSlot {
    final long physicalTime;
    final int writerNodeId;
    final long localSeq;

    private ProgressSlot(final long physicalTime, final int writerNodeId, final long localSeq) {
      this.physicalTime = physicalTime;
      this.writerNodeId = writerNodeId;
      this.localSeq = localSeq;
    }

    static ProgressSlot of(final long physicalTime, final int writerNodeId, final long localSeq) {
      return new ProgressSlot(physicalTime, writerNodeId, localSeq);
    }

    static ProgressSlot from(final ProgressKey key) {
      return new ProgressSlot(key.physicalTime, key.writerNodeId, key.localSeq);
    }

    @Override
    public boolean equals(final Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof ProgressSlot)) {
        return false;
      }
      final ProgressSlot that = (ProgressSlot) o;
      return physicalTime == that.physicalTime
          && writerNodeId == that.writerNodeId
          && localSeq == that.localSeq;
    }

    @Override
    public int hashCode() {
      return Objects.hash(physicalTime, writerNodeId, localSeq);
    }

    @Override
    public String toString() {
      return "(" + physicalTime + "," + writerNodeId + "," + localSeq + ")";
    }
  }

  // ======================== ProgressKey ========================

  /**
   * Comparable key for tracking commit progress: (physicalTime, nodeId, localSeq). Physical time
   * takes priority; within the same physical time, writer node id and source searchIndex determine
   * order.
   */
  static final class ProgressKey implements Comparable<ProgressKey> {
    final long physicalTime;
    final int writerNodeId;
    final long localSeq;

    ProgressKey(final long physicalTime, final long localSeq) {
      this(physicalTime, -1, localSeq);
    }

    ProgressKey(final WriterId writerId, final WriterProgress writerProgress) {
      this(
          Objects.nonNull(writerProgress) ? writerProgress.getPhysicalTime() : 0L,
          Objects.nonNull(writerId) ? writerId.getNodeId() : -1,
          Objects.nonNull(writerProgress) ? writerProgress.getLocalSeq() : -1L);
    }

    ProgressKey(final long physicalTime, final int writerNodeId, final long localSeq) {
      this.physicalTime = physicalTime;
      this.writerNodeId = writerNodeId;
      this.localSeq = localSeq;
    }

    ProgressKey resolveMissingFields(final WriterId writerId, final WriterProgress writerProgress) {
      final long effectivePhysicalTime =
          this.physicalTime > 0
              ? this.physicalTime
              : Objects.nonNull(writerProgress)
                  ? writerProgress.getPhysicalTime()
                  : this.physicalTime;
      final long effectiveLocalSeq =
          this.localSeq >= 0
              ? this.localSeq
              : Objects.nonNull(writerProgress) ? writerProgress.getLocalSeq() : this.localSeq;
      final int effectiveWriterNodeId =
          this.writerNodeId >= 0
              ? this.writerNodeId
              : Objects.nonNull(writerId) ? writerId.getNodeId() : this.writerNodeId;
      if (effectivePhysicalTime == this.physicalTime
          && effectiveLocalSeq == this.localSeq
          && effectiveWriterNodeId == this.writerNodeId) {
        return this;
      }
      return new ProgressKey(effectivePhysicalTime, effectiveWriterNodeId, effectiveLocalSeq);
    }

    WriterId toWriterId(final String regionId) {
      return writerNodeId >= 0 ? new WriterId(regionId, writerNodeId) : null;
    }

    WriterProgress toWriterProgress() {
      return new WriterProgress(physicalTime, localSeq);
    }

    @Override
    public int compareTo(final ProgressKey o) {
      int cmp = Long.compare(physicalTime, o.physicalTime);
      if (cmp != 0) {
        return cmp;
      }
      cmp = Integer.compare(writerNodeId, o.writerNodeId);
      if (cmp != 0) {
        return cmp;
      }
      return Long.compare(localSeq, o.localSeq);
    }

    @Override
    public boolean equals(final Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof ProgressKey)) {
        return false;
      }
      final ProgressKey that = (ProgressKey) o;
      return physicalTime == that.physicalTime
          && writerNodeId == that.writerNodeId
          && localSeq == that.localSeq;
    }

    @Override
    public int hashCode() {
      return Objects.hash(physicalTime, writerNodeId, localSeq);
    }

    @Override
    public String toString() {
      return "(" + physicalTime + "," + writerNodeId + "," + localSeq + ")";
    }
  }

  // ======================== Singleton ========================

  private static class Holder {
    private static final ConsensusSubscriptionCommitManager INSTANCE =
        new ConsensusSubscriptionCommitManager();
  }

  public static ConsensusSubscriptionCommitManager getInstance() {
    return Holder.INSTANCE;
  }
}
