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

import org.apache.iotdb.commons.concurrent.IoTDBThreadPoolFactory;
import org.apache.iotdb.commons.concurrent.ThreadName;
import org.apache.iotdb.commons.consensus.ConsensusGroupId;
import org.apache.iotdb.commons.subscription.config.SubscriptionConfig;
import org.apache.iotdb.commons.subscription.meta.consumer.SubscriptionProgressSnapshot;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.consensus.common.request.IndexedConsensusRequest;
import org.apache.iotdb.consensus.iot.IoTConsensusServerImpl;
import org.apache.iotdb.consensus.iot.SubscriptionWalRetentionPolicy;
import org.apache.iotdb.consensus.iot.WriterSafeFrontierTracker;
import org.apache.iotdb.consensus.iot.WriterSafeFrontierTracker.SafeFrontier;
import org.apache.iotdb.consensus.iot.WriterSafeFrontierTracker.SafeFrontierSnapshot;
import org.apache.iotdb.consensus.iot.log.ConsensusReqReader;
import org.apache.iotdb.consensus.iot.logdispatcher.IoTConsensusMemoryManager;
import org.apache.iotdb.consensus.iot.subscription.SubscriptionQueueAdmission;
import org.apache.iotdb.consensus.iot.subscription.SubscriptionQueueRejectionReason;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertMultiTabletsNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowsNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowsOfOneDeviceNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.ProgressWALReader;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALMetaData;
import org.apache.iotdb.db.storageengine.dataregion.wal.node.WALNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileUtils;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALMode;
import org.apache.iotdb.db.subscription.agent.SubscriptionAgent;
import org.apache.iotdb.db.subscription.broker.consensus.ConsensusSubscriptionCommitManager.CommittedProgressSnapshot;
import org.apache.iotdb.db.subscription.broker.consensus.ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState;
import org.apache.iotdb.db.subscription.columnfilter.ColumnFilterMatcher;
import org.apache.iotdb.db.subscription.event.SubscriptionEvent;
import org.apache.iotdb.db.subscription.metric.ConsensusSubscriptionPrefetchingQueueMetrics;
import org.apache.iotdb.db.subscription.resource.SubscriptionDataNodeResourceManager;
import org.apache.iotdb.db.subscription.resource.SubscriptionMemoryManager;
import org.apache.iotdb.db.subscription.task.execution.ConsensusSubscriptionPrefetchExecutor;
import org.apache.iotdb.db.subscription.task.execution.ConsensusSubscriptionPrefetchExecutorManager;
import org.apache.iotdb.db.subscription.task.subtask.ConsensusPrefetchSubtask;
import org.apache.iotdb.rpc.subscription.config.TopicConfig;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;
import org.apache.iotdb.rpc.subscription.payload.poll.ErrorPayload;
import org.apache.iotdb.rpc.subscription.payload.poll.RegionProgress;
import org.apache.iotdb.rpc.subscription.payload.poll.SubscriptionCommitContext;
import org.apache.iotdb.rpc.subscription.payload.poll.SubscriptionPollResponse;
import org.apache.iotdb.rpc.subscription.payload.poll.SubscriptionPollResponseType;
import org.apache.iotdb.rpc.subscription.payload.poll.TabletsPayload;
import org.apache.iotdb.rpc.subscription.payload.poll.WatermarkPayload;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterId;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterProgress;
import org.apache.iotdb.session.subscription.util.PollTimer;

import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.record.Tablet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static org.apache.iotdb.rpc.subscription.payload.poll.SubscriptionCommitContext.INVALID_COMMIT_ID;

public class ConsensusPrefetchingQueue {

  private static final Logger LOGGER = LoggerFactory.getLogger(ConsensusPrefetchingQueue.class);

  private static final ExecutorService CLOSE_CLEANUP_EXECUTOR =
      IoTDBThreadPoolFactory.newCachedThreadPoolWithDaemon(
          ThreadName.SUBSCRIPTION_CONSENSUS_PREFETCH_EXECUTOR_POOL.getName() + "-Close-Cleanup");

  private final String consumerGroupId;
  private final String topicName;
  private final ConsensusGroupId consensusGroupId;
  private final String consensusGroupIdString;

  private final IoTConsensusServerImpl serverImpl;

  private final ConsensusReqReader consensusReqReader;

  private final SubscriptionWalRetentionPolicy retentionPolicy;

  /**
   * Earliest WAL file version still needed by this consumer group's committed progress. Topic
   * retention and this boundary are merged conservatively by IoTConsensus before deletion.
   */
  private volatile long committedRetainedMinVersionId = 0L;

  private final Object committedRetentionLock = new Object();

  private RegionProgress lastCommittedProgressForRetention;

  private File lastRetainedWalFileForRetention;

  private final Map<Long, WalFileCommitRequirement> walFileCommitRequirements =
      new ConcurrentHashMap<>();

  private final WakeableIndexedConsensusQueue pendingEntries;

  private static final int PENDING_QUEUE_CAPACITY = 4096;

  private static final long FIRST_CONSENSUS_SEARCH_INDEX = 1L;

  private final ConsensusLogToTabletConverter converter;

  // Consumer-group meta pushes hold the meta write lock while waiting for prefetch shutdown, so
  // the prefetch path must use this immutable value instead of acquiring the meta read lock.
  private final boolean tableModel;

  private final ConsensusSubscriptionCommitManager commitManager;

  private SubscriptionMemoryManager subscriptionMemoryManager;

  /** Queue-local view of the DataNode subscription memory budget. */
  private SubscriptionMemoryManager.MemoryHandle subscriptionMemoryHandle;

  private final AtomicLong realtimeAdmissionRejectionCount = new AtomicLong(0L);

  private final AtomicLongArray realtimeAdmissionRejectionsByReason =
      new AtomicLongArray(SubscriptionQueueRejectionReason.values().length);

  private final AtomicLong subscriptionMemoryRejectionCount = new AtomicLong(0L);

  private final AtomicLong oversizedEntryRejectionCount = new AtomicLong(0L);

  private final AtomicReference<SubscriptionQueueRejectionReason> lastRejectionReason =
      new AtomicReference<>(SubscriptionQueueRejectionReason.NONE);

  private volatile SubscriptionQueueRejectionReason realtimeAdmissionBlockReason =
      SubscriptionQueueRejectionReason.NONE;

  private volatile SubscriptionQueueRejectionReason memoryBlockReason =
      SubscriptionQueueRejectionReason.NONE;

  /**
   * Incremented on each seek to distinguish batches/events created before and after the seek. The
   * value is copied into commit contexts so stale events cannot be committed after a later seek.
   */
  private final AtomicLong seekGeneration;

  // The queue generation also fences deactivation and runtime refresh. Only user seeks change
  // the persisted epoch shared with client checkpoints.
  private volatile long seekEpoch = RegionProgress.UNKNOWN_SEEK_EPOCH;

  /** Internal WAL reader cursor used only for local replay positioning and deduplication. */
  private final AtomicLong nextExpectedSearchIndex;

  private final PriorityBlockingQueue<SubscriptionEvent> prefetchingQueue;

  private final Map<InFlightEventKey, SubscriptionEvent> inFlightEvents;

  /** Tablet memory retained by queued and in-flight events, keyed by event identity. */
  private final Map<SubscriptionEvent, Long> retainedBytesByEvent = new ConcurrentHashMap<>();

  /** Materialized data events indexed across both queued and in-flight lifecycle stages. */
  private final Map<SubscriptionCommitContext, SubscriptionEvent> outstandingEventsByCommitContext =
      new ConcurrentHashMap<>();

  /** Events whose commit is being persisted outside the in-flight map callback. */
  private final Set<SubscriptionEvent> acknowledgementInProgressEvents =
      ConcurrentHashMap.newKeySet();

  /**
   * Compact batch boundaries and source positions; no Tablet or serialized response is retained.
   */
  private final Map<SubscriptionEvent, DeliveryBatchRecord> deliveryBatches =
      new ConcurrentHashMap<>();

  /**
   * Key: earliest local search index needed to replay a live delivery batch, or Long.MIN_VALUE for
   * batches containing replicated entries without a local index. Value: number of live batches
   * sharing that replay start. The first key pins the WAL deletion boundary until cleanup removes
   * the last batch using it.
   */
  private final ConcurrentSkipListMap<Long, Integer> deliveryStartIndices =
      new ConcurrentSkipListMap<>();

  /** Tablet memory retained by this queue across all materialized lifecycle stages. */
  private final AtomicLong retainedTabletBytes = new AtomicLong(0L);

  /**
   * Size of the first request that could not be materialized because of the shared memory limit.
   * This prevents repeatedly converting the same request while some memory is free but still less
   * than the request requires.
   */
  private volatile long memoryBlockedEntryBytes = -1L;

  /** Rejects the real-time fast path during lifecycle transitions or a blocked writer backlog. */
  private final AtomicBoolean realtimeAdmissionBlocked = new AtomicBoolean(false);

  private static final int MAX_PREFETCHING_QUEUE_SIZE =
      SubscriptionConfig.getInstance().getSubscriptionConsensusPrefetchingQueueCapacity();

  private static final long INITIAL_RUNTIME_REFRESH_RETRY_DELAY_NANOS =
      TimeUnit.MILLISECONDS.toNanos(100L);

  private static final long MAX_RUNTIME_REFRESH_RETRY_DELAY_NANOS = TimeUnit.SECONDS.toNanos(5L);

  private final AtomicLong walGapSkippedEntries = new AtomicLong(0);

  private final AtomicLong unreadableWalFileCount = new AtomicLong(0);

  private final AtomicLong unreadableWalEntryCount = new AtomicLong(0);

  private final AtomicReference<String> pendingWalReplayError = new AtomicReference<>();

  private final AtomicReference<String> pendingRuntimeRecoveryError = new AtomicReference<>();

  /**
   * Guards queue state transitions that touch replay positioning, seek state, and writer buffers.
   */
  private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock(true);

  private final Object closeLifecycleLock = new Object();

  /**
   * Opaque lightweight token used to fence transient commit-state ownership without retaining this
   * queue.
   */
  private final Object transientCommitOwnerToken = new Object();

  // A rejected mapping fences this prefetcher until initialization or a seek claims ownership.
  // A wakeup alone must never retry the rejected request, even if the replacement has closed.
  private volatile boolean prefetchSuperseded;

  private boolean closeInProgress;

  private volatile boolean isClosed = false;

  private volatile boolean closeRequested = false;

  /**
   * Allows a later close call to finish cleanup after a fatal prefetch failure marked the queue.
   */
  private volatile boolean closeCleanupPending = false;

  private volatile boolean isActive = true;

  private volatile Set<Integer> activeWriterNodeIds = Collections.emptySet();

  private volatile Set<Integer> runtimeActiveWriterNodeIds = Collections.emptySet();

  private volatile int preferredWriterNodeId = -1;

  private final Set<Integer> handoffWriterNodeIds = new LinkedHashSet<>();

  // ======================== Routing Runtime Version ========================

  private volatile long runtimeVersion = 0;

  private final AtomicLong runtimeVersionChangeCount = new AtomicLong(0);

  // ======================== Unified WAL / Release State ========================

  private volatile ProgressWALIterator subscriptionWALIterator;

  /**
   * WAL cursor changes outside the iterator must not close/reset it from RPC threads because the
   * prefetch worker may be reading it concurrently. Instead, the latest desired reset is recorded
   * and applied by the next prefetch round after observing the expected seek generation.
   */
  private volatile long pendingSubscriptionWalResetSearchIndex = Long.MIN_VALUE;

  private volatile long pendingSubscriptionWalResetGeneration = Long.MIN_VALUE;

  // ======================== Watermark ========================

  /** Maximum data timestamp observed across all InsertNodes processed by this queue. */
  private volatile long maxObservedTimestamp = Long.MIN_VALUE;

  /** Wall-clock time (ms) of last watermark injection. 0 means never injected. */
  private volatile long lastWatermarkEmitTimeMs = 0;

  /** Number of entries accepted from realtime pending queue. */
  private final AtomicLong pendingPathAcceptedEntries = new AtomicLong(0);

  /** Number of entries accepted from WAL-backed paths (historical or catch-up). */
  private final AtomicLong walPathAcceptedEntries = new AtomicLong(0);

  private final Object prefetchBindingLock = new Object();

  private volatile long lastPrefetchReplicatedWalVersion;

  private volatile long lastPrefetchLocalSearchIndex;

  private volatile ConsensusPrefetchSubtask prefetchSubtask;

  private volatile ConsensusSubscriptionPrefetchExecutor prefetchExecutor;

  /**
   * Whether the prefetch runtime has been initialized. Starts as false (dormant). Set to true on
   * the first poll with a region progress hint or when a seek installs a pending reset. This keeps
   * queue creation cheap: realtime entries can be buffered immediately while WAL replay state is
   * only built once the queue is actually activated.
   */
  private volatile boolean prefetchInitialized = false;

  /** Serializes lazy initialization without participating in queue lifecycle lock ordering. */
  private final Object prefetchInitializationLock = new Object();

  private volatile PendingSeekRequest pendingSeekRequest;

  private final Object runtimeActivationLock = new Object();

  private final Object runtimeWriterStateLock = new Object();

  /** Active runtime state waiting for an explicitly available ConfigNode frontier. */
  private volatile ConsensusRegionRuntimeState pendingActivationRuntimeState;

  private volatile long pendingActivationRetryAfterNanos;

  private volatile long pendingActivationRetryDelayNanos =
      INITIAL_RUNTIME_REFRESH_RETRY_DELAY_NANOS;

  private volatile boolean pendingActivationWalRolled;

  private final AtomicReference<ActiveRuntimeRefresh> pendingActiveRuntimeRefresh =
      new AtomicReference<>();

  private final AtomicReference<ConsensusSubscriptionPrefetchExecutor>
      activeRuntimeRefreshExecutor = new AtomicReference<>();

  private final DeliveryBatchState lingerBatch = new DeliveryBatchState();

  private volatile long observedSeekGeneration;

  private volatile long lastStatsLogTimeMs = System.currentTimeMillis();

  /** Wall-clock time of the most recent event poll and committed progress update. */
  private volatile long lastPollTimeMs = 0L;

  private volatile long lastProgressTimeMs = 0L;

  private final SubscriptionQueueTimeTracker timeTracker = new SubscriptionQueueTimeTracker();

  private volatile long lastPrefetchDurationMs;
  private volatile PrefetchRoundResult.Type lastPrefetchResult;
  private volatile String walReplayState = "NOT_SCANNED";

  // Accessed only by the serialized prefetch worker while holding the queue read lock.
  private boolean replayProgressObserved;
  private long lastObservedReplayCursor;
  private long lastReplayProgressNanos;
  private boolean replayStallWarningLogged;
  private long lastReplayStallWarningNanos;
  private WriterFrontier lastBlockedWriterFrontier;
  private boolean lastWriterBarrierInOrderedReplay;

  private volatile String lastConsumerId = "";

  private volatile long lastPendingAcceptedEntries = 0L;

  private volatile long lastWalAcceptedEntries = 0L;

  private volatile boolean pendingWalGapRetryRequested = false;

  private volatile long walGapWaitStartTimeMs = 0L;

  private volatile long lastWalGapWaitLogTimeMs = 0L;

  /** Fallback committed region progress from local persisted state. */
  private final RegionProgress fallbackCommittedRegionProgress;

  /** Whether an empty committed frontier represents prior state that needs WAL replay. */
  private final boolean startFromBeginningWhenEmpty;

  /** Recovery-time per-writer frontiers used to skip already committed entries after restart. */
  private final Map<WriterId, WriterProgress> recoveryWriterProgressByWriter =
      new ConcurrentHashMap<>();

  /**
   * Source-level dedup frontier for entries that have already been materialized into queue state.
   * The same request may first arrive through pendingEntries and later become visible from WAL; the
   * second path must not materialize it again.
   */
  private final Map<Integer, WriterProgress> materializedProgressByWriter =
      new ConcurrentHashMap<>();

  /**
   * Per-writer state used to release entries by writer progress and safe frontiers instead of a
   * region-level committed frontier.
   */
  private final Map<Integer, WriterState> writerStates = new ConcurrentHashMap<>();

  /**
   * Realtime writer buffers used by both pending replay and WAL catch-up so queue materialization
   * converges on the same per-writer representation before batch delivery.
   */
  private final Map<Integer, NavigableMap<Long, PreparedEntry>> realtimeEntriesByWriter =
      new ConcurrentHashMap<>();

  // Ordered replay keeps one raw head per writer. Each iterator can pass other writers without
  // converting or retaining their Tablets, so a long writer prefix cannot exhaust the memory
  // needed to find an older record from another writer.
  private final Map<Integer, WriterReplayState> orderedWriterReplay = new ConcurrentHashMap<>();
  private final Map<Integer, Long> retiredLeaderOnlyWriterLocalSeq = new ConcurrentHashMap<>();
  private volatile long lastOrderedWriterWalRollNanos = Long.MIN_VALUE;
  private Map<Integer, SafeFrontier> safeFrontierSnapshot;
  private long safeFrontierSnapshotVersion = Long.MIN_VALUE;
  private long orderedReplayStartSearchIndex = Long.MIN_VALUE;
  private int orderedWriterRoundRobinStart;
  private final AtomicLong orderedRequestBytes = new AtomicLong();
  private long reportedBrokenWalGeneration;
  private final Set<Long> reportedOrderedBrokenWalVersions = ConcurrentHashMap.newKeySet();
  private final Set<Long> reportedFastPathBrokenWalVersions = ConcurrentHashMap.newKeySet();

  /**
   * Local tail position used only when initialization starts without any persisted region progress.
   */
  private final long fallbackTailSearchIndex;

  /** Local sequence used to represent the position immediately before a writer's first record. */
  private static final long BEFORE_FIRST_LOCAL_SEQ = -1L;

  /** Writer-progress metadata for the current pending/WAL batch being assembled. */
  private volatile long batchPhysicalTime = 0L;

  private volatile int batchWriterNodeId = -1;
  private volatile String orderMode = TopicConstant.ORDER_MODE_DEFAULT_VALUE;

  protected enum ReplayLocateStatus {
    FOUND,
    AT_END,
    RETRY_LATER,
    LOCATE_MISS
  }

  private enum MaterializationResult {
    SUCCESS,
    ORDERED_REPLAY_REQUIRED,
    MEMORY_BLOCKED,
    WAL_GAP,
    WAL_SCAN_YIELDED,
    STALE;

    private boolean isMaterialized() {
      // A deferred flush leaves the new entry in the writer buffer alongside the reserved batch.
      return this == SUCCESS || this == ORDERED_REPLAY_REQUIRED;
    }
  }

  private enum InFlightAckResult {
    ACKED,
    REJECTED,
    MISSING
  }

  protected static final class ReplayLocateDecision {
    private final ReplayLocateStatus status;
    private final long startSearchIndex;
    private final RegionProgress recoveryRegionProgress;
    private final String detail;

    private ReplayLocateDecision(
        final ReplayLocateStatus status,
        final long startSearchIndex,
        final RegionProgress recoveryRegionProgress,
        final String detail) {
      this.status = status;
      this.startSearchIndex = startSearchIndex;
      this.recoveryRegionProgress = recoveryRegionProgress;
      this.detail = detail;
    }

    static ReplayLocateDecision found(
        final long startSearchIndex,
        final RegionProgress recoveryRegionProgress,
        final String detail) {
      return new ReplayLocateDecision(
          ReplayLocateStatus.FOUND, startSearchIndex, recoveryRegionProgress, detail);
    }

    static ReplayLocateDecision atEnd(
        final long startSearchIndex,
        final RegionProgress recoveryRegionProgress,
        final String detail) {
      return new ReplayLocateDecision(
          ReplayLocateStatus.AT_END, startSearchIndex, recoveryRegionProgress, detail);
    }

    static ReplayLocateDecision locateMiss(
        final RegionProgress recoveryRegionProgress, final String detail) {
      return new ReplayLocateDecision(
          ReplayLocateStatus.LOCATE_MISS, Long.MIN_VALUE, recoveryRegionProgress, detail);
    }

    static ReplayLocateDecision retryLater(
        final RegionProgress recoveryRegionProgress, final String detail) {
      return new ReplayLocateDecision(
          ReplayLocateStatus.RETRY_LATER, Long.MIN_VALUE, recoveryRegionProgress, detail);
    }

    static ReplayLocateDecision retryLater(
        final long startSearchIndex,
        final RegionProgress recoveryRegionProgress,
        final String detail) {
      return new ReplayLocateDecision(
          ReplayLocateStatus.RETRY_LATER, startSearchIndex, recoveryRegionProgress, detail);
    }

    protected ReplayLocateStatus getStatus() {
      return status;
    }

    protected long getStartSearchIndex() {
      return startSearchIndex;
    }

    protected RegionProgress getRecoveryRegionProgress() {
      return recoveryRegionProgress;
    }

    protected String getDetail() {
      return detail;
    }
  }

  private static final class WakeableIndexedConsensusQueue
      extends LinkedBlockingDeque<IndexedConsensusRequest> implements SubscriptionQueueAdmission {

    private final Runnable wakeupHook;
    private final Supplier<SubscriptionQueueRejectionReason> admissionSupplier;
    private final Consumer<SubscriptionQueueRejectionReason> rejectionListener;
    private final IoTConsensusMemoryManager requestMemoryManager =
        IoTConsensusMemoryManager.getInstance();
    private final AtomicLong retainedRequestBytes = new AtomicLong(0L);
    private final Map<Integer, Integer> pendingWriterCounts = new HashMap<>();
    // The registry reads this immediately after offer on the same writer thread. A queue-wide
    // value could be overwritten by another writer before the registry logs the rejection.
    private final ThreadLocal<SubscriptionQueueRejectionReason> lastOfferRejectionReason =
        ThreadLocal.withInitial(() -> SubscriptionQueueRejectionReason.NONE);

    private WakeableIndexedConsensusQueue(
        final int capacity,
        final Runnable wakeupHook,
        final Supplier<SubscriptionQueueRejectionReason> admissionSupplier,
        final Consumer<SubscriptionQueueRejectionReason> rejectionListener) {
      super(capacity);
      this.wakeupHook = wakeupHook;
      this.admissionSupplier = admissionSupplier;
      this.rejectionListener = rejectionListener;
    }

    private boolean reject(final SubscriptionQueueRejectionReason reason) {
      final SubscriptionQueueRejectionReason effectiveReason =
          Objects.isNull(reason) ? SubscriptionQueueRejectionReason.QUEUE_CAPACITY : reason;
      lastOfferRejectionReason.set(effectiveReason);
      rejectionListener.accept(effectiveReason);
      return effectiveReason != SubscriptionQueueRejectionReason.INACTIVE_OR_CLOSED;
    }

    @Override
    public boolean offer(final IndexedConsensusRequest request) {
      final boolean offered;
      boolean wakeupRequired = false;
      synchronized (this) {
        final SubscriptionQueueRejectionReason admissionReason = admissionSupplier.get();
        if (admissionReason != SubscriptionQueueRejectionReason.NONE) {
          wakeupRequired = reject(admissionReason);
          offered = false;
        } else if (!requestMemoryManager.reserve(request)) {
          wakeupRequired = reject(SubscriptionQueueRejectionReason.CONSENSUS_REQUEST_MEMORY_LIMIT);
          offered = false;
        } else {
          try {
            offered = super.offer(request);
          } catch (final Throwable t) {
            requestMemoryManager.free(request);
            throw t;
          }
          if (offered) {
            retainedRequestBytes.addAndGet(request.getRetainedMemorySize());
            if (hasComparableWriterProgress(request)) {
              pendingWriterCounts.merge(request.getNodeId(), 1, Integer::sum);
            }
          } else {
            requestMemoryManager.free(request);
            wakeupRequired = reject(SubscriptionQueueRejectionReason.QUEUE_CAPACITY);
          }
        }
      }
      // The rejected request remains available in WAL. Wake the replay worker so a queue that has
      // already gone dormant does not wait for a later successful realtime offer to make progress.
      if (offered || wakeupRequired) {
        wakeupHook.run();
      }
      return offered;
    }

    @Override
    public synchronized void clear() {
      IndexedConsensusRequest request;
      while (Objects.nonNull(request = super.poll())) {
        release(request);
      }
    }

    private synchronized void release(final IndexedConsensusRequest request) {
      retainedRequestBytes.addAndGet(-request.getRetainedMemorySize());
      requestMemoryManager.free(request);
      if (hasComparableWriterProgress(request)) {
        pendingWriterCounts.computeIfPresent(
            request.getNodeId(), (writerNodeId, count) -> count <= 1 ? null : count - 1);
      }
    }

    private synchronized void consume(final IndexedConsensusRequest request) {
      if (super.removeFirstOccurrence(request)) {
        release(request);
      }
    }

    private long getRetainedRequestBytes() {
      return retainedRequestBytes.get();
    }

    private synchronized boolean hasPendingEntriesForInactiveWriter(
        final Set<Integer> activeWriterNodeIds) {
      if (pendingWriterCounts.size() == 1) {
        return !isWriterRuntimeActive(
            activeWriterNodeIds, pendingWriterCounts.keySet().iterator().next());
      }
      for (final int writerNodeId : pendingWriterCounts.keySet()) {
        if (!isWriterRuntimeActive(activeWriterNodeIds, writerNodeId)) {
          return true;
        }
      }
      return false;
    }

    private static boolean hasComparableWriterProgress(final IndexedConsensusRequest request) {
      return request.getNodeId() >= 0
          && request.getPhysicalTime() >= 0
          && request.getProgressLocalSeq() >= 0;
    }

    @Override
    public SubscriptionQueueRejectionReason getLastRejectionReason() {
      return lastOfferRejectionReason.get();
    }
  }

  private static final class PendingSeekRequest {

    private final long targetSearchIndex;
    private final RegionProgress committedRegionProgress;
    private final String seekReason;
    private final boolean explicitSeek;
    private final boolean emptyReplayStartsFromBeginning;
    private final boolean previousPrefetchInitialized;
    private final long previousSeekGeneration;
    private final long targetSeekGeneration;

    private boolean completed = false;
    private RuntimeException failure;

    private PendingSeekRequest(
        final long targetSearchIndex,
        final RegionProgress committedRegionProgress,
        final String seekReason,
        final boolean explicitSeek,
        final boolean emptyReplayStartsFromBeginning,
        final boolean previousPrefetchInitialized,
        final long previousSeekGeneration,
        final long targetSeekGeneration) {
      this.targetSearchIndex = targetSearchIndex;
      this.committedRegionProgress = committedRegionProgress;
      this.seekReason = seekReason;
      this.explicitSeek = explicitSeek;
      this.emptyReplayStartsFromBeginning = emptyReplayStartsFromBeginning;
      this.previousPrefetchInitialized = previousPrefetchInitialized;
      this.previousSeekGeneration = previousSeekGeneration;
      this.targetSeekGeneration = targetSeekGeneration;
    }

    private synchronized void complete() {
      completed = true;
      notifyAll();
    }

    private synchronized void fail(final RuntimeException failure) {
      this.failure = failure;
      completed = true;
      notifyAll();
    }

    private synchronized void awaitCompletion() {
      while (!completed) {
        try {
          wait(50L);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new RuntimeException(
              DataNodePipeMessages
                  .PIPE_EXCEPTION_INTERRUPTED_WHILE_WAITING_FOR_SEEK_APPLICATION_7C7ECAF2,
              e);
        }
      }
      if (failure != null) {
        throw failure;
      }
    }
  }

  private static final class ActiveRuntimeRefresh {
    private final long seekGeneration;
    private volatile long retryAfterNanos;
    private volatile long retryDelayNanos = INITIAL_RUNTIME_REFRESH_RETRY_DELAY_NANOS;
    private volatile boolean walRolled;
    private volatile boolean locateFailed;

    private ActiveRuntimeRefresh(final long seekGeneration) {
      this.seekGeneration = seekGeneration;
    }

    private boolean isRetryReady() {
      return retryAfterNanos == 0L || System.nanoTime() - retryAfterNanos >= 0L;
    }

    private void deferRetry() {
      final long delayNanos = retryDelayNanos;
      retryAfterNanos = System.nanoTime() + delayNanos;
      retryDelayNanos = Math.min(delayNanos * 2L, MAX_RUNTIME_REFRESH_RETRY_DELAY_NANOS);
    }
  }

  public ConsensusPrefetchingQueue(
      final String consumerGroupId,
      final String topicName,
      final String orderMode,
      final ConsensusGroupId consensusGroupId,
      final IoTConsensusServerImpl serverImpl,
      final SubscriptionWalRetentionPolicy retentionPolicy,
      final ConsensusLogToTabletConverter converter,
      final ConsensusSubscriptionCommitManager commitManager,
      final RegionProgress fallbackCommittedRegionProgress,
      final long tailStartSearchIndex,
      final long initialRuntimeVersion,
      final boolean initialActive) {
    this(
        consumerGroupId,
        topicName,
        orderMode,
        consensusGroupId,
        serverImpl,
        retentionPolicy,
        converter,
        commitManager,
        fallbackCommittedRegionProgress,
        tailStartSearchIndex,
        initialRuntimeVersion,
        initialActive,
        false,
        true);
  }

  public ConsensusPrefetchingQueue(
      final String consumerGroupId,
      final String topicName,
      final String orderMode,
      final ConsensusGroupId consensusGroupId,
      final IoTConsensusServerImpl serverImpl,
      final SubscriptionWalRetentionPolicy retentionPolicy,
      final ConsensusLogToTabletConverter converter,
      final ConsensusSubscriptionCommitManager commitManager,
      final RegionProgress fallbackCommittedRegionProgress,
      final long tailStartSearchIndex,
      final long initialRuntimeVersion,
      final boolean initialActive,
      final boolean replaceDetachedRetention) {
    this(
        consumerGroupId,
        topicName,
        orderMode,
        consensusGroupId,
        serverImpl,
        retentionPolicy,
        converter,
        commitManager,
        fallbackCommittedRegionProgress,
        tailStartSearchIndex,
        initialRuntimeVersion,
        initialActive,
        replaceDetachedRetention,
        true);
  }

  public ConsensusPrefetchingQueue(
      final String consumerGroupId,
      final String topicName,
      final String orderMode,
      final ConsensusGroupId consensusGroupId,
      final IoTConsensusServerImpl serverImpl,
      final SubscriptionWalRetentionPolicy retentionPolicy,
      final ConsensusLogToTabletConverter converter,
      final ConsensusSubscriptionCommitManager commitManager,
      final RegionProgress fallbackCommittedRegionProgress,
      final long tailStartSearchIndex,
      final long initialRuntimeVersion,
      final boolean initialActive,
      final boolean replaceDetachedRetention,
      final boolean startFromBeginningWhenEmpty) {
    this.consumerGroupId = consumerGroupId;
    this.topicName = topicName;
    this.consensusGroupId = consensusGroupId;
    this.consensusGroupIdString = consensusGroupId.toString();
    this.serverImpl = serverImpl;
    this.consensusReqReader = serverImpl.getConsensusReqReader();
    this.retentionPolicy = retentionPolicy;
    this.converter = converter;
    this.tableModel = converter.isTableModel();
    this.commitManager = commitManager;
    this.subscriptionMemoryManager = SubscriptionDataNodeResourceManager.memory();
    this.subscriptionMemoryHandle = subscriptionMemoryManager.registerQueue();
    this.subscriptionMemoryHandle.setActive(initialActive);
    this.fallbackCommittedRegionProgress = fallbackCommittedRegionProgress;
    this.startFromBeginningWhenEmpty = startFromBeginningWhenEmpty;
    this.fallbackTailSearchIndex = tailStartSearchIndex;
    this.runtimeVersion = initialRuntimeVersion;
    this.isActive = initialActive;
    this.orderMode = TopicConfig.normalizeOrderMode(orderMode);

    this.seekGeneration = new AtomicLong(0);
    this.nextExpectedSearchIndex = new AtomicLong(tailStartSearchIndex);

    this.prefetchingQueue = new PriorityBlockingQueue<>();
    this.inFlightEvents = new ConcurrentHashMap<>();
    this.observedSeekGeneration = seekGeneration.get();

    // Register pending queue early so we don't miss real-time writes
    this.pendingEntries =
        new WakeableIndexedConsensusQueue(
            PENDING_QUEUE_CAPACITY,
            this::requestPrefetchForRealtimeEntry,
            this::getRealtimeAdmissionRejectionReason,
            this::recordRealtimeAdmissionRejection);
    if (replaceDetachedRetention) {
      serverImpl.replaceDetachedSubscriptionRetentionWithQueue(
          ConsensusSubscriptionWalRetention.generateRetentionId(
              consumerGroupId, topicName, consensusGroupId),
          pendingEntries,
          retentionPolicy,
          this::getRequiredRetainedMinVersionId);
    } else {
      serverImpl.registerSubscriptionQueue(
          pendingEntries,
          retentionPolicy,
          this::getRequiredRetainedMinVersionId,
          ConsensusSubscriptionWalRetention.generateRetentionId(
              consumerGroupId, topicName, consensusGroupId));
    }

    LOGGER.info(
        DataNodePipeMessages
            .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_CREATED_DORMANT_CONSUMERGROUPID_863BC6D6,
        consumerGroupId,
        topicName,
        this.orderMode,
        consensusGroupId,
        fallbackCommittedRegionProgress,
        tailStartSearchIndex,
        initialRuntimeVersion,
        initialActive);

    // Register metrics
    ConsensusSubscriptionPrefetchingQueueMetrics.getInstance().register(this);
  }

  @TestOnly
  void setSubscriptionMemoryManager(final SubscriptionMemoryManager subscriptionMemoryManager) {
    if (retainedTabletBytes.get() != 0L) {
      throw new IllegalStateException();
    }
    if (Objects.nonNull(this.subscriptionMemoryHandle)) {
      this.subscriptionMemoryHandle.close();
    }
    this.subscriptionMemoryManager = Objects.requireNonNull(subscriptionMemoryManager);
    this.subscriptionMemoryHandle = this.subscriptionMemoryManager.registerQueue();
    this.subscriptionMemoryHandle.setActive(isActive);
    memoryBlockedEntryBytes = -1L;
    realtimeAdmissionBlocked.set(false);
  }

  // ======================== Lock Operations ========================

  private void acquireReadLock() {
    lock.readLock().lock();
  }

  private void releaseReadLock() {
    lock.readLock().unlock();
  }

  private void acquireWriteLock() {
    lock.writeLock().lock();
  }

  private void releaseWriteLock() {
    lock.writeLock().unlock();
  }

  private void requestPrefetch() {
    if (closeRequested || isClosed || prefetchSuperseded) {
      return;
    }
    final ConsensusPrefetchSubtask subtask = ensurePrefetchSubtaskBound();
    if (Objects.nonNull(subtask)) {
      subtask.requestWakeupNow();
    }
  }

  public void wakeUpForTopicConfigChange(final boolean isTableModel) {
    if (tableModel == isTableModel) {
      requestPrefetch();
    }
  }

  private long getRecycleUncommittedEventIntervalMs() {
    return SubscriptionAgent.topic()
        .getTopicRecycleUncommittedEventIntervalMs(topicName, tableModel);
  }

  private void requestPrefetchForRealtimeEntry() {
    if (!hasReachedPrefetchLimit()) {
      requestPrefetch();
    }
  }

  private boolean hasReachedPrefetchLimit() {
    // Reserve half of the active queue's fair share for speculative read-ahead. Retained bytes
    // include in-flight events, so polling without ACK cannot bypass the memory target. Allow an
    // empty delivery queue to make progress even when a single entry exceeds the target; the
    // shared memory manager still enforces the hard allocation limit.
    return prefetchingQueue.size() >= MAX_PREFETCHING_QUEUE_SIZE
        || (!prefetchingQueue.isEmpty()
            && retainedTabletBytes.get()
                >= Math.max(1L, subscriptionMemoryHandle.getMemoryQuotaInBytes() / 2L));
  }

  private boolean hasReachedPrefetchLimit(final DeliveryBatchState batchState) {
    // The current batch becomes one more event when flushed. Stop conversion before that event
    // fills the delivery queue so the unprocessed pending suffix stays queued.
    return hasReachedPrefetchLimit()
        || (!batchState.isEmpty() && prefetchingQueue.size() >= MAX_PREFETCHING_QUEUE_SIZE - 1);
  }

  private SubscriptionQueueRejectionReason getRealtimeAdmissionRejectionReason() {
    if (!isActive || closeRequested || isClosed || prefetchSuperseded) {
      return SubscriptionQueueRejectionReason.INACTIVE_OR_CLOSED;
    }
    if (realtimeAdmissionBlocked.get()) {
      return realtimeAdmissionBlockReason;
    }
    // Pending requests have their own bounded queue and consensus memory accounting. Subscription
    // memory pressure must stop materialization without forcing admitted realtime data into WAL.
    return SubscriptionQueueRejectionReason.NONE;
  }

  private void blockRealtimeAdmission(final SubscriptionQueueRejectionReason reason) {
    realtimeAdmissionBlockReason = reason;
    realtimeAdmissionBlocked.set(true);
  }

  private void unblockRealtimeAdmission() {
    realtimeAdmissionBlocked.set(false);
  }

  private void recordRealtimeAdmissionRejection(
      final SubscriptionQueueRejectionReason rejectionReason) {
    if (Objects.isNull(rejectionReason)
        || rejectionReason == SubscriptionQueueRejectionReason.NONE) {
      return;
    }
    lastRejectionReason.set(rejectionReason);
    realtimeAdmissionRejectionCount.incrementAndGet();
    realtimeAdmissionRejectionsByReason.incrementAndGet(rejectionReason.ordinal());
    recordMemoryRejection(rejectionReason);
  }

  private void recordMemoryRejection(final SubscriptionQueueRejectionReason rejectionReason) {
    if (rejectionReason == SubscriptionQueueRejectionReason.SUBSCRIPTION_MEMORY_QUOTA
        || rejectionReason == SubscriptionQueueRejectionReason.SUBSCRIPTION_MEMORY_LIMIT) {
      subscriptionMemoryRejectionCount.incrementAndGet();
    } else if (rejectionReason == SubscriptionQueueRejectionReason.SUBSCRIPTION_OVERSIZED_ENTRY) {
      oversizedEntryRejectionCount.incrementAndGet();
    }
  }

  ConsensusSubscriptionPrefetchExecutor currentPrefetchExecutor() {
    return ConsensusSubscriptionPrefetchExecutorManager.getInstance().getExecutor();
  }

  private ConsensusPrefetchSubtask ensurePrefetchSubtaskBound() {
    if (closeRequested || isClosed) {
      return null;
    }

    final ConsensusSubscriptionPrefetchExecutor currentExecutor = currentPrefetchExecutor();
    if (Objects.isNull(currentExecutor)) {
      return null;
    }

    final ConsensusPrefetchSubtask currentSubtask = prefetchSubtask;
    if (Objects.nonNull(currentSubtask)
        && prefetchExecutor == currentExecutor
        && !currentSubtask.isClosed()) {
      return currentSubtask;
    }

    synchronized (prefetchBindingLock) {
      if (closeRequested || isClosed) {
        return null;
      }

      if (Objects.nonNull(prefetchSubtask)
          && prefetchExecutor == currentExecutor
          && !prefetchSubtask.isClosed()) {
        return prefetchSubtask;
      }

      final ConsensusPrefetchSubtask staleSubtask = prefetchSubtask;
      final ConsensusSubscriptionPrefetchExecutor staleExecutor = prefetchExecutor;
      if (Objects.nonNull(staleSubtask)
          && Objects.nonNull(staleExecutor)
          && (staleExecutor != currentExecutor || staleSubtask.isClosed())
          && !staleExecutor.isShutdown()) {
        staleExecutor.deregister(staleSubtask);
      }

      final ConsensusPrefetchSubtask newSubtask = new ConsensusPrefetchSubtask(this);
      if (!currentExecutor.register(newSubtask)) {
        return null;
      }
      prefetchExecutor = currentExecutor;
      prefetchSubtask = newSubtask;
      return newSubtask;
    }
  }

  private Pair<ConsensusSubscriptionPrefetchExecutor, ConsensusPrefetchSubtask>
      detachPrefetchSubtask() {
    synchronized (prefetchBindingLock) {
      final Pair<ConsensusSubscriptionPrefetchExecutor, ConsensusPrefetchSubtask> detached =
          new Pair<>(prefetchExecutor, prefetchSubtask);
      prefetchExecutor = null;
      prefetchSubtask = null;
      return detached;
    }
  }

  private boolean shouldWakePrefetchAfterEmptyPoll() {
    if (!prefetchInitialized || isClosed || closeRequested || pendingSeekRequest != null) {
      return false;
    }

    final ConsensusSubscriptionPrefetchExecutor currentExecutor = currentPrefetchExecutor();
    if (Objects.isNull(currentExecutor)) {
      return false;
    }

    final ConsensusPrefetchSubtask currentSubtask = prefetchSubtask;
    final boolean bindingMissing =
        Objects.isNull(currentSubtask)
            || currentSubtask.isClosed()
            || Objects.isNull(prefetchExecutor)
            || prefetchExecutor.isShutdown()
            || prefetchExecutor != currentExecutor;
    if (!bindingMissing) {
      // Replicated WAL entries do not update the local search index or enter the realtime queue.
      // The local WAL frontier can advance after the last offer or ack wakeup has completed.
      return !currentSubtask.isScheduledOrRunning()
          && (hasUnobservedReplicatedWalEntries() || hasUnobservedLocalWalLag());
    }

    return hasUnobservedReplicatedWalEntries()
        || hasImmediatePrefetchableWork()
        || !orderedWriterReplay.isEmpty()
        || hasHistoricalWalLag()
        || !lingerBatch.isEmpty()
        || !inFlightEvents.isEmpty()
        || computeWatermarkDelayMs() > 0L;
  }

  private boolean hasUnobservedReplicatedWalEntries() {
    return consensusReqReader instanceof WALNode
        && ((WALNode) consensusReqReader).getReplicatedWalVersion()
            != lastPrefetchReplicatedWalVersion;
  }

  // ======================== Poll ========================

  public SubscriptionEvent poll(final String consumerId) {
    return poll(consumerId, null);
  }

  public SubscriptionEvent poll(final String consumerId, final RegionProgress regionProgress) {
    return poll(
        consumerId,
        regionProgress,
        null,
        new PollTimer(System.currentTimeMillis(), SubscriptionAgent.receiver().remainingMs()));
  }

  public SubscriptionEvent poll(
      final String consumerId, final RegionProgress regionProgress, final PollTimer timer) {
    return poll(consumerId, regionProgress, null, timer);
  }

  public SubscriptionEvent poll(
      final String consumerId,
      final RegionProgress regionProgress,
      final RegionProgress clientCommittedRegionProgress,
      final PollTimer timer) {
    timer.update();
    if (timer.isExpired()) {
      return null;
    }
    if (!retryPendingRuntimeActivation()) {
      final String recoveryError = pendingRuntimeRecoveryError.get();
      return Objects.isNull(recoveryError) ? null : generateErrorResponse(recoveryError, true);
    }
    requestActiveRuntimeRefresh();
    final String recoveryError = pendingRuntimeRecoveryError.get();
    if (Objects.nonNull(recoveryError)) {
      return generateErrorResponse(recoveryError, true);
    }
    try {
      timer.update();
      if (timer.isExpired()
          || !lock.readLock().tryLock(timer.remainingMs(), TimeUnit.MILLISECONDS)) {
        return null;
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_INTERRUPTED_WHILE_POLLING_B7CFF5FD,
          this,
          e);
      return null;
    }
    try {
      timer.update();
      if (timer.isExpired() || isClosed || closeRequested || !isActive) {
        return null;
      }
      final String walReplayError = pendingWalReplayError.getAndSet(null);
      if (Objects.nonNull(walReplayError)) {
        return generateErrorResponse(walReplayError, true);
      }
      if (!prefetchInitialized && !initPrefetch(clientCommittedRegionProgress)) {
        return null;
      }
      if (pendingSeekRequest != null) {
        return null;
      }
      final SubscriptionEvent event = pollInternal(consumerId, timer);
      if (Objects.nonNull(event) && !hasReachedPrefetchLimit()) {
        requestPrefetch();
      } else if (Objects.isNull(event) && shouldWakePrefetchAfterEmptyPoll()) {
        requestPrefetch();
      }
      // Deliver reserved events first so ACK can drain memory. An entry that cannot fit even in an
      // empty queue is an explicit configuration error, with no replay/commit progress advancement.
      final long blockedEntryBytes = memoryBlockedEntryBytes;
      if (Objects.isNull(event)
          && blockedEntryBytes > 0L
          && subscriptionMemoryHandle.inspectRejection(blockedEntryBytes)
              == SubscriptionMemoryManager.AllocationRejectionReason.OVERSIZED_ENTRY) {
        return new SubscriptionEvent(
            SubscriptionPollResponseType.ERROR.getType(),
            new ErrorPayload(
                String.format(
                    DataNodePipeMessages
                        .MESSAGE_ARG_SUBSCRIPTION_ENTRY_REQUIRES_ARG_BYTES_ABOVE_THE_CURRENT_PER_QUEUE_MAXIMUM_ARG_BYTES_DATANODE_BUDGET_ARG_BYTES_REDUCE_THE_WRITE_BATCH_FIELD_SIZE_OR_INCREASE_SUBSCRIPTION_MATERIALIZATION_MEMORY_WAL_PROGRESS_HAS_NOT_ADVANCED_AFCBC7FC,
                    SubscriptionQueueRejectionReason.SUBSCRIPTION_OVERSIZED_ENTRY.getCode(),
                    blockedEntryBytes,
                    subscriptionMemoryHandle.getMaximumMemorySizeInBytes(),
                    subscriptionMemoryManager.getTotalMemorySizeInBytes()),
                true),
            createNonCommittableContext(IoTDBDescriptor.getInstance().getConfig().getDataNodeId()));
      }
      return event;
    } finally {
      releaseReadLock();
    }
  }

  private boolean initPrefetch(final RegionProgress clientCommittedRegionProgress) {
    synchronized (prefetchInitializationLock) {
      return initPrefetchUnderInitializationLock(clientCommittedRegionProgress);
    }
  }

  private boolean initPrefetchUnderInitializationLock(
      final RegionProgress clientCommittedRegionProgress) {
    if (prefetchInitialized) {
      return true; // double-check under synchronization
    }

    commitManager.mergeConfirmedProgress(
        consumerGroupId, topicName, consensusGroupId, fallbackCommittedRegionProgress);
    commitManager.mergeClientCommittedProgress(
        consumerGroupId, topicName, consensusGroupId, clientCommittedRegionProgress);
    if (!commitManager.refreshPendingInitialProgress(
        consumerGroupId, topicName, consensusGroupId)) {
      return false;
    }

    // Claim transient commit ownership and discard any stale in-flight state left by a previous
    // queue or deactivation cycle before snapshotting committed progress and starting replay.
    commitManager.claimTransientInFlightState(
        consumerGroupId, topicName, consensusGroupId, transientCommitOwnerToken);
    prefetchSuperseded = false;
    // The legacy poll progress map contains delivered positions, including positions with no ACK.
    // Only the separate client-confirmed map has already been merged into the commit manager.
    ReplayLocateDecision resolvedStart;
    while (true) {
      final CommittedProgressSnapshot snapshot =
          commitManager.getCommittedProgressSnapshot(consumerGroupId, topicName, consensusGroupId);
      final boolean effectiveStartFromBeginningWhenEmpty =
          snapshot.hasEmptyReplayStartMode()
              ? snapshot.isEmptyReplayStartsFromBeginning()
              : startFromBeginningWhenEmpty;
      final boolean usePersistedTailSearchIndex =
          !effectiveStartFromBeginningWhenEmpty
              && snapshot.hasEmptyReplayStartAnchor()
              && snapshot.getEmptyReplayStartSearchIndex() >= FIRST_CONSENSUS_SEARCH_INDEX;
      final RegionProgress committedRegionProgress = snapshot.getRegionProgress();
      final RegionProgress recoveryRegionProgress =
          committedRegionProgress.getWriterPositions().isEmpty()
                  && !effectiveStartFromBeginningWhenEmpty
                  && snapshot.hasEmptyReplayStartAnchor()
                  && !usePersistedTailSearchIndex
              ? snapshot.getEmptyReplayStartRegionProgress()
              : committedRegionProgress;
      final ReplayLocateDecision candidateStart =
          resolveInitReplayStartDecision(
              recoveryRegionProgress,
              DataNodePipeMessages.MESSAGE_COMMITTED_REGION_PROGRESS_FALLBACK_237C42FD,
              effectiveStartFromBeginningWhenEmpty,
              usePersistedTailSearchIndex ? snapshot.getEmptyReplayStartSearchIndex() : -1L);
      if (candidateStart.getStatus() == ReplayLocateStatus.RETRY_LATER) {
        // A rolling or temporarily unreadable WAL must leave initialization dormant. The next poll
        // repeats the lookup before installing recovery frontiers or advancing the replay cursor.
        return false;
      }

      if (!commitManager.runIfCommittedProgressUnchanged(
          consumerGroupId,
          topicName,
          consensusGroupId,
          snapshot.getRevision(),
          () -> {
            clearRecoveryWriterProgress();
            final RegionProgress effectiveRecoveryRegionProgress =
                candidateStart.getRecoveryRegionProgress();
            if (Objects.nonNull(effectiveRecoveryRegionProgress)
                && !effectiveRecoveryRegionProgress.getWriterPositions().isEmpty()) {
              installRecoveryWriterProgress(effectiveRecoveryRegionProgress);
            }
            this.nextExpectedSearchIndex.set(candidateStart.getStartSearchIndex());
            this.seekEpoch = committedRegionProgress.getSeekEpoch();
            // Use the same factory as cursor resets. The default implementation still returns null
            // for readers without WAL support.
            resetSubscriptionWALPosition(candidateStart.getStartSearchIndex());
            this.prefetchInitialized = true;
            timeTracker.start();
            this.observedSeekGeneration = seekGeneration.get();
            discardBatch(this.lingerBatch);
            resetBatchWriterProgress();
            refreshCommittedWalRetentionBoundAndNotify();
          })) {
        // A commit or confirmed client checkpoint arrived during WAL lookup. Leave initialization
        // dormant so the next poll resolves a replay start from a fresh snapshot.
        return false;
      }
      resolvedStart = candidateStart;
      break;
    }

    LOGGER.info(
        DataNodePipeMessages
            .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_PREFETCH_INITIALIZED_STARTSEARCHINDEX_69B53EE6,
        this,
        resolvedStart.getStartSearchIndex(),
        resolvedStart.getDetail(),
        recoveryWriterProgressByWriter.size());

    requestPrefetch();
    return true;
  }

  private ReplayLocateDecision resolveInitReplayStartDecision(
      final RegionProgress recoveryRegionProgress,
      final String progressSource,
      final boolean startFromBeginningWhenEmpty,
      final long emptyFrontierTailStartSearchIndex) {
    if (Objects.isNull(recoveryRegionProgress)
        || recoveryRegionProgress.getWriterPositions().isEmpty()) {
      final long emptyFrontierStartSearchIndex =
          startFromBeginningWhenEmpty
              ? FIRST_CONSENSUS_SEARCH_INDEX
              : emptyFrontierTailStartSearchIndex >= FIRST_CONSENSUS_SEARCH_INDEX
                  ? Math.min(emptyFrontierTailStartSearchIndex, fallbackTailSearchIndex)
                  : fallbackTailSearchIndex;
      return ReplayLocateDecision.found(
          emptyFrontierStartSearchIndex,
          new RegionProgress(Collections.emptyMap()),
          String.format(
              DataNodePipeMessages.MESSAGE_ARG_TAIL_START_WITHOUT_PROGRESS_F2F00AE5,
              String.valueOf(progressSource)));
    }
    if (!(consensusReqReader instanceof WALNode)) {
      throw new IllegalStateException(
          String.format(
              DataNodePipeMessages
                  .PIPE_EXCEPTION_CONSENSUSPREFETCHINGQUEUE_S_CANNOT_RECOVER_FROM_NON_EMPTY_C1B367EF,
              this,
              recoveryRegionProgress));
    }

    final ReplayLocateDecision replayTarget =
        locateReplayStartForRegionProgress(recoveryRegionProgress, true);
    switch (replayTarget.getStatus()) {
      case FOUND:
      case AT_END:
        final long resolvedReplayStartSearchIndex =
            replayTarget.getStatus() == ReplayLocateStatus.AT_END
                ? Math.min(replayTarget.getStartSearchIndex(), fallbackTailSearchIndex)
                : replayTarget.getStartSearchIndex();
        return new ReplayLocateDecision(
            replayTarget.getStatus(),
            resolvedReplayStartSearchIndex,
            replayTarget.getRecoveryRegionProgress(),
            progressSource + " (" + replayTarget.getDetail() + ")");
      case RETRY_LATER:
        return replayTarget;
      case LOCATE_MISS:
      default:
        throw new IllegalStateException(
            String.format(
                DataNodePipeMessages
                    .PIPE_EXCEPTION_CONSENSUSPREFETCHINGQUEUE_S_CANNOT_INITIALIZE_REPLAY_START_E02DE40E,
                this,
                recoveryRegionProgress,
                replayTarget.getDetail()));
    }
  }

  private void installRecoveryWriterProgress(final RegionProgress regionProgress) {
    recoveryWriterProgressByWriter.clear();
    recoveryWriterProgressByWriter.putAll(regionProgress.getWriterPositions());
    retiredLeaderOnlyWriterLocalSeq.clear();
    regionProgress
        .getWriterPositions()
        .keySet()
        .forEach(writerId -> trackWriterState(writerId.getNodeId()));
  }

  private RegionProgress mergeRecoveryRegionProgress(
      final RegionProgress first, final RegionProgress second) {
    if (Objects.isNull(first)) {
      return second;
    }
    if (Objects.isNull(second)) {
      return first;
    }
    return ConsensusSubscriptionCommitManager.mergeRegionProgress(first, second);
  }

  private void clearRecoveryWriterProgress() {
    recoveryWriterProgressByWriter.clear();
  }

  private boolean shouldSkipForRecoveryProgress(final IndexedConsensusRequest request) {
    if (recoveryWriterProgressByWriter.isEmpty()) {
      return false;
    }
    return isRequestCoveredByRegionProgress(request, recoveryWriterProgressByWriter, true);
  }

  private boolean hasComparableWriterProgress(final IndexedConsensusRequest request) {
    return request.getNodeId() >= 0
        && request.getPhysicalTime() >= 0
        && request.getProgressLocalSeq() >= 0;
  }

  private WriterId toWriterId(final IndexedConsensusRequest request) {
    return new WriterId(consensusGroupIdString, request.getNodeId());
  }

  private WriterProgress toWriterProgress(final IndexedConsensusRequest request) {
    return new WriterProgress(request.getPhysicalTime(), request.getProgressLocalSeq());
  }

  private boolean isRequestCoveredByRegionProgress(
      final IndexedConsensusRequest request,
      final Map<WriterId, WriterProgress> regionProgressByWriter,
      final boolean seekAfter) {
    if (!hasComparableWriterProgress(request)) {
      return false;
    }
    final WriterProgress committedProgress = regionProgressByWriter.get(toWriterId(request));
    if (Objects.isNull(committedProgress)) {
      return false;
    }
    final int cmp = compareWriterProgress(toWriterProgress(request), committedProgress);
    return seekAfter ? cmp <= 0 : cmp < 0;
  }

  private WriterProgress decrementWriterProgress(final WriterProgress writerProgress) {
    return new WriterProgress(
        writerProgress.getPhysicalTime(),
        writerProgress.getLocalSeq() > 0L
            ? writerProgress.getLocalSeq() - 1L
            : BEFORE_FIRST_LOCAL_SEQ);
  }

  protected ReplayLocateDecision scanReplayStartForRequests(
      final Iterator<IndexedConsensusRequest> requests,
      final RegionProgress regionProgress,
      final boolean seekAfter) {
    final Map<WriterId, WriterProgress> requestedWriterProgress = new LinkedHashMap<>();
    if (Objects.nonNull(regionProgress)) {
      regionProgress
          .getWriterPositions()
          .forEach(
              (writerId, writerProgress) -> {
                if (Objects.nonNull(writerId) && Objects.nonNull(writerProgress)) {
                  requestedWriterProgress.put(writerId, writerProgress);
                }
              });
    }
    final Map<WriterId, WriterProgress> effectiveRecoveryWriterProgress =
        new LinkedHashMap<>(requestedWriterProgress);
    final Set<WriterId> exactVisibleWriterIds = new LinkedHashSet<>();
    Long firstUncoveredLocalSearchIndex = null;
    long maxVisibleLocalSearchIndex = Long.MIN_VALUE;

    while (requests.hasNext()) {
      final IndexedConsensusRequest request = requests.next();
      if (request.getSearchIndex() >= 0) {
        maxVisibleLocalSearchIndex = Math.max(maxVisibleLocalSearchIndex, request.getSearchIndex());
      }
      if (!hasComparableWriterProgress(request)) {
        continue;
      }

      final WriterId writerId = toWriterId(request);
      final WriterProgress requestProgress = toWriterProgress(request);
      final WriterProgress storedWriterProgress = requestedWriterProgress.get(writerId);
      if (!seekAfter
          && Objects.nonNull(storedWriterProgress)
          && compareWriterProgress(requestProgress, storedWriterProgress) == 0) {
        exactVisibleWriterIds.add(writerId);
      }

      final boolean covered =
          isRequestCoveredByRegionProgress(request, requestedWriterProgress, seekAfter);
      if (covered) {
        continue;
      }

      if (request.getSearchIndex() >= 0) {
        if (Objects.isNull(firstUncoveredLocalSearchIndex)) {
          firstUncoveredLocalSearchIndex = request.getSearchIndex();
        }
      }
    }

    if (!seekAfter && !exactVisibleWriterIds.isEmpty()) {
      for (final WriterId writerId : exactVisibleWriterIds) {
        final WriterProgress writerProgress = requestedWriterProgress.get(writerId);
        if (Objects.nonNull(writerProgress)) {
          effectiveRecoveryWriterProgress.put(writerId, decrementWriterProgress(writerProgress));
        }
      }
    }
    final RegionProgress effectiveRecoveryRegionProgress =
        new RegionProgress(effectiveRecoveryWriterProgress);

    // The iterator's lower bound filters only locally indexed requests. Replicated requests stay
    // visible and are deduplicated by writer progress, so they do not block local cursor lookup.
    if (Objects.nonNull(firstUncoveredLocalSearchIndex)) {
      return ReplayLocateDecision.found(
          firstUncoveredLocalSearchIndex,
          effectiveRecoveryRegionProgress,
          DataNodePipeMessages.MESSAGE_RESOLVED_FIRST_UNCOVERED_REPLAYABLE_WAL_RECORD_CC3A4597);
    }
    final long currentSearchIndex = consensusReqReader.getCurrentSearchIndex();
    if (consensusReqReader instanceof WALNode
        && !((WALNode) consensusReqReader).isAllWALEntriesConsumed()
        && currentSearchIndex >= FIRST_CONSENSUS_SEARCH_INDEX
        && maxVisibleLocalSearchIndex < currentSearchIndex) {
      // A WAL entry can advance the consensus search index before it becomes visible to this scan.
      // Continue after the visible local range if the WAL buffer is still processing entries. If
      // the buffer is drained, the retained WAL range may simply end before the current search
      // index.
      final long retryStartSearchIndex =
          maxVisibleLocalSearchIndex >= FIRST_CONSENSUS_SEARCH_INDEX
              ? Math.min(maxVisibleLocalSearchIndex, currentSearchIndex) + 1L
              : FIRST_CONSENSUS_SEARCH_INDEX;
      return ReplayLocateDecision.retryLater(
          retryStartSearchIndex,
          effectiveRecoveryRegionProgress,
          DataNodePipeMessages.MESSAGE_REPLAY_SCAN_DID_NOT_COMPLETE_8896B727);
    }
    return ReplayLocateDecision.atEnd(
        currentSearchIndex + 1L,
        effectiveRecoveryRegionProgress,
        DataNodePipeMessages
            .MESSAGE_ALL_LOCALLY_REPLAYABLE_WAL_RECORDS_ARE_ALREADY_COVERED_49CD4AF6);
  }

  private long nextSearchIndexAfterCurrent() {
    // The reader reports the last local WAL index, while the subscription cursor is the next
    // index to read. Starting at the last index would replay it and report one spurious WAL gap.
    return consensusReqReader.getCurrentSearchIndex() + 1L;
  }

  protected ReplayLocateDecision locateReplayStartForRegionProgress(
      final RegionProgress regionProgress, final boolean seekAfter) {
    if (!(consensusReqReader instanceof WALNode)) {
      return ReplayLocateDecision.locateMiss(
          regionProgress,
          DataNodePipeMessages
              .MESSAGE_WAL_ACCESS_IS_UNAVAILABLE_FOR_REGION_LEVEL_REPLAY_LOOKUP_678CB492);
    }

    final WALNode walNode = (WALNode) consensusReqReader;
    try (final ProgressWALIterator iterator = new ProgressWALIterator(walNode, Long.MIN_VALUE)) {
      final ReplayLocateDecision decision =
          scanReplayStartForRequests(iterator, regionProgress, seekAfter);
      if (iterator.hasIncompleteScan()) {
        final String detail =
            String.format(
                DataNodePipeMessages.MESSAGE_REPLAY_LOOKUP_DID_NOT_COMPLETE_ARG_4D644439,
                String.valueOf(iterator.getIncompleteScanDetail()));
        // Retry only a deferred read. Confirmed corruption encountered earlier in the scan must
        // still surface as a lookup failure, even if a later file is temporarily unreadable.
        return iterator.isWaitingForReadableWal() && !iterator.hasSkippedBrokenWalFiles()
            ? ReplayLocateDecision.retryLater(regionProgress, detail)
            : ReplayLocateDecision.locateMiss(regionProgress, detail);
      }
      return decision;
    } catch (final IOException e) {
      return ReplayLocateDecision.locateMiss(
          regionProgress,
          String.format(
              DataNodePipeMessages.EXCEPTION_FAILED_TO_CLOSE_REPLAY_LOOKUP_ITERATOR_ARG_3B390069,
              String.valueOf(e.getMessage())));
    }
  }

  private boolean shouldTrackMaterializedProgress(final IndexedConsensusRequest request) {
    return hasComparableWriterProgress(request);
  }

  private boolean shouldSkipForMaterializedProgress(final IndexedConsensusRequest request) {
    if (!shouldTrackMaterializedProgress(request)) {
      return false;
    }
    final WriterProgress materializedProgress =
        materializedProgressByWriter.get(request.getNodeId());
    return Objects.nonNull(materializedProgress)
        && compareWriterProgress(toWriterProgress(request), materializedProgress) <= 0;
  }

  private void markMaterializedProgress(final IndexedConsensusRequest request) {
    if (!shouldTrackMaterializedProgress(request)) {
      return;
    }
    materializedProgressByWriter.merge(
        request.getNodeId(),
        toWriterProgress(request),
        (existing, candidate) ->
            compareWriterProgress(candidate, existing) > 0 ? candidate : existing);
  }

  private static int compareWriterProgress(
      final WriterProgress leftProgress, final WriterProgress rightProgress) {
    int cmp = Long.compare(leftProgress.getPhysicalTime(), rightProgress.getPhysicalTime());
    if (cmp != 0) {
      return cmp;
    }
    return Long.compare(leftProgress.getLocalSeq(), rightProgress.getLocalSeq());
  }

  private WriterState trackWriterState(final int writerNodeId) {
    return writerStates.computeIfAbsent(writerNodeId, ignored -> new WriterState());
  }

  private WriterSafeFrontierTracker.Snapshot refreshWriterSafeFrontiers() {
    final WriterSafeFrontierTracker.Snapshot safePts =
        serverImpl.getWriterSafeFrontierTracker().snapshotEffectiveSafePtsWithVersion();
    for (final Map.Entry<Integer, Long> entry : safePts.getEffectiveSafePts().entrySet()) {
      final WriterState writerState = trackWriterState(entry.getKey());
      writerState.effectiveSafePt = Math.max(writerState.effectiveSafePt, entry.getValue());
    }
    return safePts;
  }

  private <T extends WriterBufferedEntry> WriterFrontierSnapshot buildWriterFrontiers(
      final Map<Integer, ?> writerEntriesByWriter, final Function<Integer, T> headSupplier) {
    final WriterSafeFrontierTracker.Snapshot safePts = refreshWriterSafeFrontiers();
    final Set<Integer> activeWriterNodeIdsSnapshot = activeWriterNodeIds;
    final boolean useActiveWriterBarriers = shouldUseActiveWriterBarriers();
    final PriorityQueue<WriterFrontier> frontiers = new PriorityQueue<>();
    final Set<Integer> writerNodeIds = new HashSet<>();
    final Set<Integer> seenActiveWriterNodeIds = new HashSet<>();
    writerNodeIds.addAll(writerStates.keySet());
    writerNodeIds.addAll(writerEntriesByWriter.keySet());
    for (final int writerNodeId : writerNodeIds) {
      final WriterState writerState = writerStates.get(writerNodeId);
      if (Objects.nonNull(writerState) && writerState.closed) {
        continue;
      }
      final T head = headSupplier.apply(writerNodeId);
      if (Objects.nonNull(head)) {
        if (isWriterRuntimeActive(writerNodeId, activeWriterNodeIdsSnapshot)) {
          seenActiveWriterNodeIds.add(writerNodeId);
        }
        frontiers.add(WriterFrontier.forHead(writerNodeId, head.getOrderingKey()));
        continue;
      }
      if (Objects.nonNull(writerState)
          && writerState.effectiveSafePt > 0
          && useActiveWriterBarriers
          && isWriterRuntimeActive(writerNodeId, activeWriterNodeIdsSnapshot)) {
        seenActiveWriterNodeIds.add(writerNodeId);
        frontiers.add(WriterFrontier.forBarrier(writerNodeId, writerState.effectiveSafePt));
      }
    }
    if (useActiveWriterBarriers) {
      for (final Integer activeWriterNodeId : activeWriterNodeIdsSnapshot) {
        if (!seenActiveWriterNodeIds.contains(activeWriterNodeId)) {
          frontiers.add(WriterFrontier.forUnknownActiveWriter(activeWriterNodeId));
          break;
        }
      }
    }
    return new WriterFrontierSnapshot(
        frontiers, safePts.getVersion(), activeWriterNodeIdsSnapshot, useActiveWriterBarriers);
  }

  private boolean isWriterRuntimeActive(
      final int writerNodeId, final Set<Integer> activeWriterNodeIdsSnapshot) {
    return activeWriterNodeIdsSnapshot.isEmpty()
        || activeWriterNodeIdsSnapshot.contains(writerNodeId);
  }

  private boolean shouldUseActiveWriterBarriers() {
    return !TopicConstant.ORDER_MODE_PER_WRITER_VALUE.equals(orderMode);
  }

  private void bufferRealtimeEntry(final PreparedEntry entry) {
    final PreparedEntry replaced =
        realtimeEntriesByWriter
            .computeIfAbsent(entry.writerNodeId, ignored -> new TreeMap<>())
            .put(entry.localSeq, entry);
    if (Objects.nonNull(replaced)) {
      releaseTabletMemory(replaced.estimatedBytes);
    }
  }

  private PreparedEntry peekRealtimeEntry(final int writerNodeId) {
    final NavigableMap<Long, PreparedEntry> writerEntries =
        realtimeEntriesByWriter.get(writerNodeId);
    if (Objects.isNull(writerEntries) || writerEntries.isEmpty()) {
      return null;
    }
    final Map.Entry<Long, PreparedEntry> firstEntry = writerEntries.firstEntry();
    return Objects.nonNull(firstEntry) ? firstEntry.getValue() : null;
  }

  private void removeRealtimeEntry(final int writerNodeId, final long localSeq) {
    final NavigableMap<Long, PreparedEntry> writerEntries =
        realtimeEntriesByWriter.get(writerNodeId);
    if (Objects.isNull(writerEntries)) {
      return;
    }
    writerEntries.remove(localSeq);
    if (writerEntries.isEmpty()) {
      realtimeEntriesByWriter.remove(writerNodeId);
    }
  }

  private WriterFrontierSnapshot buildRealtimeWriterFrontiers() {
    return buildWriterFrontiers(realtimeEntriesByWriter, this::peekRealtimeEntry);
  }

  private SubscriptionEvent pollInternal(final String consumerId, final PollTimer timer) {
    final long size = prefetchingQueue.size();
    if (size == 0) {
      LOGGER.debug(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_PREFETCHING_QUEUE_IS_EMPTY_FOR_22836B5E,
          this,
          consumerId,
          pendingEntries.size(),
          nextExpectedSearchIndex.get(),
          isClosed,
          prefetchInitialized,
          Objects.nonNull(prefetchSubtask) && prefetchSubtask.isScheduledOrRunning());
      return null;
    }

    LOGGER.debug(
        DataNodePipeMessages
            .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_POLLING_QUEUE_SIZE_CONSUMERID_FCA0AAD3,
        this,
        size,
        consumerId);
    long count = 0;

    SubscriptionEvent event;
    try {
      while (count++ < size) {
        timer.update();
        if (timer.isExpired()) {
          break;
        }
        event =
            prefetchingQueue.poll(
                Math.min(
                    SubscriptionConfig.getInstance().getSubscriptionPollMaxBlockingTimeMs(),
                    timer.remainingMs()),
                TimeUnit.MILLISECONDS);
        if (Objects.isNull(event)) {
          break;
        }
        // Metadata events (currently WATERMARK) are fire-and-forget:
        // skip inFlightEvents tracking so they are not recycled and re-delivered indefinitely.
        if (event.getCurrentResponse().getResponseType()
            == SubscriptionPollResponseType.WATERMARK.getType()) {
          return event;
        }

        if (event.isCommitted()) {
          LOGGER.warn(
              DataNodePipeMessages
                  .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_POLL_COMMITTED_EVENT_BROKEN_INVARIANT_E478FA3C,
              this,
              event);
          cleanUpEvent(event, false);
          continue;
        }

        if (!event.pollable(getRecycleUncommittedEventIntervalMs())) {
          LOGGER.warn(
              DataNodePipeMessages
                  .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_POLL_NON_POLLABLE_EVENT_BROKEN_E9551325,
              this,
              event);
          event.nack();
          prefetchingQueue.add(event);
          continue;
        }

        synchronized (event) {
          if (acknowledgementInProgressEvents.contains(event)) {
            prefetchingQueue.add(event);
            continue;
          }
          // ACK may have removed a recycled event while it was being claimed from the queue.
          if (event.isCommitted()
              || (event.getCommitContext().hasWriterProgress()
                  && outstandingEventsByCommitContext.get(event.getCommitContext()) != event)) {
            continue;
          }
          if (!restorePayloadForDelivery(event)) {
            // The priority queue can return the same head immediately. Leave it in order for
            // the next poll and let the broker spend the remaining budget on other regions.
            prefetchingQueue.add(event);
            return null;
          }
          final DeliveryBatchRecord batchRecord = deliveryBatches.get(event);
          if (Objects.nonNull(batchRecord)) {
            // A fresh response identity fences a late delivery callback from an earlier poll.
            event.restorePayload(event.getCurrentResponse().getPayload());
          }
        }

        // Mark as polled before updating inFlightEvents
        event.recordLastPolledTimestamp();
        timeTracker.recordDelivery();
        lastPollTimeMs = System.currentTimeMillis();
        lastConsumerId = consumerId;
        inFlightEvents.put(new InFlightEventKey(consumerId, event.getCommitContext()), event);
        event.recordLastPolledConsumerId(consumerId);
        return event;
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_INTERRUPTED_WHILE_POLLING_B7CFF5FD,
          this,
          e);
    }

    return null;
  }

  public SubscriptionEvent pollTablets(
      final String consumerId, final SubscriptionCommitContext commitContext, final int offset) {
    acquireReadLock();
    try {
      if (isClosed || closeRequested || pendingSeekRequest != null) {
        return null;
      }
      final SubscriptionEvent event =
          inFlightEvents.get(new InFlightEventKey(consumerId, commitContext));
      if (Objects.isNull(event)) {
        if (isCommitContextOutdated(commitContext)) {
          return generateOutdatedErrorResponse();
        }
        return generateErrorResponse(
            String.format(
                DataNodePipeMessages
                    .MESSAGE_CONSENSUSPREFETCHINGQUEUE_ARG_NO_IN_FLIGHT_EVENT_FOR_CONSUMER_ARG_COMMIT_CONTEXT_ARG_E6816AC1,
                this,
                consumerId,
                commitContext));
      }
      if (Objects.isNull(event.getCurrentResponse())
          || event.getCurrentResponse().getResponseType()
              != SubscriptionPollResponseType.TABLETS.getType()
          || !(event.getCurrentResponse().getPayload() instanceof TabletsPayload)) {
        return generateErrorResponse(
            String.format(
                DataNodeMiscMessages.SUBSCRIPTION_CONSENSUS_UNEXPECTED_IN_FLIGHT_RESPONSE_FMT,
                this,
                consumerId,
                commitContext,
                offset));
      }

      final TabletsPayload payload = (TabletsPayload) event.getCurrentResponse().getPayload();
      // Consensus tablet events are emitted as one TabletsPayload. A non-positive nextOffset means
      // the client already received the complete batch, so any follow-up poll with an offset is
      // stale or malformed rather than a valid continuation request.
      if (payload.getNextOffset() <= 0) {
        return generateErrorResponse(
            String.format(
                DataNodePipeMessages
                    .MESSAGE_CONSENSUSPREFETCHINGQUEUE_ARG_NO_REMAINING_TABLET_CHUNK_FOR_CONSUMER_ARG_COMMIT_CONTEXT_ARG_REQUESTED_OFFSET_ARG_CURRENT_NEXTOFFSET_ARG_A8323BFC,
                this,
                consumerId,
                commitContext,
                offset,
                payload.getNextOffset()));
      }
      if (offset != payload.getNextOffset()) {
        return generateErrorResponse(
            String.format(
                DataNodePipeMessages
                    .MESSAGE_CONSENSUSPREFETCHINGQUEUE_ARG_INCONSISTENT_TABLET_OFFSET_FOR_CONSUMER_ARG_COMMIT_CONTEXT_ARG_REQUESTED_OFFSET_ARG_CURRENT_NEXTOFFSET_ARG_B5502990,
                this,
                consumerId,
                commitContext,
                offset,
                payload.getNextOffset()));
      }
      return generateErrorResponse(
          String.format(
              DataNodePipeMessages
                  .MESSAGE_CONSENSUSPREFETCHINGQUEUE_ARG_OFFSET_BASED_TABLET_CONTINUATION_IS_NOT_SUPPORTED_FOR_CONSENSUS_SUBSCRIPTION_CONSUMER_ARG_COMMIT_CONTEXT_ARG_OFFSET_ARG_3245CD9B,
              this,
              consumerId,
              commitContext,
              offset));
    } finally {
      releaseReadLock();
    }
  }

  // ======================== Prefetch Round Drive ========================

  private static final long WAL_GAP_RETRY_SLEEP_MS = 10L;
  private static final long WRITER_BARRIER_RETRY_SLEEP_MS = 100L;
  private static final long MIN_ORDERED_WRITER_WAL_ROLL_INTERVAL_NANOS =
      TimeUnit.SECONDS.toNanos(1L);
  private static final long MAX_ORDERED_WRITER_WAL_ROLL_RETRY_DELAY_NANOS =
      TimeUnit.SECONDS.toNanos(8L);
  private static final int MAX_ORDERED_WRITER_WAL_ROLL_ATTEMPTS = 3;
  private static final long MEMORY_RETRY_SLEEP_MS = 100L;
  // Yield long WAL scans to other regions without closing readers or splitting writer requests.
  private static final long WAL_SCAN_TIME_SLICE_NANOS = TimeUnit.MILLISECONDS.toNanos(50L);
  private static final long WAL_GAP_WAIT_LOG_INTERVAL_MS = 5_000L;

  private static final long PREFETCH_STATS_LOG_INTERVAL_MS = 5_000L;
  private static final long REPLAY_STALL_WARNING_THRESHOLD_NANOS = TimeUnit.SECONDS.toNanos(60L);
  private static final long REPLAY_STALL_WARNING_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(30L);
  private static final int MAX_REPLAY_DIAGNOSTIC_WRITERS = 4;

  private static final long SLOW_PREFETCH_ROUND_THRESHOLD_MS = 10_000L;

  private String getPrefetchDebugId() {
    return getPrefetchingQueueId() + "/" + consensusGroupId;
  }

  public PrefetchRoundResult drivePrefetchOnce() {
    timeTracker.beginPrefetch();
    final boolean debugEnabled = LOGGER.isDebugEnabled();
    final long startReadSearchIndex = debugEnabled ? nextExpectedSearchIndex.get() : 0L;
    final long startPendingAccepted = debugEnabled ? pendingPathAcceptedEntries.get() : 0L;
    final long startWalAccepted = debugEnabled ? walPathAcceptedEntries.get() : 0L;
    PrefetchRoundResult result = null;
    try {
      if (debugEnabled) {
        LOGGER.debug(
            DataNodePipeMessages
                .LOG_SUBSCRIPTION_PREFETCH_ROUND_STARTING_FOR_ARG_ACTIVE_ARG_INITIALIZED_ARG_CLOSED_ARG_PENDINGENTRIES_ARG_PREFETCHEDEVENTS_ARG_INFLIGHTEVENTS_ARG_NEXTREADSEARCHINDEX_ARG_F75FF2CD,
            getPrefetchDebugId(),
            isActive,
            prefetchInitialized,
            closeRequested || isClosed,
            pendingEntries.size(),
            prefetchingQueue.size(),
            inFlightEvents.size(),
            startReadSearchIndex);
      }
      result = drivePrefetchOnceInternal();
      return result;
    } finally {
      final long durationMs = timeTracker.endPrefetch();
      lastPrefetchDurationMs = durationMs;
      lastPrefetchResult = Objects.nonNull(result) ? result.getType() : null;
      if (debugEnabled) {
        LOGGER.debug(
            DataNodePipeMessages
                .LOG_SUBSCRIPTION_PREFETCH_ROUND_COMPLETED_FOR_ARG_DURATIONMS_ARG_RESULT_ARG_DELAYMS_ARG_READSEARCHINDEX_ARG_ARG_PENDINGACCEPTED_ARG_WALACCEPTED_ARG_PENDINGENTRIES_ARG_PREFETCHEDEVENTS_ARG_INFLIGHTEVENTS_ARG_MEMORYBLOCKREASON_ARG_ADMISSIONBLOCKREASON_ARG_0F0A3D57,
            getPrefetchDebugId(),
            durationMs,
            Objects.nonNull(result) ? result.getType() : null,
            Objects.nonNull(result) ? result.getDelayMs() : null,
            startReadSearchIndex,
            nextExpectedSearchIndex.get(),
            pendingPathAcceptedEntries.get() - startPendingAccepted,
            walPathAcceptedEntries.get() - startWalAccepted,
            pendingEntries.size(),
            prefetchingQueue.size(),
            inFlightEvents.size(),
            memoryBlockReason,
            realtimeAdmissionBlockReason);
      }
      if (durationMs >= SLOW_PREFETCH_ROUND_THRESHOLD_MS) {
        LOGGER.warn(
            DataNodePipeMessages
                .LOG_SUBSCRIPTION_PREFETCH_ROUND_TOOK_ARG_MS_FOR_ARG_DELIVERYIDLETIMEMS_ARG_MEMORYUSEDBYTES_ARG_MEMORYLIMITBYTES_ARG_INSPECT_WORKER_STACKS_WAL_I_O_AND_JVM_PAUSES_D399CEDD,
            durationMs,
            this,
            getDeliveryIdleTimeMs(),
            subscriptionMemoryManager.getUsedMemorySizeInBytes(),
            subscriptionMemoryManager.getTotalMemorySizeInBytes());
      }
    }
  }

  private PrefetchRoundResult drivePrefetchOnceInternal() {
    if (applyPendingSeekRequestIfNecessary()) {
      return closeRequested || prefetchSuperseded
          ? PrefetchRoundResult.dormant()
          : PrefetchRoundResult.rescheduleNow();
    }
    if (prefetchSuperseded) {
      return PrefetchRoundResult.dormant();
    }

    acquireReadLock();
    PrefetchRoundResult result = null;
    try {
      result = drivePrefetchOnceUnderReadLock();
      if (prefetchSuperseded) {
        // A failed publication can otherwise request an immediate retry from pending or WAL.
        // Leave the pending request for lifecycle cleanup without advancing its progress.
        discardRealtimeEntries();
        discardBatch(lingerBatch);
        result = PrefetchRoundResult.dormant();
      }
      return result;
    } finally {
      try {
        final ProgressWALIterator iterator = subscriptionWALIterator;
        walReplayState = Objects.nonNull(iterator) ? iterator.toString() : "UNAVAILABLE";
        // Keep unread segments across immediately rescheduled scan slices. Releasing them here
        // would reload and decompress the same segment after every entry/time budget yield.
        // Paused queues still return their direct memory while retaining cursors and fragments.
        if (Objects.isNull(result) || result.getType() != PrefetchRoundResult.Type.RESCHEDULE_NOW) {
          if (Objects.nonNull(iterator)) {
            iterator.releaseReadBuffers();
          }
          for (final WriterReplayState state : orderedWriterReplay.values()) {
            if (Objects.nonNull(state.iterator)) {
              state.iterator.releaseReadBuffers();
            }
          }
        }
      } finally {
        releaseReadLock();
      }
    }
  }

  private PrefetchRoundResult drivePrefetchOnceUnderReadLock() {
    try {
      final ProgressWALIterator.ScanBudget walScanBudget = newWalScanBudget();
      if (isClosed || closeRequested || !prefetchInitialized) {
        return PrefetchRoundResult.dormant();
      }

      // Capture before scanning: replication published during this round must remain observable
      // even if it arrives after the final iterator check and the worker goes dormant.
      if (consensusReqReader instanceof WALNode) {
        lastPrefetchReplicatedWalVersion = ((WALNode) consensusReqReader).getReplicatedWalVersion();
      }
      lastPrefetchLocalSearchIndex = consensusReqReader.getCurrentSearchIndex();

      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(
            DataNodePipeMessages
                .LOG_SUBSCRIPTION_PREFETCH_ACQUIRED_QUEUE_READ_LOCK_FOR_ARG_AFTER_ARG_MS_425E9A20,
            getPrefetchDebugId(),
            getPrefetchDurationMs());
      }
      logPeriodicStatsIfNecessary();
      // Preserve the previous round's actual ordering decision until the stall reporter sees it.
      lastBlockedWriterFrontier = null;

      final long currentSeekGeneration = seekGeneration.get();
      if (currentSeekGeneration != observedSeekGeneration) {
        resetRoundStateForSeek(currentSeekGeneration);
      }

      applyPendingSubscriptionWalReset(observedSeekGeneration);
      recycleInFlightEvents();

      if (!isActive) {
        blockRealtimeAdmission(SubscriptionQueueRejectionReason.INACTIVE_OR_CLOSED);
        return computeIdleRoundResult(walScanBudget);
      }
      if (prefetchingQueue.size() >= MAX_PREFETCHING_QUEUE_SIZE) {
        return computeIdleRoundResult(walScanBudget);
      }

      final SubscriptionConfig config = SubscriptionConfig.getInstance();
      final int maxWalEntries = config.getSubscriptionConsensusBatchMaxWalEntries();
      final int batchMaxDelayMs = config.getSubscriptionConsensusBatchMaxDelayInMs();
      final int maxTablets = config.getSubscriptionConsensusBatchMaxTabletCount();
      final long maxBatchBytes = config.getSubscriptionConsensusBatchMaxSizeInBytes();

      if (!shouldUseActiveWriterBarriers()) {
        if (!orderedWriterReplay.isEmpty()) {
          closeOrderedWriterReplay();
        }
      } else if (activeWriterNodeIds.size() > 1 || hasUnconsumedOrderedWriterReplay()) {
        return driveOrderedWriterReplay(
            observedSeekGeneration,
            maxWalEntries,
            maxTablets,
            maxBatchBytes,
            batchMaxDelayMs,
            walScanBudget);
      } else if (!orderedWriterReplay.isEmpty()) {
        // A completed single-writer replay must not keep the queue on the ordered path. The normal
        // WAL iterator and writer-frontier logic remain responsible for subsequent single-writer
        // progress.
        rememberRetiredLeaderOnlyWriterProgress();
        closeOrderedWriterReplay();
      }
      synchronizeReportedBrokenWalFilesWithFastIterator();

      // Always consume already materialized entries before converting more WAL requests into
      // Tablets. Otherwise a full delivery batch can leave an unbounded hidden writer backlog.
      final MaterializationResult initialDrain =
          drainBufferedRealtimeWriters(
              lingerBatch, observedSeekGeneration, maxTablets, maxBatchBytes);
      if (initialDrain != MaterializationResult.SUCCESS) {
        return retryFastPath(initialDrain);
      }
      if (!realtimeEntriesByWriter.isEmpty()) {
        blockRealtimeAdmission(SubscriptionQueueRejectionReason.WRITER_BACKLOG);
        return computeIdleRoundResult(walScanBudget);
      }
      unblockRealtimeAdmission();
      if (hasReachedPrefetchLimit()) {
        return computeIdleRoundResult(walScanBudget);
      }
      if (shouldWaitForSubscriptionMemory()) {
        return retryFastPath(MaterializationResult.MEMORY_BLOCKED);
      }
      final List<IndexedConsensusRequest> batch;
      if (shouldUseActiveWriterBarriers()) {
        final WriterSafeFrontierTracker tracker = serverImpl.getWriterSafeFrontierTracker();
        final boolean orderedReplayRequired;
        synchronized (tracker) {
          orderedReplayRequired = hasUnconsumedOrderedWriterReplay();
          batch =
              orderedReplayRequired
                  ? Collections.emptyList()
                  : snapshotPendingEntries(maxWalEntries);
        }
        if (orderedReplayRequired) {
          return driveOrderedWriterReplay(
              observedSeekGeneration,
              maxWalEntries,
              maxTablets,
              maxBatchBytes,
              batchMaxDelayMs,
              walScanBudget);
        }
      } else {
        batch = snapshotPendingEntries(maxWalEntries);
      }
      if (!batch.isEmpty()) {
        LOGGER.debug(
            DataNodePipeMessages
                .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_DRAINED_ENTRIES_FROM_PENDINGENTRIES_2D4E0BE7,
            this,
            batch.size(),
            batch.get(0).getSearchIndex(),
            batch.get(batch.size() - 1).getSearchIndex(),
            nextExpectedSearchIndex.get(),
            prefetchingQueue.size());

        final MaterializationResult batchResult =
            accumulateFromPending(
                batch,
                lingerBatch,
                observedSeekGeneration,
                maxWalEntries,
                maxTablets,
                maxBatchBytes,
                walScanBudget);
        if (batchResult != MaterializationResult.SUCCESS) {
          return retryFastPath(batchResult);
        }
      }

      if (batch.isEmpty() && lingerBatch.isEmpty()) {
        if (shouldUseActiveWriterBarriers()) {
          final WriterSafeFrontierTracker tracker = serverImpl.getWriterSafeFrontierTracker();
          final boolean orderedReplayRequired;
          synchronized (tracker) {
            orderedReplayRequired = hasUnconsumedOrderedWriterReplay();
          }
          if (orderedReplayRequired) {
            return driveOrderedWriterReplay(
                observedSeekGeneration,
                maxWalEntries,
                maxTablets,
                maxBatchBytes,
                batchMaxDelayMs,
                walScanBudget);
          }
        }
        final MaterializationResult walResult =
            tryCatchUpFromWAL(observedSeekGeneration, walScanBudget);
        if (walResult != MaterializationResult.SUCCESS) {
          return retryFastPath(walResult);
        }
      }

      final MaterializationResult finalDrain =
          drainBufferedRealtimeWriters(
              lingerBatch, observedSeekGeneration, maxTablets, maxBatchBytes);
      if (finalDrain != MaterializationResult.SUCCESS) {
        return retryFastPath(finalDrain);
      }

      // Publish reserved Tablets when read-ahead pauses. Leaving this batch lingering at the
      // delivery limit would keep rescheduling pending work that cannot yet be materialized.
      if (!lingerBatch.isEmpty() && hasReachedPrefetchLimit(lingerBatch)) {
        final MaterializationResult flush = flushFastPathBatch(lingerBatch, observedSeekGeneration);
        if (flush != MaterializationResult.SUCCESS) {
          return retryFastPath(flush);
        }
      }

      if (!lingerBatch.isEmpty() && lingerBatch.firstTabletTimeMs > 0L) {
        final long lingerElapsedMs = System.currentTimeMillis() - lingerBatch.firstTabletTimeMs;
        if (lingerElapsedMs >= batchMaxDelayMs) {
          if (seekGeneration.get() != observedSeekGeneration) {
            resetRoundStateForSeek(seekGeneration.get());
            return PrefetchRoundResult.rescheduleNow();
          }
          LOGGER.debug(
              DataNodePipeMessages
                  .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_TIME_BASED_FLUSH_TABLETS_LINGERED_10A4EBA8,
              this,
              lingerBatch.tablets.size(),
              lingerElapsedMs,
              batchMaxDelayMs);
          final MaterializationResult flush =
              flushFastPathBatch(lingerBatch, observedSeekGeneration);
          if (flush != MaterializationResult.SUCCESS) {
            return retryFastPath(flush);
          }
        }
      }

      maybeInjectWatermark();
      return computeIdleRoundResult(walScanBudget);
    } catch (final Throwable fatal) {
      LOGGER.error(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_PREFETCH_ROUND_FAILED_TYPE_MESSAGE_63BC909B,
          this,
          fatal.getClass().getName(),
          fatal.getMessage(),
          fatal);
      if (fatal instanceof VirtualMachineError) {
        closeCleanupPending = true;
        markClosed();
        return PrefetchRoundResult.dormant();
      }
      return PrefetchRoundResult.rescheduleAfter(100L);
    }
  }

  private PrefetchRoundResult retryFastPath(final MaterializationResult result) {
    // On a gap, budget yield or memory block, publish the reserved prefix so ACK can free memory.
    // A deferred batch belongs to the ordered merge and must survive the round intact.
    final MaterializationResult flush =
        result == MaterializationResult.STALE
                || result == MaterializationResult.ORDERED_REPLAY_REQUIRED
            ? result
            : flushFastPathBatch(lingerBatch, observedSeekGeneration);
    if (flush == MaterializationResult.STALE) {
      resetRoundStateForSeek(seekGeneration.get());
    } else if (flush == MaterializationResult.SUCCESS) {
      if (result == MaterializationResult.WAL_GAP) {
        return PrefetchRoundResult.rescheduleAfter(WAL_GAP_RETRY_SLEEP_MS);
      }
      if (result == MaterializationResult.MEMORY_BLOCKED) {
        return PrefetchRoundResult.rescheduleAfter(MEMORY_RETRY_SLEEP_MS);
      }
    }
    return PrefetchRoundResult.rescheduleNow();
  }

  private PrefetchRoundResult driveOrderedWriterReplay(
      final long expectedSeekGeneration,
      final int maxWalEntries,
      final int maxTablets,
      final long maxBatchBytes,
      final int batchMaxDelayMs,
      final ProgressWALIterator.ScanBudget walScanBudget)
      throws IOException {
    final Set<Integer> replayActiveWriterNodeIds = activeWriterNodeIds;
    if (orderedReplayStartSearchIndex == Long.MIN_VALUE) {
      orderedReplayStartSearchIndex = nextExpectedSearchIndex.get();
      if (!lingerBatch.isEmpty()) {
        // A runtime transition can add another active writer while a single-writer batch lingers.
        // Preserve each entry's ordering key, WAL position, and projection when returning the
        // reserved Tablets to the merge, so the resulting delivery remains replayable.
        for (final WriterBufferedEntry entry : lingerBatch.entries) {
          bufferRealtimeEntry(
              new PreparedEntry(
                  entry.getTablets(),
                  entry.getEstimatedBytes(),
                  entry.getPhysicalTime(),
                  entry.getWriterNodeId(),
                  entry.getLocalSeq(),
                  entry.getSearchIndex(),
                  entry.getReplayConverter()));
        }
        lingerBatch.reset();
      }
    }
    final Map<Integer, SafeFrontier> initialSafeFrontiers = refreshSafeFrontierSnapshot();
    replayActiveWriterNodeIds.forEach(this::getOrCreateWriterReplay);
    initialSafeFrontiers.forEach(
        (writerNodeId, safe) -> {
          if (shouldReplayWriterSafeFrontier(writerNodeId, safe, replayActiveWriterNodeIds)) {
            getOrCreateWriterReplay(writerNodeId);
          }
        });
    recoveryWriterProgressByWriter.keySet().forEach(id -> getOrCreateWriterReplay(id.getNodeId()));
    realtimeEntriesByWriter.keySet().forEach(this::getOrCreateWriterReplay);
    for (final IndexedConsensusRequest request : pendingEntries) {
      if (hasComparableWriterProgress(request)) {
        getOrCreateWriterReplay(request.getNodeId());
      }
    }

    // Bound entries processed across all writer readers in this round, including skipped entries.
    final int[] remainingEntryBudget = {Math.max(1, maxWalEntries)};
    final int roundRobinStart = orderedWriterRoundRobinStart++;
    while (prefetchingQueue.size() < MAX_PREFETCHING_QUEUE_SIZE) {
      if (seekGeneration.get() != expectedSeekGeneration || closeRequested) {
        return PrefetchRoundResult.rescheduleNow();
      }
      final int writerCount = orderedWriterReplay.size();
      final List<Map.Entry<Integer, WriterReplayState>> writers =
          new ArrayList<>(orderedWriterReplay.entrySet());
      Collections.rotate(writers, Math.floorMod(roundRobinStart, Math.max(1, writers.size())));
      for (final Map.Entry<Integer, WriterReplayState> writer : writers) {
        if (!fillOrderedWriterHead(
            writer.getKey(), writer.getValue(), remainingEntryBudget, walScanBudget)) {
          return flushOrderedBatchAndRetry(expectedSeekGeneration, MEMORY_RETRY_SLEEP_MS);
        }
        if (walScanBudget.hasYielded()) {
          break;
        }
      }
      // A scan can discover a retired writer absent from the runtime set. Acquire its head before
      // releasing any other writer, with the same shared per-round scan budget.
      if (orderedWriterReplay.size() != writerCount && remainingEntryBudget[0] > 0) {
        continue;
      }
      final Map<Integer, SafeFrontier> safeFrontiers = refreshSafeFrontierSnapshot();
      final int writerCountBeforeFrontierRefresh = orderedWriterReplay.size();
      safeFrontiers.forEach(
          (writerNodeId, safe) -> {
            if (shouldReplayWriterSafeFrontier(writerNodeId, safe, replayActiveWriterNodeIds)) {
              getOrCreateWriterReplay(writerNodeId);
            }
          });
      if (orderedWriterReplay.size() != writerCountBeforeFrontierRefresh
          && remainingEntryBudget[0] > 0) {
        continue;
      }
      if (replayActiveWriterNodeIds != activeWriterNodeIds) {
        return PrefetchRoundResult.rescheduleNow();
      }

      final PriorityQueue<WriterFrontier> frontiers = new PriorityQueue<>();
      boolean releasedRetiredWriter = false;
      for (final Map.Entry<Integer, WriterReplayState> writer : orderedWriterReplay.entrySet()) {
        final int writerNodeId = writer.getKey();
        final WriterReplayState state = writer.getValue();
        final PreparedEntry buffered = peekRealtimeEntry(writerNodeId);
        if (Objects.nonNull(buffered)) {
          frontiers.add(WriterFrontier.forHead(writerNodeId, buffered));
        } else if (Objects.nonNull(state.head)) {
          final IndexedConsensusRequest head = state.head;
          frontiers.add(
              new WriterFrontier(
                  writerNodeId,
                  new OrderingKey(head.getPhysicalTime(), writerNodeId, head.getProgressLocalSeq()),
                  false,
                  false));
        } else {
          final SafeFrontier safe = safeFrontiers.get(writerNodeId);
          final boolean hasUnreadAppliedProgress =
              Objects.nonNull(safe)
                  && (state.consumedLocalSeq < safe.getLocalSeq()
                      || safe.hasPendingSafeTimeBarrier());
          if (!hasUnreadAppliedProgress
              && state.caughtUp
              && isLeaderOnlyHandoffWriter(writerNodeId)
              && ((Objects.isNull(safe) && hasMissingSafeFrontierRetirementDelayElapsed(state))
                  || (Objects.nonNull(safe)
                      && !safe.isLocallyReplayable()
                      && !safe.hasPendingSafeTimeBarrier()))
              && retireLeaderOnlyHandoffWriter(writerNodeId)) {
            retiredLeaderOnlyWriterLocalSeq.merge(
                writerNodeId,
                state.consumedLocalSeq,
                (previous, candidate) -> Math.max(previous, candidate));
            closeOrderedWriterReplayState(writerNodeId, state);
            return PrefetchRoundResult.rescheduleNow();
          }
          if (!isWriterRuntimeActive(replayActiveWriterNodeIds, writerNodeId)
              && state.caughtUp
              && !hasUnreadAppliedProgress) {
            releasedRetiredWriter = true;
            continue;
          }
          final long safePt =
              Objects.nonNull(safe) && safe.getPhysicalTime() > 0 && !hasUnreadAppliedProgress
                  ? safe.getPhysicalTime()
                  : Long.MIN_VALUE;
          frontiers.add(WriterFrontier.forBarrier(writerNodeId, safePt));
        }
      }
      if (releasedRetiredWriter
          && safeFrontierSnapshotVersion
              != serverImpl.getWriterSafeFrontierTracker().getSafeFrontierVersion()) {
        return PrefetchRoundResult.rescheduleNow();
      }
      final WriterFrontier next = frontiers.peek();
      if (Objects.isNull(next) || next.isBarrier) {
        lastBlockedWriterFrontier = next;
        lastWriterBarrierInOrderedReplay = true;
        break;
      }
      final PreparedEntry buffered = peekRealtimeEntry(next.writerNodeId);
      if (Objects.isNull(buffered) && shouldWaitForSubscriptionMemory()) {
        blockRealtimeAdmission(memoryBlockReason);
        return flushOrderedBatchAndRetry(expectedSeekGeneration, MEMORY_RETRY_SLEEP_MS);
      }
      final WriterReplayState state = orderedWriterReplay.get(next.writerNodeId);
      final IndexedConsensusRequest request = state.head;
      final PreparedEntry entry = Objects.nonNull(buffered) ? buffered : prepareEntry(request);
      if (Objects.isNull(entry) && memoryBlockedEntryBytes > 0L) {
        blockRealtimeAdmission(memoryBlockReason);
        return flushOrderedBatchAndRetry(expectedSeekGeneration, MEMORY_RETRY_SLEEP_MS);
      }
      if (Objects.nonNull(entry)) {
        if (!canAppendWriterEntry(
                lingerBatch,
                entry,
                entry.estimatedBytes,
                Integer.MAX_VALUE,
                maxTablets,
                maxBatchBytes)
            && !flushBatch(lingerBatch, expectedSeekGeneration)) {
          releaseTabletMemory(entry.estimatedBytes);
          return PrefetchRoundResult.rescheduleNow();
        }
        if (entry.tablets.isEmpty()) {
          if (lingerBatch.isEmpty()) {
            // No linger batch to merge into: keep the existing immediate empty commit path.
            if (!commitEmptyWriterEntry(entry, expectedSeekGeneration)) {
              return PrefetchRoundResult.rescheduleNow();
            }
          } else {
            // A filtered-empty WAL entry must not flush the linger batch. Append it as a
            // zero-payload entry: its search index, physical time and local seq are committed
            // together with the batch's tablets, while its absence of tablets means it is not
            // exposed to the consumer as a message. canAppendWriterEntry above has already
            // checked the writer/projection and batch limits for this entry.
            lingerBatch.append(entry, 0L, false);
          }
        } else {
          lingerBatch.append(entry, entry.estimatedBytes, true);
        }
      }
      if (Objects.nonNull(buffered)) {
        removeRealtimeEntry(buffered.writerNodeId, buffered.localSeq);
        remainingEntryBudget[0]--;
      } else {
        markMaterializedProgress(request);
        state.consumedLocalSeq = Math.max(state.consumedLocalSeq, request.getProgressLocalSeq());
        if (state.fromPending) {
          advanceLocalCursorIfPresent(request);
          if (pendingEntries.remove(request)) {
            pendingEntries.release(request);
          }
          markAcceptedFromPending();
        } else {
          advanceWalReplayCursorIfPresent(request);
          markAcceptedFromWal();
        }
        releaseOrderedWriterHead(state);
      }
      unblockRealtimeAdmission();
      if (remainingEntryBudget[0] <= 0) {
        break;
      }
      if (walScanBudget.hasYielded()) {
        break;
      }
    }

    // Pending and WAL can carry the same record. Release obsolete realtime references even when
    // this round used WAL, rather than letting their bounded queue fill with already read data.
    for (final IndexedConsensusRequest request : pendingEntries) {
      if (shouldSkipForRecoveryProgress(request) || shouldSkipForMaterializedProgress(request)) {
        if (pendingEntries.remove(request)) {
          pendingEntries.release(request);
        }
      }
    }
    if (!lingerBatch.isEmpty()
        && System.currentTimeMillis() - lingerBatch.firstTabletTimeMs >= batchMaxDelayMs) {
      if (!flushBatch(lingerBatch, expectedSeekGeneration)) {
        return PrefetchRoundResult.rescheduleNow();
      }
    }
    maybeInjectWatermark();
    if (prefetchingQueue.size() >= MAX_PREFETCHING_QUEUE_SIZE) {
      return computeIdleRoundResult(walScanBudget);
    }
    if (walScanBudget.hasYielded()
        || remainingEntryBudget[0] <= 0
        || (remainingEntryBudget[0] < maxWalEntries
            && orderedWriterReplay.values().stream()
                .anyMatch(state -> Objects.isNull(state.head) && !state.caughtUp))) {
      return PrefetchRoundResult.rescheduleNow();
    }
    long delayMs = WRITER_BARRIER_RETRY_SLEEP_MS;
    if (!lingerBatch.isEmpty()) {
      delayMs =
          Math.min(
              delayMs,
              Math.max(
                  1L,
                  batchMaxDelayMs - (System.currentTimeMillis() - lingerBatch.firstTabletTimeMs)));
    }
    return PrefetchRoundResult.rescheduleAfter(delayMs);
  }

  private PrefetchRoundResult flushOrderedBatchAndRetry(
      final long expectedSeekGeneration, final long delayMs) {
    if (!lingerBatch.isEmpty() && !flushBatch(lingerBatch, expectedSeekGeneration)) {
      return PrefetchRoundResult.rescheduleNow();
    }
    return PrefetchRoundResult.rescheduleAfter(delayMs);
  }

  private WriterReplayState getOrCreateWriterReplay(final int writerNodeId) {
    final Long retiredLocalSeq = retiredLeaderOnlyWriterLocalSeq.get(writerNodeId);
    final WriterReplayState state =
        orderedWriterReplay.computeIfAbsent(
            writerNodeId,
            ignored -> {
              final WriterProgress recovered =
                  recoveryWriterProgressByWriter.get(
                      new WriterId(consensusGroupIdString, writerNodeId));
              final WriterProgress materialized = materializedProgressByWriter.get(writerNodeId);
              return new WriterReplayState(
                  createSubscriptionWALIterator(Long.MIN_VALUE),
                  Math.max(
                      Math.max(
                          Objects.nonNull(recovered) ? recovered.getLocalSeq() : 0L,
                          Objects.nonNull(materialized) ? materialized.getLocalSeq() : 0L),
                      Objects.nonNull(retiredLocalSeq) ? retiredLocalSeq : 0L));
            });
    if (Objects.nonNull(retiredLocalSeq)) {
      state.consumedLocalSeq = Math.max(state.consumedLocalSeq, retiredLocalSeq);
      retiredLeaderOnlyWriterLocalSeq.remove(writerNodeId, retiredLocalSeq);
    }
    return state;
  }

  private Map<Integer, SafeFrontier> refreshSafeFrontierSnapshot() {
    final WriterSafeFrontierTracker tracker = serverImpl.getWriterSafeFrontierTracker();
    final long version = tracker.getSafeFrontierVersion();
    if (Objects.isNull(safeFrontierSnapshot) || safeFrontierSnapshotVersion != version) {
      final SafeFrontierSnapshot snapshot = tracker.snapshotSafeFrontiersWithVersion();
      safeFrontierSnapshot = snapshot.getSafeFrontiers();
      safeFrontierSnapshotVersion = snapshot.getVersion();
    }
    return safeFrontierSnapshot;
  }

  private boolean shouldReplayWriterSafeFrontier(
      final int writerNodeId,
      final SafeFrontier safe,
      final Set<Integer> activeWriterNodeIdsSnapshot) {
    if (isWriterRuntimeActive(activeWriterNodeIdsSnapshot, writerNodeId)) {
      return true;
    }

    final Long retiredLocalSeq = retiredLeaderOnlyWriterLocalSeq.get(writerNodeId);
    if (Objects.isNull(retiredLocalSeq)) {
      return true;
    }
    if (!safe.hasPendingSafeTimeBarrier() && safe.getLocalSeq() <= retiredLocalSeq) {
      return false;
    }
    return true;
  }

  private void rememberRetiredLeaderOnlyWriterProgress() {
    if (!TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE.equals(orderMode)
        || activeWriterNodeIds.size() > 1) {
      return;
    }
    for (final Map.Entry<Integer, WriterReplayState> writer : orderedWriterReplay.entrySet()) {
      if (!isWriterRuntimeActive(activeWriterNodeIds, writer.getKey())) {
        retiredLeaderOnlyWriterLocalSeq.merge(
            writer.getKey(),
            writer.getValue().consumedLocalSeq,
            (previous, candidate) -> Math.max(previous, candidate));
      }
    }
  }

  private boolean fillOrderedWriterHead(
      final int writerNodeId,
      final WriterReplayState state,
      final int[] remainingEntryBudget,
      final ProgressWALIterator.ScanBudget walScanBudget)
      throws IOException {
    if (Objects.nonNull(state.head) || remainingEntryBudget[0] <= 0 || walScanBudget.hasYielded()) {
      return true;
    }
    for (final IndexedConsensusRequest request : pendingEntries) {
      final boolean skipForRecoveryProgress = shouldSkipForRecoveryProgress(request);
      final boolean skipForMaterializedProgress =
          !skipForRecoveryProgress && shouldSkipForMaterializedProgress(request);
      if (skipForRecoveryProgress
          || skipForMaterializedProgress
          || (hasLocalSearchIndex(request)
              && request.getSearchIndex() < orderedReplayStartSearchIndex)) {
        if (pendingEntries.remove(request)) {
          pendingEntries.release(request);
        }
        continue;
      }
      if (request.getNodeId() == writerNodeId
          && (Objects.isNull(state.iterator)
              || request.getProgressLocalSeq() == state.consumedLocalSeq + 1L)) {
        state.head = request;
        state.fromPending = true;
        state.caughtUp = false;
        remainingEntryBudget[0]--;
        return true;
      }
    }
    if (Objects.isNull(state.iterator)) {
      state.caughtUp = true;
      return true;
    }
    state.iterator.skipReportedBrokenWalFiles(reportedOrderedBrokenWalVersions);
    final int writerEntryBudget =
        Math.max(1, remainingEntryBudget[0] / Math.max(1, orderedWriterReplay.size()));
    for (int scanned = 0; scanned < writerEntryBudget && remainingEntryBudget[0] > 0; scanned++) {
      if (closeRequested || pendingSeekRequest != null) {
        return true;
      }
      if (!state.iterator.hasNext(walScanBudget)) {
        if (walScanBudget.hasYielded()) {
          return true;
        }
        state.iterator.refresh();
        if (!state.iterator.hasNext(walScanBudget)) {
          if (walScanBudget.hasYielded()) {
            return true;
          }
          if (forceOrderedWriterWalRollIfNeeded(writerNodeId, state, walScanBudget)
              && state.iterator.hasNext(walScanBudget)) {
            // The roll made the live WAL visible. Continue with the same writer before building
            // any barrier, otherwise a stale applied-progress snapshot can block newer writers.
          } else {
            if (walScanBudget.hasYielded()) {
              return true;
            }
            reportOrderedUnreadableWal(state.iterator);
            state.caughtUp =
                !state.iterator.hasReadError()
                    && !state.iterator.isWaitingForReadableWal()
                    && !state.iterator.hasPendingRequestFragments();
            return true;
          }
        }
      }
      reportOrderedUnreadableWal(state.iterator);
      final IndexedConsensusRequest request = state.iterator.next();
      // Each reader decodes the shared WAL. Charge skipped and duplicate entries too so a long
      // prefix cannot monopolize this round's prefetch work.
      remainingEntryBudget[0]--;
      state.caughtUp = false;
      if (hasComparableWriterProgress(request)) {
        getOrCreateWriterReplay(request.getNodeId());
      }
      if (request.getNodeId() != writerNodeId) {
        continue;
      }
      if ((hasLocalSearchIndex(request) && request.getSearchIndex() < orderedReplayStartSearchIndex)
          || shouldSkipForRecoveryProgress(request)
          || shouldSkipForMaterializedProgress(request)) {
        state.consumedLocalSeq = Math.max(state.consumedLocalSeq, request.getProgressLocalSeq());
        continue;
      }
      // WAL requests wrap ByteBuffers whose default getMemorySize() is zero. Build the buffer list
      // before reserving the retained head so consensus accounting includes its actual payload.
      request.buildSerializedRequests();
      if (!IoTConsensusMemoryManager.getInstance().reserve(request)) {
        state.iterator.retry(request);
        return false;
      }
      orderedRequestBytes.addAndGet(request.getRetainedMemorySize());
      state.head = request;
      state.fromPending = false;
      return true;
    }
    return true;
  }

  private void reportOrderedUnreadableWal(final ProgressWALIterator iterator) {
    int newFiles = 0;
    for (final Map.Entry<Long, Long> skipped :
        iterator.getSkippedBrokenWalEntryCounts().entrySet()) {
      if (reportedOrderedBrokenWalVersions.add(skipped.getKey())) {
        newFiles++;
        unreadableWalEntryCount.addAndGet(skipped.getValue());
      }
    }
    if (newFiles > 0) {
      final long totalSkippedFiles = unreadableWalFileCount.addAndGet(newFiles);
      pendingWalReplayError.set(
          String.format(
              DataNodePipeMessages
                  .MESSAGE_SUBSCRIPTION_WAL_REPLAY_SKIPPED_ARG_UNREADABLE_RETAINED_WAL_FILE_S_IN_QUEUE_ARG_REGION_ARG_HISTORICAL_DATA_MAY_BE_LOST_DETAILS_RECENT_FILES_FULL_DETAILS_IN_SERVER_LOG_ARG_FEDEFF7E,
              totalSkippedFiles,
              getPrefetchingQueueId(),
              consensusGroupId,
              iterator.getSkippedBrokenWalFileDetails(0)));
    }
  }

  private boolean forceOrderedWriterWalRollIfNeeded(
      final int writerNodeId,
      final WriterReplayState state,
      final ProgressWALIterator.ScanBudget walScanBudget) {
    if (!(consensusReqReader instanceof WALNode)) {
      return false;
    }
    final WALNode walNode = (WALNode) consensusReqReader;
    final SafeFrontier safe = refreshSafeFrontierSnapshot().get(writerNodeId);
    if (Objects.isNull(safe) || state.consumedLocalSeq >= safe.getLocalSeq()) {
      resetOrderedWriterWalRollRetry(state);
      return false;
    }
    final long nowNanos = System.nanoTime();
    final long initialRetryDelayNanos = getOrderedWriterWalRollRetryDelayNanos();
    // Keep this retry episode until the reader catches the current applied frontier. Consuming an
    // older frontier while new writes arrive must not reset the budget and force another roll.
    if (!state.walRollRetryInitialized) {
      state.walRollRetryInitialized = true;
      state.walRollRetryDelayNanos = initialRetryDelayNanos;
      state.walRollRetryAfterNanos = nowNanos + initialRetryDelayNanos;
    }

    if (state.walRollAttempts >= MAX_ORDERED_WRITER_WAL_ROLL_ATTEMPTS) {
      return false;
    }

    if (state.walRollRetryAfterNanos != 0L && nowNanos - state.walRollRetryAfterNanos < 0L) {
      return false;
    }
    final long lastRollNanos = lastOrderedWriterWalRollNanos;
    if (lastRollNanos != Long.MIN_VALUE
        && nowNanos - lastRollNanos < getOrderedWriterWalRollRetryDelayNanos()) {
      return false;
    }

    // The metadata snapshot is synchronized with WAL writes and can contain the whole live-file
    // footer. Probe it only when a roll retry is due, rather than on every barrier retry round.
    if (liveWalCoversWriterProgress(walNode, writerNodeId, safe.getLocalSeq())) {
      state.iterator.refresh();
      state.walRollRetryAfterNanos = nowNanos + state.walRollRetryDelayNanos;
      return !walScanBudget.hasYielded();
    }

    walNode.rollWALFile();
    final long rollCompletedNanos = System.nanoTime();
    lastOrderedWriterWalRollNanos = rollCompletedNanos;
    state.iterator.refresh();
    state.walRollAttempts++;
    final long retryDelayNanos = state.walRollRetryDelayNanos;
    state.walRollRetryAfterNanos = rollCompletedNanos + retryDelayNanos;
    state.walRollRetryDelayNanos =
        Math.min(
            retryDelayNanos * 2L,
            Math.max(
                retryDelayNanos,
                Math.max(
                    MAX_ORDERED_WRITER_WAL_ROLL_RETRY_DELAY_NANOS,
                    getOrderedWriterWalRollRetryDelayNanos())));
    return !walScanBudget.hasYielded();
  }

  private long getOrderedWriterWalRollRetryDelayNanos() {
    final long asyncFlushDelayNanos =
        IoTDBDescriptor.getInstance().getConfig().getWalMode() == WALMode.ASYNC
            ? TimeUnit.MILLISECONDS.toNanos(
                Math.max(
                    0L, IoTDBDescriptor.getInstance().getConfig().getWalAsyncModeFsyncDelayInMs()))
            : 0L;
    return Math.max(MIN_ORDERED_WRITER_WAL_ROLL_INTERVAL_NANOS, asyncFlushDelayNanos);
  }

  private boolean hasMissingSafeFrontierRetirementDelayElapsed(final WriterReplayState state) {
    final long nowNanos = System.nanoTime();
    if (!state.missingSafeFrontierRetirementDelayInitialized) {
      state.missingSafeFrontierRetirementDelayInitialized = true;
      state.missingSafeFrontierRetirementAfterNanos =
          nowNanos + getOrderedWriterWalRollRetryDelayNanos();
      return false;
    }
    return nowNanos - state.missingSafeFrontierRetirementAfterNanos >= 0L;
  }

  private boolean liveWalCoversWriterProgress(
      final WALNode walNode, final int writerNodeId, final long targetLocalSeq) {
    final WALMetaData metadata = walNode.getCurrentWALMetaDataSnapshot();
    if (Objects.isNull(metadata)) {
      return false;
    }
    final List<Long> physicalTimes = metadata.getPhysicalTimes();
    final List<Short> nodeIds = metadata.getNodeIds();
    final List<Long> localSeqs = metadata.getLocalSeqs();
    if (Objects.isNull(physicalTimes) || Objects.isNull(nodeIds) || Objects.isNull(localSeqs)) {
      return false;
    }
    final int size = Math.min(Math.min(physicalTimes.size(), nodeIds.size()), localSeqs.size());
    for (int index = 0; index < size; index++) {
      // The effective safe physical time may advance independently of the writer-local sequence
      // when a pending safe-time barrier is observed. Visibility of the applied frontier therefore
      // depends on the writer-local sequence here, rather than on the safe-time timestamp.
      if (nodeIds.get(index) == writerNodeId
          && localSeqs.get(index) >= 0L
          && localSeqs.get(index) >= targetLocalSeq) {
        return true;
      }
    }
    return false;
  }

  private void resetOrderedWriterWalRollRetry(final WriterReplayState state) {
    state.walRollRetryInitialized = false;
    state.walRollAttempts = 0;
    state.walRollRetryAfterNanos = 0L;
    state.walRollRetryDelayNanos = MIN_ORDERED_WRITER_WAL_ROLL_INTERVAL_NANOS;
  }

  private void releaseOrderedWriterHead(final WriterReplayState state) {
    if (Objects.nonNull(state.head) && !state.fromPending) {
      orderedRequestBytes.addAndGet(-state.head.getRetainedMemorySize());
      IoTConsensusMemoryManager.getInstance().free(state.head);
    }
    state.head = null;
  }

  private boolean hasUnconsumedOrderedWriterReplay() {
    if (!TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE.equals(orderMode)) {
      return !orderedWriterReplay.isEmpty();
    }

    final Set<Integer> activeWriterNodeIdsSnapshot = activeWriterNodeIds;
    final WriterSafeFrontierTracker tracker = serverImpl.getWriterSafeFrontierTracker();
    if (tracker.hasSafeFrontierChangedForAnyWriterOutside(
        activeWriterNodeIdsSnapshot, safeFrontierSnapshotVersion)) {
      refreshSafeFrontierSnapshot();
    }
    final Map<Integer, SafeFrontier> safeFrontiers =
        Objects.nonNull(safeFrontierSnapshot) ? safeFrontierSnapshot : Collections.emptyMap();
    boolean hasInactiveWriterReplayState = false;

    for (final Map.Entry<Integer, WriterReplayState> writer : orderedWriterReplay.entrySet()) {
      final int writerNodeId = writer.getKey();
      if (isWriterRuntimeActive(activeWriterNodeIdsSnapshot, writerNodeId)) {
        continue;
      }
      hasInactiveWriterReplayState = true;
      if (hasBufferedOrderedWriterReplay(writerNodeId, writer.getValue())) {
        return true;
      }
    }

    for (final int writerNodeId : realtimeEntriesByWriter.keySet()) {
      if (!isWriterRuntimeActive(activeWriterNodeIdsSnapshot, writerNodeId)) {
        return true;
      }
    }
    if (pendingEntries.hasPendingEntriesForInactiveWriter(activeWriterNodeIdsSnapshot)) {
      return true;
    }

    boolean hasInactiveRetirementMarker = false;
    for (final int writerNodeId : retiredLeaderOnlyWriterLocalSeq.keySet()) {
      if (!isWriterRuntimeActive(activeWriterNodeIdsSnapshot, writerNodeId)) {
        hasInactiveRetirementMarker = true;
        break;
      }
    }
    boolean hasInactiveWriter = hasInactiveWriterReplayState || hasInactiveRetirementMarker;
    for (final int writerNodeId : safeFrontiers.keySet()) {
      if (!isWriterRuntimeActive(activeWriterNodeIdsSnapshot, writerNodeId)) {
        hasInactiveWriter = true;
        break;
      }
    }
    if (!hasInactiveWriter) {
      return activeWriterNodeIdsSnapshot != activeWriterNodeIds;
    }

    for (final Map.Entry<Integer, SafeFrontier> safeFrontier : safeFrontiers.entrySet()) {
      final int writerNodeId = safeFrontier.getKey();
      if (isWriterRuntimeActive(activeWriterNodeIdsSnapshot, writerNodeId)) {
        continue;
      }
      final SafeFrontier safe = safeFrontier.getValue();
      final WriterReplayState state = orderedWriterReplay.get(writerNodeId);
      final WriterProgress recovered =
          recoveryWriterProgressByWriter.get(new WriterId(consensusGroupIdString, writerNodeId));
      final WriterProgress materialized = materializedProgressByWriter.get(writerNodeId);
      final Long retiredLocalSeq = retiredLeaderOnlyWriterLocalSeq.get(writerNodeId);
      final long consumedLocalSeq =
          Objects.nonNull(state)
              ? state.consumedLocalSeq
              : Math.max(
                  Math.max(
                      Objects.nonNull(recovered) ? recovered.getLocalSeq() : 0L,
                      Objects.nonNull(materialized) ? materialized.getLocalSeq() : 0L),
                  Objects.nonNull(retiredLocalSeq) ? retiredLocalSeq : 0L);
      if (safe.hasPendingSafeTimeBarrier() || safe.getLocalSeq() > consumedLocalSeq) {
        return true;
      }
    }

    for (final Map.Entry<Integer, WriterReplayState> writer : orderedWriterReplay.entrySet()) {
      final int writerNodeId = writer.getKey();
      if (isWriterRuntimeActive(activeWriterNodeIdsSnapshot, writerNodeId)) {
        continue;
      }
      final WriterReplayState state = writer.getValue();
      final SafeFrontier safe = safeFrontiers.get(writerNodeId);
      if ((Objects.isNull(safe) || safe.getLocalSeq() <= 0L)
          && !hasMissingSafeFrontierRetirementDelayElapsed(state)) {
        return true;
      }
    }

    return activeWriterNodeIdsSnapshot != activeWriterNodeIds;
  }

  private boolean hasBufferedOrderedWriterReplay(
      final int writerNodeId, final WriterReplayState state) {
    return Objects.nonNull(state.head)
        || Objects.nonNull(peekRealtimeEntry(writerNodeId))
        || !state.caughtUp
        || (Objects.nonNull(state.iterator)
            && (state.iterator.hasBufferedNext() || state.iterator.hasPendingRequestFragments()));
  }

  private void closeOrderedWriterReplayState(
      final int writerNodeId, final WriterReplayState state) {
    if (orderedWriterReplay.remove(writerNodeId, state)) {
      closeOrderedWriterReplayState(state);
    }
  }

  private void closeOrderedWriterReplayState(final WriterReplayState state) {
    releaseOrderedWriterHead(state);
    if (Objects.nonNull(state.iterator)) {
      try {
        state.iterator.close();
      } catch (final IOException e) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_ERROR_CLOSING_SUBSCRIPTION_WAL_19711C01,
            this,
            e);
      }
    }
  }

  private void closeOrderedWriterReplay() {
    for (final WriterReplayState state : orderedWriterReplay.values()) {
      closeOrderedWriterReplayState(state);
    }
    orderedWriterReplay.clear();
    orderedReplayStartSearchIndex = Long.MIN_VALUE;
    orderedWriterRoundRobinStart = 0;
  }

  private void synchronizeReportedBrokenWalFilesWithFastIterator() throws IOException {
    if (Objects.isNull(subscriptionWALIterator)
        || reportedFastPathBrokenWalVersions.containsAll(reportedOrderedBrokenWalVersions)) {
      return;
    }
    final Set<Long> newlyReportedVersions = new HashSet<>(reportedOrderedBrokenWalVersions);
    newlyReportedVersions.removeAll(reportedFastPathBrokenWalVersions);
    if (!newlyReportedVersions.isEmpty()) {
      subscriptionWALIterator.skipReportedBrokenWalFiles(newlyReportedVersions);
      reportedFastPathBrokenWalVersions.addAll(newlyReportedVersions);
    }
  }

  private static final class WriterReplayState {
    private final ProgressWALIterator iterator;
    private long consumedLocalSeq;
    private IndexedConsensusRequest head;
    private boolean fromPending;
    private boolean caughtUp;
    private boolean missingSafeFrontierRetirementDelayInitialized;
    private boolean walRollRetryInitialized;
    private int walRollAttempts;
    private long missingSafeFrontierRetirementAfterNanos;
    private long walRollRetryAfterNanos;
    private long walRollRetryDelayNanos = MIN_ORDERED_WRITER_WAL_ROLL_INTERVAL_NANOS;

    private WriterReplayState(final ProgressWALIterator iterator, final long consumedLocalSeq) {
      this.iterator = iterator;
      this.consumedLocalSeq = consumedLocalSeq;
    }
  }

  private void logPeriodicStatsIfNecessary() {
    final long nowMs = System.currentTimeMillis();
    if (nowMs - lastStatsLogTimeMs < PREFETCH_STATS_LOG_INTERVAL_MS) {
      return;
    }

    reportReplayStallIfNecessary(System.nanoTime());

    final long currentPendingAcceptedEntries = pendingPathAcceptedEntries.get();
    final long currentWalAcceptedEntries = walPathAcceptedEntries.get();
    LOGGER.info(
        DataNodePipeMessages
            .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_PERIODIC_STATS_LAG_PENDINGDELTA_WALGAPSKIPPEDENTRIES_9A4E6608,
        this,
        getLag(),
        currentPendingAcceptedEntries - lastPendingAcceptedEntries,
        currentWalAcceptedEntries - lastWalAcceptedEntries,
        currentPendingAcceptedEntries,
        currentWalAcceptedEntries,
        walGapSkippedEntries.get(),
        pendingEntries.size(),
        prefetchingQueue.size(),
        inFlightEvents.size(),
        realtimeEntriesByWriter.size(),
        Objects.nonNull(subscriptionWALIterator) && subscriptionWALIterator.hasBufferedNext(),
        isActive,
        Objects.nonNull(prefetchSubtask) && prefetchSubtask.isScheduledOrRunning());
    lastStatsLogTimeMs = nowMs;
    lastPendingAcceptedEntries = currentPendingAcceptedEntries;
    lastWalAcceptedEntries = currentWalAcceptedEntries;
  }

  private void reportReplayStallIfNecessary(final long nowNanos) {
    final long cursor = nextExpectedSearchIndex.get();
    if (!prefetchInitialized || !isActive || isClosed || closeRequested || getLag() <= 0L) {
      replayProgressObserved = false;
      replayStallWarningLogged = false;
      return;
    }
    if (!replayProgressObserved || cursor != lastObservedReplayCursor) {
      replayProgressObserved = true;
      lastObservedReplayCursor = cursor;
      lastReplayProgressNanos = nowNanos;
      replayStallWarningLogged = false;
      return;
    }
    final long stalledNanos = nowNanos - lastReplayProgressNanos;
    if (stalledNanos >= REPLAY_STALL_WARNING_THRESHOLD_NANOS
        && (!replayStallWarningLogged
            || nowNanos - lastReplayStallWarningNanos >= REPLAY_STALL_WARNING_INTERVAL_NANOS)
        && LOGGER.isWarnEnabled()) {
      LOGGER.warn(
          DataNodePipeMessages
              .LOG_SUBSCRIPTION_REPLAY_STALLED_FOR_ARG_MS_ARG_DIAGNOSTICS_ARG_INSPECT_PREFETCH_WORKER_STACKS_AND_WAL_I_O_CB012F98,
          TimeUnit.NANOSECONDS.toMillis(stalledNanos),
          this,
          getReplayStallDiagnostics());
      lastReplayStallWarningNanos = nowNanos;
      replayStallWarningLogged = true;
    }
  }

  private Map<String, Object> getReplayStallDiagnostics() {
    // Only called for the throttled stall warning, on the serialized prefetch worker. Do not
    // refresh frontiers, probe WAL readers, or dump requests/Tablets while taking this snapshot.
    final Map<String, Object> result = new LinkedHashMap<>();
    result.put("runtimeVersion", runtimeVersion);
    result.put("admissionBlockReason", realtimeAdmissionBlockReason);
    result.put("memoryBlockReason", memoryBlockReason);
    result.put("prefetchLimitReached", hasReachedPrefetchLimit());
    result.put("lingerEntryCount", lingerBatch.entryCount);
    result.put("lastBlockedFrontier", lastBlockedWriterFrontier);
    result.put(
        "lastBarrierInOrderedReplay",
        Objects.nonNull(lastBlockedWriterFrontier) ? lastWriterBarrierInOrderedReplay : null);
    final Map<Integer, SafeFrontier> safeFrontiers =
        serverImpl.getWriterSafeFrontierTracker().snapshotSafeFrontiers();
    result.put("activeWriterCount", activeWriterNodeIds.size());
    result.put("activeWriters", sampleWriterDiagnostics(activeWriterNodeIds, safeFrontiers));
    result.put("realtimeWriterCount", realtimeEntriesByWriter.size());
    result.put(
        "realtimeWriters",
        sampleWriterDiagnostics(realtimeEntriesByWriter.keySet(), safeFrontiers));
    result.put("orderedWriterCount", orderedWriterReplay.size());
    result.put(
        "orderedWriters", sampleWriterDiagnostics(orderedWriterReplay.keySet(), safeFrontiers));
    final RegionProgress committed =
        commitManager.getCommittedRegionProgress(consumerGroupId, topicName, consensusGroupId);
    result.put("committedWriterCount", committed.getWriterPositions().size());
    final List<String> committedSamples = new ArrayList<>();
    for (final Map.Entry<WriterId, WriterProgress> entry :
        committed.getWriterPositions().entrySet()) {
      if (committedSamples.size() >= MAX_REPLAY_DIAGNOSTIC_WRITERS) {
        break;
      }
      committedSamples.add(entry.toString());
    }
    result.put("committedWriters", committedSamples);
    result.put("committedRetainedMinVersionId", committedRetainedMinVersionId);
    final WalFileCommitRequirement requirement =
        walFileCommitRequirements.get(committedRetainedMinVersionId);
    result.put(
        "retentionContainsUnsupportedProgress",
        Objects.nonNull(requirement) ? requirement.containsUnsupportedProgress : null);
    if (consensusReqReader instanceof WALNode) {
      result.put("walDirectory", ((WALNode) consensusReqReader).getLogDirectory());
    }
    result.put(
        "walScanState",
        Objects.nonNull(subscriptionWALIterator)
            ? subscriptionWALIterator.getDiagnosticState()
            : null);
    return result;
  }

  private List<Map<String, Object>> sampleWriterDiagnostics(
      final Set<Integer> writerNodeIds, final Map<Integer, SafeFrontier> safeFrontiers) {
    final List<Map<String, Object>> samples = new ArrayList<>();
    final Set<Integer> sampledWriterNodeIds = new LinkedHashSet<>();
    // Keep unknown progress and the actual blocker visible even when other writers fill the cap.
    if (writerNodeIds.contains(-1)) {
      sampledWriterNodeIds.add(-1);
    }
    if (Objects.nonNull(lastBlockedWriterFrontier)
        && writerNodeIds.contains(lastBlockedWriterFrontier.writerNodeId)) {
      sampledWriterNodeIds.add(lastBlockedWriterFrontier.writerNodeId);
    }
    for (final int writerNodeId : writerNodeIds) {
      if (sampledWriterNodeIds.size() >= MAX_REPLAY_DIAGNOSTIC_WRITERS) {
        break;
      }
      sampledWriterNodeIds.add(writerNodeId);
    }
    for (final int writerNodeId : sampledWriterNodeIds) {
      final Map<String, Object> sample = new LinkedHashMap<>();
      sample.put("writerNodeId", writerNodeId);
      final WriterState state = writerStates.get(writerNodeId);
      sample.put("effectiveSafePt", Objects.nonNull(state) ? state.effectiveSafePt : null);
      sample.put("closed", Objects.nonNull(state) ? state.closed : null);
      final SafeFrontier safeFrontier = safeFrontiers.get(writerNodeId);
      if (Objects.nonNull(safeFrontier)) {
        sample.put("trackerSafePt", safeFrontier.getPhysicalTime());
        sample.put("trackerAppliedLocalSeq", safeFrontier.getLocalSeq());
      }
      final PreparedEntry buffered = peekRealtimeEntry(writerNodeId);
      if (Objects.nonNull(buffered)) {
        sample.put("bufferedHead", buffered.getOrderingKey());
        sample.put("bufferedSearchIndex", buffered.searchIndex);
        sample.put("bufferedEntryCount", realtimeEntriesByWriter.get(writerNodeId).size());
      }
      sample.put("materializedProgress", materializedProgressByWriter.get(writerNodeId));
      sample.put(
          "recoveryProgress",
          recoveryWriterProgressByWriter.get(new WriterId(consensusGroupIdString, writerNodeId)));
      final WriterReplayState replay = orderedWriterReplay.get(writerNodeId);
      if (Objects.nonNull(replay)) {
        sample.put("consumedLocalSeq", replay.consumedLocalSeq);
        sample.put("caughtUp", replay.caughtUp);
        sample.put("fromPending", replay.fromPending);
        if (Objects.nonNull(replay.head)) {
          sample.put(
              "rawHead",
              new OrderingKey(
                  replay.head.getPhysicalTime(),
                  replay.head.getNodeId(),
                  replay.head.getProgressLocalSeq()));
          sample.put("rawSearchIndex", replay.head.getSearchIndex());
        }
        sample.put(
            "walScanState",
            Objects.nonNull(replay.iterator) ? replay.iterator.getDiagnosticState() : null);
      }
      samples.add(sample);
    }
    return samples;
  }

  private void resetRoundStateForSeek(final long newSeekGeneration) {
    replayProgressObserved = false;
    lastBlockedWriterFrontier = null;
    restorePendingSubscriptionWalCursor(newSeekGeneration);
    discardRealtimeEntries();
    discardBatch(lingerBatch);
    memoryBlockedEntryBytes = -1L;
    realtimeAdmissionBlocked.set(false);
    resetBatchWriterProgress();
    observedSeekGeneration = newSeekGeneration;
  }

  private List<IndexedConsensusRequest> snapshotPendingEntries(final int maxWalEntries) {
    // The queue read lock excludes lifecycle clears. Concurrent producers may only append, so
    // retain each request and its consensus memory reservation until it is actually consumed.
    final List<IndexedConsensusRequest> batch = new ArrayList<>();
    for (final IndexedConsensusRequest request : pendingEntries) {
      if (batch.size() >= maxWalEntries) {
        break;
      }
      batch.add(request);
    }
    return batch;
  }

  private static ProgressWALIterator.ScanBudget newWalScanBudget() {
    return new ProgressWALIterator.ScanBudget(
        SubscriptionConfig.getInstance().getSubscriptionConsensusBatchMaxWalEntries(),
        WAL_SCAN_TIME_SLICE_NANOS);
  }

  private PrefetchRoundResult computeIdleRoundResult(
      final ProgressWALIterator.ScanBudget walScanBudget) {
    if (isClosed || !prefetchInitialized || !isActive) {
      return PrefetchRoundResult.dormant();
    }
    if (hasReachedPrefetchLimit()) {
      // Backpressure is temporary: writes may have stopped, and another queue releasing its
      // memory quota does not wake this queue. Keep a delayed retry without scanning more WAL
      // or immediately rescheduling while the delivery queue is still full.
      return PrefetchRoundResult.rescheduleAfter(MEMORY_RETRY_SLEEP_MS);
    }
    if (hasImmediatePrefetchableWork(walScanBudget)) {
      return PrefetchRoundResult.rescheduleNow();
    }
    long delayMs = Long.MAX_VALUE;
    if (!realtimeEntriesByWriter.isEmpty()) {
      delayMs = Math.min(delayMs, WRITER_BARRIER_RETRY_SLEEP_MS);
    }
    if (hasHistoricalWalLag()) {
      delayMs = Math.min(delayMs, WAL_GAP_RETRY_SLEEP_MS);
    }
    if (!lingerBatch.isEmpty() && lingerBatch.firstTabletTimeMs > 0L) {
      final long lingerDelayMs =
          SubscriptionConfig.getInstance().getSubscriptionConsensusBatchMaxDelayInMs()
              - (System.currentTimeMillis() - lingerBatch.firstTabletTimeMs);
      delayMs = Math.min(delayMs, Math.max(1L, lingerDelayMs));
    }

    final long watermarkDelayMs = computeWatermarkDelayMs();
    if (watermarkDelayMs > 0L) {
      delayMs = Math.min(delayMs, watermarkDelayMs);
    }

    if (!inFlightEvents.isEmpty()) {
      final long recycleIntervalMs = getRecycleUncommittedEventIntervalMs();
      if (recycleIntervalMs > 0L) {
        delayMs = Math.min(delayMs, recycleIntervalMs);
      }
    }

    return delayMs == Long.MAX_VALUE
        ? PrefetchRoundResult.dormant()
        : PrefetchRoundResult.rescheduleAfter(delayMs);
  }

  private long computeWatermarkDelayMs() {
    if (maxObservedTimestamp == Long.MIN_VALUE) {
      return -1L;
    }
    final long intervalMs =
        SubscriptionConfig.getInstance().getSubscriptionConsensusWatermarkIntervalMs();
    if (intervalMs <= 0L) {
      return -1L;
    }
    if (lastWatermarkEmitTimeMs == 0L) {
      return 1L;
    }
    final long elapsedMs = System.currentTimeMillis() - lastWatermarkEmitTimeMs;
    return elapsedMs >= intervalMs ? 1L : Math.max(1L, intervalMs - elapsedMs);
  }

  private boolean hasImmediatePrefetchableWork() {
    if (!orderedWriterReplay.isEmpty()) {
      return false;
    }
    return hasImmediatePrefetchableWork(newWalScanBudget());
  }

  private boolean hasImmediatePrefetchableWork(final ProgressWALIterator.ScanBudget walScanBudget) {
    return !pendingEntries.isEmpty()
        || !realtimeEntriesByWriter.isEmpty()
        || hasReadableWalEntries(walScanBudget);
  }

  private boolean hasHistoricalWalLag() {
    return hasUnreadWalEntriesBehindCursor();
  }

  private boolean hasUnobservedLocalWalLag() {
    return hasHistoricalWalLag()
        && consensusReqReader.getCurrentSearchIndex() > lastPrefetchLocalSearchIndex;
  }

  private boolean hasUnreadWalEntriesBehindCursor() {
    final long currentSearchIndex = consensusReqReader.getCurrentSearchIndex();
    // Local search indexes start at 1; 0 is the empty-WAL sentinel.
    return currentSearchIndex > 0 && nextExpectedSearchIndex.get() <= currentSearchIndex;
  }

  private static boolean hasLocalSearchIndex(final IndexedConsensusRequest request) {
    return request.getSearchIndex() >= 0;
  }

  private boolean isBeforeLocalCursor(final IndexedConsensusRequest request) {
    return hasLocalSearchIndex(request) && request.getSearchIndex() < nextExpectedSearchIndex.get();
  }

  private void advanceLocalCursorIfPresent(final IndexedConsensusRequest request) {
    if (hasLocalSearchIndex(request)) {
      nextExpectedSearchIndex.set(request.getSearchIndex() + 1);
    }
  }

  private boolean isWriterProgressCoveredForWalFastForward(
      final long physicalTime, final int nodeId, final long localSeq) {
    final WriterProgress candidate = new WriterProgress(physicalTime, localSeq);
    final WriterProgress recoveryProgress =
        recoveryWriterProgressByWriter.get(new WriterId(consensusGroupIdString, nodeId));
    if (Objects.nonNull(recoveryProgress)
        && compareWriterProgress(candidate, recoveryProgress) <= 0) {
      return true;
    }
    final WriterProgress materializedProgress = materializedProgressByWriter.get(nodeId);
    return Objects.nonNull(materializedProgress)
        && compareWriterProgress(candidate, materializedProgress) <= 0;
  }

  private MaterializationResult appendRealtimeRequest(
      final IndexedConsensusRequest request,
      final DeliveryBatchState batchState,
      final long expectedSeekGeneration,
      final int maxTablets,
      final long maxBatchBytes,
      final boolean fromPending) {
    final PreparedEntry preparedEntry = prepareEntry(request);
    if (Objects.isNull(preparedEntry)) {
      return memoryBlockedEntryBytes > 0L
          ? MaterializationResult.MEMORY_BLOCKED
          : MaterializationResult.SUCCESS;
    }
    bufferRealtimeEntry(preparedEntry);
    final MaterializationResult result =
        drainBufferedRealtimeWriters(batchState, expectedSeekGeneration, maxTablets, maxBatchBytes);
    if (!result.isMaterialized()) {
      return result;
    }
    if (fromPending) {
      markAcceptedFromPending();
    } else {
      markAcceptedFromWal();
    }
    return result;
  }

  /**
   * Accumulates tablets from pending entries into the linger buffer. When pending replay outruns
   * the local WAL reader, this method backfills the local-index gap from WAL before continuing.
   *
   * <p>Requests are removed only after materialization or deduplication. Memory pressure, delivery
   * capacity, and temporary WAL gaps leave the unprocessed suffix available for realtime delivery.
   *
   * @return the materialization result for the pending batch
   */
  private MaterializationResult accumulateFromPending(
      final List<IndexedConsensusRequest> batch,
      final DeliveryBatchState lingerBatch,
      final long expectedSeekGeneration,
      final int maxWalEntries,
      final int maxTablets,
      final long maxBatchBytes,
      final ProgressWALIterator.ScanBudget walScanBudget) {

    int processedCount = 0;
    int skippedCount = 0;
    final long startSearchIndex = nextExpectedSearchIndex.get();

    try {
      for (int index = 0; index < batch.size(); index++) {
        if (hasReachedPrefetchLimit(lingerBatch)) {
          break;
        }
        final IndexedConsensusRequest request = batch.get(index);
        final long searchIndex = request.getSearchIndex();

        // Only local-indexed requests participate in the internal WAL read cursor.
        final long expected = nextExpectedSearchIndex.get();
        if (hasLocalSearchIndex(request) && searchIndex > expected) {
          LOGGER.debug(
              DataNodePipeMessages
                  .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_GAP_DETECTED_EXPECTED_GOT_FILLING_70DD08B3,
              this,
              expected,
              searchIndex,
              searchIndex - expected);
          final MaterializationResult gapFillResult =
              fillGapFromWAL(
                  expected,
                  searchIndex,
                  lingerBatch,
                  expectedSeekGeneration,
                  maxWalEntries,
                  maxTablets,
                  maxBatchBytes,
                  walScanBudget);
          if (gapFillResult != MaterializationResult.SUCCESS) {
            return gapFillResult;
          }
          if (hasReachedPrefetchLimit(lingerBatch)) {
            break;
          }
        }

        if (isBeforeLocalCursor(request)) {
          skippedCount++;
          pendingEntries.consume(request);
          continue;
        }

        if (shouldSkipForRecoveryProgress(request)) {
          skippedCount++;
          advanceLocalCursorIfPresent(request);
          pendingEntries.consume(request);
          continue;
        }
        if (shouldSkipForMaterializedProgress(request)) {
          skippedCount++;
          advanceLocalCursorIfPresent(request);
          pendingEntries.consume(request);
          continue;
        }

        final MaterializationResult appendResult =
            appendRealtimeRequest(
                request, lingerBatch, expectedSeekGeneration, maxTablets, maxBatchBytes, true);
        if (!appendResult.isMaterialized()) {
          return appendResult;
        }
        markMaterializedProgress(request);
        processedCount++;
        advanceLocalCursorIfPresent(request);
        pendingEntries.consume(request);
        if (appendResult == MaterializationResult.ORDERED_REPLAY_REQUIRED) {
          return appendResult;
        }
        if (hasReachedPrefetchLimit(lingerBatch)) {
          break;
        }
      }

      LOGGER.debug(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_ACCUMULATE_COMPLETE_BATCHSIZE_FA3F3B41,
          this,
          batch.size(),
          processedCount,
          skippedCount,
          lingerBatch.tablets.size(),
          nextExpectedSearchIndex.get());

      return MaterializationResult.SUCCESS;
    } finally {
      // Advance once for the consumed prefix, including when a gap or memory block stops the
      // batch. Per-entry fast-forward can repeatedly inspect the same uncovered WAL file footer.
      // Gap recovery realigns the same iterator at the current cursor before reading WAL.
      final ProgressWALIterator iterator = subscriptionWALIterator;
      if (nextExpectedSearchIndex.get() > startSearchIndex
          && Objects.nonNull(iterator)
          && seekGeneration.get() == expectedSeekGeneration) {
        iterator.advanceTo(
            nextExpectedSearchIndex.get(), this::isWriterProgressCoveredForWalFastForward);
      }
    }
  }

  /**
   * Fills a gap in the pending queue by reading entries from WAL so the internal local replay
   * cursor stays contiguous even when pending delivery jumps ahead of the WAL iterator.
   *
   * <p>Temporary WAL visibility lag is treated as a normal back-pressure condition: an unresolved
   * local-index gap pauses materialization while the affected suffix remains in the bounded pending
   * queue. Later rounds backfill the gap before resuming pending delivery.
   *
   * @return the materialization result for the WAL gap
   */
  private MaterializationResult fillGapFromWAL(
      final long fromIndex,
      final long toIndex,
      final DeliveryBatchState batchState,
      final long expectedSeekGeneration,
      final int maxWalEntries,
      final int maxTablets,
      final long maxBatchBytes,
      final ProgressWALIterator.ScanBudget walScanBudget) {
    pendingWalGapRetryRequested = false;
    if (seekGeneration.get() != expectedSeekGeneration || isClosed) {
      return MaterializationResult.STALE;
    }
    // Preserve the reader position and any memory-blocked request across pending-queue gaps.
    // Reopening here scans retained WAL prefixes again on every bounded replay round, and drops
    // the request cached for a memory retry. advanceTo skips covered work without losing uncovered
    // writer progress, including requests without a local search index.
    if (Objects.nonNull(subscriptionWALIterator)) {
      subscriptionWALIterator.advanceTo(fromIndex, this::isWriterProgressCoveredForWalFastForward);
    }
    // A pending-queue jump can span millions of WAL entries when real-time delivery has overflowed.
    // Stop replay at the pending boundary. Admitted requests should use direct delivery instead of
    // being replayed and discarded as duplicates. Gap recovery still shares the normal scan budget,
    // so sparse filtering cannot hold the read lock indefinitely and block unsubscribe.
    final MaterializationResult pumpResult =
        pumpFromSubscriptionWAL(
            batchState,
            expectedSeekGeneration,
            maxWalEntries,
            toIndex,
            maxTablets,
            maxBatchBytes,
            walScanBudget);
    if (pumpResult != MaterializationResult.SUCCESS) {
      return pumpResult;
    }

    final long nextExpected = nextExpectedSearchIndex.get();
    if (nextExpected >= toIndex) {
      walGapWaitStartTimeMs = 0L;
      lastWalGapWaitLogTimeMs = 0L;
      return MaterializationResult.SUCCESS;
    }

    final long nowMs = System.currentTimeMillis();
    if (walGapWaitStartTimeMs == 0L) {
      walGapWaitStartTimeMs = nowMs;
    }
    if (lastWalGapWaitLogTimeMs == 0L
        || nowMs - lastWalGapWaitLogTimeMs >= WAL_GAP_WAIT_LOG_INTERVAL_MS) {
      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_WAITING_MS_FOR_WAL_GAP_TO_BECOME_7D91C6C5,
          this,
          nowMs - walGapWaitStartTimeMs,
          nextExpected,
          toIndex,
          nextExpected,
          consensusReqReader.getCurrentSearchIndex(),
          expectedSeekGeneration);
      lastWalGapWaitLogTimeMs = nowMs;
    }
    onWalGapRetryScheduled();
    pendingWalGapRetryRequested = true;
    return MaterializationResult.WAL_GAP;
  }

  /**
   * Try catch-up from WAL when the pending queue was empty. This handles cold-start or scenarios
   * where the subscription started after data was already written.
   */
  private MaterializationResult tryCatchUpFromWAL(
      final long expectedSeekGeneration, final ProgressWALIterator.ScanBudget walScanBudget) {
    final SubscriptionConfig config = SubscriptionConfig.getInstance();
    final int maxTablets = config.getSubscriptionConsensusBatchMaxTabletCount();
    final long maxBatchBytes = config.getSubscriptionConsensusBatchMaxSizeInBytes();
    final int maxWalEntries = config.getSubscriptionConsensusBatchMaxWalEntries();

    // Use the persistent linger batch so an unexpected runtime failure cannot orphan already
    // reserved Tablets or advance replay progress past data that has become unreachable.
    final DeliveryBatchState batchState = lingerBatch;
    // Keep the iterator and its buffered next request across rounds. Reopening it here discards the
    // request prepared by hasNext() and repeatedly re-reads, skips, and decompresses the same WAL
    // segment. Pending-path cursor advances and seek operations request explicit realignment.
    final MaterializationResult materializationResult =
        pumpFromSubscriptionWAL(
            batchState,
            expectedSeekGeneration,
            maxWalEntries,
            Long.MAX_VALUE,
            maxTablets,
            maxBatchBytes,
            walScanBudget);
    // retryFastPath handles partial batches on budget yields, memory blocks and replay switches.
    return materializationResult == MaterializationResult.SUCCESS
        ? flushFastPathBatch(batchState, expectedSeekGeneration)
        : materializationResult;
  }

  private MaterializationResult pumpFromSubscriptionWAL(
      final DeliveryBatchState batchState,
      final long expectedSeekGeneration,
      final int maxWalEntries,
      final long endSearchIndexExclusive,
      final int maxTablets,
      final long maxBatchBytes,
      final ProgressWALIterator.ScanBudget walScanBudget) {
    if (Objects.isNull(subscriptionWALIterator)) {
      return MaterializationResult.SUCCESS;
    }

    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(
          DataNodePipeMessages
              .LOG_SUBSCRIPTION_PREFETCH_SCANNING_WAL_FOR_ARG_NEXTREADSEARCHINDEX_ARG_MAXWALENTRIES_ARG_PREFETCHEDEVENTS_ARG_AA16EEA1,
          getPrefetchDebugId(),
          nextExpectedSearchIndex.get(),
          maxWalEntries,
          prefetchingQueue.size());
    }
    ensureSubscriptionWalReadable(walScanBudget);
    reportUnreadableWalReplayIfNecessary();

    int entriesRead = 0;
    while (entriesRead < maxWalEntries
        && !hasReachedPrefetchLimit(batchState)
        && subscriptionWALIterator.hasNext(walScanBudget)) {
      reportUnreadableWalReplayIfNecessary();
      try {
        final IndexedConsensusRequest walEntry = subscriptionWALIterator.next();
        if (hasLocalSearchIndex(walEntry) && walEntry.getSearchIndex() >= endSearchIndexExclusive) {
          // A sparse WAL can jump past the pending boundary. Preserve its next request while
          // handing the admitted entry back to the pending path, and report only the missing gap.
          subscriptionWALIterator.retry(walEntry);
          reportWalGapBefore(endSearchIndexExclusive);
          nextExpectedSearchIndex.set(endSearchIndexExclusive);
          break;
        }
        entriesRead++;

        if (isBeforeLocalCursor(walEntry)) {
          continue;
        }
        if (shouldSkipForRecoveryProgress(walEntry)) {
          advanceWalReplayCursorIfPresent(walEntry);
          continue;
        }
        if (shouldSkipForMaterializedProgress(walEntry)) {
          advanceWalReplayCursorIfPresent(walEntry);
          continue;
        }

        final MaterializationResult appendResult =
            appendRealtimeRequest(
                walEntry, batchState, expectedSeekGeneration, maxTablets, maxBatchBytes, false);
        if (!appendResult.isMaterialized()) {
          if (appendResult == MaterializationResult.MEMORY_BLOCKED) {
            // next() has removed this request from the iterator, but replay progress has not
            // advanced. Keep it buffered so the next round retries it without reopening the WAL
            // and rescanning the prefix before the current reader position.
            subscriptionWALIterator.retry(walEntry);
          }
          return appendResult;
        }
        markMaterializedProgress(walEntry);
        advanceWalReplayCursorIfPresent(walEntry);
        if (appendResult == MaterializationResult.ORDERED_REPLAY_REQUIRED) {
          return appendResult;
        }
      } catch (final Exception e) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_ERROR_READING_SUBSCRIPTION_WAL_A3888AC5,
            this,
            e);
        // next() may have consumed a request whose materialization failed. Reusing this reader
        // would lose that request, so recover from the unchanged cursor on the next round.
        requestSubscriptionWalReset(nextExpectedSearchIndex.get(), expectedSeekGeneration);
        break;
      }
    }
    reportUnreadableWalReplayIfNecessary();

    if (entriesRead > 0) {
      LOGGER.debug(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_SUBSCRIPTION_WAL_READ_ENTRIES_14AA5096,
          this,
          entriesRead,
          nextExpectedSearchIndex.get());
    }
    return walScanBudget.hasYielded()
        ? MaterializationResult.WAL_SCAN_YIELDED
        : MaterializationResult.SUCCESS;
  }

  private void reportUnreadableWalReplayIfNecessary() {
    if (Objects.isNull(subscriptionWALIterator)) {
      return;
    }
    int newFiles = 0;
    long newEntries = 0L;
    for (final Map.Entry<Long, Long> skipped :
        subscriptionWALIterator.getSkippedBrokenWalEntryCounts().entrySet()) {
      reportedFastPathBrokenWalVersions.add(skipped.getKey());
      if (reportedOrderedBrokenWalVersions.add(skipped.getKey())) {
        newFiles++;
        newEntries += skipped.getValue();
      }
    }
    if (newFiles == 0) {
      return;
    }
    final long totalSkippedFiles = unreadableWalFileCount.addAndGet(newFiles);
    unreadableWalEntryCount.addAndGet(newEntries);
    final String detail = subscriptionWALIterator.getSkippedBrokenWalFileDetails(0);
    pendingWalReplayError.set(
        String.format(
            DataNodePipeMessages
                .MESSAGE_SUBSCRIPTION_WAL_REPLAY_SKIPPED_ARG_UNREADABLE_RETAINED_WAL_FILE_S_IN_QUEUE_ARG_REGION_ARG_HISTORICAL_DATA_MAY_BE_LOST_DETAILS_RECENT_FILES_FULL_DETAILS_IN_SERVER_LOG_ARG_FEDEFF7E,
            totalSkippedFiles,
            getPrefetchingQueueId(),
            consensusGroupId,
            detail));
  }

  private void advanceWalReplayCursorIfPresent(final IndexedConsensusRequest request) {
    if (!hasLocalSearchIndex(request)) {
      return;
    }

    final long actualSearchIndex = request.getSearchIndex();
    reportWalGapBefore(actualSearchIndex);
    nextExpectedSearchIndex.set(actualSearchIndex + 1);
  }

  private void reportWalGapBefore(final long actualSearchIndex) {
    final long expectedSearchIndex = nextExpectedSearchIndex.get();
    if (actualSearchIndex > expectedSearchIndex) {
      final long skippedEntries = actualSearchIndex - expectedSearchIndex;
      final long totalSkippedEntries = walGapSkippedEntries.addAndGet(skippedEntries);
      LOGGER.warn(
          DataNodePipeMessages
              .LOG_ARG_WAL_GAP_ARG_ARG_SKIPPED_ARG_TOTAL_SKIPPED_ARG_CAUSE_UNDETERMINED_D4E6491A,
          this,
          expectedSearchIndex,
          actualSearchIndex,
          skippedEntries,
          totalSkippedEntries);
    }
  }

  private void ensureSubscriptionWalReadable(final ProgressWALIterator.ScanBudget walScanBudget) {
    if (Objects.isNull(subscriptionWALIterator)) {
      return;
    }
    if (subscriptionWALIterator.hasNext(walScanBudget) || walScanBudget.hasYielded()) {
      reportUnreadableWalReplayIfNecessary();
      return;
    }
    reportUnreadableWalReplayIfNecessary();

    // Listing and sorting all retained WAL files is only necessary after the iterator is
    // exhausted. While it still has a readable request, refreshing cannot affect the next result.
    subscriptionWALIterator.refresh();
    if (subscriptionWALIterator.hasNext(walScanBudget) || walScanBudget.hasYielded()) {
      reportUnreadableWalReplayIfNecessary();
      return;
    }
    reportUnreadableWalReplayIfNecessary();
    if (subscriptionWALIterator.isWaitingForReadableWal()) {
      // A retry must preserve the incomplete writer request and its file/entry offset.
      return;
    }
    if (!(consensusReqReader instanceof WALNode)) {
      return;
    }

    final long currentWalIndex = consensusReqReader.getCurrentSearchIndex();
    if (nextExpectedSearchIndex.get() > currentWalIndex) {
      return;
    }

    LOGGER.debug(
        DataNodePipeMessages
            .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_SUBSCRIPTION_WAL_EXHAUSTED_AT_E61AF763,
        this,
        nextExpectedSearchIndex.get(),
        currentWalIndex);
    ((WALNode) consensusReqReader).rollWALFile();
    resetSubscriptionWALPosition(nextExpectedSearchIndex.get());
  }

  private void resetSubscriptionWALPosition(final long startSearchIndex) {
    closeSubscriptionWALIterator();
    // Closing reports the old reader's skipped files against its own generation. A roll or a
    // retry replaces just the reader, while a seek also starts a new reporting generation.
    reportedFastPathBrokenWalVersions.clear();
    final long generation = seekGeneration.get();
    if (reportedBrokenWalGeneration != generation) {
      reportedOrderedBrokenWalVersions.clear();
      reportedBrokenWalGeneration = generation;
    }
    subscriptionWALIterator = createSubscriptionWALIterator(startSearchIndex);
  }

  protected ProgressWALIterator createSubscriptionWALIterator(final long startSearchIndex) {
    if (consensusReqReader instanceof WALNode) {
      final ProgressWALIterator iterator =
          new ProgressWALIterator((WALNode) consensusReqReader, startSearchIndex);
      // The constructor sets the local filtering lower bound. Complete initialization here by
      // positioning past historical files only when every writer's progress is already covered.
      iterator.advanceTo(startSearchIndex, this::isWriterProgressCoveredForWalFastForward);
      return iterator;
    }
    return null;
  }

  protected void onWalGapRetryScheduled() {}

  private boolean hasReadableWalEntries(final ProgressWALIterator.ScanBudget walScanBudget) {
    if (pendingSubscriptionWalResetSearchIndex != Long.MIN_VALUE) {
      // Do not advance the stale iterator only to discard its buffered request when the next round
      // applies the pending realignment. Returning true keeps the worker scheduled for that round.
      return true;
    }
    if (Objects.isNull(subscriptionWALIterator)) {
      return false;
    }
    final boolean readable = subscriptionWALIterator.hasNext(walScanBudget);
    reportUnreadableWalReplayIfNecessary();
    return readable || walScanBudget.hasYielded();
  }

  private void requestSubscriptionWalReset(
      final long targetSearchIndex, final long seekGenerationValue) {
    pendingSubscriptionWalResetSearchIndex = targetSearchIndex;
    pendingSubscriptionWalResetGeneration = seekGenerationValue;
  }

  private void applyPendingSubscriptionWalReset(final long observedSeekGeneration) {
    if (pendingSubscriptionWalResetGeneration != observedSeekGeneration
        || pendingSubscriptionWalResetSearchIndex == Long.MIN_VALUE) {
      return;
    }
    resetSubscriptionWALPosition(pendingSubscriptionWalResetSearchIndex);
    pendingSubscriptionWalResetSearchIndex = Long.MIN_VALUE;
    pendingSubscriptionWalResetGeneration = Long.MIN_VALUE;
  }

  private void restorePendingSubscriptionWalCursor(final long observedSeekGeneration) {
    if (pendingSubscriptionWalResetGeneration != observedSeekGeneration
        || pendingSubscriptionWalResetSearchIndex == Long.MIN_VALUE) {
      return;
    }
    // A seek can land in the middle of a prefetch iteration. Restore the local cursor to the
    // pending seek target before resuming under the new generation so stale in-flight work does
    // not permanently advance the historical replay frontier.
    nextExpectedSearchIndex.set(pendingSubscriptionWalResetSearchIndex);
  }

  private void closeSubscriptionWALIterator() {
    closeOrderedWriterReplay();
    if (Objects.isNull(subscriptionWALIterator)) {
      return;
    }
    reportUnreadableWalReplayIfNecessary();
    try {
      subscriptionWALIterator.close();
    } catch (final IOException e) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_ERROR_CLOSING_SUBSCRIPTION_WAL_19711C01,
          this,
          e);
    } finally {
      subscriptionWALIterator = null;
    }
  }

  private PreparedEntry prepareEntry(final IndexedConsensusRequest indexedRequest) {
    final boolean debugEnabled = LOGGER.isDebugEnabled();
    final long prepareStartNs = debugEnabled ? System.nanoTime() : 0L;
    if (debugEnabled) {
      LOGGER.debug(
          DataNodePipeMessages
              .LOG_SUBSCRIPTION_PREFETCH_PREPARING_ENTRY_FOR_ARG_SEARCHINDEX_ARG_WRITERNODEID_ARG_LOCALSEQ_ARG_EE485CC7,
          getPrefetchDebugId(),
          indexedRequest.getSearchIndex(),
          indexedRequest.getNodeId(),
          indexedRequest.getProgressLocalSeq());
    }
    final InsertNode insertNode =
        ConsensusLogToTabletConverter.deserializeToInsertNode(indexedRequest);
    if (Objects.isNull(insertNode)) {
      memoryBlockedEntryBytes = -1L;
      return null;
    }

    final long localSeq =
        indexedRequest.getProgressLocalSeq() >= 0
            ? indexedRequest.getProgressLocalSeq()
            : indexedRequest.getSearchIndex();
    final long searchIndex = indexedRequest.getSearchIndex();
    final long physicalTime =
        indexedRequest.getPhysicalTime() > 0
            ? indexedRequest.getPhysicalTime()
            : insertNode.getPhysicalTime();
    final int writerNodeId =
        indexedRequest.getNodeId() >= 0 ? indexedRequest.getNodeId() : insertNode.getNodeId();

    trackWriterState(writerNodeId);
    final long maxTs = extractMaxTime(insertNode);
    if (maxTs > maxObservedTimestamp) {
      maxObservedTimestamp = maxTs;
    }
    final ConsensusLogToTabletConverter snapshot = converter.snapshotForReplay();
    final ConsensusLogToTabletConverter replayConverter =
        Objects.nonNull(snapshot) ? snapshot : converter;
    final List<Tablet> tablets = replayConverter.convert(insertNode);
    final long estimatedBytes = estimateTabletsBytes(tablets);
    if (debugEnabled) {
      LOGGER.debug(
          DataNodePipeMessages
              .LOG_SUBSCRIPTION_PREFETCH_PREPARED_ENTRY_FOR_ARG_SEARCHINDEX_ARG_WRITERNODEID_ARG_LOCALSEQ_ARG_TABLETS_ARG_ESTIMATEDBYTES_ARG_DURATIONMS_ARG_E91BA0CD,
          getPrefetchDebugId(),
          searchIndex,
          writerNodeId,
          localSeq,
          tablets.size(),
          estimatedBytes,
          TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - prepareStartNs));
    }
    if (!tryReserveTabletMemory(estimatedBytes)) {
      return null;
    }
    return new PreparedEntry(
        tablets,
        estimatedBytes,
        physicalTime,
        writerNodeId,
        localSeq,
        searchIndex,
        replayConverter);
  }

  private static long estimateTabletSize(final Tablet tablet) {
    return PipeMemoryWeightUtil.calculateTabletSizeInBytes(tablet);
  }

  private boolean createAndEnqueueEvent(
      final List<Tablet> tablets,
      final long startSearchIndex,
      final long endSearchIndex,
      final long commitLocalSeq,
      final long retainedBytes,
      final long expectedSeekGeneration) {
    return createAndEnqueueEvent(
            tablets,
            startSearchIndex,
            endSearchIndex,
            commitLocalSeq,
            retainedBytes,
            expectedSeekGeneration,
            null,
            false)
        == MaterializationResult.SUCCESS;
  }

  private MaterializationResult createAndEnqueueEvent(
      final List<Tablet> tablets,
      final long startSearchIndex,
      final long endSearchIndex,
      final long commitLocalSeq,
      final long retainedBytes,
      final long expectedSeekGeneration,
      final DeliveryBatchRecord batchRecord,
      final boolean fastPath) {
    if (closeRequested || isClosed) {
      return MaterializationResult.STALE;
    }
    if (seekGeneration.get() != expectedSeekGeneration) {
      LOGGER.debug(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_SKIP_STALE_EVENT_WITH_SEARCHINDEX_07A09B36,
          this,
          startSearchIndex,
          endSearchIndex,
          expectedSeekGeneration,
          seekGeneration.get());
      return MaterializationResult.STALE;
    }

    final SubscriptionCommitContext commitContext = buildWriterCommitContext(commitLocalSeq);
    final WriterId writerId = commitContext.getWriterId();
    final WriterProgress writerProgress = commitContext.getWriterProgress();
    final SubscriptionEvent event =
        tablets.isEmpty() ? null : createTabletEvent(tablets, commitContext);
    final boolean mapped;
    if (fastPath && TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE.equals(orderMode)) {
      // Build the event and wait for the commit state before deciding the batch's place in the
      // writer order. Progress during either step must still be visible to the final check.
      final ConsensusSubscriptionCommitState state =
          commitManager.getOrCreateState(consumerGroupId, topicName, consensusGroupId);
      synchronized (state) {
        synchronized (serverImpl.getWriterSafeFrontierTracker()) {
          if (activeWriterNodeIds.size() > 1 || hasUnconsumedOrderedWriterReplay()) {
            return MaterializationResult.ORDERED_REPLAY_REQUIRED;
          }
        }
        mapped = state.recordMapping(writerId, writerProgress, transientCommitOwnerToken);
      }
    } else {
      mapped =
          commitManager.recordMapping(
              consumerGroupId,
              topicName,
              consensusGroupId,
              writerId,
              writerProgress,
              transientCommitOwnerToken);
    }
    if (!mapped) {
      // buildWriterCommitContext always supplies both writer fields, so only a different
      // transient owner can reject this mapping.
      prefetchSuperseded = true;
      return MaterializationResult.STALE;
    }
    if (Objects.isNull(event)) {
      return commitAndRefreshWalRetention(writerId, writerProgress)
          ? MaterializationResult.SUCCESS
          : MaterializationResult.STALE;
    }

    // Install the ownership record before exposing the event to concurrent poll/ack threads.
    retainEventMemory(event, retainedBytes);
    if (Objects.nonNull(batchRecord)) {
      deliveryBatches.put(event, batchRecord);
      deliveryStartIndices.merge(batchRecord.minimumSearchIndex, 1, Integer::sum);
      event.setResponseDeliveryListener(response -> onResponseDelivered(event, response));
    }
    prefetchingQueue.add(event);

    LOGGER.debug(
        DataNodePipeMessages
            .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_ENQUEUED_EVENT_WITH_TABLETS_SEARCHINDEX_140FDDCB,
        this,
        tablets.size(),
        startSearchIndex,
        endSearchIndex,
        prefetchingQueue.size());

    // After enqueuing the data event, control metadata is handled separately from user data.
    return MaterializationResult.SUCCESS;
  }

  private SubscriptionEvent createTabletEvent(
      final List<Tablet> tablets, final SubscriptionCommitContext commitContext) {
    // A negative offset gives the tablet count for a single-batch delivery.
    final String databaseName = converter.getDatabaseName();
    final TabletsPayload payload =
        new TabletsPayload(Collections.singletonMap(databaseName, tablets), -tablets.size());
    return new SubscriptionEvent(
        new SubscriptionPollResponse(
            SubscriptionPollResponseType.TABLETS.getType(),
            payload,
            commitContext,
            SubscriptionAgent.broker()
                .getColumnFilterMatcher(topicName, tableModel)
                .isTimeSelected(),
            getTimeSelectedByTable(databaseName, tablets),
            seekEpoch));
  }

  private Map<String, Map<String, Boolean>> getTimeSelectedByTable(
      final String databaseName, final List<Tablet> tablets) {
    if (Objects.isNull(databaseName) || Objects.isNull(tablets) || tablets.isEmpty()) {
      return Collections.emptyMap();
    }
    final ColumnFilterMatcher matcher =
        SubscriptionAgent.broker().getColumnFilterMatcher(topicName, tableModel);
    final Map<String, Boolean> tableMap = new HashMap<>();
    for (final Tablet tablet : tablets) {
      if (Objects.nonNull(tablet) && Objects.nonNull(tablet.getTableName())) {
        tableMap.put(
            tablet.getTableName(), matcher.isTimeSelected(databaseName, tablet.getTableName()));
      }
    }
    return tableMap.isEmpty()
        ? Collections.emptyMap()
        : Collections.singletonMap(databaseName, tableMap);
  }

  private SubscriptionCommitContext buildWriterCommitContext(final long localSeq) {
    final int effectiveNodeId =
        batchWriterNodeId >= 0
            ? batchWriterNodeId
            : IoTDBDescriptor.getInstance().getConfig().getDataNodeId();
    final WriterId writerId = new WriterId(consensusGroupIdString, effectiveNodeId);
    final WriterProgress writerProgress = new WriterProgress(batchPhysicalTime, localSeq);
    return new SubscriptionCommitContext(
        IoTDBDescriptor.getInstance().getConfig().getDataNodeId(),
        PipeDataNodeAgent.runtime().getRebootTimes(),
        topicName,
        consumerGroupId,
        seekGeneration.get(),
        writerId,
        writerProgress);
  }

  private void updateBatchWriterProgress(final long physicalTime, final int writerNodeId) {
    if (physicalTime > 0) {
      this.batchPhysicalTime = physicalTime;
    }
    if (writerNodeId >= 0) {
      this.batchWriterNodeId = writerNodeId;
    }
  }

  private void resetBatchWriterProgress() {
    this.batchPhysicalTime = 0L;
    this.batchWriterNodeId = -1;
  }

  private long estimateTabletsBytes(final List<Tablet> tablets) {
    long estimatedBytes = 0L;
    for (final Tablet tablet : tablets) {
      estimatedBytes += estimateTabletSize(tablet);
    }
    return estimatedBytes;
  }

  private boolean tryReserveTabletMemory(final long bytes) {
    if (bytes <= 0L) {
      memoryBlockedEntryBytes = -1L;
      return true;
    }
    final SubscriptionMemoryManager.AllocationResult allocationResult =
        subscriptionMemoryHandle.tryAllocate(bytes);
    if (!allocationResult.isAccepted()) {
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(
            DataNodePipeMessages
                .LOG_SUBSCRIPTION_PREFETCH_MEMORY_RESERVATION_REJECTED_FOR_ARG_ENTRYBYTES_ARG_REASON_ARG_QUOTABYTES_ARG_FREEBYTES_ARG_98903D3B,
            getPrefetchDebugId(),
            bytes,
            allocationResult.getRejectionReason(),
            allocationResult.getQuotaInBytes(),
            allocationResult.getFreeMemoryInBytes());
      }
      memoryBlockedEntryBytes = bytes;
      final SubscriptionQueueRejectionReason rejectionReason =
          toQueueRejectionReason(allocationResult.getRejectionReason());
      memoryBlockReason = rejectionReason;
      lastRejectionReason.set(rejectionReason);
      recordMemoryRejection(rejectionReason);
      return false;
    }
    memoryBlockedEntryBytes = -1L;
    memoryBlockReason = SubscriptionQueueRejectionReason.NONE;
    retainedTabletBytes.addAndGet(bytes);
    return true;
  }

  private boolean shouldWaitForSubscriptionMemory() {
    final long blockedEntryBytes = memoryBlockedEntryBytes;
    if (blockedEntryBytes <= 0L) {
      if (subscriptionMemoryHandle.getUsedMemorySizeInBytes() > 0L
          && subscriptionMemoryHandle.getFreeMemorySizeInBytes() <= 0L) {
        memoryBlockReason = toQueueRejectionReason(subscriptionMemoryHandle.inspectRejection(1L));
        return memoryBlockReason != SubscriptionQueueRejectionReason.NONE;
      }
      return false;
    }
    final SubscriptionMemoryManager.AllocationRejectionReason rejectionReason =
        subscriptionMemoryHandle.inspectRejection(blockedEntryBytes);
    if (rejectionReason == SubscriptionMemoryManager.AllocationRejectionReason.NONE) {
      memoryBlockedEntryBytes = -1L;
      memoryBlockReason = SubscriptionQueueRejectionReason.NONE;
      return false;
    }
    memoryBlockReason = toQueueRejectionReason(rejectionReason);
    return true;
  }

  private void releaseTabletMemory(final long bytes) {
    if (bytes <= 0L) {
      return;
    }
    long currentRetainedBytes;
    long releasedBytes;
    do {
      currentRetainedBytes = retainedTabletBytes.get();
      if (currentRetainedBytes <= 0L) {
        return;
      }
      releasedBytes = Math.min(bytes, currentRetainedBytes);
    } while (!retainedTabletBytes.compareAndSet(
        currentRetainedBytes, currentRetainedBytes - releasedBytes));
    subscriptionMemoryHandle.release(releasedBytes);
  }

  private SubscriptionQueueRejectionReason toQueueRejectionReason(
      final SubscriptionMemoryManager.AllocationRejectionReason rejectionReason) {
    switch (rejectionReason) {
      case NONE:
        return SubscriptionQueueRejectionReason.NONE;
      case MEMORY_QUOTA:
        return SubscriptionQueueRejectionReason.SUBSCRIPTION_MEMORY_QUOTA;
      case OVERSIZED_ENTRY:
        return SubscriptionQueueRejectionReason.SUBSCRIPTION_OVERSIZED_ENTRY;
      case MEMORY_LIMIT:
      default:
        return SubscriptionQueueRejectionReason.SUBSCRIPTION_MEMORY_LIMIT;
    }
  }

  private void reconcileRetainedTabletMemoryAfterCleanup() {
    // All indexed lifecycle owners have already been cleared. Any remaining bytes were reserved
    // before a fatal failure interrupted the transfer into a tracked container.
    releaseTabletMemory(retainedTabletBytes.get());
  }

  private void retainEventMemory(final SubscriptionEvent event, final long bytes) {
    outstandingEventsByCommitContext.put(event.getCommitContext(), event);
    if (bytes > 0L) {
      retainedBytesByEvent.put(event, bytes);
    }
  }

  private void onResponseDelivered(
      final SubscriptionEvent event, final SubscriptionPollResponse response) {
    acquireReadLock();
    try {
      synchronized (event) {
        final DeliveryBatchRecord record = deliveryBatches.get(event);
        if (isClosed
            || closeRequested
            || pendingSeekRequest != null
            || Objects.isNull(record)
            || event.isCommitted()
            || event.getCurrentResponse() != response
            || outstandingEventsByCommitContext.get(event.getCommitContext()) != event) {
          return;
        }
        // Delivery records protect the WAL needed for replay. Release the serialized payload
        // without a validation scan; if pending WAL is not readable yet, redelivery retries it
        // without advancing committed progress.
        if (event.detachCurrentPayload(response)) {
          final Long retainedBytes = retainedBytesByEvent.remove(event);
          if (Objects.nonNull(retainedBytes)) {
            releaseTabletMemory(retainedBytes);
          }
        }
      }
    } finally {
      releaseReadLock();
    }
    requestPrefetch();
  }

  /** Releases a requeued event's materialized payload; it can be restored from its WAL record. */
  private void detachPayloadForReplay(final SubscriptionEvent event) {
    synchronized (event) {
      if (Objects.isNull(deliveryBatches.get(event))
          || event.isCommitted()
          || outstandingEventsByCommitContext.get(event.getCommitContext()) != event
          || !event.detachCurrentPayload(event.getCurrentResponse())) {
        return;
      }
      final Long retainedBytes = retainedBytesByEvent.remove(event);
      if (Objects.nonNull(retainedBytes)) {
        releaseTabletMemory(retainedBytes);
      }
    }
  }

  private boolean restorePayloadForDelivery(final SubscriptionEvent event) {
    if (!event.isPayloadDetached()) {
      return true;
    }
    final DeliveryBatchRecord record = deliveryBatches.get(event);
    if (Objects.isNull(record) || !tryReserveTabletMemory(record.estimatedBytes)) {
      return false;
    }
    boolean restored = false;
    try {
      final List<Tablet> tablets = readDeliveryBatch(event, record);
      if (Objects.isNull(tablets)
          || tablets.size() != record.tabletCount
          || estimateTabletsBytes(tablets) > record.estimatedBytes) {
        return false;
      }
      event.restorePayload(
          new TabletsPayload(
              Collections.singletonMap(record.databaseName, tablets), -record.tabletCount));
      retainedBytesByEvent.put(event, record.estimatedBytes);
      restored = true;
      return true;
    } finally {
      if (!restored) {
        releaseTabletMemory(record.estimatedBytes);
      }
    }
  }

  ProgressWALIterator createDeliveryWALIterator(final ProgressWALIterator.DeliveryRange range) {
    return consensusReqReader instanceof WALNode
        ? new ProgressWALIterator((WALNode) consensusReqReader, range)
        : null;
  }

  /** Reads exactly the recorded members in delivery order, including non-local writer records. */
  private List<Tablet> readDeliveryBatch(
      final SubscriptionEvent event, final DeliveryBatchRecord record) {
    final List<ReplayEntryPosition> positions = record.decodePositions();
    final Map<WriterProgress, Integer> members = new HashMap<>();
    long maximumSearchIndex = Long.MIN_VALUE;
    for (int index = 0; index < positions.size(); index++) {
      final ReplayEntryPosition position = positions.get(index);
      members.put(new WriterProgress(position.physicalTime, position.localSeq), index);
      maximumSearchIndex = Math.max(maximumSearchIndex, position.searchIndex);
    }
    final List<List<Tablet>> tabletsByMember = new ArrayList<>(positions.size());
    for (int index = 0; index < positions.size(); index++) {
      tabletsByMember.add(null);
    }
    final int writerNodeId = event.getCommitContext().getWriterId().getNodeId();
    final ProgressWALIterator.DeliveryRange range =
        new ProgressWALIterator.DeliveryRange(
            record.minimumSearchIndex,
            maximumSearchIndex,
            (physicalTime, nodeId, localSeq) ->
                nodeId == writerNodeId
                    && members.containsKey(new WriterProgress(physicalTime, localSeq)));
    try (final ProgressWALIterator iterator = createDeliveryWALIterator(range)) {
      if (Objects.isNull(iterator)) {
        return null;
      }
      while (!members.isEmpty() && iterator.hasNext()) {
        if (closeRequested || isClosed || isCommitContextOutdated(event.getCommitContext())) {
          return null;
        }
        final IndexedConsensusRequest request = iterator.next();
        if (request.getNodeId() != writerNodeId) {
          continue;
        }
        final WriterProgress progress = toWriterProgress(request);
        final Integer memberIndex = members.get(progress);
        if (Objects.isNull(memberIndex)) {
          continue;
        }
        final ReplayEntryPosition position = positions.get(memberIndex);
        if (request.getPhysicalTime() != position.physicalTime
            || request.getSearchIndex() != position.searchIndex) {
          continue;
        }
        final InsertNode node =
            ConsensusLogToTabletConverter.deserializeCompleteInsertNode(request);
        if (Objects.isNull(node)) {
          return null;
        }
        tabletsByMember.set(memberIndex, record.converter.convert(node));
        members.remove(progress);
      }
      if (!members.isEmpty() || iterator.hasIncompleteScan()) {
        return null;
      }
      final List<Tablet> tablets = new ArrayList<>();
      tabletsByMember.forEach(tablets::addAll);
      return tablets;
    } catch (final IOException | RuntimeException e) {
      LOGGER.warn(
          DataNodePipeMessages
              .LOG_SUBSCRIPTION_FAILED_TO_REPLAY_DELIVERY_BATCH_ARG_FROM_WAL_RETAINING_UNCOMMITTED_STATE_0654EACD,
          event.getCommitContext(),
          e);
      return null;
    }
  }

  private void cleanUpEvent(final SubscriptionEvent event, final boolean force) {
    synchronized (event) {
      final boolean indexed =
          outstandingEventsByCommitContext.remove(event.getCommitContext(), event);
      final Long retainedBytes = retainedBytesByEvent.remove(event);
      final DeliveryBatchRecord batchRecord = deliveryBatches.remove(event);
      if (Objects.nonNull(batchRecord)) {
        deliveryStartIndices.computeIfPresent(
            batchRecord.minimumSearchIndex, (index, count) -> count == 1 ? null : count - 1);
      }
      // A materialized data event can be observed by a regular ACK and a late ACK concurrently.
      // Only the thread that still owns either lifecycle index may clean and release it.
      if (!indexed
          && Objects.isNull(retainedBytes)
          && event.getCommitContext().hasWriterProgress()) {
        return;
      }
      try {
        event.cleanUp(force);
      } finally {
        if (Objects.nonNull(retainedBytes)) {
          releaseTabletMemory(retainedBytes);
        }
      }
    }
  }

  private boolean ackMissingInFlightEvent(
      final SubscriptionCommitContext commitContext, final boolean silent) {
    // Late or duplicate ACKs touch the same concurrent lifecycle indexes and commit manager as the
    // regular in-flight ACK path. A read lock is sufficient to fence seek/close transitions while
    // allowing ACKs to proceed concurrently with a long-running WAL prefetch round.
    acquireReadLock();
    try {
      if (!canAcceptCommitContext(commitContext, "ack", silent)) {
        return false;
      }

      final SubscriptionEvent event = outstandingEventsByCommitContext.get(commitContext);
      // A recycled event may already have been claimed by another consumer. Accept the late ACK as
      // a no-op and leave the event for its current owner to commit.
      if (Objects.nonNull(event) && !prefetchingQueue.remove(event)) {
        return true;
      }

      final WriterId commitWriterId = extractCommitWriterId(commitContext);
      final WriterProgress commitWriterProgress = extractCommitWriterProgress(commitContext);
      boolean committed = false;
      try {
        committed =
            commitWithoutOutstandingAndRefreshWalRetention(commitWriterId, commitWriterProgress);
      } finally {
        if (!committed
            && Objects.nonNull(event)
            && outstandingEventsByCommitContext.get(commitContext) == event
            && !event.isCommitted()) {
          prefetchingQueue.add(event);
        }
      }

      if (!committed) {
        if (!silent) {
          LOGGER.warn(
              DataNodePipeMessages
                  .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_COMMIT_CONTEXT_DOES_NOT_EXIST_99B8A8F3,
              this,
              commitContext);
        }
        return false;
      }

      if (Objects.nonNull(event)) {
        event.ack();
        event.recordCommittedTimestamp();
        cleanUpEvent(event, false);
      }
      return true;
    } finally {
      releaseReadLock();
    }
  }

  private void discardBatch(final DeliveryBatchState batchState) {
    releaseTabletMemory(batchState.estimatedBytes);
    batchState.reset();
  }

  private void discardRealtimeEntries() {
    long retainedBytes = 0L;
    for (final NavigableMap<Long, PreparedEntry> writerEntries : realtimeEntriesByWriter.values()) {
      for (final PreparedEntry entry : writerEntries.values()) {
        retainedBytes += entry.estimatedBytes;
      }
    }
    realtimeEntriesByWriter.clear();
    releaseTabletMemory(retainedBytes);
  }

  private void discardRetainedEventMemory() {
    long retainedBytes = 0L;
    for (final Long eventRetainedBytes : retainedBytesByEvent.values()) {
      retainedBytes += eventRetainedBytes;
    }
    retainedBytesByEvent.clear();
    outstandingEventsByCommitContext.clear();
    deliveryBatches.clear();
    deliveryStartIndices.clear();
    releaseTabletMemory(retainedBytes);
  }

  private int getRealtimeBufferedEntryCount() {
    int count = 0;
    for (final NavigableMap<Long, PreparedEntry> writerEntries : realtimeEntriesByWriter.values()) {
      count += writerEntries.size();
    }
    return count;
  }

  private MaterializationResult drainBufferedRealtimeWriters(
      final DeliveryBatchState batchState,
      final long expectedSeekGeneration,
      final int maxTablets,
      final long maxBatchBytes) {
    while (!realtimeEntriesByWriter.isEmpty()) {
      if (!drainRealtimeWriters(batchState, expectedSeekGeneration, maxTablets, maxBatchBytes)) {
        return MaterializationResult.STALE;
      }

      if (realtimeEntriesByWriter.isEmpty()
          || prefetchingQueue.size() >= MAX_PREFETCHING_QUEUE_SIZE
          || batchState.isEmpty()) {
        return MaterializationResult.SUCCESS;
      }

      final MaterializationResult flush = flushFastPathBatch(batchState, expectedSeekGeneration);
      if (flush != MaterializationResult.SUCCESS) {
        return flush;
      }
    }
    return MaterializationResult.SUCCESS;
  }

  private boolean canAppendWriterEntry(
      final DeliveryBatchState batchState,
      final WriterBufferedEntry entry,
      final long entryEstimatedBytes,
      final int maxEntries,
      final int maxTablets,
      final long maxBatchBytes) {
    final boolean wouldExceedEntryLimit =
        maxEntries != Integer.MAX_VALUE && batchState.entryCount >= maxEntries;
    final boolean entryIsEmpty = entry.getTablets().isEmpty();
    final boolean wouldExceedTabletLimit =
        !batchState.isEmpty()
            && (batchState.tablets.size() + entry.getTablets().size() > maxTablets
                || (entryIsEmpty && batchState.tablets.size() >= maxTablets));
    final boolean wouldExceedByteLimit =
        !batchState.isEmpty()
            && (batchState.estimatedBytes + entryEstimatedBytes > maxBatchBytes
                || (entryIsEmpty && batchState.estimatedBytes >= maxBatchBytes));
    // Keep all consensus subscription modes on a single-writer commit/delivery shape so
    // SubscriptionCommitContext and RegionProgress remain per-writer.
    final boolean writerChanged =
        !batchState.isEmpty() && batchState.writerNodeId != entry.getWriterNodeId();
    final boolean projectionChanged =
        !batchState.isEmpty()
            && Objects.nonNull(batchState.replayConverter)
            && Objects.nonNull(entry.getReplayConverter())
            && batchState.replayConverter != entry.getReplayConverter()
            && !batchState.replayConverter.hasSameReplayProjection(entry.getReplayConverter());
    return !(wouldExceedEntryLimit
        || wouldExceedTabletLimit
        || wouldExceedByteLimit
        || writerChanged
        || projectionChanged);
  }

  private boolean drainRealtimeWriters(
      final DeliveryBatchState batchState,
      final long expectedSeekGeneration,
      final int maxTablets,
      final long maxBatchBytes) {
    return drainWriterEntries(
        batchState,
        this::buildRealtimeWriterFrontiers,
        this::peekRealtimeEntry,
        entry -> true,
        (writerNodeId, entry) -> removeRealtimeEntry(writerNodeId, entry.localSeq),
        Integer.MAX_VALUE,
        maxTablets,
        maxBatchBytes,
        true,
        expectedSeekGeneration);
  }

  private <T extends WriterBufferedEntry> boolean drainWriterEntries(
      final DeliveryBatchState batchState,
      final Supplier<WriterFrontierSnapshot> frontierSupplier,
      final Function<Integer, T> headSupplier,
      final Predicate<T> releasePredicate,
      final BiConsumer<Integer, T> removeHeadAction,
      final int maxEntries,
      final int maxTablets,
      final long maxBatchBytes,
      final boolean trackLingerTime,
      final long expectedSeekGeneration) {
    WriterFrontierSnapshot frontierSnapshot = frontierSupplier.get();
    final WriterFrontierQueue frontiers = new WriterFrontierQueue(frontierSnapshot.frontiers);
    boolean hasConsumedEntrySinceRefresh = false;

    while (true) {
      if (frontierSnapshot.activeWriterNodeIds != activeWriterNodeIds
          || frontierSnapshot.useActiveWriterBarriers != shouldUseActiveWriterBarriers()
          || frontierSnapshot.safeFrontierVersion
              != serverImpl.getWriterSafeFrontierTracker().getEffectiveSafePtVersion()) {
        frontierSnapshot = frontierSupplier.get();
        frontiers.reset(frontierSnapshot.frontiers);
        hasConsumedEntrySinceRefresh = false;
        continue;
      }

      final WriterFrontier frontier = frontiers.peek();
      if (Objects.isNull(frontier)) {
        return true;
      }
      if (frontier.isBarrier) {
        if (hasConsumedEntrySinceRefresh) {
          frontierSnapshot = frontierSupplier.get();
          frontiers.reset(frontierSnapshot.frontiers);
          hasConsumedEntrySinceRefresh = false;
          continue;
        }
        lastBlockedWriterFrontier = frontier;
        lastWriterBarrierInOrderedReplay = false;
        return true;
      }

      frontiers.poll();
      final T writerHead = headSupplier.apply(frontier.writerNodeId);
      if (Objects.isNull(writerHead)) {
        frontierSnapshot = frontierSupplier.get();
        frontiers.reset(frontierSnapshot.frontiers);
        hasConsumedEntrySinceRefresh = false;
        continue;
      }
      if (!releasePredicate.test(writerHead)) {
        return true;
      }

      if (writerHead.getTablets().isEmpty()) {
        if (batchState.isEmpty()) {
          if (!commitEmptyWriterEntry(writerHead, expectedSeekGeneration)) {
            return false;
          }
        } else if (!canAppendWriterEntry(
            batchState, writerHead, 0L, maxEntries, maxTablets, maxBatchBytes)) {
          // Leave the empty entry buffered until the preceding batch passes the publication check.
          return true;
        } else {
          // Same treatment as the ordered-replay path: a filtered-empty entry can ride along
          // with the current linger batch and contribute progress without a tablet payload.
          batchState.append(writerHead, 0L, false);
        }
        removeHeadAction.accept(frontier.writerNodeId, writerHead);
        hasConsumedEntrySinceRefresh = true;
        addNextWriterFrontier(frontiers, frontierSnapshot, frontier, headSupplier);
        continue;
      }

      final long entryEstimatedBytes = writerHead.getEstimatedBytes();
      if (!canAppendWriterEntry(
          batchState, writerHead, entryEstimatedBytes, maxEntries, maxTablets, maxBatchBytes)) {
        return true;
      }

      removeHeadAction.accept(frontier.writerNodeId, writerHead);
      batchState.append(writerHead, entryEstimatedBytes, trackLingerTime);
      hasConsumedEntrySinceRefresh = true;
      addNextWriterFrontier(frontiers, frontierSnapshot, frontier, headSupplier);
    }
  }

  private <T extends WriterBufferedEntry> void addNextWriterFrontier(
      final WriterFrontierQueue frontiers,
      final WriterFrontierSnapshot frontierSnapshot,
      final WriterFrontier frontier,
      final Function<Integer, T> headSupplier) {
    final T nextWriterHead = headSupplier.apply(frontier.writerNodeId);
    if (Objects.nonNull(nextWriterHead)) {
      frontiers.add(WriterFrontier.forHead(frontier.writerNodeId, nextWriterHead.getOrderingKey()));
      return;
    }

    if (!frontierSnapshot.useActiveWriterBarriers) {
      return;
    }
    final Set<Integer> activeWriterNodeIdsSnapshot = frontierSnapshot.activeWriterNodeIds;
    final WriterState writerState = writerStates.get(frontier.writerNodeId);
    final boolean writerIsRuntimeActive =
        isWriterRuntimeActive(frontier.writerNodeId, activeWriterNodeIdsSnapshot);
    if (Objects.nonNull(writerState)
        && !writerState.closed
        && writerState.effectiveSafePt > 0
        && writerIsRuntimeActive) {
      frontiers.add(WriterFrontier.forBarrier(frontier.writerNodeId, writerState.effectiveSafePt));
    } else if (!activeWriterNodeIdsSnapshot.isEmpty()
        && activeWriterNodeIdsSnapshot.contains(frontier.writerNodeId)
        && !frontiers.hasUnknownActiveWriterBarrier()) {
      frontiers.add(WriterFrontier.forUnknownActiveWriter(frontier.writerNodeId));
    }
  }

  private boolean commitEmptyWriterEntry(
      final WriterBufferedEntry entry, final long expectedSeekGeneration) {
    updateBatchWriterProgress(entry.getPhysicalTime(), entry.getWriterNodeId());
    final boolean committed =
        createAndEnqueueEvent(
            Collections.emptyList(),
            entry.getSearchIndex(),
            entry.getSearchIndex(),
            entry.getLocalSeq(),
            0L,
            expectedSeekGeneration);
    resetBatchWriterProgress();
    return committed;
  }

  private MaterializationResult flushFastPathBatch(
      final DeliveryBatchState batchState, final long expectedSeekGeneration) {
    if (batchState.isEmpty()) {
      return MaterializationResult.SUCCESS;
    }
    return flushBatch(batchState, expectedSeekGeneration, true);
  }

  private boolean flushBatch(
      final DeliveryBatchState batchState, final long expectedSeekGeneration) {
    return flushBatch(batchState, expectedSeekGeneration, false) == MaterializationResult.SUCCESS;
  }

  private MaterializationResult flushBatch(
      final DeliveryBatchState batchState,
      final long expectedSeekGeneration,
      final boolean fastPath) {
    updateBatchWriterProgress(batchState.physicalTime, batchState.writerNodeId);
    final MaterializationResult result =
        createAndEnqueueEvent(
            new ArrayList<>(batchState.tablets),
            batchState.startSearchIndex,
            batchState.endSearchIndex,
            batchState.lastLocalSeq,
            batchState.estimatedBytes,
            expectedSeekGeneration,
            batchState.createDeliveryRecord(converter),
            fastPath);
    resetBatchWriterProgress();
    // Ordered replay needs the original entries and their existing memory reservations.
    if (result == MaterializationResult.SUCCESS) {
      batchState.reset();
    }
    return result;
  }

  // ======================== Commit (Ack/Nack) ========================

  /**
   * Refreshes the in-flight lease for an event held by a client-side processor.
   *
   * @return {@code true} if the lease was refreshed
   */
  public boolean refreshInFlightEventLease(
      final String consumerId, final SubscriptionCommitContext commitContext) {
    acquireReadLock();
    try {
      return canAcceptCommitContext(
              commitContext, DataNodePipeMessages.MESSAGE_REFRESH_LEASE_763C9DE1, true)
          && refreshInFlightEventLeaseInternal(consumerId, commitContext);
    } finally {
      releaseReadLock();
    }
  }

  private boolean refreshInFlightEventLeaseInternal(
      final String consumerId, final SubscriptionCommitContext commitContext) {
    final AtomicBoolean refreshed = new AtomicBoolean(false);
    inFlightEvents.compute(
        new InFlightEventKey(consumerId, commitContext),
        (key, ev) -> {
          if (Objects.isNull(ev)) {
            return null;
          }
          if (ev.isCommitted()) {
            cleanUpEvent(ev, false);
            return null;
          }
          ev.recordLastPolledTimestamp();
          refreshed.set(true);
          return ev;
        });
    return refreshed.get();
  }

  /**
   * Returns an event to the prefetching queue without modifying its response or nack count.
   *
   * <p>This is used when the server polled the event but cannot fit it in the current response.
   */
  public boolean requeue(final String consumerId, final SubscriptionCommitContext commitContext) {
    acquireReadLock();
    try {
      if (isClosed || closeRequested || pendingSeekRequest != null || !isActive) {
        return false;
      }
      if (Objects.isNull(commitContext)
          || !commitContext.hasWriterProgress()
          || isCommitContextOutdated(commitContext)) {
        return false;
      }
      final AtomicBoolean requeued = new AtomicBoolean(false);
      inFlightEvents.compute(
          new InFlightEventKey(consumerId, commitContext),
          (key, ev) -> {
            if (Objects.isNull(ev)) {
              return null;
            }
            if (ev.isCommitted()) {
              cleanUpEvent(ev, false);
              return null;
            }
            ev.resetLastPolledTimestamp();
            prefetchingQueue.add(ev);
            requeued.set(true);
            return null;
          });
      return requeued.get();
    } finally {
      releaseReadLock();
    }
  }

  public int requeueInFlightEvents(final String consumerId) {
    int requeuedCount = 0;
    for (final InFlightEventKey key : new ArrayList<>(inFlightEvents.keySet())) {
      if (Objects.equals(consumerId, key.consumerId) && requeue(consumerId, key.commitContext)) {
        requeuedCount++;
      }
    }
    return requeuedCount;
  }

  private boolean canAcceptCommitContext(
      final SubscriptionCommitContext commitContext, final String action, final boolean silent) {
    if (isClosed || closeRequested || pendingSeekRequest != null) {
      return false;
    }
    if (Objects.isNull(commitContext) || !commitContext.hasWriterProgress()) {
      if (silent) {
        LOGGER.debug(
            DataNodePipeMessages
                .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_REJECT_WITHOUT_WRITER_PROGRESS_D84AA802,
            this,
            action,
            commitContext);
      } else {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_REJECT_WITHOUT_WRITER_PROGRESS_D84AA802,
            this,
            action,
            commitContext);
      }
      return false;
    }
    if (isCommitContextOutdated(commitContext)) {
      return false;
    }
    if (!isActive) {
      if (silent) {
        LOGGER.debug(
            DataNodePipeMessages
                .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_REJECT_FOR_INACTIVE_QUEUE_COMMITCONTEXT_AE6D382C,
            this,
            action,
            commitContext,
            runtimeVersion);
      } else {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_REJECT_FOR_INACTIVE_QUEUE_COMMITCONTEXT_AE6D382C,
            this,
            action,
            commitContext,
            runtimeVersion);
      }
      return false;
    }
    return true;
  }

  public boolean ack(final String consumerId, final SubscriptionCommitContext commitContext) {
    InFlightAckResult result = InFlightAckResult.REJECTED;
    acquireReadLock();
    try {
      if (canAcceptCommitContext(commitContext, "ack", false)) {
        result = ackInFlightEvent(consumerId, commitContext, false);
      }
    } finally {
      releaseReadLock();
    }

    final boolean acked =
        result == InFlightAckResult.ACKED
            || (result == InFlightAckResult.MISSING
                && ackMissingInFlightEvent(commitContext, false));
    if (acked) {
      serverImpl.checkAndUpdateSafeDeletedSearchIndex();
      requestPrefetch();
    }
    return acked;
  }

  private InFlightAckResult ackInFlightEvent(
      final String consumerId,
      final SubscriptionCommitContext commitContext,
      final boolean silent) {
    final WriterId commitWriterId = extractCommitWriterId(commitContext);
    final WriterProgress commitWriterProgress = extractCommitWriterProgress(commitContext);
    final AtomicBoolean found = new AtomicBoolean(false);
    final AtomicBoolean acked = new AtomicBoolean(false);
    final SubscriptionEvent[] eventToCommit = new SubscriptionEvent[1];
    inFlightEvents.compute(
        new InFlightEventKey(consumerId, commitContext),
        (key, ev) -> {
          if (Objects.isNull(ev)) {
            return null;
          }
          found.set(true);

          if (ev.isCommitted()) {
            if (!silent) {
              LOGGER.warn(
                  DataNodePipeMessages
                      .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_EVENT_ALREADY_COMMITTED_AC34E829,
                  this,
                  commitContext);
            }
            cleanUpEvent(ev, false);
            return null;
          }

          eventToCommit[0] = ev;
          acknowledgementInProgressEvents.add(ev);
          return ev;
        });
    final SubscriptionEvent event = eventToCommit[0];
    if (event != null) {
      try {
        final boolean committed = commitWriterProgress(commitWriterId, commitWriterProgress);
        if (committed) {
          final InFlightEventKey key = new InFlightEventKey(consumerId, commitContext);
          inFlightEvents.compute(
              key,
              (ignored, inFlightEvent) -> {
                synchronized (event) {
                  event.ack();
                  event.recordCommittedTimestamp();
                  acked.set(true);
                  cleanUpEvent(event, false);
                }
                return inFlightEvent == event ? null : inFlightEvent;
              });
          inFlightEvents.entrySet().removeIf(entry -> entry.getValue() == event);
          prefetchingQueue.remove(event);
          refreshCommittedWalRetentionBoundAndNotify();
        } else if (!silent) {
          LOGGER.warn(
              DataNodePipeMessages
                  .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_FAILED_TO_ADVANCE_COMMIT_FRONTIER_56E606C0,
              this,
              commitContext);
        }
      } finally {
        acknowledgementInProgressEvents.remove(event);
      }
    }
    return !found.get()
        ? InFlightAckResult.MISSING
        : acked.get() ? InFlightAckResult.ACKED : InFlightAckResult.REJECTED;
  }

  public boolean nack(final String consumerId, final SubscriptionCommitContext commitContext) {
    acquireReadLock();
    try {
      return canAcceptCommitContext(commitContext, "nack", false)
          && nackInternal(consumerId, commitContext);
    } finally {
      releaseReadLock();
    }
  }

  /**
   * Silent version of ack: returns false without logging if the commit context is not found. Used
   * in multi-region iteration where only one queue owns the event.
   */
  public boolean ackSilent(final String consumerId, final SubscriptionCommitContext commitContext) {
    InFlightAckResult result = InFlightAckResult.REJECTED;
    acquireReadLock();
    try {
      if (canAcceptCommitContext(commitContext, "ack", true)) {
        result = ackInFlightEvent(consumerId, commitContext, true);
      }
    } finally {
      releaseReadLock();
    }

    final boolean ackedResult =
        result == InFlightAckResult.ACKED
            || (result == InFlightAckResult.MISSING
                && ackMissingInFlightEvent(commitContext, true));
    if (ackedResult) {
      serverImpl.checkAndUpdateSafeDeletedSearchIndex();
      requestPrefetch();
    }
    return ackedResult;
  }

  private WriterId extractCommitWriterId(final SubscriptionCommitContext commitContext) {
    final WriterId writerId = commitContext.getWriterId();
    return Objects.nonNull(writerId) ? writerId : new WriterId(consensusGroupIdString, -1);
  }

  private WriterProgress extractCommitWriterProgress(
      final SubscriptionCommitContext commitContext) {
    return commitContext.getWriterProgress();
  }

  /**
   * Silent version of nack: returns false without logging if the commit context is not found. Used
   * in multi-region iteration where only one queue owns the event.
   */
  public boolean nackSilent(
      final String consumerId, final SubscriptionCommitContext commitContext) {
    acquireReadLock();
    try {
      if (!canAcceptCommitContext(commitContext, "nack", true)) {
        return false;
      }
      final AtomicBoolean nacked = new AtomicBoolean(false);
      inFlightEvents.compute(
          new InFlightEventKey(consumerId, commitContext),
          (key, ev) -> {
            if (Objects.isNull(ev)) {
              return null;
            }
            ev.nack();
            nacked.set(true);
            if (ev.isPoisoned() && commitPoisonedEvent(ev)) {
              LOGGER.error(
                  DataNodePipeMessages
                      .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_POISON_MESSAGE_DETECTED_NACKCOUNT_3A9255FB,
                  this,
                  ev.getNackCount(),
                  ev);
              ev.ack();
              ev.recordCommittedTimestamp();
              cleanUpEvent(ev, false);
              return null;
            }
            prefetchingQueue.add(ev);
            return null;
          });
      return nacked.get();
    } finally {
      releaseReadLock();
    }
  }

  private boolean nackInternal(
      final String consumerId, final SubscriptionCommitContext commitContext) {
    final AtomicBoolean nacked = new AtomicBoolean(false);
    inFlightEvents.compute(
        new InFlightEventKey(consumerId, commitContext),
        (key, ev) -> {
          if (Objects.isNull(ev)) {
            LOGGER.warn(
                DataNodePipeMessages
                    .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_COMMIT_CONTEXT_DOES_NOT_EXIST_05F6C6E0,
                this,
                commitContext);
            return null;
          }

          ev.nack();
          nacked.set(true);
          if (ev.isPoisoned() && commitPoisonedEvent(ev)) {
            LOGGER.error(
                DataNodePipeMessages
                    .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_POISON_MESSAGE_DETECTED_NACKCOUNT_3A9255FB,
                this,
                ev.getNackCount(),
                ev);
            ev.ack();
            ev.recordCommittedTimestamp();
            cleanUpEvent(ev, false);
            return null;
          }
          prefetchingQueue.add(ev);
          return null;
        });

    return nacked.get();
  }

  // ======================== Recycle ========================

  private boolean commitPoisonedEvent(final SubscriptionEvent event) {
    // Forced ACKs must consume the outstanding mapping before discarding the event. Otherwise,
    // later ACKs stay behind a gap that can no longer be redelivered. A failed commit leaves the
    // event queued for retry, just as an ordinary ACK keeps its in-flight event on failure.
    return commitAndRefreshWalRetention(
        extractCommitWriterId(event.getCommitContext()),
        extractCommitWriterProgress(event.getCommitContext()));
  }

  /** Recycles in-flight events that are pollable (timed out) back to the prefetching queue. */
  private void recycleInFlightEvents() {
    for (final InFlightEventKey key : new ArrayList<>(inFlightEvents.keySet())) {
      inFlightEvents.compute(
          key,
          (k, ev) -> {
            if (Objects.isNull(ev)) {
              return null;
            }
            if (ev.isCommitted()) {
              cleanUpEvent(ev, false);
              return null;
            }
            if (ev.pollable(getRecycleUncommittedEventIntervalMs())) {
              ev.nack();
              if (ev.isPoisoned() && commitPoisonedEvent(ev)) {
                LOGGER.error(
                    DataNodePipeMessages
                        .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_POISON_MESSAGE_DETECTED_DURING_23159F02,
                    this,
                    ev.getNackCount(),
                    ev);
                ev.ack();
                ev.recordCommittedTimestamp();
                cleanUpEvent(ev, false);
                return null;
              }
              if (acknowledgementInProgressEvents.contains(ev)) {
                detachPayloadForReplay(ev);
              }
              prefetchingQueue.add(ev);
              LOGGER.debug(
                  DataNodePipeMessages
                      .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_RECYCLED_TIMED_OUT_EVENT_BACK_5E58639C,
                  this,
                  ev);
              return null;
            }
            return ev;
          });
    }
  }

  // ======================== Cleanup ========================

  public void cleanUp() {
    blockRealtimeAdmission(SubscriptionQueueRejectionReason.INACTIVE_OR_CLOSED);
    acquireWriteLock();
    try {
      prefetchingQueue.forEach(event -> cleanUpEvent(event, true));
      prefetchingQueue.clear();

      inFlightEvents.values().forEach(event -> cleanUpEvent(event, true));
      inFlightEvents.clear();
      commitManager.clearTransientInFlightState(
          consumerGroupId, topicName, consensusGroupId, transientCommitOwnerToken);
      discardRetainedEventMemory();

      discardRealtimeEntries();
      writerStates.clear();
      clearRecoveryWriterProgress();
      materializedProgressByWriter.clear();
      retiredLeaderOnlyWriterLocalSeq.clear();
      // A prefetch round that already held the read lock may have reopened admission while this
      // cleanup was waiting for the write lock. Fence and clear once more under the write lock.
      blockRealtimeAdmission(SubscriptionQueueRejectionReason.INACTIVE_OR_CLOSED);
      pendingEntries.clear();
      discardBatch(lingerBatch);
      reconcileRetainedTabletMemoryAfterCleanup();
      memoryBlockedEntryBytes = -1L;
      resetBatchWriterProgress();
      pendingWalGapRetryRequested = false;
      walGapWaitStartTimeMs = 0L;
      lastWalGapWaitLogTimeMs = 0L;
      pendingSubscriptionWalResetSearchIndex = Long.MIN_VALUE;
      pendingSubscriptionWalResetGeneration = Long.MIN_VALUE;
      closeSubscriptionWALIterator();
      subscriptionMemoryHandle.setActive(false);
      subscriptionMemoryHandle.close();

    } finally {
      releaseWriteLock();
    }
  }

  // ======================== Seek ========================

  /**
   * Seeks to the earliest available WAL position. Local consensus search indexes start at 1; 0
   * denotes an empty WAL. If old files have been reclaimed, replay may start at a later index.
   */
  public void seekToBeginning() {
    seekToBeginning(true, -1L);
  }

  private void seekToBeginning(final boolean explicitSeek, final long expectedSeekGeneration) {
    seekToResolvedPosition(
        FIRST_CONSENSUS_SEARCH_INDEX,
        new RegionProgress(Collections.emptyMap()),
        "beginning",
        explicitSeek,
        expectedSeekGeneration);
  }

  /**
   * Seeks to the current WAL write position. After this, only newly written data will be consumed.
   */
  public void seekToEnd() {
    seekToEnd(true, -1L);
  }

  private void seekToEnd(final boolean explicitSeek, final long expectedSeekGeneration) {
    seekToResolvedPosition(
        nextSearchIndexAfterCurrent(),
        computeTailRegionProgress(),
        "end",
        explicitSeek,
        expectedSeekGeneration);
  }

  public void seekToRegionProgress(final RegionProgress regionProgress) {
    if (!(consensusReqReader instanceof WALNode)) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_SEEKTOREGIONPROGRESS_NOT_SUPPORTED_85477BAB,
          this);
      seekToBeginning();
      return;
    }
    final WALNode walNode = (WALNode) consensusReqReader;
    walNode.rollWALFile();

    final ReplayLocateDecision replayTarget =
        locateReplayStartForRegionProgress(regionProgress, false);
    if (replayTarget.getStatus() == ReplayLocateStatus.RETRY_LATER
        && replayTarget.getStartSearchIndex() >= FIRST_CONSENSUS_SEARCH_INDEX) {
      seekToResolvedPosition(
          replayTarget.getStartSearchIndex(),
          replayTarget.getRecoveryRegionProgress(),
          "regionProgress",
          true,
          -1L);
      return;
    }
    switch (replayTarget.getStatus()) {
      case FOUND:
      case AT_END:
        LOGGER.info(
            DataNodePipeMessages
                .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_SEEKTOREGIONPROGRESS_WRITERCOUNT_3134A29B,
            this,
            regionProgress.getWriterPositions().size(),
            replayTarget.getStatus(),
            replayTarget.getStartSearchIndex());
        seekToResolvedPosition(
            replayTarget.getStartSearchIndex(),
            replayTarget.getRecoveryRegionProgress(),
            "regionProgress",
            true,
            -1L);
        return;
      case RETRY_LATER:
      case LOCATE_MISS:
      default:
        throw new IllegalStateException(
            String.format(
                DataNodePipeMessages
                    .PIPE_EXCEPTION_CONSENSUSPREFETCHINGQUEUE_S_CANNOT_SEEKTOREGIONPROGRESS_2746E514,
                this,
                regionProgress,
                replayTarget.getDetail()));
    }
  }

  public void seekAfterRegionProgress(final RegionProgress regionProgress) {
    seekAfterRegionProgress(regionProgress, true, -1L);
  }

  private void seekAfterRegionProgress(
      final RegionProgress regionProgress,
      final boolean explicitSeek,
      final long expectedSeekGeneration) {
    if (!(consensusReqReader instanceof WALNode)) {
      LOGGER.warn(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_SEEKAFTERREGIONPROGRESS_NOT_SUPPORTED_55F36BE8,
          this);
      seekToEnd(explicitSeek, expectedSeekGeneration);
      return;
    }
    final ReplayLocateDecision replayTarget = locateReplayStartAfterRegionProgress(regionProgress);
    if (replayTarget.getStatus() == ReplayLocateStatus.RETRY_LATER
        && replayTarget.getStartSearchIndex() >= FIRST_CONSENSUS_SEARCH_INDEX) {
      seekToResolvedPosition(
          replayTarget.getStartSearchIndex(),
          replayTarget.getRecoveryRegionProgress(),
          "regionProgressAfter",
          explicitSeek,
          expectedSeekGeneration);
      return;
    }
    switch (replayTarget.getStatus()) {
      case FOUND:
      case AT_END:
        LOGGER.info(
            DataNodePipeMessages
                .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_SEEKAFTERREGIONPROGRESS_WRITERCOUNT_C6B26D20,
            this,
            regionProgress.getWriterPositions().size(),
            replayTarget.getStatus(),
            replayTarget.getStartSearchIndex());
        seekToResolvedPosition(
            replayTarget.getStartSearchIndex(),
            replayTarget.getRecoveryRegionProgress(),
            "regionProgressAfter",
            explicitSeek,
            expectedSeekGeneration);
        return;
      case RETRY_LATER:
      case LOCATE_MISS:
      default:
        throw new IllegalStateException(
            String.format(
                DataNodePipeMessages
                    .PIPE_EXCEPTION_CONSENSUSPREFETCHINGQUEUE_S_CANNOT_SEEKAFTERREGIONPROGRESS_48A500C3,
                this,
                regionProgress,
                replayTarget.getDetail()));
    }
  }

  private ReplayLocateDecision locateReplayStartAfterRegionProgress(
      final RegionProgress regionProgress) {
    ((WALNode) consensusReqReader).rollWALFile();
    return locateReplayStartForRegionProgress(regionProgress, true);
  }

  private synchronized void seekToResolvedPosition(
      final long targetSearchIndex,
      final RegionProgress committedRegionProgress,
      final String seekReason,
      final boolean explicitSeek,
      final long expectedSeekGeneration) {
    final PendingSeekRequest request;

    acquireWriteLock();
    try {
      if (isClosed || closeRequested) {
        return;
      }
      // A user seek completed after activation captured its frontier. Its cursor and recovery
      // progress supersede this older lookup, even if that lookup resolved to a higher checkpoint.
      if (!explicitSeek && seekGeneration.get() != expectedSeekGeneration) {
        return;
      }
      request =
          enqueueResolvedSeekUnderWriteLock(
              targetSearchIndex, committedRegionProgress, seekReason, explicitSeek);
      if (explicitSeek) {
        pendingActiveRuntimeRefresh.set(null);
        pendingRuntimeRecoveryError.set(null);
      }
    } finally {
      releaseWriteLock();
    }

    final ConsensusPrefetchSubtask subtask = ensurePrefetchSubtaskBound();
    if (Objects.isNull(subtask)) {
      failPendingSeekBeforeScheduling(request);
      request.awaitCompletion();
      return;
    }

    subtask.requestWakeupNow();
    request.awaitCompletion();
  }

  private PendingSeekRequest enqueueResolvedSeekUnderWriteLock(
      final long targetSearchIndex,
      final RegionProgress committedRegionProgress,
      final String seekReason,
      final boolean explicitSeek) {
    // Fence old commit contexts immediately. The prefetch worker applies the reset in order
    // with the queue's WAL reads.
    final boolean previousPrefetchInitialized = prefetchInitialized;
    final long previousSeekGeneration = seekGeneration.getAndIncrement();
    final PendingSeekRequest request =
        new PendingSeekRequest(
            targetSearchIndex,
            committedRegionProgress,
            seekReason,
            explicitSeek,
            explicitSeek
                && ("beginning".equals(seekReason)
                    || ("regionProgress".equals(seekReason)
                        && (Objects.isNull(committedRegionProgress)
                            || committedRegionProgress.getWriterPositions().isEmpty()))),
            previousPrefetchInitialized,
            previousSeekGeneration,
            previousSeekGeneration + 1);
    pendingSeekRequest = request;
    prefetchInitialized = true;
    return request;
  }

  private boolean applyPendingSeekRequestIfNecessary() {
    final PendingSeekRequest request = pendingSeekRequest;
    if (Objects.isNull(request)) {
      return false;
    }

    acquireWriteLock();
    try {
      if (pendingSeekRequest != request) {
        return pendingSeekRequest != null;
      }
      pendingSeekRequest = null;
      if (isClosed || closeRequested) {
        request.fail(
            new IllegalStateException(
                String.format(
                    DataNodePipeMessages
                        .PIPE_EXCEPTION_CONSENSUSPREFETCHINGQUEUE_S_IS_CLOSING_WHILE_APPLYING_SEEK_2BB2B431,
                    this)));
        return true;
      }
      if (commitManager.isSupersededTransientOwner(
              consumerGroupId, topicName, consensusGroupId, transientCommitOwnerToken)
          || !applySeekResetUnderWriteLock(request)) {
        request.fail(
            new IllegalStateException(
                String.format(
                    DataNodePipeMessages.EXCEPTION_QUEUE_ARG_WAS_SUPERSEDED_DURING_SEEK_9928593D,
                    this)));
        return true;
      }
      request.complete();
      return true;
    } catch (final RuntimeException e) {
      request.fail(e);
      throw e;
    } finally {
      releaseWriteLock();
    }
  }

  public void abortPendingSeekForRuntimeStop() {
    final PendingSeekRequest requestToFail;

    acquireWriteLock();
    try {
      requestToFail = pendingSeekRequest;
      if (Objects.isNull(requestToFail)) {
        return;
      }
      pendingSeekRequest = null;
      prefetchInitialized = requestToFail.previousPrefetchInitialized;
      if (seekGeneration.get() == requestToFail.targetSeekGeneration) {
        seekGeneration.set(requestToFail.previousSeekGeneration);
      }
      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_ABORTED_PENDING_SEEK_DURING_RUNTIME_F9928604,
          this,
          requestToFail.seekReason,
          true,
          requestToFail.previousPrefetchInitialized,
          requestToFail.targetSeekGeneration,
          requestToFail.previousSeekGeneration);
    } finally {
      releaseWriteLock();
    }

    requestToFail.fail(
        new IllegalStateException(
            String.format(
                DataNodePipeMessages
                    .PIPE_EXCEPTION_CONSENSUSPREFETCHINGQUEUE_S_RUNTIME_STOPPED_BEFORE_SEEK_7BCB4F4B,
                this,
                requestToFail.seekReason)));
  }

  private void failPendingSeekBeforeScheduling(final PendingSeekRequest request) {
    final boolean closing;

    acquireWriteLock();
    try {
      if (pendingSeekRequest != request) {
        return;
      }
      closing = isClosed || closeRequested;
      pendingSeekRequest = null;
      prefetchInitialized = request.previousPrefetchInitialized;
      if (seekGeneration.get() == request.targetSeekGeneration) {
        seekGeneration.set(request.previousSeekGeneration);
      }
      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_FAILED_TO_SCHEDULE_SEEK_BECAUSE_9E407068,
          this,
          request.seekReason,
          closing
              ? DataNodePipeMessages.MESSAGE_THE_QUEUE_IS_CLOSING_AC6C2AB4
              : DataNodePipeMessages.MESSAGE_PREFETCH_RUNTIME_IS_UNAVAILABLE_F1721E89,
          true,
          request.previousPrefetchInitialized,
          request.targetSeekGeneration,
          request.previousSeekGeneration);
    } finally {
      releaseWriteLock();
    }

    request.fail(
        new IllegalStateException(
            String.format(
                closing
                    ? DataNodePipeMessages
                        .CONSENSUS_PREFETCHING_QUEUE_CLOSING_BEFORE_SEEK_SCHEDULED_FMT
                    : DataNodePipeMessages
                        .CONSENSUS_PREFETCHING_QUEUE_RUNTIME_UNAVAILABLE_FOR_SEEK_FMT,
                this,
                request.seekReason)));
  }

  private boolean applySeekResetUnderWriteLock(final PendingSeekRequest request) {
    blockRealtimeAdmission(SubscriptionQueueRejectionReason.SEEK_IN_PROGRESS);

    // 1. Clean up all queued and in-flight events
    prefetchingQueue.forEach(event -> cleanUpEvent(event, true));
    prefetchingQueue.clear();
    inFlightEvents.values().forEach(event -> cleanUpEvent(event, true));
    inFlightEvents.clear();
    discardRetainedEventMemory();

    // 2. Discard stale pending entries from in-memory queue
    pendingEntries.clear();
    memoryBlockedEntryBytes = -1L;
    unblockRealtimeAdmission();

    // 3. Reset per-writer release state and source-level dedup frontiers.
    discardRealtimeEntries();
    writerStates.clear();
    clearRecoveryWriterProgress();
    materializedProgressByWriter.clear();
    retiredLeaderOnlyWriterLocalSeq.clear();
    final RegionProgress committedRegionProgress =
        commitManager.resetState(
            consumerGroupId,
            topicName,
            consensusGroupId,
            request.committedRegionProgress,
            request.explicitSeek,
            progress -> {
              seekEpoch = progress.getSeekEpoch();
              if (!progress.getWriterPositions().isEmpty()) {
                installRecoveryWriterProgress(progress);
              }
            },
            transientCommitOwnerToken);
    if (Objects.isNull(committedRegionProgress)) {
      discardBatch(lingerBatch);
      reconcileRetainedTabletMemoryAfterCleanup();
      resetBatchWriterProgress();
      return false;
    }
    if (request.explicitSeek) {
      commitManager.setEmptyReplayStartMode(
          consumerGroupId,
          topicName,
          consensusGroupId,
          request.emptyReplayStartsFromBeginning,
          committedRegionProgress,
          request.targetSearchIndex);
    }

    prefetchSuperseded = false;

    // 4. Reset WAL read position. The target has been normalized by replay lookup: if the
    // requested progress points before the first retained replayable WAL entry, it is moved to that
    // first replayable searchIndex here.
    nextExpectedSearchIndex.set(request.targetSearchIndex);
    requestSubscriptionWalReset(request.targetSearchIndex, seekGeneration.get());
    discardBatch(lingerBatch);
    reconcileRetainedTabletMemoryAfterCleanup();
    resetBatchWriterProgress();
    observedSeekGeneration = seekGeneration.get();
    pendingWalGapRetryRequested = false;
    walGapWaitStartTimeMs = 0L;
    lastWalGapWaitLogTimeMs = 0L;

    // 5. Refresh WAL retention from the installed committed frontier.
    refreshCommittedWalRetentionBoundAndNotify();

    LOGGER.info(
        DataNodePipeMessages
            .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_SEEK_APPLIED_TO_SEARCHINDEX_WRITERCOUNT_FA2C4327,
        this,
        request.seekReason,
        request.targetSearchIndex,
        committedRegionProgress.getWriterPositions().size(),
        seekGeneration.get());
    return true;
  }

  private boolean commitAndRefreshWalRetention(
      final WriterId writerId, final WriterProgress writerProgress) {
    final boolean committed = commitWriterProgress(writerId, writerProgress);
    if (committed) {
      refreshCommittedWalRetentionBoundAndNotify();
    }
    return committed;
  }

  private boolean commitWriterProgress(
      final WriterId writerId, final WriterProgress writerProgress) {
    final boolean committed =
        commitManager.commit(
            consumerGroupId,
            topicName,
            consensusGroupId,
            writerId,
            writerProgress,
            transientCommitOwnerToken);
    if (committed) {
      lastProgressTimeMs = System.currentTimeMillis();
    }
    return committed;
  }

  private boolean commitWithoutOutstandingAndRefreshWalRetention(
      final WriterId writerId, final WriterProgress writerProgress) {
    final boolean committed =
        commitManager.commitWithoutOutstanding(
            consumerGroupId,
            topicName,
            consensusGroupId,
            writerId,
            writerProgress,
            transientCommitOwnerToken);
    if (committed) {
      lastProgressTimeMs = System.currentTimeMillis();
      refreshCommittedWalRetentionBoundAndNotify();
    }
    return committed;
  }

  private long getRequiredRetainedMinVersionId() {
    // Committed progress can advance on another consumer or replica while this queue is still
    // replaying an older local search index. Keep both boundaries so WAL deletion can never pass
    // the earliest entry this queue has not inspected yet.
    long requiredVersion =
        Math.min(getCommittedRetainedMinVersionId(), getReplayRetainedMinVersionId());
    // A replica's committed frontier may advance independently. Local delivery records remain
    // replayable until their lifecycle is cleaned, even after another replica reports progress.
    if (consensusReqReader instanceof WALNode) {
      final Map.Entry<Long, Integer> firstDelivery = deliveryStartIndices.firstEntry();
      if (Objects.nonNull(firstDelivery)) {
        final File[] walFiles = ((WALNode) consensusReqReader).getSortedWalFilesSnapshot();
        requiredVersion =
            Math.min(
                requiredVersion, findReplayRetainedMinVersionId(walFiles, firstDelivery.getKey()));
      }
    }
    return requiredVersion;
  }

  private static boolean isProgressAtLeast(
      final RegionProgress progress, final RegionProgress previousProgress) {
    if (Objects.isNull(progress) || Objects.isNull(previousProgress)) {
      return false;
    }
    for (final Map.Entry<WriterId, WriterProgress> entry :
        previousProgress.getWriterPositions().entrySet()) {
      final WriterProgress writerProgress = progress.getWriterPositions().get(entry.getKey());
      if (Objects.isNull(writerProgress)
          || compareWriterProgress(writerProgress, entry.getValue()) < 0) {
        return false;
      }
    }
    return true;
  }

  private boolean canSkipCoveredWalPrefix(final RegionProgress committedRegionProgress) {
    if (!isProgressAtLeast(committedRegionProgress, lastCommittedProgressForRetention)
        || Objects.isNull(lastRetainedWalFileForRetention)
        || !lastRetainedWalFileForRetention.exists()
        || WALFileUtils.parseVersionId(lastRetainedWalFileForRetention.getName())
            != committedRetainedMinVersionId) {
      return false;
    }

    return true;
  }

  private boolean canReuseCommittedWalRetentionBound(final RegionProgress committedRegionProgress) {
    if (!canSkipCoveredWalPrefix(committedRegionProgress)) {
      return false;
    }

    // The live WAL file must be retained regardless of committed progress. Its metadata is not
    // sealed yet, so there is no cached requirement to check until the WAL rolls.
    if (consensusReqReader instanceof WALNode
        && committedRetainedMinVersionId
            == ((WALNode) consensusReqReader).getCurrentWALFileVersion()) {
      return true;
    }

    final WalFileCommitRequirement requirement =
        walFileCommitRequirements.get(committedRetainedMinVersionId);
    return Objects.nonNull(requirement) && !requirement.isCoveredBy(committedRegionProgress);
  }

  private long getCommittedRetainedMinVersionId() {
    refreshCommittedWalRetentionBound();
    return committedRetainedMinVersionId;
  }

  private long getReplayRetainedMinVersionId() {
    if (!(consensusReqReader instanceof WALNode)) {
      return 0L;
    }
    final WALNode walNode = (WALNode) consensusReqReader;
    return findReplayRetainedMinVersionId(
        walNode.getSortedWalFilesSnapshot(), nextExpectedSearchIndex.get());
  }

  static long findReplayRetainedMinVersionId(
      final File[] walFiles, final long nextExpectedSearchIndex) {
    if (Objects.isNull(walFiles) || walFiles.length == 0) {
      return 0L;
    }

    final int replayFileIndex =
        Math.max(0, WALFileUtils.binarySearchFileBySearchIndex(walFiles, nextExpectedSearchIndex));
    return WALFileUtils.parseVersionId(walFiles[replayFileIndex].getName());
  }

  private void refreshCommittedWalRetentionBoundAndNotify() {
    if (refreshCommittedWalRetentionBound()) {
      serverImpl.checkAndUpdateSafeDeletedSearchIndex();
    }
  }

  private boolean refreshCommittedWalRetentionBound() {
    final RegionProgress committedRegionProgress =
        commitManager.getCommittedRegionProgress(consumerGroupId, topicName, consensusGroupId);

    synchronized (committedRetentionLock) {
      // Unchanged ACK progress can reuse a live boundary, but a roll must recheck the sealed file.
      if (Objects.equals(lastCommittedProgressForRetention, committedRegionProgress)
          && consensusReqReader instanceof WALNode
          && committedRetainedMinVersionId
              == ((WALNode) consensusReqReader).getCurrentWALFileVersion()
          && Objects.nonNull(lastRetainedWalFileForRetention)
          && lastRetainedWalFileForRetention.exists()) {
        return false;
      }

      // The previous boundary still applies while its sealed requirement is uncovered, or while
      // it is the current live WAL file. Recheck even unchanged progress: a roll may have sealed
      // the formerly live file after its last ACK, making that file reclaimable without new writes.
      if (canReuseCommittedWalRetentionBound(committedRegionProgress)) {
        lastCommittedProgressForRetention = committedRegionProgress;
        return false;
      }

      final CommittedWalRetentionBound newRetentionBound =
          computeCommittedRetainedMinVersionId(committedRegionProgress);
      final long newRetainedMinVersionId = newRetentionBound.retainedMinVersionId;
      final boolean changed = committedRetainedMinVersionId != newRetainedMinVersionId;
      committedRetainedMinVersionId = newRetainedMinVersionId;
      lastCommittedProgressForRetention = committedRegionProgress;
      lastRetainedWalFileForRetention = newRetentionBound.retainedWalFile;
      walFileCommitRequirements.keySet().removeIf(versionId -> versionId < newRetainedMinVersionId);
      return changed;
    }
  }

  private CommittedWalRetentionBound computeCommittedRetainedMinVersionId(
      final RegionProgress committedRegionProgress) {
    if (!(consensusReqReader instanceof WALNode)) {
      return new CommittedWalRetentionBound(0L, null);
    }

    final WALNode walNode = (WALNode) consensusReqReader;
    final long currentWalVersion = walNode.getCurrentWALFileVersion();
    final File[] walFiles = WALFileUtils.listAllWALFiles(walNode.getLogDirectory());
    if (Objects.isNull(walFiles) || walFiles.length == 0) {
      return new CommittedWalRetentionBound(Math.max(0L, currentWalVersion), null);
    }

    WALFileUtils.ascSortByVersionId(walFiles);
    // Sealed WAL files before the previous boundary were already covered by committed progress.
    // They may remain on disk because of the replay cursor or topic retention; rescanning their
    // metadata on every later commit makes sparse topics spend most of their time in retention.
    final long firstVersionToCheck =
        canSkipCoveredWalPrefix(committedRegionProgress)
            ? committedRetainedMinVersionId
            : Long.MIN_VALUE;
    for (final File walFile : walFiles) {
      final long versionId = WALFileUtils.parseVersionId(walFile.getName());
      if (versionId < firstVersionToCheck) {
        continue;
      }
      if (versionId >= currentWalVersion) {
        return new CommittedWalRetentionBound(Math.max(0L, currentWalVersion), walFile);
      }
      if (ProgressWALIterator.isHeaderOnlyWalFile(walFile)) {
        continue;
      }

      WalFileCommitRequirement requirement = walFileCommitRequirements.get(versionId);
      if (Objects.isNull(requirement)) {
        try (final ProgressWALReader reader = openProgressWALReader(walFile)) {
          requirement =
              WalFileCommitRequirement.fromMetadata(consensusGroupIdString, reader.getMetaData());
          walFileCommitRequirements.put(versionId, requirement);
        } catch (final IOException e) {
          LOGGER.warn(
              DataNodePipeMessages
                  .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_FAILED_TO_READ_WAL_METADATA_FROM_A2ED50D1,
              this,
              walFile,
              e);
          return new CommittedWalRetentionBound(versionId, walFile);
        }
      }

      if (!requirement.isCoveredBy(committedRegionProgress)) {
        return new CommittedWalRetentionBound(versionId, walFile);
      }
    }
    return new CommittedWalRetentionBound(Math.max(0L, currentWalVersion), null);
  }

  private static final class CommittedWalRetentionBound {

    private final long retainedMinVersionId;
    private final File retainedWalFile;

    private CommittedWalRetentionBound(
        final long retainedMinVersionId, final File retainedWalFile) {
      this.retainedMinVersionId = retainedMinVersionId;
      this.retainedWalFile = retainedWalFile;
    }
  }

  public RegionProgress computeTailRegionProgress() {
    return computeTailRegionProgress(-1, -1L);
  }

  /** Captures this writer's tail positions that were visible before the subscription bind index. */
  public RegionProgress computeTailRegionProgress(
      final int localWriterNodeId, final long localWriterSeqExclusive) {
    if (!(consensusReqReader instanceof WALNode)) {
      return new RegionProgress(Collections.emptyMap());
    }

    final WALNode walNode = (WALNode) consensusReqReader;
    // A successful write may already have advanced currentSearchIndex while its writer metadata is
    // still waiting in the asynchronous WAL buffer. Rolling establishes a durable snapshot
    // boundary before the initial subscription frontier is published.
    walNode.rollWALFile();
    final LiveWALMetaDataSnapshot liveSnapshot = captureLiveWALMetaDataSnapshot(walNode);
    final Map<WriterId, WriterProgress> tailProgressByWriter = new LinkedHashMap<>();
    final File[] walFiles = WALFileUtils.listAllWALFiles(walNode.getLogDirectory());
    if (Objects.isNull(walFiles) || walFiles.length == 0) {
      mergeTailProgress(
          tailProgressByWriter, liveSnapshot.metadata, localWriterNodeId, localWriterSeqExclusive);
      return new RegionProgress(tailProgressByWriter);
    }

    WALFileUtils.ascSortByVersionId(walFiles);
    for (final File walFile : walFiles) {
      final long versionId = WALFileUtils.parseVersionId(walFile.getName());
      if (versionId >= liveSnapshot.versionId || ProgressWALIterator.isHeaderOnlyWalFile(walFile)) {
        continue;
      }
      try (final ProgressWALReader reader = openProgressWALReader(walFile)) {
        mergeTailProgress(
            tailProgressByWriter, reader.getMetaData(), localWriterNodeId, localWriterSeqExclusive);
      } catch (final IOException e) {
        LOGGER.warn(
            DataNodePipeMessages
                .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_FAILED_TO_READ_WAL_METADATA_FROM_A2ED50D1,
            this,
            walFile,
            e);
      }
    }
    mergeTailProgress(
        tailProgressByWriter, liveSnapshot.metadata, localWriterNodeId, localWriterSeqExclusive);
    return new RegionProgress(tailProgressByWriter);
  }

  ProgressWALReader openProgressWALReader(final File walFile) throws IOException {
    return new ProgressWALReader(walFile);
  }

  private static LiveWALMetaDataSnapshot captureLiveWALMetaDataSnapshot(final WALNode walNode) {
    while (true) {
      final long versionId = walNode.getCurrentWALFileVersion();
      final WALMetaData metadata = walNode.getWALMetaDataSnapshot(versionId);
      if (metadata != null && versionId == walNode.getCurrentWALFileVersion()) {
        return new LiveWALMetaDataSnapshot(versionId, metadata);
      }
    }
  }

  private static final class LiveWALMetaDataSnapshot {

    private final long versionId;
    private final WALMetaData metadata;

    private LiveWALMetaDataSnapshot(final long versionId, final WALMetaData metadata) {
      this.versionId = versionId;
      this.metadata = metadata;
    }
  }

  static final class WalFileCommitRequirement {

    private final Map<WriterId, WriterProgress> requiredWriterProgress;
    private final boolean containsUnsupportedProgress;

    private WalFileCommitRequirement(
        final Map<WriterId, WriterProgress> requiredWriterProgress,
        final boolean containsUnsupportedProgress) {
      this.requiredWriterProgress = requiredWriterProgress;
      this.containsUnsupportedProgress = containsUnsupportedProgress;
    }

    static WalFileCommitRequirement fromMetadata(
        final String regionId, final WALMetaData metadata) {
      if (Objects.isNull(metadata)) {
        return new WalFileCommitRequirement(Collections.emptyMap(), true);
      }

      final List<Integer> buffersSize = metadata.getBuffersSize();
      final List<Long> physicalTimes = metadata.getPhysicalTimes();
      final List<Short> nodeIds = metadata.getNodeIds();
      final List<Long> localSeqs = metadata.getLocalSeqs();
      if (physicalTimes.size() < buffersSize.size()
          || nodeIds.size() < buffersSize.size()
          || localSeqs.size() < buffersSize.size()) {
        return new WalFileCommitRequirement(Collections.emptyMap(), true);
      }

      final Map<WriterId, WriterProgress> requiredWriterProgress = new LinkedHashMap<>();
      for (int i = 0; i < buffersSize.size(); i++) {
        final int writerNodeId = nodeIds.get(i);
        final long physicalTime = physicalTimes.get(i);
        final long localSeq = localSeqs.get(i);
        if (writerNodeId < 0 && physicalTime == 0L && localSeq < 0L) {
          // Non-search WAL entries do not participate in subscription progress.
          continue;
        }
        if (writerNodeId < 0 || physicalTime < 0L || localSeq < 0L) {
          // Legacy or incomplete writer metadata cannot be compared safely with RegionProgress.
          return new WalFileCommitRequirement(Collections.emptyMap(), true);
        }

        final WriterId writerId = new WriterId(regionId, writerNodeId);
        final WriterProgress candidateProgress = new WriterProgress(physicalTime, localSeq);
        requiredWriterProgress.merge(
            writerId,
            candidateProgress,
            (currentProgress, candidate) ->
                compareWriterProgress(candidate, currentProgress) > 0
                    ? candidate
                    : currentProgress);
      }
      return new WalFileCommitRequirement(requiredWriterProgress, false);
    }

    boolean isCoveredBy(final RegionProgress committedRegionProgress) {
      if (containsUnsupportedProgress || Objects.isNull(committedRegionProgress)) {
        return false;
      }
      for (final Map.Entry<WriterId, WriterProgress> entry : requiredWriterProgress.entrySet()) {
        final WriterProgress committedWriterProgress =
            committedRegionProgress.getWriterPositions().get(entry.getKey());
        if (Objects.isNull(committedWriterProgress)
            || compareWriterProgress(committedWriterProgress, entry.getValue()) < 0) {
          return false;
        }
      }
      return true;
    }
  }

  private void mergeTailProgress(
      final Map<WriterId, WriterProgress> tailProgressByWriter,
      final WALMetaData metadata,
      final int localWriterNodeId,
      final long localWriterSeqExclusive) {
    if (Objects.isNull(metadata)) {
      return;
    }
    final List<Long> physicalTimes = metadata.getPhysicalTimes();
    final List<Short> nodeIds = metadata.getNodeIds();
    final List<Long> localSeqs = metadata.getLocalSeqs();
    final int size = Math.min(Math.min(physicalTimes.size(), nodeIds.size()), localSeqs.size());
    for (int i = 0; i < size; i++) {
      final int writerNodeId = nodeIds.get(i);
      final long physicalTime = physicalTimes.get(i);
      final long localSeq = localSeqs.get(i);
      if (writerNodeId < 0
          || physicalTime < 0L
          || localSeq < 0L
          || (localWriterNodeId >= 0
              && (writerNodeId != localWriterNodeId || localSeq >= localWriterSeqExclusive))) {
        continue;
      }

      final WriterId writerId = new WriterId(consensusGroupIdString, writerNodeId);
      final WriterProgress candidateProgress = new WriterProgress(physicalTime, localSeq);
      final WriterProgress currentProgress = tailProgressByWriter.get(writerId);
      if (Objects.isNull(currentProgress)
          || compareWriterProgress(candidateProgress, currentProgress) > 0) {
        tailProgressByWriter.put(writerId, candidateProgress);
      }
    }
  }

  /**
   * Extracts the maximum timestamp from an InsertNode. For row nodes this is the single timestamp;
   * for tablet nodes, {@code times} is sorted so the last element is the max. For composite nodes,
   * iterates over children.
   *
   * @return the maximum timestamp, or {@code Long.MIN_VALUE} if extraction fails
   */
  private long extractMaxTime(final InsertNode insertNode) {
    try {
      if (insertNode instanceof InsertRowNode) {
        return ((InsertRowNode) insertNode).getTime();
      }
      if (insertNode instanceof InsertTabletNode) {
        final InsertTabletNode tabletNode = (InsertTabletNode) insertNode;
        final int rowCount = tabletNode.getRowCount();
        return rowCount > 0 ? tabletNode.getTimes()[rowCount - 1] : Long.MIN_VALUE;
      }
      if (insertNode instanceof InsertMultiTabletsNode) {
        long max = Long.MIN_VALUE;
        for (final InsertTabletNode child :
            ((InsertMultiTabletsNode) insertNode).getInsertTabletNodeList()) {
          final int rowCount = child.getRowCount();
          if (rowCount > 0) {
            max = Math.max(max, child.getTimes()[rowCount - 1]);
          }
        }
        return max;
      }
      if (insertNode instanceof InsertRowsNode) {
        long max = Long.MIN_VALUE;
        for (final InsertRowNode row : ((InsertRowsNode) insertNode).getInsertRowNodeList()) {
          max = Math.max(max, row.getTime());
        }
        return max;
      }
      if (insertNode instanceof InsertRowsOfOneDeviceNode) {
        long max = Long.MIN_VALUE;
        for (final InsertRowNode row :
            ((InsertRowsOfOneDeviceNode) insertNode).getInsertRowNodeList()) {
          max = Math.max(max, row.getTime());
        }
        return max;
      }
      // Fallback: use getMinTime() which at least gets a timestamp
      return insertNode.getMinTime();
    } catch (final Exception e) {
      return Long.MIN_VALUE;
    }
  }

  /**
   * Checks whether it is time to inject a watermark event and does so if the configured interval
   * has elapsed. Called from prefetch rounds after processing data and during idle scheduling.
   */
  private void maybeInjectWatermark() {
    if (maxObservedTimestamp == Long.MIN_VALUE) {
      return; // No data observed yet, nothing to report
    }
    final long intervalMs =
        SubscriptionConfig.getInstance().getSubscriptionConsensusWatermarkIntervalMs();
    if (intervalMs <= 0) {
      return; // Watermark disabled
    }
    final long now = System.currentTimeMillis();
    if (now - lastWatermarkEmitTimeMs >= intervalMs) {
      injectWatermark(maxObservedTimestamp);
      lastWatermarkEmitTimeMs = now;
    }
  }

  /**
   * Injects a {@link SubscriptionPollResponseType#WATERMARK} event into the prefetching queue. The
   * committed mapping is deliberately NOT recorded because watermark events are metadata, not user
   * data.
   *
   * @param watermarkTimestamp the maximum data timestamp observed so far
   */
  private void injectWatermark(final long watermarkTimestamp) {
    final int dataNodeId = IoTDBDescriptor.getInstance().getConfig().getDataNodeId();
    final SubscriptionCommitContext watermarkCtx = createNonCommittableSeekContext(dataNodeId);
    final SubscriptionEvent watermarkEvent =
        new SubscriptionEvent(
            SubscriptionPollResponseType.WATERMARK.getType(),
            new WatermarkPayload(watermarkTimestamp, dataNodeId),
            watermarkCtx);
    prefetchingQueue.add(watermarkEvent);

    LOGGER.debug(
        DataNodePipeMessages
            .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_INJECTED_WATERMARK_WATERMARKTIMESTAMP_BF373164,
        this,
        watermarkTimestamp);
  }

  /** Returns the maximum observed data timestamp for metrics. */
  public long getMaxObservedTimestamp() {
    return maxObservedTimestamp;
  }

  private void markAcceptedFromPending() {
    pendingPathAcceptedEntries.incrementAndGet();
  }

  private void markAcceptedFromWal() {
    walPathAcceptedEntries.incrementAndGet();
  }

  public void close() {
    close(false);
  }

  public void close(final boolean removeProgressAfterClose) {
    close(removeProgressAfterClose, false);
  }

  public void close(
      final boolean removeProgressAfterClose, final boolean retainProgressAfterUnsubscribe) {
    if (!lock.writeLock().tryLock()) {
      if (beginClose()) {
        CLOSE_CLEANUP_EXECUTOR.execute(
            () ->
                finishCloseAfterWriteLock(
                    removeProgressAfterClose, retainProgressAfterUnsubscribe, true));
      }
      return;
    }

    final PendingSeekRequest seekRequestToFail;
    try {
      if (!beginClose()) {
        return;
      }
      seekRequestToFail = pendingSeekRequest;
      pendingSeekRequest = null;
    } finally {
      releaseWriteLock();
    }

    try {
      finishCloseRequest(
          seekRequestToFail, removeProgressAfterClose, retainProgressAfterUnsubscribe, false);
    } catch (final Exception e) {
      handleCloseFailure(e);
    }
  }

  /** Starts teardown without waiting for an active prefetch round or consensus queue writes. */
  public void closeAsync(final boolean removeProgressAfterClose) {
    closeAsync(removeProgressAfterClose, false);
  }

  public void closeAsync(
      final boolean removeProgressAfterClose, final boolean retainProgressAfterUnsubscribe) {
    if (beginClose()) {
      CLOSE_CLEANUP_EXECUTOR.execute(
          () ->
              finishCloseAfterWriteLock(
                  removeProgressAfterClose, retainProgressAfterUnsubscribe, true));
    }
  }

  private boolean beginClose() {
    synchronized (closeLifecycleLock) {
      if (closeInProgress || closeRequested || (isClosed && !closeCleanupPending)) {
        return false;
      }
      closeInProgress = true;
      closeRequested = true;
      closeCleanupPending = true;
      return true;
    }
  }

  private void finishCloseAfterWriteLock(
      final boolean removeProgressAfterClose,
      final boolean retainProgressAfterUnsubscribe,
      final boolean backgroundCleanup) {
    try {
      final PendingSeekRequest seekRequestToFail;
      acquireWriteLock();
      try {
        seekRequestToFail = pendingSeekRequest;
        pendingSeekRequest = null;
      } finally {
        releaseWriteLock();
      }
      finishCloseRequest(
          seekRequestToFail,
          removeProgressAfterClose,
          retainProgressAfterUnsubscribe,
          backgroundCleanup);
    } catch (final Exception e) {
      handleCloseFailure(e);
    }
  }

  private void finishCloseRequest(
      final PendingSeekRequest seekRequestToFail,
      final boolean removeProgressAfterClose,
      final boolean retainProgressAfterUnsubscribe,
      final boolean backgroundCleanup) {
    final Pair<ConsensusSubscriptionPrefetchExecutor, ConsensusPrefetchSubtask> prefetchBinding =
        detachPrefetchSubtask();

    if (Objects.nonNull(seekRequestToFail)) {
      seekRequestToFail.fail(
          new IllegalStateException(
              String.format(
                  DataNodePipeMessages
                      .PIPE_EXCEPTION_CONSENSUSPREFETCHINGQUEUE_S_IS_CLOSING_BEFORE_SEEK_APPLIES_F893BB02,
                  this)));
    }

    if (Objects.nonNull(prefetchBinding.right)) {
      prefetchBinding.right.cancelPendingExecution();
    }

    if (!backgroundCleanup
        && Objects.nonNull(prefetchBinding.right)
        && prefetchBinding.right.isScheduledOrRunning()) {
      CLOSE_CLEANUP_EXECUTOR.execute(
          () ->
              finishCloseInBackground(
                  prefetchBinding, removeProgressAfterClose, retainProgressAfterUnsubscribe));
      return;
    }

    if (backgroundCleanup) {
      finishCloseInBackground(
          prefetchBinding, removeProgressAfterClose, retainProgressAfterUnsubscribe);
    } else {
      finishClose(prefetchBinding, removeProgressAfterClose, retainProgressAfterUnsubscribe);
    }
  }

  private void finishCloseInBackground(
      final Pair<ConsensusSubscriptionPrefetchExecutor, ConsensusPrefetchSubtask> prefetchBinding,
      final boolean removeProgressAfterClose,
      final boolean retainProgressAfterUnsubscribe) {
    try {
      finishClose(prefetchBinding, removeProgressAfterClose, retainProgressAfterUnsubscribe);
    } catch (final Exception e) {
      handleCloseFailure(e);
    }
  }

  private void handleCloseFailure(final Exception e) {
    closeRequested = false;
    synchronized (closeLifecycleLock) {
      closeInProgress = false;
    }
    LOGGER.warn(
        DataNodePipeMessages.LOG_FAILED_TO_FINISH_CLOSING_CONSENSUS_PREFETCHING_QUEUE_ARG_3C31731C,
        this,
        e);
  }

  private void finishClose(
      final Pair<ConsensusSubscriptionPrefetchExecutor, ConsensusPrefetchSubtask> prefetchBinding,
      final boolean removeProgressAfterClose,
      final boolean retainProgressAfterUnsubscribe) {
    // Queue deregistration may wait for consensus-side WAL/index work. Metadata callers use
    // closeAsync so this cleanup cannot hold up the consumer-group metadata push.
    // Requests left in pendingEntries have not advanced subscription progress and can be replayed
    // from WAL if this queue is created again.
    deregisterPendingEntriesFromConsensusServer(retainProgressAfterUnsubscribe);

    if (Objects.nonNull(prefetchBinding.right)) {
      prefetchBinding.right.awaitIdle();
    }
    try {
      acquireWriteLock();
      try {
        // Any uncommitted linger batch is discarded by cleanUp() and replayed from WAL if the
        // topic is subscribed again. Emitting it during close could recreate removed commit state.
        markClosed();
      } finally {
        releaseWriteLock();
      }

      // Deregister metrics after the queue is fully closed.
      ConsensusSubscriptionPrefetchingQueueMetrics.getInstance().deregister(this);

      if (Objects.nonNull(prefetchBinding.left) && Objects.nonNull(prefetchBinding.right)) {
        if (!prefetchBinding.left.isShutdown()) {
          prefetchBinding.left.deregister(prefetchBinding.right);
        } else {
          prefetchBinding.right.close();
        }
      }

      try {
        cleanUp();
      } finally {
        if (removeProgressAfterClose) {
          commitManager.removeAllStatesForTopic(consumerGroupId, topicName);
        } else {
          // Persist progress before closing.
          commitManager.persistAll();
        }
      }
      closeCleanupPending = false;
    } finally {
      closeRequested = false;
      synchronized (closeLifecycleLock) {
        closeInProgress = false;
      }
    }
  }

  private void deregisterPendingEntriesFromConsensusServer(
      final boolean retainProgressAfterUnsubscribe) {
    try {
      if (retainProgressAfterUnsubscribe) {
        // Detached retention outlives this queue. Capture only the reader and progress manager
        // required for WAL retention calculation instead of capturing the queue through a field
        // reference in either supplier.
        final ConsensusReqReader retainedConsensusReqReader = consensusReqReader;
        final ConsensusSubscriptionCommitManager retainedCommitManager = commitManager;
        final String retainedConsumerGroupId = consumerGroupId;
        final String retainedTopicName = topicName;
        final ConsensusGroupId retainedConsensusGroupId = consensusGroupId;
        serverImpl.replaceSubscriptionQueueWithDetachedRetention(
            pendingEntries,
            ConsensusSubscriptionWalRetention.generateRetentionId(
                consumerGroupId, topicName, consensusGroupId),
            retentionPolicy,
            ConsensusSubscriptionWalRetention.createCommittedRetainedMinVersionIdSupplier(
                retainedConsensusGroupId,
                () -> retainedConsensusReqReader,
                () ->
                    retainedCommitManager.getCommittedRegionProgress(
                        retainedConsumerGroupId, retainedTopicName, retainedConsensusGroupId)));
      } else {
        serverImpl.deregisterSubscriptionQueue(pendingEntries);
      }
    } catch (final Exception e) {
      LOGGER.warn(
          DataNodePipeMessages.PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_ERROR_DURING_DEREGISTER_34C332E7,
          this,
          e);
    }
  }

  private SubscriptionEvent generateErrorResponse(final String errorMessage) {
    return generateErrorResponse(errorMessage, false);
  }

  private SubscriptionEvent generateErrorResponse(
      final String errorMessage, final boolean critical) {
    return new SubscriptionEvent(
        SubscriptionPollResponseType.ERROR.getType(),
        new ErrorPayload(errorMessage, critical),
        createNonCommittableContext(IoTDBDescriptor.getInstance().getConfig().getDataNodeId()));
  }

  private SubscriptionEvent generateOutdatedErrorResponse() {
    return new SubscriptionEvent(
        SubscriptionPollResponseType.ERROR.getType(),
        ErrorPayload.OUTDATED_ERROR_PAYLOAD,
        createNonCommittableContext(IoTDBDescriptor.getInstance().getConfig().getDataNodeId()));
  }

  /**
   * Shared subscription events still use {@link SubscriptionCommitContext#INVALID_COMMIT_ID} to
   * mark metadata and error payloads as non-committable. Consensus correctness never treats this
   * sentinel as a replay or commit frontier.
   */
  private SubscriptionCommitContext createNonCommittableContext(final int dataNodeId) {
    return new SubscriptionCommitContext(
        dataNodeId,
        PipeDataNodeAgent.runtime().getRebootTimes(),
        topicName,
        consumerGroupId,
        INVALID_COMMIT_ID);
  }

  private SubscriptionCommitContext createNonCommittableSeekContext(final int dataNodeId) {
    return new SubscriptionCommitContext(
        dataNodeId,
        PipeDataNodeAgent.runtime().getRebootTimes(),
        topicName,
        consumerGroupId,
        INVALID_COMMIT_ID,
        seekGeneration.get(),
        consensusGroupIdString);
  }

  public boolean isCommitContextOutdated(final SubscriptionCommitContext commitContext) {
    return PipeDataNodeAgent.runtime().getRebootTimes() > commitContext.getRebootTimes()
        || seekGeneration.get() != commitContext.getSeekGeneration();
  }

  // ======================== Status ========================

  public boolean isClosed() {
    return isClosed;
  }

  public void markClosed() {
    isClosed = true;
  }

  // ======================== Routing Runtime Version Control ========================

  public long getWalGapSkippedEntries() {
    return walGapSkippedEntries.get();
  }

  /** Cumulative file-skip occurrences, including replay after an iterator reset or seek. */
  public long getUnreadableWalFileCount() {
    return unreadableWalFileCount.get();
  }

  /** Known skipped WAL entries/fragments; unreadable footers leave their entry counts unknown. */
  public long getUnreadableWalEntryCount() {
    return unreadableWalEntryCount.get();
  }

  public long getEpochChangeCount() {
    return runtimeVersionChangeCount.get();
  }

  // ======================== Leader Activation ========================

  /**
   * Activates or deactivates this queue. Only the preferred-writer (leader) node's queue should be
   * active. Inactive queues skip prefetching and return null on poll.
   */
  public void setActive(final boolean active) {
    synchronized (runtimeActivationLock) {
      setActiveUnderRuntimeLock(active);
    }
  }

  private void setActiveUnderRuntimeLock(final boolean active) {
    PendingSeekRequest seekRequestToFail = null;
    if (!active) {
      pendingRuntimeRecoveryError.set(null);
    }
    if (this.isActive != active) {
      if (active) {
        this.isActive = true;
        subscriptionMemoryHandle.setActive(true);
        unblockRealtimeAdmission();
      } else {
        // Fence admission before waiting for the write lock so no new realtime reference can race
        // with the lifecycle cleanup below.
        pendingActiveRuntimeRefresh.set(null);
        this.isActive = false;
        subscriptionMemoryHandle.setActive(false);
        blockRealtimeAdmission(SubscriptionQueueRejectionReason.INACTIVE_OR_CLOSED);
        acquireWriteLock();
        try {
          seekRequestToFail = pendingSeekRequest;
          pendingSeekRequest = null;
          seekGeneration.incrementAndGet();

          prefetchingQueue.forEach(event -> cleanUpEvent(event, true));
          prefetchingQueue.clear();
          inFlightEvents.values().forEach(event -> cleanUpEvent(event, true));
          inFlightEvents.clear();
          commitManager.clearTransientInFlightState(
              consumerGroupId, topicName, consensusGroupId, transientCommitOwnerToken);
          discardRetainedEventMemory();

          pendingEntries.clear();
          discardRealtimeEntries();
          discardBatch(lingerBatch);
          reconcileRetainedTabletMemoryAfterCleanup();
          writerStates.clear();
          clearRecoveryWriterProgress();
          materializedProgressByWriter.clear();
          retiredLeaderOnlyWriterLocalSeq.clear();
          resetBatchWriterProgress();

          memoryBlockedEntryBytes = -1L;
          prefetchInitialized = false;
          observedSeekGeneration = seekGeneration.get();
          pendingWalGapRetryRequested = false;
          walGapWaitStartTimeMs = 0L;
          lastWalGapWaitLogTimeMs = 0L;
          pendingSubscriptionWalResetSearchIndex = Long.MIN_VALUE;
          pendingSubscriptionWalResetGeneration = Long.MIN_VALUE;
          closeSubscriptionWALIterator();
        } finally {
          releaseWriteLock();
        }
      }
    }
    LOGGER.info(
        DataNodePipeMessages.PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_ISACTIVE_SET_TO_REGION_EC0AD7BA,
        this,
        active,
        consensusGroupId);
    if (Objects.nonNull(seekRequestToFail)) {
      seekRequestToFail.fail(
          new IllegalStateException(
              String.format(
                  DataNodePipeMessages
                      .PIPE_EXCEPTION_CONSENSUSPREFETCHINGQUEUE_S_RUNTIME_STOPPED_BEFORE_SEEK_7BCB4F4B,
                  this,
                  seekRequestToFail.seekReason)));
    }
    if (active) {
      requestPrefetch();
    }
  }

  public boolean isActive() {
    return isActive;
  }

  public long getActiveStatus() {
    return isActive ? 1L : 0L;
  }

  public long getActiveWriterCount() {
    return activeWriterNodeIds.size();
  }

  public long getInitializedStatus() {
    return prefetchInitialized ? 1L : 0L;
  }

  public long getRawWalGap() {
    final long currentSearchIndex = consensusReqReader.getCurrentSearchIndex();
    final long nextSearchIndex = nextExpectedSearchIndex.get();
    return currentSearchIndex >= nextSearchIndex && currentSearchIndex > 0
        ? currentSearchIndex - nextSearchIndex + 1
        : 0L;
  }

  public long getRemainingEventCount() {
    return 0L
        + prefetchingQueue.size()
        + inFlightEvents.size()
        + pendingEntries.size()
        + getRealtimeBufferedEntryCount()
        + lingerBatch.getReplayEntryCount();
  }

  public long getLastPollTimeMs() {
    return lastPollTimeMs;
  }

  public long getLastProgressTimeMs() {
    return lastProgressTimeMs;
  }

  public long getLastDeliveryIntervalMs() {
    return timeTracker.getLastDeliveryIntervalMs();
  }

  public long getMaxDeliveryIntervalMs() {
    return timeTracker.getMaxDeliveryIntervalMs();
  }

  public long getDeliveryIdleTimeMs() {
    return timeTracker.getDeliveryIdleTimeMs();
  }

  public long getPrefetchDurationMs() {
    return timeTracker.getPrefetchDurationMs();
  }

  public long getMaxPrefetchDurationMs() {
    return timeTracker.getMaxPrefetchDurationMs();
  }

  public long getPrefetchIdleTimeMs() {
    return timeTracker.getPrefetchIdleTimeMs();
  }

  /** Returns 0=uninitialized, 1=inactive, 2=caught up, 3=catching up, 4=stalled. */
  public long getProgressStatus() {
    switch (getProgressStatusName()) {
      case SubscriptionProgressSnapshot.STATUS_INACTIVE:
        return 1L;
      case SubscriptionProgressSnapshot.STATUS_CAUGHT_UP:
        return 2L;
      case SubscriptionProgressSnapshot.STATUS_CATCHING_UP:
        return 3L;
      case SubscriptionProgressSnapshot.STATUS_STALLED:
        return 4L;
      default:
        return 0L;
    }
  }

  public String getProgressStatusName() {
    if (!prefetchInitialized) {
      return SubscriptionProgressSnapshot.STATUS_UNINITIALIZED;
    }
    if (!isActive) {
      return SubscriptionProgressSnapshot.STATUS_INACTIVE;
    }
    if (getLag() <= 0L) {
      return SubscriptionProgressSnapshot.STATUS_CAUGHT_UP;
    }
    final long stalledTimeoutMs =
        SubscriptionConfig.getInstance().getSubscriptionConsensusConsumerEvictionTimeoutMs();
    final long progressReferenceTimeMs =
        lastProgressTimeMs > 0L ? lastProgressTimeMs : lastPollTimeMs;
    if (progressReferenceTimeMs > 0L
        && stalledTimeoutMs > 0L
        && System.currentTimeMillis() - progressReferenceTimeMs >= stalledTimeoutMs) {
      return SubscriptionProgressSnapshot.STATUS_STALLED;
    }
    return SubscriptionProgressSnapshot.STATUS_CATCHING_UP;
  }

  public SubscriptionProgressSnapshot getProgressSnapshot() {
    final long currentWalSearchIndex = consensusReqReader.getCurrentSearchIndex();
    final long nextReadSearchIndex = nextExpectedSearchIndex.get();
    return new SubscriptionProgressSnapshot(
        IoTDBDescriptor.getInstance().getConfig().getDataNodeId(),
        consumerGroupId,
        topicName,
        consensusGroupIdString,
        isActive,
        prefetchInitialized,
        currentWalSearchIndex,
        nextReadSearchIndex,
        getRawWalGap(),
        getLag(),
        prefetchingQueue.size(),
        inFlightEvents.size(),
        pendingEntries.size(),
        getRealtimeBufferedEntryCount(),
        lingerBatch.getEntryCount(),
        lastPollTimeMs,
        lastProgressTimeMs,
        lastConsumerId,
        seekGeneration.get(),
        walGapSkippedEntries.get(),
        runtimeVersionChangeCount.get(),
        maxObservedTimestamp,
        getProgressStatusName());
  }

  public void setActiveWriterNodeIds(final Set<Integer> activeWriterNodeIds) {
    synchronized (runtimeWriterStateLock) {
      updateRuntimeActiveWritersUnderLock(
          Collections.unmodifiableSet(
              new LinkedHashSet<>(Objects.requireNonNull(activeWriterNodeIds))));
      refreshEffectiveActiveWriterNodeIds();
    }
    LOGGER.info(
        DataNodePipeMessages
            .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_RUNTIMEACTIVEWRITERNODEIDS_EFFECTIVEACTIVEWRITERNODEIDS_246519D2,
        this,
        this.runtimeActiveWriterNodeIds,
        this.activeWriterNodeIds,
        consensusGroupId,
        orderMode,
        preferredWriterNodeId);
    requestPrefetch();
  }

  private void updateRuntimeActiveWritersUnderLock(final Set<Integer> writerNodeIds) {
    runtimeActiveWriterNodeIds = writerNodeIds;
    handoffWriterNodeIds.retainAll(writerNodeIds);
  }

  private void refreshEffectiveActiveWriterNodeIds() {
    final LinkedHashSet<Integer> effectiveWriterNodeIds = new LinkedHashSet<>();
    switch (orderMode) {
      case TopicConstant.ORDER_MODE_MULTI_WRITER_VALUE:
        effectiveWriterNodeIds.addAll(runtimeActiveWriterNodeIds);
        if (effectiveWriterNodeIds.isEmpty() && preferredWriterNodeId >= 0) {
          effectiveWriterNodeIds.add(preferredWriterNodeId);
        }
        break;
      case TopicConstant.ORDER_MODE_PER_WRITER_VALUE:
        if (preferredWriterNodeId >= 0) {
          effectiveWriterNodeIds.add(preferredWriterNodeId);
        }
        break;
      case TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE:
      default:
        if (preferredWriterNodeId >= 0) {
          effectiveWriterNodeIds.add(preferredWriterNodeId);
        }
        for (final int writerNodeId : handoffWriterNodeIds) {
          if (runtimeActiveWriterNodeIds.contains(writerNodeId)) {
            effectiveWriterNodeIds.add(writerNodeId);
          }
        }
        break;
    }
    if (!activeWriterNodeIds.equals(effectiveWriterNodeIds)) {
      this.activeWriterNodeIds = Collections.unmodifiableSet(effectiveWriterNodeIds);
    }
  }

  public void setPreferredWriterNodeId(final int preferredWriterNodeId) {
    synchronized (runtimeWriterStateLock) {
      updatePreferredWriterUnderLock(preferredWriterNodeId);
      refreshEffectiveActiveWriterNodeIds();
    }
    LOGGER.info(
        DataNodePipeMessages
            .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_PREFERREDWRITERNODEID_SET_TO_EFFECTIVEACTIVEWRITERNODEIDS_B08E8180,
        this,
        this.preferredWriterNodeId,
        this.activeWriterNodeIds,
        consensusGroupId,
        orderMode);
    requestPrefetch();
  }

  private void updatePreferredWriterUnderLock(final int writerNodeId) {
    if (preferredWriterNodeId != writerNodeId) {
      if (preferredWriterNodeId >= 0) {
        handoffWriterNodeIds.add(preferredWriterNodeId);
      }
      handoffWriterNodeIds.remove(writerNodeId);
      preferredWriterNodeId = writerNodeId;
    }
  }

  public Set<Integer> getActiveWriterNodeIds() {
    return activeWriterNodeIds;
  }

  public void setOrderMode(final String orderMode) {
    final String normalizedOrderMode = TopicConfig.normalizeOrderMode(orderMode);
    synchronized (runtimeWriterStateLock) {
      if (Objects.equals(this.orderMode, normalizedOrderMode)) {
        return;
      }
      this.orderMode = normalizedOrderMode;
      if (!TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE.equals(normalizedOrderMode)) {
        retiredLeaderOnlyWriterLocalSeq.clear();
      }
      refreshEffectiveActiveWriterNodeIds();
    }
    LOGGER.info(
        DataNodePipeMessages
            .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_ORDERMODE_SET_TO_EFFECTIVEACTIVEWRITERNODEIDS_CDD3C86E,
        this,
        this.orderMode,
        this.activeWriterNodeIds,
        consensusGroupId,
        preferredWriterNodeId,
        runtimeActiveWriterNodeIds);
    requestPrefetch();
  }

  public String getOrderMode() {
    return orderMode;
  }

  private boolean isWriterRuntimeActive(final int writerNodeId) {
    return isWriterRuntimeActive(activeWriterNodeIds, writerNodeId);
  }

  private boolean isLeaderOnlyHandoffWriter(final int writerNodeId) {
    synchronized (runtimeWriterStateLock) {
      return TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE.equals(orderMode)
          && writerNodeId != preferredWriterNodeId
          && handoffWriterNodeIds.contains(writerNodeId)
          && runtimeActiveWriterNodeIds.contains(writerNodeId);
    }
  }

  private boolean retireLeaderOnlyHandoffWriter(final int writerNodeId) {
    synchronized (runtimeWriterStateLock) {
      if (!TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE.equals(orderMode)
          || writerNodeId == preferredWriterNodeId
          || !handoffWriterNodeIds.remove(writerNodeId)) {
        return false;
      }
      refreshEffectiveActiveWriterNodeIds();
      return true;
    }
  }

  private static boolean isWriterRuntimeActive(
      final Set<Integer> writerNodeIds, final int writerNodeId) {
    return writerNodeIds.isEmpty() || writerNodeIds.contains(writerNodeId);
  }

  public void applyRuntimeState(final ConsensusRegionRuntimeState runtimeState) {
    Objects.requireNonNull(runtimeState, DataNodeMiscMessages.EXCEPTION_RUNTIMESTATE_D4D018BA);
    synchronized (runtimeActivationLock) {
      final boolean shouldRefreshActiveProgress =
          isActive
              && runtimeState.isActive()
              && runtimeState.getRuntimeVersion() > runtimeVersion
              && commitManager.isConfigNodeProgressAvailable(
                  consumerGroupId, topicName, consensusGroupId);
      this.runtimeVersion = runtimeState.getRuntimeVersion();
      runtimeVersionChangeCount.incrementAndGet();
      LOGGER.info(
          DataNodePipeMessages.PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_APPLIED_RUNTIMEVERSION_36E05B80,
          this,
          runtimeState.getRuntimeVersion());
      synchronized (runtimeWriterStateLock) {
        updatePreferredWriterUnderLock(runtimeState.getPreferredWriterNodeId());
        updateRuntimeActiveWritersUnderLock(runtimeState.getActiveWriterNodeIds());
        refreshEffectiveActiveWriterNodeIds();
      }
      // Only the local activation flag controls delivery. Active writer IDs may also include
      // followers that participate in ordering and watermark coordination.
      if (runtimeState.isActive() && !isActive) {
        pendingActivationRuntimeState = runtimeState;
        pendingActivationRetryAfterNanos = 0L;
        pendingActivationRetryDelayNanos = INITIAL_RUNTIME_REFRESH_RETRY_DELAY_NANOS;
        pendingActivationWalRolled = false;
        if (!tryActivatePendingRuntimeState()) {
          requestPrefetch();
        }
      } else {
        pendingActivationRuntimeState = null;
        pendingActivationRetryAfterNanos = 0L;
        pendingActivationRetryDelayNanos = INITIAL_RUNTIME_REFRESH_RETRY_DELAY_NANOS;
        pendingActivationWalRolled = false;
        setActiveUnderRuntimeLock(runtimeState.isActive());
        if (shouldRefreshActiveProgress) {
          pendingActiveRuntimeRefresh.set(new ActiveRuntimeRefresh(seekGeneration.get()));
        }
        requestActiveRuntimeRefresh();
      }
      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_CONSENSUSPREFETCHINGQUEUE_APPLIED_RUNTIMESTATE_PREFERREDWRITERNODEID_D845E9D6,
          this,
          runtimeState,
          runtimeState.getPreferredWriterNodeId());
    }
  }

  private boolean retryPendingRuntimeActivation() {
    if (Objects.isNull(pendingActivationRuntimeState)) {
      return true;
    }
    if (pendingActivationRetryAfterNanos != 0L
        && System.nanoTime() - pendingActivationRetryAfterNanos < 0L) {
      return false;
    }
    return !isClosed && !closeRequested && tryActivatePendingRuntimeState();
  }

  private boolean tryActivatePendingRuntimeState() {
    synchronized (runtimeActivationLock) {
      if (Objects.isNull(pendingActivationRuntimeState)) {
        return true;
      }
      final long activationSeekGeneration;
      final ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult queryResult;
      synchronized (this) {
        // Wait for an already submitted user seek to finish before capturing the activation
        // snapshot. A later user seek is detected again when the resolved lookup is submitted.
        activationSeekGeneration = seekGeneration.get();
        queryResult =
            commitManager.refreshAuthoritativeProgress(
                consumerGroupId, topicName, consensusGroupId);
      }
      if (!queryResult.isAvailable()) {
        deferPendingRuntimeActivationRetry();
        return false;
      }

      final RegionProgress authoritativeProgress = queryResult.getRegionProgress();
      if (prefetchInitialized) {
        if (authoritativeProgress.getWriterPositions().isEmpty()) {
          seekToBeginning(false, activationSeekGeneration);
        } else if (consensusReqReader instanceof WALNode) {
          if (!pendingActivationWalRolled) {
            ((WALNode) consensusReqReader).rollWALFile();
            pendingActivationWalRolled = true;
          }
          final ReplayLocateDecision replayTarget =
              locateReplayStartForRegionProgress(authoritativeProgress, true);
          if (seekGeneration.get() != activationSeekGeneration) {
            pendingActivationRuntimeState = null;
            pendingActivationRetryAfterNanos = 0L;
            pendingActivationRetryDelayNanos = INITIAL_RUNTIME_REFRESH_RETRY_DELAY_NANOS;
            pendingActivationWalRolled = false;
            pendingRuntimeRecoveryError.set(null);
            setActiveUnderRuntimeLock(true);
            return true;
          }
          switch (replayTarget.getStatus()) {
            case RETRY_LATER:
              deferPendingRuntimeActivationRetry();
              return false;
            case LOCATE_MISS:
              pendingRuntimeRecoveryError.set(
                  String.format(
                      DataNodePipeMessages
                          .PIPE_EXCEPTION_CONSENSUSPREFETCHINGQUEUE_S_CANNOT_SEEKAFTERREGIONPROGRESS_48A500C3,
                      this,
                      authoritativeProgress,
                      replayTarget.getDetail()));
              pendingActivationRuntimeState = null;
              return false;
            case FOUND:
            case AT_END:
              seekToResolvedPosition(
                  replayTarget.getStartSearchIndex(),
                  replayTarget.getRecoveryRegionProgress(),
                  "regionProgressAfter",
                  false,
                  activationSeekGeneration);
              break;
          }
        } else {
          seekAfterRegionProgress(authoritativeProgress, false, activationSeekGeneration);
        }
      }
      pendingActivationRuntimeState = null;
      pendingActivationRetryAfterNanos = 0L;
      pendingActivationRetryDelayNanos = INITIAL_RUNTIME_REFRESH_RETRY_DELAY_NANOS;
      pendingActivationWalRolled = false;
      pendingRuntimeRecoveryError.set(null);
      setActiveUnderRuntimeLock(true);
      return true;
    }
  }

  private void deferPendingRuntimeActivationRetry() {
    final long delayNanos = pendingActivationRetryDelayNanos;
    pendingActivationRetryAfterNanos = System.nanoTime() + delayNanos;
    pendingActivationRetryDelayNanos =
        Math.min(delayNanos * 2L, MAX_RUNTIME_REFRESH_RETRY_DELAY_NANOS);
  }

  private void requestActiveRuntimeRefresh() {
    final ActiveRuntimeRefresh refresh = pendingActiveRuntimeRefresh.get();
    if (Objects.isNull(refresh)
        || refresh.locateFailed
        || !refresh.isRetryReady()
        || isClosed
        || closeRequested) {
      return;
    }
    final ConsensusSubscriptionPrefetchExecutor inFlightExecutor =
        activeRuntimeRefreshExecutor.get();
    // A stopped executor may have discarded a queued refresh before it ran.
    if (Objects.nonNull(inFlightExecutor) && !inFlightExecutor.isShutdown()) {
      return;
    }
    final ConsensusSubscriptionPrefetchExecutor executor = currentPrefetchExecutor();
    if (Objects.isNull(executor)
        || !activeRuntimeRefreshExecutor.compareAndSet(inFlightExecutor, executor)) {
      return;
    }
    if (!executor.submitProgressQuery(
        () -> {
          try {
            refreshActiveRuntimeProgress(refresh, executor);
          } finally {
            activeRuntimeRefreshExecutor.compareAndSet(executor, null);
          }
        })) {
      activeRuntimeRefreshExecutor.compareAndSet(executor, null);
    }
  }

  private boolean isActiveRuntimeRefreshCurrent(final ActiveRuntimeRefresh refresh) {
    if (pendingActiveRuntimeRefresh.get() != refresh) {
      return false;
    }
    final PendingSeekRequest seek = pendingSeekRequest;
    if (!isActive
        || isClosed
        || closeRequested
        || seekGeneration.get() != refresh.seekGeneration
        || (Objects.nonNull(seek) && seek.explicitSeek)
        || commitManager.isExplicitSeekReset(consumerGroupId, topicName, consensusGroupId)) {
      pendingActiveRuntimeRefresh.compareAndSet(refresh, null);
      return false;
    }
    return true;
  }

  private void refreshActiveRuntimeProgress(
      final ActiveRuntimeRefresh refresh, final ConsensusSubscriptionPrefetchExecutor executor) {
    if (executor.isShutdown() || !isActiveRuntimeRefreshCurrent(refresh)) {
      return;
    }
    final ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult fetchedProgress =
        commitManager.queryAuthoritativeProgress(consumerGroupId, topicName, consensusGroupId);
    if (fetchedProgress.getAvailability()
        == ConsensusSubscriptionCommitManager.ConfigNodeProgressAvailability.UNAVAILABLE) {
      refresh.deferRetry();
      return;
    }
    if (!fetchedProgress.isAvailable()) {
      pendingActiveRuntimeRefresh.compareAndSet(refresh, null);
      return;
    }
    final RegionProgress authoritativeProgress = fetchedProgress.getRegionProgress();
    final RegionProgress localProgress =
        commitManager.getCommittedRegionProgress(consumerGroupId, topicName, consensusGroupId);
    if (isProgressAtLeast(localProgress, authoritativeProgress)) {
      pendingActiveRuntimeRefresh.compareAndSet(refresh, null);
      pendingRuntimeRecoveryError.set(null);
      return;
    }
    if (!prefetchInitialized) {
      synchronized (runtimeActivationLock) {
        acquireWriteLock();
        try {
          if (executor.isShutdown() || !isActiveRuntimeRefreshCurrent(refresh)) {
            return;
          }
          if (!prefetchInitialized) {
            commitManager.refreshAuthoritativeProgress(
                consumerGroupId, topicName, consensusGroupId, fetchedProgress);
            pendingActiveRuntimeRefresh.compareAndSet(refresh, null);
            pendingRuntimeRecoveryError.set(null);
            return;
          }
        } finally {
          releaseWriteLock();
        }
      }
    }

    if (executor.isShutdown() || !isActiveRuntimeRefreshCurrent(refresh)) {
      return;
    }
    final RegionProgress replayProgress =
        mergeRecoveryRegionProgress(localProgress, authoritativeProgress);
    final boolean hasWal = consensusReqReader instanceof WALNode;
    final ReplayLocateDecision target =
        hasWal
            ? locateReplayStartForActiveRuntimeRefresh(refresh, replayProgress)
            : ReplayLocateDecision.atEnd(
                nextSearchIndexAfterCurrent(), computeTailRegionProgress(), "");
    switch (target.getStatus()) {
      case RETRY_LATER:
        refresh.deferRetry();
        return;
      case LOCATE_MISS:
        synchronized (runtimeActivationLock) {
          if (isActiveRuntimeRefreshCurrent(refresh)) {
            refresh.locateFailed = true;
            final String recoveryError =
                String.format(
                    DataNodePipeMessages
                        .PIPE_EXCEPTION_CONSENSUSPREFETCHINGQUEUE_S_CANNOT_SEEKAFTERREGIONPROGRESS_48A500C3,
                    this,
                    replayProgress,
                    target.getDetail());
            pendingRuntimeRecoveryError.set(recoveryError);
            pendingActiveRuntimeRefresh.compareAndSet(refresh, null);
            LOGGER.warn(recoveryError);
          }
        }
        return;
      case FOUND:
      case AT_END:
        break;
    }
    final ConsensusPrefetchSubtask subtask = ensurePrefetchSubtaskBound();
    if (Objects.isNull(subtask)) {
      return;
    }
    synchronized (runtimeActivationLock) {
      acquireWriteLock();
      try {
        if (executor.isShutdown()
            || subtask.isClosed()
            || !isActiveRuntimeRefreshCurrent(refresh)
            || Objects.nonNull(pendingSeekRequest)) {
          return;
        }
        // ACKs may have caught up while the lookup was running.
        if (!isProgressAtLeast(
            commitManager.getCommittedRegionProgress(consumerGroupId, topicName, consensusGroupId),
            authoritativeProgress)) {
          enqueueResolvedSeekUnderWriteLock(
              target.getStartSearchIndex(),
              target.getRecoveryRegionProgress(),
              hasWal ? "regionProgressAfter" : "end",
              false);
        }
        pendingActiveRuntimeRefresh.compareAndSet(refresh, null);
        pendingRuntimeRecoveryError.set(null);
      } finally {
        releaseWriteLock();
      }
    }
    subtask.requestWakeupNow();
  }

  private ReplayLocateDecision locateReplayStartForActiveRuntimeRefresh(
      final ActiveRuntimeRefresh refresh, final RegionProgress replayProgress) {
    if (!refresh.walRolled) {
      ((WALNode) consensusReqReader).rollWALFile();
      refresh.walRolled = true;
    }
    return locateReplayStartForRegionProgress(replayProgress, true);
  }

  public String getPrefetchingQueueId() {
    return consumerGroupId + "_" + topicName;
  }

  public long getSubscriptionUncommittedEventCount() {
    return inFlightEvents.size();
  }

  public long getRetainedTabletBytes() {
    return retainedTabletBytes.get();
  }

  public long getRetainedRequestBytes() {
    return pendingEntries.getRetainedRequestBytes() + orderedRequestBytes.get();
  }

  public long getSubscriptionMemoryLimitInBytes() {
    return subscriptionMemoryManager.getTotalMemorySizeInBytes();
  }

  public long getSubscriptionMemoryUsedInBytes() {
    return subscriptionMemoryHandle.getUsedMemorySizeInBytes();
  }

  public long getSubscriptionMemoryQuotaInBytes() {
    return subscriptionMemoryHandle.getMemoryQuotaInBytes();
  }

  public long getSubscriptionMemoryMaximumInBytes() {
    return subscriptionMemoryHandle.getMaximumMemorySizeInBytes();
  }

  public long getRealtimeAdmissionRejectionCount() {
    return realtimeAdmissionRejectionCount.get();
  }

  public long getRealtimeAdmissionRejectionCount(
      final SubscriptionQueueRejectionReason rejectionReason) {
    return realtimeAdmissionRejectionsByReason.get(rejectionReason.ordinal());
  }

  public long getSubscriptionMemoryRejectionCount() {
    return subscriptionMemoryRejectionCount.get();
  }

  public long getOversizedEntryRejectionCount() {
    return oversizedEntryRejectionCount.get();
  }

  public String getLastAdmissionRejectionCode() {
    return lastRejectionReason.get().getCode();
  }

  /** Exposes the current seek generation for runtime tests and metrics. */
  public long getCurrentSeekGeneration() {
    return seekGeneration.get();
  }

  public int getPrefetchedEventCount() {
    return prefetchingQueue.size();
  }

  public int getPendingEventCount() {
    return pendingEntries.size();
  }

  public long getCurrentReadSearchIndex() {
    return nextExpectedSearchIndex.get();
  }

  public long getCurrentWalSearchIndex() {
    return consensusReqReader.getCurrentSearchIndex();
  }

  public long getPendingPathAcceptedEntries() {
    return pendingPathAcceptedEntries.get();
  }

  public long getWalPathAcceptedEntries() {
    return walPathAcceptedEntries.get();
  }

  public String getConsumerGroupId() {
    return consumerGroupId;
  }

  public String getTopicName() {
    return topicName;
  }

  public ConsensusGroupId getConsensusGroupId() {
    return consensusGroupId;
  }

  /**
   * Returns the queue-local lag used by metrics.
   *
   * <p>Entries in the materialized lifecycle stages have already advanced the WAL cursor. Pending
   * entries have not, so they overlap with the raw WAL search-index gap. Taking the maximum for the
   * unmaterialized part avoids double-counting that overlap while still exposing a large unread WAL
   * backlog instead of collapsing it to one unit.
   */
  public long getLag() {
    final long materializedLag =
        (long) prefetchingQueue.size()
            + inFlightEvents.size()
            + getRealtimeBufferedEntryCount()
            + lingerBatch.getReplayEntryCount();
    final long unmaterializedLag = Math.max((long) pendingEntries.size(), getRawWalGap());
    return materializedLag + unmaterializedLag;
  }

  // ======================== Stringify ========================

  public Map<String, String> coreReportMessage() {
    final Map<String, String> result = new HashMap<>();
    result.put("consumerGroupId", consumerGroupId);
    result.put("topicName", topicName);
    result.put("consensusGroupId", consensusGroupIdString);
    result.put("currentReadSearchIndex", String.valueOf(nextExpectedSearchIndex.get()));
    result.put("prefetchingQueueSize", String.valueOf(prefetchingQueue.size()));
    result.put("inFlightEventsSize", String.valueOf(inFlightEvents.size()));
    result.put("pendingEntriesSize", String.valueOf(pendingEntries.size()));
    result.put("retainedRequestBytes", String.valueOf(getRetainedRequestBytes()));
    result.put("retainedTabletBytes", String.valueOf(retainedTabletBytes.get()));
    result.put("memoryBlockedEntryBytes", String.valueOf(memoryBlockedEntryBytes));
    result.put(
        "dataNodeSubscriptionMemoryUsedInBytes",
        String.valueOf(subscriptionMemoryManager.getUsedMemorySizeInBytes()));
    result.put(
        "subscriptionMemoryOvercommitBytes",
        String.valueOf(subscriptionMemoryManager.getOvercommitSizeInBytes()));
    result.put(
        "subscriptionMemoryOversizedEntryCount",
        String.valueOf(subscriptionMemoryManager.getOversizedEntryCount()));
    result.put("lastDeliveryIntervalMs", String.valueOf(getLastDeliveryIntervalMs()));
    result.put("maxDeliveryIntervalMs", String.valueOf(getMaxDeliveryIntervalMs()));
    result.put("deliveryIdleTimeMs", String.valueOf(getDeliveryIdleTimeMs()));
    result.put("prefetchDurationMs", String.valueOf(getPrefetchDurationMs()));
    result.put("lastPrefetchDurationMs", String.valueOf(lastPrefetchDurationMs));
    result.put("lastPrefetchResult", String.valueOf(lastPrefetchResult));
    result.put("walReplayState", walReplayState);
    result.put("maxPrefetchDurationMs", String.valueOf(getMaxPrefetchDurationMs()));
    result.put("prefetchIdleTimeMs", String.valueOf(getPrefetchIdleTimeMs()));
    result.put("realtimeAdmissionBlocked", String.valueOf(realtimeAdmissionBlocked.get()));
    result.put(
        "subscriptionMemoryLimitInBytes",
        String.valueOf(subscriptionMemoryManager.getTotalMemorySizeInBytes()));
    result.put("subscriptionMemoryUsedInBytes", String.valueOf(getSubscriptionMemoryUsedInBytes()));
    result.put(
        "subscriptionMemoryQuotaInBytes", String.valueOf(getSubscriptionMemoryQuotaInBytes()));
    result.put(
        "subscriptionMemoryMaximumInBytes", String.valueOf(getSubscriptionMemoryMaximumInBytes()));
    result.put(
        "realtimeAdmissionRejectionCount", String.valueOf(getRealtimeAdmissionRejectionCount()));
    result.put(
        "subscriptionMemoryRejectionCount", String.valueOf(getSubscriptionMemoryRejectionCount()));
    result.put("oversizedEntryRejectionCount", String.valueOf(getOversizedEntryRejectionCount()));
    result.put("lastAdmissionRejectionCode", getLastAdmissionRejectionCode());
    result.put("pendingPathAcceptedEntries", String.valueOf(getPendingPathAcceptedEntries()));
    result.put("walPathAcceptedEntries", String.valueOf(getWalPathAcceptedEntries()));
    result.put("seekGeneration", String.valueOf(seekGeneration.get()));
    result.put("walGapSkippedEntries", String.valueOf(walGapSkippedEntries.get()));
    result.put("unreadableWalFileCount", String.valueOf(getUnreadableWalFileCount()));
    result.put("unreadableWalEntryCount", String.valueOf(getUnreadableWalEntryCount()));
    result.put("bufferedRealtimeEntryCount", String.valueOf(getRealtimeBufferedEntryCount()));
    result.put("lag", String.valueOf(getLag()));
    result.put("isClosed", String.valueOf(isClosed));
    result.put("isActive", String.valueOf(isActive));
    result.put("orderMode", orderMode);
    result.put("preferredWriterNodeId", String.valueOf(preferredWriterNodeId));
    result.put("activeWriterCount", String.valueOf(activeWriterNodeIds.size()));
    result.put("runtimeActiveWriterCount", String.valueOf(runtimeActiveWriterNodeIds.size()));
    result.put("recoveryWriterCount", String.valueOf(recoveryWriterProgressByWriter.size()));
    result.put("writerStateCount", String.valueOf(writerStates.size()));
    result.put("realtimeWriterCount", String.valueOf(realtimeEntriesByWriter.size()));
    return result;
  }

  @Override
  public String toString() {
    return "ConsensusPrefetchingQueue" + coreReportMessage();
  }

  // ======================== Inner Classes ========================

  private static final class InFlightEventKey {
    private final String consumerId;
    private final SubscriptionCommitContext commitContext;

    private InFlightEventKey(
        final String consumerId, final SubscriptionCommitContext commitContext) {
      this.consumerId = consumerId;
      this.commitContext = commitContext;
    }

    @Override
    public boolean equals(final Object obj) {
      if (this == obj) {
        return true;
      }
      if (!(obj instanceof InFlightEventKey)) {
        return false;
      }
      final InFlightEventKey that = (InFlightEventKey) obj;
      return Objects.equals(consumerId, that.consumerId)
          && Objects.equals(commitContext, that.commitContext);
    }

    @Override
    public int hashCode() {
      return Objects.hash(consumerId, commitContext);
    }
  }

  private interface WriterBufferedEntry {
    List<Tablet> getTablets();

    long getEstimatedBytes();

    long getPhysicalTime();

    int getWriterNodeId();

    long getLocalSeq();

    long getSearchIndex();

    ConsensusLogToTabletConverter getReplayConverter();

    OrderingKey getOrderingKey();
  }

  private static final class DeliveryBatchState {

    private final List<Tablet> tablets = new ArrayList<>();
    private final List<WriterBufferedEntry> entries = new ArrayList<>();
    private final ByteArrayOutputStream replayPositions = new ByteArrayOutputStream();
    private long previousSearchIndex;
    private long previousPhysicalTime;
    private long previousLocalSeq;
    private long minimumSearchIndex;
    private boolean hasNonLocalEntry;
    private boolean replayEligible;
    private ConsensusLogToTabletConverter replayConverter;
    private long startSearchIndex;
    private long endSearchIndex;
    private long estimatedBytes;
    private long firstTabletTimeMs;
    private long physicalTime;
    private int writerNodeId;
    private long lastLocalSeq;
    private volatile int entryCount;
    private volatile int replayEntryCount;

    private DeliveryBatchState() {
      reset();
    }

    private boolean isEmpty() {
      return tablets.isEmpty();
    }

    private int getEntryCount() {
      return entryCount;
    }

    private int getReplayEntryCount() {
      return replayEntryCount;
    }

    private void append(
        final WriterBufferedEntry entry,
        final long entryEstimatedBytes,
        final boolean trackLingerTime) {
      if (tablets.isEmpty()) {
        if (trackLingerTime) {
          firstTabletTimeMs = System.currentTimeMillis();
        }
        writerNodeId = entry.getWriterNodeId();
        replayConverter = entry.getReplayConverter();
      }
      if (entry.getSearchIndex() >= 0) {
        if (startSearchIndex < 0) {
          startSearchIndex = entry.getSearchIndex();
        }
        endSearchIndex = entry.getSearchIndex();
      }
      if (!entry.getTablets().isEmpty()) {
        tablets.addAll(entry.getTablets());
        DeliveryBatchRecord.writeDelta(
            replayPositions, entry.getSearchIndex() - previousSearchIndex);
        DeliveryBatchRecord.writeDelta(
            replayPositions, entry.getPhysicalTime() - previousPhysicalTime);
        DeliveryBatchRecord.writeDelta(replayPositions, entry.getLocalSeq() - previousLocalSeq);
        previousSearchIndex = entry.getSearchIndex();
        previousPhysicalTime = entry.getPhysicalTime();
        previousLocalSeq = entry.getLocalSeq();
        minimumSearchIndex = Math.min(minimumSearchIndex, entry.getSearchIndex());
        hasNonLocalEntry |= entry.getSearchIndex() < 0;
        replayEligible &=
            entry.getPhysicalTime() >= 0
                && entry.getLocalSeq() >= 0
                && entry.getWriterNodeId() >= 0;
        replayEntryCount++;
      }
      // Collapse consecutive trailing filtered-empty entries in place so long empty runs do not
      // grow entries unboundedly while still preserving the latest empty progress boundary if a
      // runtime single-to-multi-writer transition returns lingering entries to the merge.
      if (entry.getTablets().isEmpty()
          && !entries.isEmpty()
          && entries.get(entries.size() - 1).getTablets().isEmpty()) {
        entries.set(entries.size() - 1, entry);
      } else {
        entries.add(entry);
      }
      estimatedBytes += entryEstimatedBytes;
      physicalTime = entry.getPhysicalTime();
      lastLocalSeq = entry.getLocalSeq();
      writerNodeId = entry.getWriterNodeId();
      entryCount++;
    }

    private DeliveryBatchRecord createDeliveryRecord(
        final ConsensusLogToTabletConverter converter) {
      if (!replayEligible || replayEntryCount == 0) {
        return null;
      }
      return new DeliveryBatchRecord(
          replayPositions.toByteArray(),
          replayEntryCount,
          hasNonLocalEntry ? Long.MIN_VALUE : minimumSearchIndex,
          tablets.size(),
          estimatedBytes,
          converter.getDatabaseName(),
          Objects.nonNull(replayConverter) ? replayConverter : converter);
    }

    private void reset() {
      tablets.clear();
      entries.clear();
      replayPositions.reset();
      previousSearchIndex = 0L;
      previousPhysicalTime = 0L;
      previousLocalSeq = 0L;
      minimumSearchIndex = Long.MAX_VALUE;
      hasNonLocalEntry = false;
      replayEligible = true;
      replayConverter = null;
      startSearchIndex = -1L;
      endSearchIndex = -1L;
      estimatedBytes = 0L;
      firstTabletTimeMs = 0L;
      replayEntryCount = 0;
      physicalTime = 0L;
      lastLocalSeq = -1L;
      writerNodeId = -1;
      entryCount = 0;
    }
  }

  private static final class ReplayEntryPosition {
    private final long searchIndex;
    private final long physicalTime;
    private final long localSeq;

    private ReplayEntryPosition(
        final long searchIndex, final long physicalTime, final long localSeq) {
      this.searchIndex = searchIndex;
      this.physicalTime = physicalTime;
      this.localSeq = localSeq;
    }
  }

  private static final class DeliveryBatchRecord {
    // Delta + zigzag varints keep contiguous indices/sequences and timestamp deltas compact.
    // Positions are decoded only while materializing one memory-bounded batch for redelivery.
    private final byte[] positions;
    private final int entryCount;
    private final long minimumSearchIndex;
    private final int tabletCount;
    private final long estimatedBytes;
    private final String databaseName;
    private final ConsensusLogToTabletConverter converter;

    private DeliveryBatchRecord(
        final byte[] positions,
        final int entryCount,
        final long minimumSearchIndex,
        final int tabletCount,
        final long estimatedBytes,
        final String databaseName,
        final ConsensusLogToTabletConverter converter) {
      this.positions = positions;
      this.entryCount = entryCount;
      this.minimumSearchIndex = minimumSearchIndex;
      this.tabletCount = tabletCount;
      this.estimatedBytes = estimatedBytes;
      this.databaseName = databaseName;
      this.converter = converter;
    }

    private List<ReplayEntryPosition> decodePositions() {
      final ByteBuffer buffer = ByteBuffer.wrap(positions);
      final List<ReplayEntryPosition> result = new ArrayList<>(entryCount);
      long searchIndex = 0L;
      long physicalTime = 0L;
      long localSeq = 0L;
      for (int index = 0; index < entryCount; index++) {
        searchIndex += readDelta(buffer);
        physicalTime += readDelta(buffer);
        localSeq += readDelta(buffer);
        result.add(new ReplayEntryPosition(searchIndex, physicalTime, localSeq));
      }
      return result;
    }

    private static void writeDelta(final ByteArrayOutputStream stream, final long delta) {
      long encoded = (delta << 1) ^ (delta >> 63);
      while ((encoded & ~0x7FL) != 0L) {
        stream.write((int) (encoded & 0x7F) | 0x80);
        encoded >>>= 7;
      }
      stream.write((int) encoded);
    }

    private static long readDelta(final ByteBuffer buffer) {
      long encoded = 0L;
      int shift = 0;
      byte value;
      do {
        value = buffer.get();
        encoded |= (long) (value & 0x7F) << shift;
        shift += 7;
      } while (value < 0);
      return (encoded >>> 1) ^ -(encoded & 1L);
    }
  }

  private static final class WriterState {
    private long effectiveSafePt = 0L;
    private boolean closed = false;
  }

  private static final class PreparedEntry implements WriterBufferedEntry {
    private final List<Tablet> tablets;
    private final long estimatedBytes;
    private final long physicalTime;
    private final int writerNodeId;
    private final long localSeq;
    private final long searchIndex;
    private final ConsensusLogToTabletConverter replayConverter;

    private PreparedEntry(
        final List<Tablet> tablets,
        final long estimatedBytes,
        final long physicalTime,
        final int writerNodeId,
        final long localSeq,
        final long searchIndex) {
      this(tablets, estimatedBytes, physicalTime, writerNodeId, localSeq, searchIndex, null);
    }

    private PreparedEntry(
        final List<Tablet> tablets,
        final long estimatedBytes,
        final long physicalTime,
        final int writerNodeId,
        final long localSeq,
        final long searchIndex,
        final ConsensusLogToTabletConverter replayConverter) {
      this.tablets = tablets;
      this.estimatedBytes = estimatedBytes;
      this.physicalTime = physicalTime;
      this.writerNodeId = writerNodeId;
      this.localSeq = localSeq;
      this.searchIndex = searchIndex;
      this.replayConverter = replayConverter;
    }

    @Override
    public List<Tablet> getTablets() {
      return tablets;
    }

    @Override
    public long getEstimatedBytes() {
      return estimatedBytes;
    }

    @Override
    public long getPhysicalTime() {
      return physicalTime;
    }

    @Override
    public int getWriterNodeId() {
      return writerNodeId;
    }

    @Override
    public long getLocalSeq() {
      return localSeq;
    }

    @Override
    public long getSearchIndex() {
      return searchIndex;
    }

    @Override
    public ConsensusLogToTabletConverter getReplayConverter() {
      return replayConverter;
    }

    @Override
    public OrderingKey getOrderingKey() {
      return new OrderingKey(physicalTime, writerNodeId, localSeq);
    }
  }

  private static final class WriterFrontierSnapshot {
    private final PriorityQueue<WriterFrontier> frontiers;
    private final long safeFrontierVersion;
    private final Set<Integer> activeWriterNodeIds;
    private final boolean useActiveWriterBarriers;

    private WriterFrontierSnapshot(
        final PriorityQueue<WriterFrontier> frontiers,
        final long safeFrontierVersion,
        final Set<Integer> activeWriterNodeIds,
        final boolean useActiveWriterBarriers) {
      this.frontiers = frontiers;
      this.safeFrontierVersion = safeFrontierVersion;
      this.activeWriterNodeIds = activeWriterNodeIds;
      this.useActiveWriterBarriers = useActiveWriterBarriers;
    }
  }

  static final class WriterFrontierQueue {
    private PriorityQueue<WriterFrontier> frontiers = new PriorityQueue<>();
    private Integer unknownActiveWriterBarrierNodeId;

    WriterFrontierQueue(final PriorityQueue<WriterFrontier> frontiers) {
      reset(frontiers);
    }

    void reset(final PriorityQueue<WriterFrontier> frontiers) {
      this.frontiers = frontiers;
      unknownActiveWriterBarrierNodeId = null;
      for (final WriterFrontier frontier : frontiers) {
        if (frontier.isUnknownActiveWriterBarrier) {
          unknownActiveWriterBarrierNodeId = frontier.writerNodeId;
          break;
        }
      }
    }

    void add(final WriterFrontier frontier) {
      frontiers.add(frontier);
      if (frontier.isUnknownActiveWriterBarrier) {
        unknownActiveWriterBarrierNodeId = frontier.writerNodeId;
      }
    }

    WriterFrontier peek() {
      return frontiers.peek();
    }

    WriterFrontier poll() {
      final WriterFrontier frontier = frontiers.poll();
      if (frontier != null && frontier.isUnknownActiveWriterBarrier) {
        unknownActiveWriterBarrierNodeId = null;
      }
      return frontier;
    }

    boolean hasUnknownActiveWriterBarrier() {
      return unknownActiveWriterBarrierNodeId != null;
    }
  }

  static final class WriterFrontier implements Comparable<WriterFrontier> {
    private final int writerNodeId;
    private final OrderingKey orderingKey;
    private final boolean isBarrier;
    private final boolean isUnknownActiveWriterBarrier;

    private WriterFrontier(
        final int writerNodeId,
        final OrderingKey orderingKey,
        final boolean isBarrier,
        final boolean isUnknownActiveWriterBarrier) {
      this.writerNodeId = writerNodeId;
      this.orderingKey = orderingKey;
      this.isBarrier = isBarrier;
      this.isUnknownActiveWriterBarrier = isUnknownActiveWriterBarrier;
    }

    private static WriterFrontier forHead(final int writerNodeId, final WriterBufferedEntry entry) {
      return forHead(writerNodeId, entry.getOrderingKey());
    }

    static WriterFrontier forHead(final int writerNodeId, final OrderingKey orderingKey) {
      return new WriterFrontier(writerNodeId, orderingKey, false, false);
    }

    private static WriterFrontier forBarrier(final int writerNodeId, final long effectiveSafePt) {
      return new WriterFrontier(
          writerNodeId,
          new OrderingKey(effectiveSafePt, Integer.MIN_VALUE, Long.MIN_VALUE),
          true,
          false);
    }

    static WriterFrontier forUnknownActiveWriter(final int writerNodeId) {
      return new WriterFrontier(
          writerNodeId,
          new OrderingKey(Long.MIN_VALUE, Integer.MIN_VALUE, Long.MIN_VALUE),
          true,
          true);
    }

    int getWriterNodeId() {
      return writerNodeId;
    }

    boolean isBarrier() {
      return isBarrier;
    }

    @Override
    public String toString() {
      return "WriterFrontier{writerNodeId="
          + writerNodeId
          + ", orderingKey="
          + orderingKey
          + ", barrier="
          + isBarrier
          + '}';
    }

    @Override
    public int compareTo(final WriterFrontier other) {
      int cmp = orderingKey.compareTo(other.orderingKey);
      if (cmp != 0) {
        return cmp;
      }
      if (isBarrier != other.isBarrier) {
        return isBarrier ? -1 : 1;
      }
      cmp = Integer.compare(writerNodeId, other.writerNodeId);
      return cmp;
    }
  }

  /** Composite ordering key (physicalTime, nodeId, localSeq) for writer ordering. */
  static final class OrderingKey implements Comparable<OrderingKey> {
    final long physicalTime;
    final int nodeId;
    final long localSeq;

    OrderingKey(final long physicalTime, final int nodeId, final long localSeq) {
      this.physicalTime = physicalTime;
      this.nodeId = nodeId;
      this.localSeq = localSeq;
    }

    @Override
    public int compareTo(final OrderingKey o) {
      int cmp = Long.compare(physicalTime, o.physicalTime);
      if (cmp != 0) {
        return cmp;
      }
      cmp = Integer.compare(nodeId, o.nodeId);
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
      if (!(o instanceof OrderingKey)) {
        return false;
      }
      final OrderingKey that = (OrderingKey) o;
      return physicalTime == that.physicalTime
          && nodeId == that.nodeId
          && localSeq == that.localSeq;
    }

    @Override
    public int hashCode() {
      return Objects.hash(physicalTime, nodeId, localSeq);
    }

    @Override
    public String toString() {
      return "(" + physicalTime + "," + nodeId + "," + localSeq + ")";
    }
  }
}
