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

import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.consensus.ConsensusGroupId;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeType;
import org.apache.iotdb.consensus.common.request.IndexedConsensusRequest;
import org.apache.iotdb.consensus.iot.IoTConsensusServerImpl;
import org.apache.iotdb.consensus.iot.SubscriptionWalRetentionPolicy;
import org.apache.iotdb.consensus.iot.WriterSafeFrontierTracker;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowNode;
import org.apache.iotdb.db.queryengine.plan.statement.StatementTestUtils;
import org.apache.iotdb.db.storageengine.dataregion.wal.node.WALNode;
import org.apache.iotdb.db.subscription.event.SubscriptionEvent;
import org.apache.iotdb.db.subscription.resource.SubscriptionMemoryManager;
import org.apache.iotdb.db.subscription.task.execution.ConsensusSubscriptionPrefetchExecutor;
import org.apache.iotdb.db.subscription.task.execution.ConsensusSubscriptionPrefetchExecutorManager;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;
import org.apache.iotdb.rpc.subscription.payload.poll.ErrorPayload;
import org.apache.iotdb.rpc.subscription.payload.poll.RegionProgress;
import org.apache.iotdb.rpc.subscription.payload.poll.SubscriptionCommitContext;
import org.apache.iotdb.rpc.subscription.payload.poll.SubscriptionPollResponseType;
import org.apache.iotdb.rpc.subscription.payload.poll.TabletsPayload;
import org.apache.iotdb.rpc.subscription.payload.poll.WatermarkPayload;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterId;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterProgress;

import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.write.record.Tablet;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.io.File;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PrepareForTest(ConsensusSubscriptionPrefetchExecutorManager.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class ConsensusPrefetchingQueueSeekTest {

  private enum ActiveRuntimeRefreshCase {
    NONE,
    PROGRESS_ADVANCED,
    PROGRESS_UNCHANGED,
    EXPLICIT_SEEK_DURING_REFRESH,
    UNINITIALIZED_QUEUE,
    PROGRESS_ABSENT,
    PROGRESS_UNAVAILABLE,
    REPLAY_LOOKUP_RETRY_LATER,
    REPLAY_LOOKUP_LOCATE_MISS,
    RECOVERS_AFTER_LOCATE_MISS_WITH_UNAVAILABLE_PROGRESS,
    RECOVERS_AFTER_LOCATE_MISS_WITH_RETRY_LATER_REPLAY,
    ACTIVATION_REPLAY_LOOKUP_RETRY_LATER,
    ACTIVATION_REPLAY_LOOKUP_LOCATE_MISS;

    private boolean usesActiveRuntimeRefresh() {
      return this != NONE
          && this != ACTIVATION_REPLAY_LOOKUP_RETRY_LATER
          && this != ACTIVATION_REPLAY_LOOKUP_LOCATE_MISS;
    }

    private boolean recoversAfterLocateMiss() {
      return this == RECOVERS_AFTER_LOCATE_MISS_WITH_UNAVAILABLE_PROGRESS
          || this == RECOVERS_AFTER_LOCATE_MISS_WITH_RETRY_LATER_REPLAY;
    }
  }

  @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  private CommonConfig config;
  private ConsensusSubscriptionPrefetchExecutorManager manager;
  private WALNode walNode;
  private IoTConsensusServerImpl server;
  private ConsensusLogToTabletConverter converter;

  @Before
  public void setUp() {
    // Keep cold PowerMock/Mockito initialization outside the seek and replay timeout.
    config = CommonDescriptor.getInstance().getConfig();
    // The worker first touches plan deserializers and the Pipe runtime while materializing entries.
    // Initialize them here so cold class loading does not consume the replay polling deadline.
    PlanNodeType.values();
    PipeDataNodeAgent.runtime();
    manager = mock(ConsensusSubscriptionPrefetchExecutorManager.class);
    PowerMockito.mockStatic(ConsensusSubscriptionPrefetchExecutorManager.class);
    PowerMockito.when(ConsensusSubscriptionPrefetchExecutorManager.getInstance())
        .thenReturn(manager);

    walNode = mock(WALNode.class);
    server = mock(IoTConsensusServerImpl.class);
    when(server.getConsensusReqReader()).thenReturn(walNode);
    converter = mock(ConsensusLogToTabletConverter.class);
    when(converter.getDatabaseName()).thenReturn("db");
    when(converter.isTableModel()).thenReturn(true);
    when(converter.convert(any()))
        .thenAnswer(
            invocation ->
                Collections.singletonList(
                    createTablet(((InsertRowNode) invocation.getArgument(0)).getTime())));
  }

  @Test(timeout = 10_000L)
  public void testSeekToBeginningReplaysFirstLocalEntryWithoutWalGap() throws Exception {
    assertBeginningReplay(Collections.singletonList(createRequest(1L, 1L, 7)), 2L, 0L);
  }

  @Test(timeout = 10_000L)
  public void testSeekToBeginningPreservesFollowerEntryBeforeFirstLocalEntry() throws Exception {
    assertBeginningReplay(
        Arrays.asList(createRequest(-1L, 10L, 8), createRequest(1L, 1L, 7)), 2L, 0L);
  }

  @Test(timeout = 10_000L)
  public void testSeekToBeginningCountsOnlyMissingValidLocalIndexes() throws Exception {
    // Local indexes 1 and 2 are absent. Index 0 is the empty-WAL sentinel, not a missing entry.
    assertBeginningReplay(
        Arrays.asList(createRequest(3L, 3L, 7), createRequest(4L, 4L, 7)), 5L, 2L);
  }

  @Test(timeout = 10_000L)
  public void testMultiWriterSeekReplaysAfterResettingOrderedReaders() throws Exception {
    assertBeginningReplay(
        Arrays.asList(createRequest(1L, 1L, 7), createRequest(-1L, 10L, 8)), 2L, 0L, true);
  }

  @Test(timeout = 20_000L)
  public void testResolvedSeekDoesNotMaskNewerConfigNodeProgress() throws Exception {
    assertActivationProgress(false, false);
  }

  @Test(timeout = 20_000L)
  public void testActivationSeekPreservesConcurrentProgressBroadcast() throws Exception {
    assertActivationProgress(false, true);
  }

  @Test(timeout = 20_000L)
  public void testExplicitSeekSurvivesActivationQueueReset() throws Exception {
    assertActivationProgress(true, false);
  }

  @Test(timeout = 20_000L)
  public void testExplicitSeekDuringActivationOverridesLocatedFrontier() throws Exception {
    assertActivationProgress(false, false, true);
  }

  @Test(timeout = 10_000L)
  public void testRecoveredExplicitSeekStartsReplayFromBeginning() throws Exception {
    final int originalPrefetchThreads =
        config.getSubscriptionConsensusPrefetchExecutorMaxThreadNum();
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("recoveredExplicitSeek");
    ConsensusSubscriptionPrefetchExecutor executor = null;
    ConsensusPrefetchingQueue queue = null;
    try {
      config.setSubscriptionConsensusPrefetchExecutorMaxThreadNum(1);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(systemDir.getAbsolutePath());
      when(walNode.getCurrentSearchIndex()).thenReturn(10L);
      when(walNode.getLogDirectory()).thenReturn(systemDir);
      when(server.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final DataRegionId regionId = new DataRegionId(1);
      final RegionProgress emptyProgress = new RegionProgress(Collections.emptyMap());
      final ConsensusSubscriptionCommitManager initialCommitManager =
          new ConsensusSubscriptionCommitManager(
              (consumerGroupId, topicName, ignored) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.unavailable());
      assertTrue(initialCommitManager.beginTopicSubscription("consumerGroup", "topic"));
      assertEquals(
          11L,
          initialCommitManager.getOrCreateInitialSearchIndex(
              "consumerGroup", "topic", regionId, 10L, true));
      initialCommitManager.getOrCreateState("consumerGroup", "topic", regionId);
      initialCommitManager.resetState("consumerGroup", "topic", regionId, emptyProgress);

      final ConsensusSubscriptionCommitManager recoveredCommitManager =
          new ConsensusSubscriptionCommitManager(
              (consumerGroupId, topicName, ignored) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.unavailable());
      assertFalse(
          recoveredCommitManager.shouldStartFromBeginningWhenProgressIsAbsent(
              "consumerGroup", "topic", regionId));

      executor = new ConsensusSubscriptionPrefetchExecutor();
      when(manager.getExecutor()).thenReturn(executor);
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              server,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              recoveredCommitManager,
              emptyProgress,
              11L,
              1L,
              true) {
            @Override
            protected ProgressWALIterator createSubscriptionWALIterator(
                final long startSearchIndex) {
              return new ProgressWALIterator(systemDir, startSearchIndex) {
                @Override
                boolean hasNext(final ScanBudget scanBudget) {
                  return false;
                }
              };
            }
          };
      queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(16L * 1024 * 1024));

      queue.poll("consumer");

      assertEquals(1L, queue.getCurrentReadSearchIndex());
    } finally {
      if (queue != null) {
        queue.close();
      }
      if (executor != null) {
        executor.shutdown();
      }
      config.setSubscriptionConsensusPrefetchExecutorMaxThreadNum(originalPrefetchThreads);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test(timeout = 20_000L)
  public void testWorkerResetInstallsRecoveryFrontierAtomicallyWithBroadcast() throws Exception {
    assertActivationProgress(false, false, false, true);
  }

  @Test(timeout = 20_000L)
  public void testActiveRuntimeVersionChangeRefreshesAuthoritativeProgress() throws Exception {
    assertActivationProgress(
        false, false, false, false, ActiveRuntimeRefreshCase.PROGRESS_ADVANCED);
  }

  @Test(timeout = 20_000L)
  public void testActiveRuntimeVersionChangeDoesNotSeekWithoutNewProgress() throws Exception {
    assertActivationProgress(
        false, false, false, false, ActiveRuntimeRefreshCase.PROGRESS_UNCHANGED);
  }

  @Test(timeout = 20_000L)
  public void testExplicitSeekDuringActiveRuntimeRefreshTakesPrecedence() throws Exception {
    assertActivationProgress(
        false, false, false, false, ActiveRuntimeRefreshCase.EXPLICIT_SEEK_DURING_REFRESH);
  }

  @Test(timeout = 20_000L)
  public void testUninitializedActiveQueueRefreshesProgressBeforeFirstPoll() throws Exception {
    assertActivationProgress(
        false, false, false, false, ActiveRuntimeRefreshCase.UNINITIALIZED_QUEUE);
  }

  @Test(timeout = 20_000L)
  public void testActiveRuntimeRefreshWithoutConfigNodeProgressKeepsServing() throws Exception {
    assertActivationProgress(false, false, false, false, ActiveRuntimeRefreshCase.PROGRESS_ABSENT);
  }

  @Test(timeout = 20_000L)
  public void testActiveRuntimeRefreshRetriesUnavailableConfigNodeProgressWithoutStalling()
      throws Exception {
    assertActivationProgress(
        false, false, false, false, ActiveRuntimeRefreshCase.PROGRESS_UNAVAILABLE);
  }

  @Test(timeout = 20_000L)
  public void testActiveRuntimeRefreshDefersReplayLookupWithoutBlockingPoll() throws Exception {
    assertActivationProgress(
        false, false, false, false, ActiveRuntimeRefreshCase.REPLAY_LOOKUP_RETRY_LATER);
  }

  @Test(timeout = 20_000L)
  public void testActiveRuntimeRefreshSurfacesReplayLookupMiss() throws Exception {
    assertActivationProgress(
        false, false, false, false, ActiveRuntimeRefreshCase.REPLAY_LOOKUP_LOCATE_MISS);
  }

  @Test(timeout = 20_000L)
  public void testActiveRuntimeRefreshRetriesAfterLocateMissWhenProgressUnavailable()
      throws Exception {
    assertActivationProgress(
        false,
        false,
        false,
        false,
        ActiveRuntimeRefreshCase.RECOVERS_AFTER_LOCATE_MISS_WITH_UNAVAILABLE_PROGRESS);
  }

  @Test(timeout = 20_000L)
  public void testActiveRuntimeRefreshRetriesAfterLocateMissWhenReplayLookupIsDeferred()
      throws Exception {
    assertActivationProgress(
        false,
        false,
        false,
        false,
        ActiveRuntimeRefreshCase.RECOVERS_AFTER_LOCATE_MISS_WITH_RETRY_LATER_REPLAY);
  }

  @Test(timeout = 20_000L)
  public void testActivationRetriesDeferredReplayLookupWithoutRerollingWal() throws Exception {
    assertActivationProgress(
        false, false, false, false, ActiveRuntimeRefreshCase.ACTIVATION_REPLAY_LOOKUP_RETRY_LATER);
  }

  @Test(timeout = 20_000L)
  public void testActivationSurfacesReplayLookupMiss() throws Exception {
    assertActivationProgress(
        false, false, false, false, ActiveRuntimeRefreshCase.ACTIVATION_REPLAY_LOOKUP_LOCATE_MISS);
  }

  private void assertActivationProgress(
      final boolean explicitSeek, final boolean broadcastDuringActivation) throws Exception {
    assertActivationProgress(explicitSeek, broadcastDuringActivation, false, false);
  }

  private void assertActivationProgress(
      final boolean explicitSeek,
      final boolean broadcastDuringActivation,
      final boolean seekDuringActivation)
      throws Exception {
    assertActivationProgress(explicitSeek, broadcastDuringActivation, seekDuringActivation, false);
  }

  private void assertActivationProgress(
      final boolean explicitSeek,
      final boolean broadcastDuringActivation,
      final boolean seekDuringActivation,
      final boolean broadcastDuringWorkerReset)
      throws Exception {
    assertActivationProgress(
        explicitSeek,
        broadcastDuringActivation,
        seekDuringActivation,
        broadcastDuringWorkerReset,
        ActiveRuntimeRefreshCase.NONE);
  }

  private void assertActivationProgress(
      final boolean explicitSeek,
      final boolean broadcastDuringActivation,
      final boolean seekDuringActivation,
      final boolean broadcastDuringWorkerReset,
      final ActiveRuntimeRefreshCase activeRuntimeRefreshCase)
      throws Exception {
    final int originalPrefetchThreads =
        config.getSubscriptionConsensusPrefetchExecutorMaxThreadNum();
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder();
    ConsensusSubscriptionPrefetchExecutor executor = null;
    ConsensusPrefetchingQueue queue = null;
    try {
      config.setSubscriptionConsensusPrefetchExecutorMaxThreadNum(1);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(systemDir.getAbsolutePath());
      executor = new ConsensusSubscriptionPrefetchExecutor();
      when(manager.getExecutor()).thenReturn(executor);
      when(walNode.getCurrentSearchIndex()).thenReturn(10L);
      when(walNode.getLogDirectory()).thenReturn(systemDir);
      when(server.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      final DataRegionId regionId = new DataRegionId(1);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final RegionProgress emptyProgress = new RegionProgress(Collections.emptyMap());
      final RegionProgress initialProgress =
          broadcastDuringActivation
                  || explicitSeek
                  || seekDuringActivation
                  || broadcastDuringWorkerReset
                  || activeRuntimeRefreshCase != ActiveRuntimeRefreshCase.NONE
              ? new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(100L, 1L)))
              : emptyProgress;
      final AtomicReference<ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult>
          configNodeProgress =
              new AtomicReference<>(
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      initialProgress));
      final AtomicReference<Runnable> duringConfigNodeProgressFetch = new AtomicReference<>();
      final AtomicInteger configNodeProgressFetchCount = new AtomicInteger();
      final RegionProgress broadcastProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(200L, 2L)));
      final AtomicReference<ConsensusPrefetchingQueue> queueReference = new AtomicReference<>();
      final AtomicReference<RegionProgress> recoveryProgressAtReset = new AtomicReference<>();
      final AtomicReference<Thread> resetBroadcastThread = new AtomicReference<>();
      final AtomicInteger replayLookupCount = new AtomicInteger();
      final AtomicReference<Runnable> duringReplayLookup = new AtomicReference<>();
      final AtomicBoolean activationReplayLookupFaultPending = new AtomicBoolean();
      final AtomicBoolean activationPhaseStarted = new AtomicBoolean();
      final ConsensusSubscriptionCommitManager commitManager =
          new ConsensusSubscriptionCommitManager(
              (consumerGroupId, topicName, ignored) -> {
                configNodeProgressFetchCount.incrementAndGet();
                final Runnable callback = duringConfigNodeProgressFetch.getAndSet(null);
                if (callback != null) {
                  callback.run();
                }
                return configNodeProgress.get();
              }) {
            @Override
            RegionProgress resetState(
                final String consumerGroupId,
                final String topicName,
                final ConsensusGroupId regionId,
                final RegionProgress regionProgress,
                final boolean explicitSeek,
                final Consumer<RegionProgress> afterReset,
                final Object owner) {
              return super.resetState(
                  consumerGroupId,
                  topicName,
                  regionId,
                  regionProgress,
                  explicitSeek,
                  progress -> {
                    afterReset.accept(progress);
                    if (!explicitSeek
                        && broadcastDuringWorkerReset
                        && activationPhaseStarted.get()) {
                      recoveryProgressAtReset.set(progress);
                      assertEquals(
                          "1", queueReference.get().coreReportMessage().get("recoveryWriterCount"));
                      final Thread broadcastThread =
                          new Thread(
                              () ->
                                  receiveProgressBroadcast(
                                      "consumerGroup",
                                      "topic",
                                      regionId.toString(),
                                      writerId,
                                      broadcastProgress.getWriterPositions().get(writerId),
                                      progress.getSeekEpoch()));
                      broadcastThread.setDaemon(true);
                      resetBroadcastThread.set(broadcastThread);
                      broadcastThread.start();
                      await()
                          .pollInterval(1L, TimeUnit.MILLISECONDS)
                          .atMost(5L, TimeUnit.SECONDS)
                          .until(() -> broadcastThread.getState() == Thread.State.BLOCKED);
                    }
                  },
                  owner);
            }
          };
      commitManager.getOrCreateState("consumerGroup", "topic", regionId);
      commitManager.mergeClientCommittedProgress(
          "consumerGroup", "topic", regionId, initialProgress);
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              server,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              commitManager,
              initialProgress,
              1L,
              1L,
              true) {
            @Override
            protected ReplayLocateDecision locateReplayStartForRegionProgress(
                final RegionProgress progress, final boolean seekAfter) {
              final int lookupCount = replayLookupCount.incrementAndGet();
              final Runnable callback = duringReplayLookup.getAndSet(null);
              if (callback != null) {
                callback.run();
              }
              if ((activeRuntimeRefreshCase == ActiveRuntimeRefreshCase.REPLAY_LOOKUP_RETRY_LATER
                      && lookupCount == 2)
                  || (activeRuntimeRefreshCase
                          == ActiveRuntimeRefreshCase.ACTIVATION_REPLAY_LOOKUP_RETRY_LATER
                      && activationReplayLookupFaultPending.compareAndSet(true, false))) {
                return ReplayLocateDecision.retryLater(progress, "replay is temporarily deferred");
              }
              if (activeRuntimeRefreshCase
                      == ActiveRuntimeRefreshCase.RECOVERS_AFTER_LOCATE_MISS_WITH_RETRY_LATER_REPLAY
                  && lookupCount == 3) {
                return ReplayLocateDecision.retryLater(progress, "replay is temporarily deferred");
              }
              if ((activeRuntimeRefreshCase == ActiveRuntimeRefreshCase.REPLAY_LOOKUP_LOCATE_MISS
                      && lookupCount == 2)
                  || (activeRuntimeRefreshCase
                          == ActiveRuntimeRefreshCase.ACTIVATION_REPLAY_LOOKUP_LOCATE_MISS
                      && activationReplayLookupFaultPending.compareAndSet(true, false))
                  || (activeRuntimeRefreshCase.recoversAfterLocateMiss() && lookupCount == 2)) {
                return ReplayLocateDecision.locateMiss(progress, "replay position is unavailable");
              }
              final long startSearchIndex =
                  progress.getWriterPositions().values().stream()
                          .mapToLong(WriterProgress::getLocalSeq)
                          .max()
                          .orElse(0L)
                      + 1L;
              return ReplayLocateDecision.found(startSearchIndex, progress, "activation replay");
            }

            @Override
            protected ProgressWALIterator createSubscriptionWALIterator(
                final long startSearchIndex) {
              return new ProgressWALIterator(systemDir, startSearchIndex) {
                @Override
                boolean hasNext(final ScanBudget scanBudget) {
                  return false;
                }
              };
            }
          };
      queueReference.set(queue);
      queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(16L * 1024 * 1024));
      if (activeRuntimeRefreshCase.usesActiveRuntimeRefresh()) {
        queue.setPreferredWriterNodeId(7);
        final ConsensusPrefetchingQueue activeQueue = queue;
        final boolean initializeBeforeRuntimeVersionChange =
            activeRuntimeRefreshCase != ActiveRuntimeRefreshCase.UNINITIALIZED_QUEUE;
        if (initializeBeforeRuntimeVersionChange) {
          activeQueue.poll("consumer");
        }
        assertTrue(activeQueue.isActive());
        final RegionProgress newerConfigNodeProgress =
            new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(300L, 3L)));
        final boolean progressAdvances =
            activeRuntimeRefreshCase != ActiveRuntimeRefreshCase.PROGRESS_UNCHANGED
                && activeRuntimeRefreshCase != ActiveRuntimeRefreshCase.PROGRESS_ABSENT;
        final boolean unavailable =
            activeRuntimeRefreshCase == ActiveRuntimeRefreshCase.PROGRESS_UNAVAILABLE;
        final boolean deferredReplay =
            activeRuntimeRefreshCase == ActiveRuntimeRefreshCase.REPLAY_LOOKUP_RETRY_LATER;
        final boolean explicitSeekDuringRefresh =
            activeRuntimeRefreshCase == ActiveRuntimeRefreshCase.EXPLICIT_SEEK_DURING_REFRESH;
        Object deferredActiveRefresh = null;
        if (activeRuntimeRefreshCase == ActiveRuntimeRefreshCase.PROGRESS_ABSENT) {
          configNodeProgress.set(
              ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
        } else if (unavailable) {
          configNodeProgress.set(
              ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.unavailable());
        } else if (progressAdvances) {
          configNodeProgress.set(
              ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                  newerConfigNodeProgress));
        }
        if (explicitSeekDuringRefresh) {
          duringReplayLookup.set(activeQueue::seekToBeginning);
        }

        final ConsensusRegionRuntimeState update =
            new ConsensusRegionRuntimeState(2L, 7, true, Collections.singleton(7));
        if (unavailable || deferredReplay) {
          final CountDownLatch lookupStarted = new CountDownLatch(1);
          final CountDownLatch finishLookup = new CountDownLatch(1);
          final Runnable blockLookup =
              () -> {
                lookupStarted.countDown();
                try {
                  assertTrue(finishLookup.await(5L, TimeUnit.SECONDS));
                } catch (final InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new AssertionError(e);
                }
              };
          if (unavailable) {
            duringConfigNodeProgressFetch.set(blockLookup);
          } else {
            duringReplayLookup.set(blockLookup);
          }

          final ExecutorService caller = Executors.newSingleThreadExecutor();
          try {
            caller.submit(() -> activeQueue.applyRuntimeState(update)).get(2L, TimeUnit.SECONDS);
            assertTrue(lookupStarted.await(5L, TimeUnit.SECONDS));

            // A retried runtime push leaves the active queue and its already buffered event intact.
            enqueueWatermark(activeQueue);
            caller.submit(() -> activeQueue.applyRuntimeState(update)).get(2L, TimeUnit.SECONDS);
            assertTrue(activeQueue.isActive());
            final SubscriptionEvent event =
                caller.submit(() -> activeQueue.poll("consumer")).get(2L, TimeUnit.SECONDS);
            assertTrue(event != null);
            assertEquals(
                SubscriptionPollResponseType.WATERMARK.getType(),
                event.getCurrentResponse().getResponseType());
          } finally {
            finishLookup.countDown();
            caller.shutdownNow();
          }
          await()
              .atMost(5L, TimeUnit.SECONDS)
              .until(() -> !hasActiveRefreshState(activeQueue, "activeRuntimeRefreshExecutor"));
          assertTrue(hasActiveRefreshState(activeQueue, "pendingActiveRuntimeRefresh"));
          assertEquals(2L, activeQueue.getCurrentReadSearchIndex());
          assertEquals(
              initialProgress,
              commitManager.getCommittedRegionProgress("consumerGroup", "topic", regionId));

          configNodeProgress.set(
              ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                  newerConfigNodeProgress));
          if (deferredReplay) {
            deferredActiveRefresh = getActiveRuntimeRefresh(activeQueue);
            assertTrue(isBooleanFieldTrue(deferredActiveRefresh, "walRolled"));
            activeQueue.poll("consumer");
          }
          await()
              .atMost(5L, TimeUnit.SECONDS)
              .until(
                  () -> {
                    activeQueue.poll("consumer");
                    return !hasActiveRefreshState(activeQueue, "pendingActiveRuntimeRefresh");
                  });
        } else {
          activeQueue.applyRuntimeState(update);
        }
        if (!unavailable && !deferredReplay) {
          await()
              .atMost(5L, TimeUnit.SECONDS)
              .until(() -> !hasActiveRefreshState(activeQueue, "pendingActiveRuntimeRefresh"));
        }
        if (activeRuntimeRefreshCase == ActiveRuntimeRefreshCase.REPLAY_LOOKUP_LOCATE_MISS) {
          await()
              .atMost(5L, TimeUnit.SECONDS)
              .until(() -> !hasActiveRefreshState(activeQueue, "activeRuntimeRefreshExecutor"));
          final SubscriptionEvent error = activeQueue.poll("consumer");
          assertEquals(
              SubscriptionPollResponseType.ERROR.getType(),
              error.getCurrentResponse().getResponseType());
          assertTrue(error.getCurrentResponse().getPayload() instanceof ErrorPayload);
          assertTrue(((ErrorPayload) error.getCurrentResponse().getPayload()).isCritical());
          assertEquals(2L, activeQueue.getCurrentReadSearchIndex());
          assertEquals(
              initialProgress,
              commitManager.getCommittedRegionProgress("consumerGroup", "topic", regionId));
          assertCriticalRuntimeRecoveryError(activeQueue.poll("consumer"));
          activeQueue.seekToBeginning();
          final SubscriptionEvent afterExplicitSeek = activeQueue.poll("consumer");
          assertTrue(
              afterExplicitSeek == null
                  || afterExplicitSeek.getCurrentResponse().getResponseType()
                      != SubscriptionPollResponseType.ERROR.getType());
          return;
        }
        if (activeRuntimeRefreshCase.recoversAfterLocateMiss()) {
          await()
              .atMost(5L, TimeUnit.SECONDS)
              .until(() -> !hasActiveRefreshState(activeQueue, "activeRuntimeRefreshExecutor"));
          assertCriticalRuntimeRecoveryError(activeQueue.poll("consumer"));

          final boolean progressUnavailable =
              activeRuntimeRefreshCase
                  == ActiveRuntimeRefreshCase.RECOVERS_AFTER_LOCATE_MISS_WITH_UNAVAILABLE_PROGRESS;
          configNodeProgress.set(
              progressUnavailable
                  ? ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.unavailable()
                  : ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      newerConfigNodeProgress));
          activeQueue.applyRuntimeState(
              new ConsensusRegionRuntimeState(3L, 7, true, Collections.singleton(7)));
          await()
              .atMost(5L, TimeUnit.SECONDS)
              .until(() -> !hasActiveRefreshState(activeQueue, "activeRuntimeRefreshExecutor"));
          assertTrue(hasActiveRefreshState(activeQueue, "pendingActiveRuntimeRefresh"));

          if (progressUnavailable) {
            configNodeProgress.set(
                ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                    newerConfigNodeProgress));
          }
          await()
              .pollInterval(1L, TimeUnit.MILLISECONDS)
              .atMost(5L, TimeUnit.SECONDS)
              .until(
                  () -> {
                    activeQueue.poll("consumer");
                    return !hasActiveRefreshState(activeQueue, "pendingActiveRuntimeRefresh");
                  });
          await()
              .atMost(5L, TimeUnit.SECONDS)
              .untilAsserted(() -> assertEquals(4L, activeQueue.getCurrentReadSearchIndex()));
          assertEquals(
              newerConfigNodeProgress,
              commitManager.getCommittedRegionProgress("consumerGroup", "topic", regionId));
          assertEquals(progressUnavailable ? 3 : 4, replayLookupCount.get());
          final SubscriptionEvent afterRecovery = activeQueue.poll("consumer");
          assertTrue(
              afterRecovery == null
                  || afterRecovery.getCurrentResponse().getResponseType()
                      != SubscriptionPollResponseType.ERROR.getType());
          return;
        }
        if (!initializeBeforeRuntimeVersionChange) {
          activeQueue.poll("consumer");
        }
        final long expectedSearchIndex =
            explicitSeekDuringRefresh ? 1L : progressAdvances ? 4L : 2L;
        await()
            .atMost(5L, TimeUnit.SECONDS)
            .untilAsserted(
                () -> assertEquals(expectedSearchIndex, activeQueue.getCurrentReadSearchIndex()));
        final RegionProgress expectedProgress =
            explicitSeekDuringRefresh
                ? emptyProgress
                : progressAdvances ? newerConfigNodeProgress : initialProgress;
        assertEquals(
            expectedProgress,
            commitManager.getCommittedRegionProgress("consumerGroup", "topic", regionId));
        if (deferredReplay) {
          assertTrue(isBooleanFieldTrue(deferredActiveRefresh, "walRolled"));
        }
        assertEquals(
            deferredReplay ? 3 : initializeBeforeRuntimeVersionChange && progressAdvances ? 2 : 1,
            replayLookupCount.get());
        if (unavailable) {
          assertTrue(configNodeProgressFetchCount.get() >= 3);
        }
        return;
      }
      queue.poll("consumer");
      final ConsensusPrefetchingQueue initializedQueue = queue;
      await()
          .atMost(5L, TimeUnit.SECONDS)
          .until(() -> isBooleanFieldTrue(initializedQueue, "prefetchInitialized"));
      queue.setActive(false);
      if (explicitSeek) {
        queue.seekToBeginning();
      } else {
        queue.seekAfterRegionProgress(initialProgress, false, queue.getCurrentSeekGeneration());
      }
      if (broadcastDuringActivation) {
        // Advance after the manager's activation refresh, before the worker applies the seek.
        duringReplayLookup.set(
            () ->
                commitManager.receiveProgressBroadcast(
                    "consumerGroup",
                    "topic",
                    regionId.toString(),
                    writerId,
                    broadcastProgress.getWriterPositions().get(writerId),
                    commitManager
                        .getCommittedRegionProgress("consumerGroup", "topic", regionId)
                        .getSeekEpoch()));
      }
      if (seekDuringActivation) {
        // Complete a user seek after activation captured its frontier, before it queues the
        // automatic worker reset. The older lookup must not supersede this cursor and progress.
        final ConsensusPrefetchingQueue activatedQueue = queue;
        duringReplayLookup.set(activatedQueue::seekToBeginning);
      }
      final int replayLookupCountBeforeActivation = replayLookupCount.get();
      if (activeRuntimeRefreshCase == ActiveRuntimeRefreshCase.ACTIVATION_REPLAY_LOOKUP_RETRY_LATER
          || activeRuntimeRefreshCase
              == ActiveRuntimeRefreshCase.ACTIVATION_REPLAY_LOOKUP_LOCATE_MISS) {
        activationReplayLookupFaultPending.set(true);
      }
      activationPhaseStarted.set(true);
      queue.applyRuntimeState(
          new ConsensusRegionRuntimeState(2L, 7, true, Collections.singleton(7)));
      assertNull(duringReplayLookup.get());
      if (activeRuntimeRefreshCase
          == ActiveRuntimeRefreshCase.ACTIVATION_REPLAY_LOOKUP_RETRY_LATER) {
        assertFalse(queue.isActive());
        assertEquals(replayLookupCountBeforeActivation + 1, replayLookupCount.get());
        assertTrue(isBooleanFieldTrue(queue, "pendingActivationWalRolled"));
        final ConsensusPrefetchingQueue activationQueue = queue;
        await()
            .atMost(5L, TimeUnit.SECONDS)
            .until(
                () -> {
                  activationQueue.poll("consumer");
                  return activationQueue.isActive();
                });
        assertEquals(replayLookupCountBeforeActivation + 2, replayLookupCount.get());
        return;
      }
      if (activeRuntimeRefreshCase
          == ActiveRuntimeRefreshCase.ACTIVATION_REPLAY_LOOKUP_LOCATE_MISS) {
        assertFalse(queue.isActive());
        assertCriticalRuntimeRecoveryError(queue.poll("consumer"));
        assertTrue(isBooleanFieldTrue(queue, "pendingActivationWalRolled"));
        return;
      }
      if (broadcastDuringWorkerReset) {
        final Thread broadcastThread = resetBroadcastThread.get();
        broadcastThread.join(TimeUnit.SECONDS.toMillis(5L));
        assertFalse(broadcastThread.isAlive());
        assertEquals(initialProgress, recoveryProgressAtReset.get());
      }
      assertEquals(
          explicitSeek || seekDuringActivation
              ? emptyProgress
              : broadcastDuringActivation || broadcastDuringWorkerReset
                  ? broadcastProgress
                  : initialProgress,
          commitManager.getCommittedRegionProgress("consumerGroup", "topic", regionId));
      if (seekDuringActivation) {
        assertEquals(1L, queue.getCurrentReadSearchIndex());
      }

      final RegionProgress newerConfigNodeProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(300L, 3L)));
      configNodeProgress.set(
          ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
              newerConfigNodeProgress));
      queue.setActive(false);
      queue.applyRuntimeState(
          new ConsensusRegionRuntimeState(3L, 7, true, Collections.singleton(7)));
      assertEquals(
          explicitSeek || seekDuringActivation ? emptyProgress : newerConfigNodeProgress,
          commitManager.getCommittedRegionProgress("consumerGroup", "topic", regionId));
    } finally {
      if (queue != null) {
        queue.close();
      }
      if (executor != null) {
        executor.shutdown();
      }
      config.setSubscriptionConsensusPrefetchExecutorMaxThreadNum(originalPrefetchThreads);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  private void assertCriticalRuntimeRecoveryError(final SubscriptionEvent event) {
    assertTrue(event != null);
    assertEquals(
        SubscriptionPollResponseType.ERROR.getType(), event.getCurrentResponse().getResponseType());
    assertTrue(event.getCurrentResponse().getPayload() instanceof ErrorPayload);
    assertTrue(((ErrorPayload) event.getCurrentResponse().getPayload()).isCritical());
  }

  private void assertBeginningReplay(
      final List<IndexedConsensusRequest> requests,
      final long expectedNextIndex,
      final long expectedSkippedEntries)
      throws Exception {
    assertBeginningReplay(requests, expectedNextIndex, expectedSkippedEntries, false);
  }

  private void assertBeginningReplay(
      final List<IndexedConsensusRequest> requests,
      final long expectedNextIndex,
      final long expectedSkippedEntries,
      final boolean multiWriter)
      throws Exception {
    final int originalBatchMaxDelay = config.getSubscriptionConsensusBatchMaxDelayInMs();
    final int originalPrefetchThreads =
        config.getSubscriptionConsensusPrefetchExecutorMaxThreadNum();
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder();
    ConsensusSubscriptionPrefetchExecutor executor = null;
    ConsensusPrefetchingQueue queue = null;
    try {
      config.setSubscriptionConsensusBatchMaxDelayInMs(0);
      config.setSubscriptionConsensusPrefetchExecutorMaxThreadNum(1);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(systemDir.getAbsolutePath());

      // Supply an isolated runtime even in builds where subscriptions are disabled. Seek reset
      // and replay still run through the real serial prefetch worker and the public queue API.
      executor = new ConsensusSubscriptionPrefetchExecutor();
      when(manager.getExecutor()).thenReturn(executor);

      when(walNode.getCurrentSearchIndex()).thenReturn(expectedNextIndex - 1L);
      when(walNode.getLogDirectory()).thenReturn(systemDir);
      final WriterSafeFrontierTracker tracker = new WriterSafeFrontierTracker();
      for (final IndexedConsensusRequest request : requests) {
        tracker.recordAppliedProgress(
            request.getPhysicalTime(), request.getNodeId(), request.getProgressLocalSeq());
        tracker.observePendingWriterSafeTimeBarrier(
            3000L, request.getNodeId(), request.getProgressLocalSeq());
      }
      when(server.getWriterSafeFrontierTracker()).thenReturn(tracker);

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              multiWriter
                  ? TopicConstant.ORDER_MODE_MULTI_WRITER_VALUE
                  : TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              new DataRegionId(1),
              server,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              new ConsensusSubscriptionCommitManager(
                  (consumerGroupId, topicName, regionId) ->
                      ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent()),
              new RegionProgress(Collections.emptyMap()),
              expectedNextIndex,
              1L,
              true) {
            @Override
            protected ProgressWALIterator createSubscriptionWALIterator(
                final long startSearchIndex) {
              final Iterator<IndexedConsensusRequest> retainedEntries =
                  requests.stream()
                      .filter(
                          request ->
                              request.getSearchIndex() < 0
                                  || request.getSearchIndex() >= startSearchIndex)
                      .iterator();
              // Do not generate a Mockito class on the worker during timed replay.
              return new ProgressWALIterator(systemDir, startSearchIndex) {
                @Override
                boolean hasNext(final ScanBudget scanBudget) {
                  return retainedEntries.hasNext();
                }

                @Override
                public IndexedConsensusRequest next() {
                  return retainedEntries.next();
                }
              };
            }
          };
      queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(16L * 1024 * 1024));
      if (multiWriter) {
        queue.setActiveWriterNodeIds(Set.of(7, 8));
      }

      for (int attempt = 0; attempt < (multiWriter ? 2 : 1); attempt++) {
        queue.seekToBeginning();

        final List<Long> actualTimestamps = new ArrayList<>();
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
        while (actualTimestamps.size() < requests.size() && System.nanoTime() < deadline) {
          final SubscriptionEvent event = queue.poll("consumer");
          if (event == null) {
            TimeUnit.MILLISECONDS.sleep(10L);
            continue;
          }
          assertEquals(
              SubscriptionPollResponseType.TABLETS.getType(),
              event.getCurrentResponse().getResponseType());
          for (final Tablet tablet :
              ((TabletsPayload) event.getCurrentResponse().getPayload()).getTablets()) {
            assertEquals(1, tablet.getRowSize());
            actualTimestamps.add(tablet.getTimestamps()[0]);
          }
        }
        final List<Long> expectedTimestamps = new ArrayList<>();
        for (final IndexedConsensusRequest request : requests) {
          expectedTimestamps.add(((InsertRowNode) request.getRequests().get(0)).getTime());
        }
        Collections.sort(expectedTimestamps);
        Collections.sort(actualTimestamps);
        assertEquals(expectedTimestamps, actualTimestamps);
        assertEquals(expectedNextIndex, queue.getCurrentReadSearchIndex());
        assertEquals(expectedSkippedEntries, queue.getWalGapSkippedEntries());
        verify(converter, times(requests.size() * (attempt + 1))).convert(any());
      }
    } finally {
      if (queue != null) {
        queue.close();
      }
      if (executor != null) {
        executor.shutdown();
      }
      config.setSubscriptionConsensusBatchMaxDelayInMs(originalBatchMaxDelay);
      config.setSubscriptionConsensusPrefetchExecutorMaxThreadNum(originalPrefetchThreads);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test(timeout = 10_000L)
  public void testSupersededQueueSeekIsRejectedWithoutOverwritingReplacementState()
      throws Exception {
    final int originalPrefetchThreads =
        config.getSubscriptionConsensusPrefetchExecutorMaxThreadNum();
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("supersededQueueSeekRejected");
    ConsensusSubscriptionPrefetchExecutor executor = null;
    ConsensusPrefetchingQueue queue = null;
    try {
      config.setSubscriptionConsensusPrefetchExecutorMaxThreadNum(1);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(systemDir.getAbsolutePath());
      executor = new ConsensusSubscriptionPrefetchExecutor();
      when(manager.getExecutor()).thenReturn(executor);
      when(walNode.getCurrentSearchIndex()).thenReturn(10L);
      when(walNode.getLogDirectory()).thenReturn(systemDir);
      when(server.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final DataRegionId regionId = new DataRegionId(88);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final RegionProgress initialProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(100L, 1L)));
      final ConsensusSubscriptionCommitManager commitManager =
          new ConsensusSubscriptionCommitManager(
              (consumerGroupId, topicName, ignored) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      initialProgress));
      commitManager.getOrCreateState("consumerGroup", "topic", regionId);

      final Object replacementOwner = new Object();
      final WriterProgress replacementCommitted = new WriterProgress(200L, 2L);
      final WriterProgress replacementOutstanding = new WriterProgress(300L, 3L);
      final java.util.concurrent.atomic.AtomicBoolean readyForSeekRace =
          new java.util.concurrent.atomic.AtomicBoolean(false);
      final java.util.concurrent.atomic.AtomicBoolean replacementClaimed =
          new java.util.concurrent.atomic.AtomicBoolean(false);

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              server,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              commitManager,
              initialProgress,
              1L,
              1L,
              true) {
            @Override
            protected ReplayLocateDecision locateReplayStartForRegionProgress(
                final RegionProgress progress, final boolean seekAfter) {
              if (readyForSeekRace.get() && replacementClaimed.compareAndSet(false, true)) {
                // Simulate a replacement queue claiming ownership, advancing the frontier, and
                // recording an in-flight mapping before this superseded queue applies its seek.
                commitManager.claimTransientInFlightState(
                    "consumerGroup", "topic", regionId, replacementOwner);
                commitManager.recordMapping(
                    "consumerGroup",
                    "topic",
                    regionId,
                    writerId,
                    replacementCommitted,
                    replacementOwner);
                org.junit.Assert.assertTrue(
                    commitManager.commit(
                        "consumerGroup",
                        "topic",
                        regionId,
                        writerId,
                        replacementCommitted,
                        replacementOwner));
                commitManager.recordMapping(
                    "consumerGroup",
                    "topic",
                    regionId,
                    writerId,
                    replacementOutstanding,
                    replacementOwner);
              }
              return ReplayLocateDecision.found(1L, progress, "test-superseded-seek");
            }

            @Override
            protected ProgressWALIterator createSubscriptionWALIterator(
                final long startSearchIndex) {
              return new ProgressWALIterator(systemDir, startSearchIndex) {
                @Override
                boolean hasNext(final ScanBudget scanBudget) {
                  return false;
                }
              };
            }
          };
      queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(16L * 1024 * 1024));
      queue.poll("consumer");
      readyForSeekRace.set(true);

      final ConsensusPrefetchingQueue supersededQueue = queue;
      final RegionProgress rewindTarget =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(50L, 0L)));
      final IllegalStateException ex =
          org.junit.Assert.assertThrows(
              IllegalStateException.class,
              () -> supersededQueue.seekAfterRegionProgress(rewindTarget));
      org.junit.Assert.assertTrue(
          ex.getMessage() != null
              && (ex.getMessage().contains("superseded") || ex.getMessage().contains("取代")));

      // Replacement owner's ownership, committed frontier, and outstanding mapping remain intact.
      assertFalse(
          commitManager.isSupersededTransientOwner(
              "consumerGroup", "topic", regionId, replacementOwner));
      assertEquals(
          replacementCommitted,
          commitManager
              .getCommittedRegionProgress("consumerGroup", "topic", regionId)
              .getWriterPositions()
              .get(writerId));
      org.junit.Assert.assertTrue(
          commitManager.commit(
              "consumerGroup",
              "topic",
              regionId,
              writerId,
              replacementOutstanding,
              replacementOwner));
      assertEquals(
          replacementOutstanding,
          commitManager
              .getCommittedRegionProgress("consumerGroup", "topic", regionId)
              .getWriterPositions()
              .get(writerId));
    } finally {
      if (queue != null) {
        queue.close();
      }
      if (executor != null) {
        executor.shutdown();
      }
      config.setSubscriptionConsensusPrefetchExecutorMaxThreadNum(originalPrefetchThreads);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  private static IndexedConsensusRequest createRequest(
      final long searchIndex, final long localSeq, final int writerNodeId) {
    return new IndexedConsensusRequest(
            searchIndex,
            localSeq,
            Collections.singletonList(
                StatementTestUtils.genInsertRowNode(Math.toIntExact(localSeq))))
        .setPhysicalTime(1000L + localSeq)
        .setNodeId(writerNodeId);
  }

  @SuppressWarnings("unchecked")
  private static void enqueueWatermark(final ConsensusPrefetchingQueue queue) throws Exception {
    final Field prefetchingQueueField =
        ConsensusPrefetchingQueue.class.getDeclaredField("prefetchingQueue");
    prefetchingQueueField.setAccessible(true);
    final PriorityBlockingQueue<SubscriptionEvent> prefetchingQueue =
        (PriorityBlockingQueue<SubscriptionEvent>) prefetchingQueueField.get(queue);
    prefetchingQueue.add(
        new SubscriptionEvent(
            SubscriptionPollResponseType.WATERMARK.getType(),
            new WatermarkPayload(1L, 1),
            new SubscriptionCommitContext(-1, -1, "topic", "consumerGroup", -1L)));
  }

  private static boolean hasActiveRefreshState(
      final ConsensusPrefetchingQueue queue, final String fieldName) throws Exception {
    final Field field = ConsensusPrefetchingQueue.class.getDeclaredField(fieldName);
    field.setAccessible(true);
    return ((AtomicReference<?>) field.get(queue)).get() != null;
  }

  private static Object getActiveRuntimeRefresh(final ConsensusPrefetchingQueue queue)
      throws Exception {
    final Field field =
        ConsensusPrefetchingQueue.class.getDeclaredField("pendingActiveRuntimeRefresh");
    field.setAccessible(true);
    return ((AtomicReference<?>) field.get(queue)).get();
  }

  private static boolean isBooleanFieldTrue(final Object target, final String fieldName)
      throws Exception {
    final Class<?> declaringClass =
        target instanceof ConsensusPrefetchingQueue
            ? ConsensusPrefetchingQueue.class
            : target.getClass();
    final Field field = declaringClass.getDeclaredField(fieldName);
    field.setAccessible(true);
    return field.getBoolean(target);
  }

  private static Tablet createTablet(final long timestamp) {
    final Tablet tablet =
        new Tablet(
            "sensors",
            Arrays.asList("device", "temperature"),
            Arrays.asList(TSDataType.STRING, TSDataType.DOUBLE),
            Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD),
            1);
    tablet.addTimestamp(0, timestamp);
    tablet.addValue(0, 0, "d1");
    tablet.addValue(0, 1, 36.5);
    tablet.setRowSize(1);
    return tablet;
  }
}
