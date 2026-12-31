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
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.consensus.common.request.IndexedConsensusRequest;
import org.apache.iotdb.consensus.iot.IoTConsensusServerImpl;
import org.apache.iotdb.consensus.iot.SubscriptionWalRetentionPolicy;
import org.apache.iotdb.consensus.iot.WriterSafeFrontierTracker;
import org.apache.iotdb.consensus.iot.log.ConsensusReqReader;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalInsertRowNode;
import org.apache.iotdb.db.queryengine.plan.statement.StatementTestUtils;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALInfoEntry;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALFileVersion;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALMetaData;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALWriter;
import org.apache.iotdb.db.storageengine.dataregion.wal.node.WALNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.recover.WALRepairWriter;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALByteBufferForTest;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileStatus;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileUtils;
import org.apache.iotdb.db.subscription.event.SubscriptionEvent;
import org.apache.iotdb.db.subscription.resource.SubscriptionMemoryManager;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;
import org.apache.iotdb.rpc.subscription.payload.poll.RegionProgress;
import org.apache.iotdb.rpc.subscription.payload.poll.SubscriptionPollResponseType;
import org.apache.iotdb.rpc.subscription.payload.poll.TabletsPayload;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ConsensusPrefetchingQueueWriterOrderingTest {
  @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  private final CommonConfig config = CommonDescriptor.getInstance().getConfig();
  private String originalSystemDir;
  private int originalWalEntries;
  private int originalTablets;
  private int originalDelay;
  private final WriterSafeFrontierTracker tracker = spy(new WriterSafeFrontierTracker());
  private final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
  private final AtomicInteger conversions = new AtomicInteger();
  private final AtomicInteger walReads = new AtomicInteger();
  private ConsensusPrefetchingQueue queue;

  @Before
  public void setUp() throws Exception {
    originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    originalWalEntries = config.getSubscriptionConsensusBatchMaxWalEntries();
    originalTablets = config.getSubscriptionConsensusBatchMaxTabletCount();
    originalDelay = config.getSubscriptionConsensusBatchMaxDelayInMs();
    config.setSubscriptionConsensusBatchMaxWalEntries(1024);
    config.setSubscriptionConsensusBatchMaxTabletCount(512);
    config.setSubscriptionConsensusBatchMaxDelayInMs(0);
    IoTDBDescriptor.getInstance()
        .getConfig()
        .setSystemDir(temporaryFolder.newFolder("system").getAbsolutePath());
  }

  @After
  public void tearDown() {
    if (queue != null) {
      queue.close();
      assertEquals(0L, queue.getRetainedRequestBytes());
      assertEquals(0L, queue.getRetainedTabletBytes());
    }
    config.setSubscriptionConsensusBatchMaxWalEntries(originalWalEntries);
    config.setSubscriptionConsensusBatchMaxTabletCount(originalTablets);
    config.setSubscriptionConsensusBatchMaxDelayInMs(originalDelay);
    IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
  }

  @Test
  public void testRecoveredUnknownWriterLogsActualBlockingBarrier() throws Exception {
    final Logger logger = (Logger) LoggerFactory.getLogger(ConsensusPrefetchingQueue.class);
    final Level originalLevel = logger.getLevel();
    final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    logger.setLevel(Level.WARN);
    appender.start();
    logger.addAppender(appender);
    try {
      final File directory = writeWal(8);
      final File data =
          new File(
              directory, WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX));
      try (FileChannel channel = FileChannel.open(data.toPath(), StandardOpenOption.WRITE)) {
        channel.truncate(channel.size() - 1);
      }
      final WALMetaData recovered;
      try (FileChannel channel = FileChannel.open(data.toPath(), StandardOpenOption.READ)) {
        recovered = WALMetaData.readFromWALFile(data, channel);
      }
      assertTrue(new WALRepairWriter(data).repair(recovered));
      // A partial scan leaves a blocked writer backlog that prevents further WAL reads.
      // Materialize all nine entries before checking the barrier diagnostic.
      diagnosticScanBudget = new ProgressWALIterator.ScanBudget(1024, Long.MAX_VALUE);
      newQueue(walNode(directory, 8), 1024 * 1024);
      queue.setActiveWriterNodeIds(Set.of(7));
      queue.drivePrefetchOnce();
      assertEquals(9, queue.getWalPathAcceptedEntries());
      queue.drivePrefetchOnce();
      assertNull(queue.poll("consumer"));
      final int readsBefore = walReads.get();
      final long bytesBefore = queue.getRetainedTabletBytes();
      final Field iteratorField =
          ConsensusPrefetchingQueue.class.getDeclaredField("subscriptionWALIterator");
      iteratorField.setAccessible(true);
      final ProgressWALIterator iterator = (ProgressWALIterator) iteratorField.get(queue);
      assertNotNull(iterator);
      final String scanStateBefore = iterator.getDiagnosticState();
      final Method report =
          ConsensusPrefetchingQueue.class.getDeclaredMethod(
              "reportReplayStallIfNecessary", long.class);
      report.setAccessible(true);
      final long nowNanos = System.nanoTime();
      report.invoke(queue, nowNanos);
      report.invoke(queue, nowNanos + TimeUnit.SECONDS.toNanos(60));
      final ILoggingEvent warning =
          appender.list.stream()
              .filter(
                  event ->
                      event
                          .getMessage()
                          .equals(
                              DataNodePipeMessages
                                  .LOG_SUBSCRIPTION_REPLAY_STALLED_FOR_ARG_MS_ARG_DIAGNOSTICS_ARG_INSPECT_PREFETCH_WORKER_STACKS_AND_WAL_I_O_CB012F98))
              .findFirst()
              .get();
      final String diagnostic = warning.getFormattedMessage();
      assertTrue(
          diagnostic, diagnostic.contains("lastBlockedFrontier=WriterFrontier{writerNodeId=7"));
      assertTrue(diagnostic, diagnostic.contains("orderingKey=(" + Long.MIN_VALUE + ","));
      assertTrue(diagnostic, diagnostic.contains("barrier=true"));
      // The replicated entry also loses its progress and sorts before the local defaults.
      assertTrue(diagnostic, diagnostic.contains("bufferedHead=(0,-1,-1)"));
      assertTrue(diagnostic, diagnostic.contains("bufferedSearchIndex=-1"));
      assertTrue(diagnostic, diagnostic.contains("bufferedEntryCount=9"));
      assertTrue(diagnostic, diagnostic.contains("admissionBlockReason=WRITER_BACKLOG"));
      assertTrue(diagnostic, diagnostic.contains("retentionContainsUnsupportedProgress=true"));
      assertTrue(diagnostic, diagnostic.contains(directory.toString()));
      // Taking the diagnostic must not consume WAL requests, change ordering, or retain Tablets.
      assertEquals(readsBefore, walReads.get());
      assertEquals(scanStateBefore, iterator.getDiagnosticState());
      assertEquals(bytesBefore, queue.getRetainedTabletBytes());
      assertNull(queue.poll("consumer"));
    } finally {
      logger.detachAppender(appender);
      logger.setLevel(originalLevel);
      appender.stop();
    }
  }

  @Test
  public void testBlockedWriterBarrierRetriesLaterAndResumesAfterIdleBarrier() throws Exception {
    newQueue(mock(ConsensusReqReader.class), 1024 * 1024);
    tracker.recordAppliedProgress(2000, 7, 1);
    tracker.observePendingWriterSafeTimeBarrier(1000, 8, 0);
    assertTrue(pending().offer(request(1, 7, 2000)));
    for (int round = 0; round < 100; round++) {
      final PrefetchRoundResult result = queue.drivePrefetchOnce();
      assertEquals(PrefetchRoundResult.Type.RESCHEDULE_LATER, result.getType());
      assertTrue(result.getDelayMs() > 0);
    }
    assertEquals(0, conversions.get());
    assertEquals(0L, queue.getRetainedTabletBytes());
    tracker.observePendingWriterSafeTimeBarrier(3000, 8, 0);
    queue.drivePrefetchOnce();
    assertEvent(7, 2000);
  }

  @Test
  public void testAppliedBarrierCannotHideAnUnreadWriter() throws Exception {
    newQueue(mock(ConsensusReqReader.class), 1024 * 1024);
    installSafeFrontiers(1);
    assertTrue(pending().offer(request(1, 7, 2000)));
    assertEquals(PrefetchRoundResult.Type.RESCHEDULE_LATER, queue.drivePrefetchOnce().getType());
    assertEquals(0, conversions.get());
    assertNull(queue.poll("consumer"));
    assertTrue(pending().offer(request(-1, 8, 1000)));
    queue.drivePrefetchOnce();
    assertEvent(8, 1000);
    queue.drivePrefetchOnce();
    assertEvent(7, 2000);
  }

  @Test
  public void testLeaderOnlyReplayDropsPreviousWriterAfterRuntimeRetiresIt() throws Exception {
    newQueue(
        mock(ConsensusReqReader.class), 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(2, 5, true, Set.of(1, 5)));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(3, 1, true, Set.of(1, 5)));
    tracker.recordAppliedProgress(3000, 5, 0);
    tracker.observePendingWriterSafeTimeBarrier(3000, 5, 0);
    assertEquals(Set.of(1, 5), queue.getActiveWriterNodeIds());
    assertEquals(2L, queue.getActiveWriterCount());
    assertTrue(pending().offer(request(1, 1, 2000)));

    queue.drivePrefetchOnce();

    assertEvent(1, 2000);
    assertTrue(pending().offer(request(2, 1, 4000)));
    queue.drivePrefetchOnce();
    assertNull(queue.poll("consumer"));
    assertEquals(Set.of(1, 5), queue.getActiveWriterNodeIds());

    queue.applyRuntimeState(ConsensusRegionRuntimeState.leaderOnly(4, 1, true));
    queue.drivePrefetchOnce();

    assertEvent(1, 4000);
    assertEquals(Set.of(1), queue.getActiveWriterNodeIds());
    assertEquals(1L, queue.getActiveWriterCount());
  }

  @Test
  public void testLeaderOnlyReplayKeepsPreviousWriterUntilSafeFrontierIsConsumed()
      throws Exception {
    final File directory = temporaryFolder.newFolder("leader-only-delayed-wal");
    newQueue(walNode(directory, 1), 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(2, 5, true, Set.of(1, 5)));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(3, 1, true, Set.of(1, 5)));
    assertTrue(pending().offer(request(1, 1, 2000)));
    queue.drivePrefetchOnce();
    assertNull(queue.poll("consumer"));

    tracker.recordAppliedProgress(1000, 5, 1);
    tracker.observePendingWriterSafeTimeBarrier(3000, 5, 1);

    assertEquals(PrefetchRoundResult.Type.RESCHEDULE_LATER, queue.drivePrefetchOnce().getType());
    assertNull(queue.poll("consumer"));
    assertEquals(Set.of(1, 5), queue.getActiveWriterNodeIds());
    final Map<Integer, Object> replayStates = orderedWriterReplay();
    assertTrue(replayStates.containsKey(5));
    final ProgressWALIterator previousWriterIterator = orderedWriterIterator(replayStates, 5);

    queue.applyRuntimeState(ConsensusRegionRuntimeState.leaderOnly(4, 1, true));
    queue.drivePrefetchOnce();
    assertNull(queue.poll("consumer"));
    assertTrue(replayStates.containsKey(5));
    verify(previousWriterIterator, never()).close();

    final File data =
        new File(directory, WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX));
    try (WALWriter writer = new WALWriter(data, WALFileVersion.V3)) {
      writeEntry(writer, -1, 5, 1000, 1);
    }
    queue.drivePrefetchOnce();

    assertEventEventually(5, 1000);
    assertEventEventually(1, 2000);
    assertNull(queue.poll("consumer"));
    assertEquals(2, conversions.get());
    assertEquals(Set.of(1), queue.getActiveWriterNodeIds());

    for (int round = 0; round < 5; round++) {
      queue.drivePrefetchOnce();
    }
    assertFalse(replayStates.containsKey(5));
    verify(previousWriterIterator).close();

    tracker.recordAppliedProgress(4000, 5, 2);
    queue.drivePrefetchOnce();
    assertTrue(replayStates.containsKey(5));
    assertEquals(1L, orderedWriterConsumedLocalSeq(replayStates, 5));
  }

  @Test
  public void testLeaderOnlyHandoffRetirementClosesReplayStateAndReturnsToFastPath()
      throws Exception {
    newQueue(
        walNode(temporaryFolder.newFolder("leader-only-route-hint"), 1),
        1024 * 1024,
        TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(2, 5, true, Set.of(1, 5)));
    assertEquals(Set.of(5), queue.getActiveWriterNodeIds());
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(3, 1, true, Set.of(1, 5)));
    assertEquals(Set.of(1, 5), queue.getActiveWriterNodeIds());
    tracker.recordRemoteAppliedProgress(3000, 5, 0);
    assertTrue(pending().offer(request(1, 1, 2000)));

    final Method getOrCreateWriterReplay =
        ConsensusPrefetchingQueue.class.getDeclaredMethod("getOrCreateWriterReplay", int.class);
    getOrCreateWriterReplay.setAccessible(true);
    getOrCreateWriterReplay.invoke(queue, 5);
    final Map<Integer, Object> replayStates = orderedWriterReplay();
    final ProgressWALIterator previousWriterIterator = orderedWriterIterator(replayStates, 5);
    assertNotNull(previousWriterIterator);

    queue.drivePrefetchOnce();

    assertEquals(Set.of(1), queue.getActiveWriterNodeIds());
    assertFalse(replayStates.containsKey(5));
    verify(previousWriterIterator).close();
    assertEventEventually(1, 2000);

    tracker.recordAppliedProgress(4000, 1, 2);
    assertTrue(pending().offer(request(2, 1, 4000)));
    queue.drivePrefetchOnce();
    assertEventEventually(1, 4000);
    assertTrue(replayStates.isEmpty());
  }

  @Test
  public void testLeaderOnlyHandoffRetiresDrainedWriterWhileOtherWriterKeepsAdvancing()
      throws Exception {
    newQueue(
        mock(ConsensusReqReader.class), 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(2, 5, true, Set.of(1, 5)));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(3, 1, true, Set.of(1, 5)));
    tracker.recordRemoteAppliedProgress(1000, 5, 0);
    tracker.recordAppliedProgress(3000, 1, 0);
    assertTrue(pending().offer(request(1, 1, 2000)));

    queue.drivePrefetchOnce();
    assertEventEventually(1, 2000);
    assertEquals(Set.of(1), queue.getActiveWriterNodeIds());

    for (int round = 0; round < 50; round++) {
      tracker.recordAppliedProgress(3001 + round, 1, round + 1L);
      queue.drivePrefetchOnce();
      assertEquals(Set.of(1), queue.getActiveWriterNodeIds());
    }
  }

  @Test
  public void testRetiredWriterPendingSafeTimeBarrierBlocksNewLeaderUntilResolved()
      throws Exception {
    newQueue(
        mock(ConsensusReqReader.class), 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(2, 5, true, Set.of(1, 5)));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(3, 1, true, Set.of(1, 5)));
    tracker.recordRemoteAppliedProgress(1000, 5, 0);
    assertTrue(pending().offer(request(1, 1, 2000)));
    queue.drivePrefetchOnce();
    assertEventEventually(1, 2000);
    assertEquals(Set.of(1), queue.getActiveWriterNodeIds());

    tracker.observePendingWriterSafeTimeBarrier(1500, 5, 1);
    tracker.recordAppliedProgress(2000, 1, 2);
    assertTrue(pending().offer(request(3, 1, 2000, 2)));

    queue.drivePrefetchOnce();
    assertNull(queue.poll("consumer"));

    tracker.recordAppliedProgress(1000, 5, 1);
    assertTrue(pending().offer(request(2, 5, 1000, 1)));
    queue.drivePrefetchOnce();

    assertEventEventually(5, 1000);
    assertEventEventually(1, 2000);
    assertNull(queue.poll("consumer"));
  }

  @Test
  public void testPendingBatchRechecksRetiredWriterProgressBeforeFastPathRelease()
      throws Exception {
    final File directory = temporaryFolder.newFolder("leader-only-final-frontier-check");
    final WALNode reader = walNode(directory, 1);
    newQueue(reader, 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(2, 5, true, Set.of(1, 5)));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(3, 1, true, Set.of(1, 5)));
    tracker.recordRemoteAppliedProgress(0, 5, 0);
    tracker.recordAppliedProgress(2000, 1, 1);
    for (int round = 0; round < 5 && queue.getActiveWriterNodeIds().size() > 1; round++) {
      queue.drivePrefetchOnce();
    }
    assertEquals(Set.of(1), queue.getActiveWriterNodeIds());
    assertTrue(pending().offer(request(2, 1, 2000, 1)));

    final AtomicInteger frontierChecks = new AtomicInteger();
    doAnswer(
            invocation -> {
              final boolean changed = (Boolean) invocation.callRealMethod();
              if (frontierChecks.getAndIncrement() == 0) {
                final File data =
                    new File(
                        directory,
                        WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX));
                try (WALWriter writer = new WALWriter(data, WALFileVersion.V3)) {
                  writeEntry(writer, 1, 5, 1000, 1);
                }
                try (WALWriter ignored =
                    new WALWriter(
                        new File(
                            directory,
                            WALFileUtils.getLogFileName(1, 1, WALFileStatus.CONTAINS_SEARCH_INDEX)),
                        WALFileVersion.V3)) {}
                tracker.recordAppliedProgress(1000, 5, 1);
              }
              return changed;
            })
        .when(tracker)
        .hasSafeFrontierChangedForAnyWriterOutside(any(), anyLong());

    queue.drivePrefetchOnce();

    assertEventEventually(5, 1000);
    assertEventEventually(1, 2000);
    assertNull(queue.poll("consumer"));
    assertTrue(frontierChecks.get() >= 2);
  }

  @Test
  public void testRetiredWriterAdvancesAfterPendingSnapshotBeforeTimedFlush() throws Exception {
    retirePreviousLeader();
    assertTrue(pending().offer(request(1, 1, 2000)));
    advanceInactiveWriterAfterConversion(5);

    assertEquals(PrefetchRoundResult.Type.RESCHEDULE_NOW, queue.drivePrefetchOnce().getType());
    assertNull(queue.poll("consumer"));
    assertTrue(pending().isEmpty());
    assertEquals(1, conversions.get());
    assertTrue(queue.getRetainedTabletBytes() > 0);

    assertTrue(pending().offer(request(-1, 5, 1000, 1)));
    assertEventEventually(5, 1000);
    assertEventEventually(1, 2000);
    assertNull(queue.poll("consumer"));
    assertEquals(2, conversions.get());
    assertEquals(0L, queue.getRetainedTabletBytes());
  }

  @Test
  public void testFastPathEventPreparationAllowsWriterProgressAndRechecksOrder() throws Exception {
    retirePreviousLeader();
    assertTrue(pending().offer(request(1, 1, 2000)));
    final CountDownLatch preparingBatch = new CountDownLatch(1);
    final CountDownLatch resume = new CountDownLatch(1);
    doAnswer(
            invocation -> {
              preparingBatch.countDown();
              assertTrue(resume.await(30, TimeUnit.SECONDS));
              return "db";
            })
        .when(converter)
        .getDatabaseName();

    final ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      final Future<PrefetchRoundResult> round = executor.submit(queue::drivePrefetchOnce);
      assertTrue(preparingBatch.await(10, TimeUnit.SECONDS));
      // Both writers must be able to advance while the batch is still being built.
      executor
          .submit(
              () -> {
                tracker.recordAppliedProgress(3000, 1, 2);
                tracker.recordRemoteAppliedProgress(1000, 5, 1);
              })
          .get(10, TimeUnit.SECONDS);
      resume.countDown();
      assertEquals(
          PrefetchRoundResult.Type.RESCHEDULE_NOW, round.get(10, TimeUnit.SECONDS).getType());
    } finally {
      resume.countDown();
      executor.shutdownNow();
      executor.awaitTermination(10, TimeUnit.SECONDS);
    }

    assertNull(queue.poll("consumer"));
    assertEquals(1, conversions.get());
    assertTrue(queue.getRetainedTabletBytes() > 0);
    assertTrue(pending().offer(request(-1, 5, 1000, 1)));
    assertEventEventually(5, 1000);
    assertEventEventually(1, 2000);
    assertNull(queue.poll("consumer"));
    assertEquals(2, conversions.get());
    assertEquals(0L, queue.getRetainedTabletBytes());
  }

  @Test
  public void testRetiredWriterAdvancesBeforeFlushingPreviousRoundBatch() throws Exception {
    retirePreviousLeader();
    config.setSubscriptionConsensusBatchMaxDelayInMs(60000);
    config.setSubscriptionConsensusBatchMaxTabletCount(1);
    assertTrue(pending().offer(request(1, 1, 2000)));
    queue.drivePrefetchOnce();
    assertNull(queue.poll("consumer"));
    assertEquals(1, conversions.get());

    // The second tablet forces a flush while the first is still in the linger batch.
    tracker.recordAppliedProgress(3000, 1, 2);
    assertTrue(pending().offer(request(2, 1, 3000)));
    advanceInactiveWriterAfterConversion(5);
    assertEquals(PrefetchRoundResult.Type.RESCHEDULE_NOW, queue.drivePrefetchOnce().getType());
    assertNull(queue.poll("consumer"));
    assertTrue(pending().isEmpty());
    assertEquals(3L, queue.getCurrentReadSearchIndex());

    config.setSubscriptionConsensusBatchMaxDelayInMs(0);
    assertTrue(pending().offer(request(-1, 5, 1000, 1)));
    assertEventEventually(5, 1000);
    assertEventEventually(1, 2000);
    assertEventEventually(1, 3000);
    assertNull(queue.poll("consumer"));
    assertEquals(3, conversions.get());
    assertEquals(0L, queue.getRetainedTabletBytes());
  }

  @Test
  public void testInactiveWriterAdvancesBeforeWalCatchUpFlush() throws Exception {
    // The first request is from leader 7. Writer 8's older record follows it in the WAL.
    config.setSubscriptionConsensusBatchMaxWalEntries(1);
    newQueue(walNode(writeWal(1), 1), 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(ConsensusRegionRuntimeState.leaderOnly(2, 7, true));
    tracker.recordAppliedProgress(2000, 7, 1);
    advanceInactiveWriterAfterConversion(8);

    for (int round = 0; round < 20 && conversions.get() == 0; round++) {
      queue.drivePrefetchOnce();
    }
    assertEquals(1, conversions.get());
    assertNull(queue.poll("consumer"));

    config.setSubscriptionConsensusBatchMaxWalEntries(1024);
    assertEventEventually(8, 1000);
    assertEventEventually(7, 2000);
    assertNull(queue.poll("consumer"));
    assertEquals(2, conversions.get());
    assertEquals(0L, queue.getRetainedTabletBytes());
  }

  private void retirePreviousLeader() {
    newQueue(
        mock(ConsensusReqReader.class), 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(2, 5, true, Set.of(1, 5)));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(3, 1, true, Set.of(1, 5)));
    tracker.recordRemoteAppliedProgress(0, 5, 0);
    tracker.recordAppliedProgress(2000, 1, 1);
    queue.drivePrefetchOnce();
    assertEquals(Set.of(1), queue.getActiveWriterNodeIds());
  }

  private void advanceInactiveWriterAfterConversion(final int writerNodeId) {
    // The realtime merge reads safe times after converting the snapshotted leader request.
    doAnswer(
            invocation -> {
              tracker.recordRemoteAppliedProgress(1000, writerNodeId, 1);
              return invocation.callRealMethod();
            })
        .when(tracker)
        .snapshotEffectiveSafePtsWithVersion();
  }

  @Test
  public void testActiveLeaderProgressDoesNotStartOrderedWriterReplay() throws Exception {
    final File directory = temporaryFolder.newFolder("active-leader-progress");
    try (WALWriter writer =
        new WALWriter(
            new File(
                directory, WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX)),
            WALFileVersion.V3)) {
      for (int index = 1; index <= 100; index++) {
        writeEntry(writer, index, 1, 1000 + index, index);
      }
    }
    try (WALWriter ignored =
        new WALWriter(
            new File(
                directory,
                WALFileUtils.getLogFileName(1, 101, WALFileStatus.CONTAINS_SEARCH_INDEX)),
            WALFileVersion.V3)) {}
    final WALNode reader = walNode(directory, 101);
    newQueue(reader, 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(ConsensusRegionRuntimeState.leaderOnly(2, 1, true));
    tracker.recordAppliedProgress(1100, 1, 100);
    final Field searchIndexField =
        ConsensusPrefetchingQueue.class.getDeclaredField("nextExpectedSearchIndex");
    searchIndexField.setAccessible(true);
    ((AtomicLong) searchIndexField.get(queue)).set(101L);
    final Method resetWalPosition =
        ConsensusPrefetchingQueue.class.getDeclaredMethod(
            "resetSubscriptionWALPosition", long.class);
    resetWalPosition.setAccessible(true);
    resetWalPosition.invoke(queue, 101L);
    walReads.set(0);

    assertEquals(Set.of(1), queue.getActiveWriterNodeIds());
    for (int round = 0; round < 3; round++) {
      tracker.recordAppliedProgress(1101 + round, 1, 101 + round);
      queue.drivePrefetchOnce();
      assertEquals(0, walReads.get());
    }
    assertTrue(orderedWriterReplay().isEmpty());
  }

  @Test
  public void testOrderedAndFastReadersReportBrokenWalFileOnlyOnceOnLeaderOnlySwitch()
      throws Exception {
    final File directory = temporaryFolder.newFolder("leader-only-broken-wal");
    final File broken =
        new File(directory, WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX));
    Files.write(broken.toPath(), new byte[128]);
    try (WALWriter writer =
        new WALWriter(
            new File(
                directory, WALFileUtils.getLogFileName(1, 1, WALFileStatus.CONTAINS_SEARCH_INDEX)),
            WALFileVersion.V3)) {
      writeEntry(writer, 2, 1, 2000, 1);
      writeEntry(writer, -1, 5, 1000, 1);
    }
    try (WALWriter ignored =
        new WALWriter(
            new File(
                directory, WALFileUtils.getLogFileName(2, 2, WALFileStatus.CONTAINS_SEARCH_INDEX)),
            WALFileVersion.V3)) {}
    final WALNode reader = walNode(directory, 2);
    when(reader.getCurrentWALFileVersion()).thenReturn(2L);
    newQueue(reader, 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(2, 5, true, Set.of(1, 5)));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(3, 1, true, Set.of(1, 5)));
    tracker.recordAppliedProgress(1000, 5, 1);
    tracker.observePendingWriterSafeTimeBarrier(3000, 5, 1);
    Files.write(broken.toPath(), new byte[128]);

    queue.drivePrefetchOnce();
    assertEquals(1L, queue.getUnreadableWalFileCount());
    tracker.recordAppliedProgress(3000, 5, 1);
    tracker.recordAppliedProgress(4000, 1, 1);
    queue.applyRuntimeState(ConsensusRegionRuntimeState.leaderOnly(4, 1, true));
    assertTrue(pending().offer(request(3, 1, 4000, 1)));
    queue.drivePrefetchOnce();

    assertEquals(1L, queue.getUnreadableWalFileCount());
  }

  @Test
  public void testSingleWriterPendingLookupUsesWriterCountsInsteadOfEntryScan() throws Exception {
    config.setSubscriptionConsensusBatchMaxWalEntries(1);
    newQueue(
        mock(ConsensusReqReader.class),
        16 * 1024 * 1024,
        TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(ConsensusRegionRuntimeState.leaderOnly(2, 1, true));
    final Method hasInactiveWriter =
        pending().getClass().getDeclaredMethod("hasPendingEntriesForInactiveWriter", Set.class);
    hasInactiveWriter.setAccessible(true);

    final AtomicInteger nodeIdReads = new AtomicInteger();
    for (int index = 1; index <= 4096; index++) {
      final IndexedConsensusRequest request = spy(request(index, 1, 2000, index));
      doAnswer(
              invocation -> {
                nodeIdReads.incrementAndGet();
                return invocation.callRealMethod();
              })
          .when(request)
          .getNodeId();
      assertTrue(pending().offer(request));
    }
    final int nodeIdReadsBeforeLookup = nodeIdReads.get();
    for (int round = 0; round < 5; round++) {
      assertFalse((Boolean) hasInactiveWriter.invoke(pending(), Set.of(1)));
    }
    assertEquals(nodeIdReadsBeforeLookup, nodeIdReads.get());
  }

  @Test
  public void testLeaderOnlyReplayRetiresRemoteHandoffProgressWithoutLocalWal() throws Exception {
    newQueue(
        mock(ConsensusReqReader.class), 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(2, 5, true, Set.of(1, 5)));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(3, 1, true, Set.of(1, 5)));
    tracker.recordRemoteAppliedProgress(0, 5, 0);
    assertTrue(pending().offer(request(1, 1, 2000)));

    assertEquals(PrefetchRoundResult.Type.RESCHEDULE_NOW, queue.drivePrefetchOnce().getType());
    assertNull(queue.poll("consumer"));
    queue.drivePrefetchOnce();

    assertEvent(1, 2000);
    assertEquals(Set.of(1), queue.getActiveWriterNodeIds());
  }

  @Test
  public void testLeaderOnlyReplayRetiresBarrierOnlyHandoffWriterWithoutAppliedProgress()
      throws Exception {
    newQueue(
        mock(ConsensusReqReader.class), 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(2, 5, true, Set.of(1, 5)));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(3, 1, true, Set.of(1, 5)));
    tracker.observePendingWriterSafeTimeBarrier(1000, 5, 0);
    assertTrue(pending().offer(request(1, 1, 2000)));

    assertEquals(PrefetchRoundResult.Type.RESCHEDULE_NOW, queue.drivePrefetchOnce().getType());
    assertNull(queue.poll("consumer"));
    assertEquals(Set.of(1), queue.getActiveWriterNodeIds());

    queue.drivePrefetchOnce();

    assertEvent(1, 2000);
  }

  @Test
  public void testLeaderOnlyReplayRetiresHandoffWriterWithoutSafeFrontier() throws Exception {
    newQueue(
        mock(ConsensusReqReader.class), 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(2, 5, true, Set.of(1, 5)));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(3, 1, true, Set.of(1, 5)));
    assertFalse(tracker.snapshotSafeFrontiers().containsKey(5));
    assertTrue(pending().offer(request(1, 1, 2000)));

    assertEquals(PrefetchRoundResult.Type.RESCHEDULE_LATER, queue.drivePrefetchOnce().getType());
    assertNull(queue.poll("consumer"));
    assertEquals(Set.of(1, 5), queue.getActiveWriterNodeIds());

    Thread.sleep(1100L);

    assertEquals(PrefetchRoundResult.Type.RESCHEDULE_NOW, queue.drivePrefetchOnce().getType());
    assertEquals(Set.of(1), queue.getActiveWriterNodeIds());

    queue.drivePrefetchOnce();

    assertEvent(1, 2000);
  }

  @Test
  public void testLeaderOnlyReplayKeepsHandoffWriterWithPendingSafeTimeBarrier() throws Exception {
    newQueue(
        mock(ConsensusReqReader.class), 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(2, 5, true, Set.of(1, 5)));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(3, 1, true, Set.of(1, 5)));
    tracker.observePendingWriterSafeTimeBarrier(1000, 5, 1);
    assertTrue(pending().offer(request(1, 1, 2000)));

    assertEquals(PrefetchRoundResult.Type.RESCHEDULE_LATER, queue.drivePrefetchOnce().getType());

    assertNull(queue.poll("consumer"));
    assertEquals(Set.of(1, 5), queue.getActiveWriterNodeIds());
  }

  @Test
  public void testLeaderOnlyReplayDoesNotDropUnreadRemoteProgress() throws Exception {
    final File directory = temporaryFolder.newFolder("leader-only-remote-delayed-wal");
    final WALNode reader = walNode(directory, 1);
    final AtomicInteger walRollAttempts = new AtomicInteger();
    doAnswer(
            invocation -> {
              if (walRollAttempts.getAndIncrement() == 0) {
                return null;
              }
              final File data =
                  new File(
                      directory,
                      WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX));
              try (WALWriter writer = new WALWriter(data, WALFileVersion.V3)) {
                writeEntry(writer, -1, 5, 1000, 1);
              }
              try (WALWriter ignored =
                  new WALWriter(
                      new File(
                          directory,
                          WALFileUtils.getLogFileName(1, 1, WALFileStatus.CONTAINS_SEARCH_INDEX)),
                      WALFileVersion.V3)) {}
              return null;
            })
        .when(reader)
        .rollWALFile();
    newQueue(reader, 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(2, 5, true, Set.of(1, 5)));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(3, 1, true, Set.of(1, 5)));
    tracker.observePendingWriterSafeTimeBarrier(1000, 5, 1);
    assertTrue(pending().offer(request(1, 1, 2000)));

    queue.drivePrefetchOnce();
    assertNull(queue.poll("consumer"));
    assertEquals(Set.of(1, 5), queue.getActiveWriterNodeIds());

    queue.applyRuntimeState(ConsensusRegionRuntimeState.leaderOnly(4, 1, true));
    tracker.recordRemoteAppliedProgress(0, 5, 1);
    queue.drivePrefetchOnce();
    assertNull(queue.poll("consumer"));

    Thread.sleep(1200L);
    queue.drivePrefetchOnce();
    assertNull(queue.poll("consumer"));

    Thread.sleep(1200L);
    queue.drivePrefetchOnce();

    // The WAL scan may yield after the remote entry and reschedule the local one.
    assertEventEventually(5, 1000);
    assertEventEventually(1, 2000);
    assertNull(queue.poll("consumer"));
    assertEquals(2, walRollAttempts.get());
  }

  @Test
  public void testOrderedWriterWalRollIsBoundedWhenAppliedFrontierKeepsAdvancing()
      throws Exception {
    final WALNode reader = walNode(temporaryFolder.newFolder("bounded-wal-roll"), 1);
    newQueue(reader, 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    tracker.recordRemoteAppliedProgress(1000, 5, 1);

    final Field replayField =
        ConsensusPrefetchingQueue.class.getDeclaredField("orderedWriterReplay");
    replayField.setAccessible(true);
    @SuppressWarnings("unchecked")
    final Map<Integer, Object> replayStates = (Map<Integer, Object>) replayField.get(queue);
    final Method getOrCreateWriterReplay =
        ConsensusPrefetchingQueue.class.getDeclaredMethod("getOrCreateWriterReplay", int.class);
    getOrCreateWriterReplay.setAccessible(true);
    final Object state = getOrCreateWriterReplay.invoke(queue, 5);

    final Method forceWalRoll =
        ConsensusPrefetchingQueue.class.getDeclaredMethod(
            "forceOrderedWriterWalRollIfNeeded",
            int.class,
            state.getClass(),
            ProgressWALIterator.ScanBudget.class);
    forceWalRoll.setAccessible(true);
    final Field retryAfterField = state.getClass().getDeclaredField("walRollRetryAfterNanos");
    retryAfterField.setAccessible(true);
    final Field retryDelayField = state.getClass().getDeclaredField("walRollRetryDelayNanos");
    retryDelayField.setAccessible(true);
    final Field consumedLocalSeqField = state.getClass().getDeclaredField("consumedLocalSeq");
    consumedLocalSeqField.setAccessible(true);
    final Field maxAttemptsField =
        ConsensusPrefetchingQueue.class.getDeclaredField("MAX_ORDERED_WRITER_WAL_ROLL_ATTEMPTS");
    maxAttemptsField.setAccessible(true);
    final int maxAttempts = maxAttemptsField.getInt(null);
    final Field maxDelayField =
        ConsensusPrefetchingQueue.class.getDeclaredField(
            "MAX_ORDERED_WRITER_WAL_ROLL_RETRY_DELAY_NANOS");
    maxDelayField.setAccessible(true);
    final Method retryDelayMethod =
        ConsensusPrefetchingQueue.class.getDeclaredMethod("getOrderedWriterWalRollRetryDelayNanos");
    retryDelayMethod.setAccessible(true);
    final long initialDelay = (Long) retryDelayMethod.invoke(queue);
    final long maxDelay = Math.max(maxDelayField.getLong(null), initialDelay);
    final Field lastRollField =
        ConsensusPrefetchingQueue.class.getDeclaredField("lastOrderedWriterWalRollNanos");
    lastRollField.setAccessible(true);

    assertEquals(state, replayStates.get(5));
    assertFalse(
        (Boolean)
            forceWalRoll.invoke(
                queue, 5, state, new ProgressWALIterator.ScanBudget(1024, Long.MAX_VALUE)));
    for (int attempt = 0; attempt < maxAttempts + 2; attempt++) {
      // Bypass the wall-clock delay so this test exercises the attempt budget directly.
      retryAfterField.setLong(state, 0L);
      lastRollField.setLong(queue, Long.MIN_VALUE);
      final boolean retryable =
          (Boolean)
              forceWalRoll.invoke(
                  queue, 5, state, new ProgressWALIterator.ScanBudget(1024, Long.MAX_VALUE));
      assertEquals(attempt < maxAttempts, retryable);
      if (attempt < maxAttempts) {
        final long delayAfterAttempt = retryDelayField.getLong(state);
        assertEquals(Math.min(initialDelay * (1L << (attempt + 1)), maxDelay), delayAfterAttempt);
      }
      // Consume the previous applied frontier while keeping the next frontier unresolved. This
      // must not reset the retry budget for the existing roll episode.
      consumedLocalSeqField.setLong(state, attempt + 1L);
      tracker.recordRemoteAppliedProgress(1000 + attempt + 1L, 5, attempt + 2L);
    }

    verify(reader, times(maxAttempts)).rollWALFile();
    verify(reader, times(maxAttempts)).getCurrentWALMetaDataSnapshot();
  }

  @Test
  public void testOrderedWriterWalRollSkipsLiveWalContainingAppliedFrontier() throws Exception {
    final WALNode reader = walNode(temporaryFolder.newFolder("live-wal-roll"), 1);
    final WALMetaData liveMetadata = new WALMetaData();
    liveMetadata.add(1, 1, 0, 900, 5, 1);
    when(reader.getCurrentWALMetaDataSnapshot()).thenReturn(liveMetadata);
    newQueue(reader, 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    tracker.recordRemoteAppliedProgress(1000, 5, 1);

    final Method getOrCreateWriterReplay =
        ConsensusPrefetchingQueue.class.getDeclaredMethod("getOrCreateWriterReplay", int.class);
    getOrCreateWriterReplay.setAccessible(true);
    final Object state = getOrCreateWriterReplay.invoke(queue, 5);
    final Field retryAfterField = state.getClass().getDeclaredField("walRollRetryAfterNanos");
    retryAfterField.setAccessible(true);
    final Method forceWalRoll =
        ConsensusPrefetchingQueue.class.getDeclaredMethod(
            "forceOrderedWriterWalRollIfNeeded",
            int.class,
            state.getClass(),
            ProgressWALIterator.ScanBudget.class);
    forceWalRoll.setAccessible(true);

    assertFalse(
        (Boolean)
            forceWalRoll.invoke(
                queue, 5, state, new ProgressWALIterator.ScanBudget(1024, Long.MAX_VALUE)));
    retryAfterField.setLong(state, 0L);
    assertTrue(
        (Boolean)
            forceWalRoll.invoke(
                queue, 5, state, new ProgressWALIterator.ScanBudget(1024, Long.MAX_VALUE)));
    verify(reader, never()).rollWALFile();
  }

  @Test
  public void testOrderedWriterWalRollBackoffSkipsLiveWalProbe() throws Exception {
    final WALNode reader = walNode(temporaryFolder.newFolder("backoff-wal-roll"), 1);
    when(reader.getCurrentWALMetaDataSnapshot()).thenReturn(null);
    newQueue(reader, 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    tracker.recordRemoteAppliedProgress(1000, 5, 1);

    final Method getOrCreateWriterReplay =
        ConsensusPrefetchingQueue.class.getDeclaredMethod("getOrCreateWriterReplay", int.class);
    getOrCreateWriterReplay.setAccessible(true);
    final Object state = getOrCreateWriterReplay.invoke(queue, 5);
    final Method forceWalRoll =
        ConsensusPrefetchingQueue.class.getDeclaredMethod(
            "forceOrderedWriterWalRollIfNeeded",
            int.class,
            state.getClass(),
            ProgressWALIterator.ScanBudget.class);
    forceWalRoll.setAccessible(true);
    final ProgressWALIterator.ScanBudget scanBudget =
        new ProgressWALIterator.ScanBudget(1024, Long.MAX_VALUE);

    // Give asynchronous WAL flush its configured window before probing live metadata.
    assertFalse((Boolean) forceWalRoll.invoke(queue, 5, state, scanBudget));
    verify(reader, never()).getCurrentWALMetaDataSnapshot();
    verify(reader, never()).rollWALFile();

    final Field retryAfterField = state.getClass().getDeclaredField("walRollRetryAfterNanos");
    retryAfterField.setAccessible(true);
    assertFalse((Boolean) forceWalRoll.invoke(queue, 5, state, scanBudget));
    retryAfterField.setLong(state, 0L);
    assertTrue((Boolean) forceWalRoll.invoke(queue, 5, state, scanBudget));
    assertFalse(
        (Boolean)
            forceWalRoll.invoke(
                queue, 5, state, new ProgressWALIterator.ScanBudget(1024, Long.MAX_VALUE)));
    retryAfterField.setLong(state, 0L);
    assertFalse(
        (Boolean)
            forceWalRoll.invoke(
                queue, 5, state, new ProgressWALIterator.ScanBudget(1024, Long.MAX_VALUE)));
    verify(reader, times(1)).getCurrentWALMetaDataSnapshot();
    verify(reader, times(1)).rollWALFile();
  }

  @Test
  public void testConsumedFrontierCannotBypassQueueWalRollInterval() throws Exception {
    final WALNode reader = walNode(temporaryFolder.newFolder("consumed-frontier-wal-roll"), 1);
    when(reader.getCurrentWALMetaDataSnapshot()).thenReturn(null);
    newQueue(reader, 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    tracker.recordRemoteAppliedProgress(1000, 5, 1);

    final Method getOrCreateWriterReplay =
        ConsensusPrefetchingQueue.class.getDeclaredMethod("getOrCreateWriterReplay", int.class);
    getOrCreateWriterReplay.setAccessible(true);
    final Object state = getOrCreateWriterReplay.invoke(queue, 5);
    final Method forceWalRoll =
        ConsensusPrefetchingQueue.class.getDeclaredMethod(
            "forceOrderedWriterWalRollIfNeeded",
            int.class,
            state.getClass(),
            ProgressWALIterator.ScanBudget.class);
    forceWalRoll.setAccessible(true);
    final Field retryAfterField = state.getClass().getDeclaredField("walRollRetryAfterNanos");
    retryAfterField.setAccessible(true);
    final Field lastRollField =
        ConsensusPrefetchingQueue.class.getDeclaredField("lastOrderedWriterWalRollNanos");
    lastRollField.setAccessible(true);
    final Field consumedLocalSeqField = state.getClass().getDeclaredField("consumedLocalSeq");
    consumedLocalSeqField.setAccessible(true);
    final ProgressWALIterator.ScanBudget scanBudget =
        new ProgressWALIterator.ScanBudget(1024, Long.MAX_VALUE);

    assertFalse(
        (Boolean)
            forceWalRoll.invoke(
                queue, 5, state, new ProgressWALIterator.ScanBudget(1024, Long.MAX_VALUE)));
    retryAfterField.setLong(state, 0L);
    assertTrue((Boolean) forceWalRoll.invoke(queue, 5, state, scanBudget));
    verify(reader, times(1)).rollWALFile();

    consumedLocalSeqField.setLong(state, 1L);
    tracker.recordRemoteAppliedProgress(2000, 5, 2);
    // Even if the per-frontier deadline is cleared, consuming the previous frontier cannot
    // bypass the queue-wide minimum interval between blocking WAL rolls.
    retryAfterField.setLong(state, 0L);
    lastRollField.setLong(queue, System.nanoTime());
    assertFalse(
        (Boolean)
            forceWalRoll.invoke(
                queue, 5, state, new ProgressWALIterator.ScanBudget(1024, Long.MAX_VALUE)));
    verify(reader, times(1)).getCurrentWALMetaDataSnapshot();
    verify(reader, times(1)).rollWALFile();
  }

  @Test
  public void testLeaderOnlyReplayKeepsHandoffWritersAcrossRuntimeRefresh() throws Exception {
    newQueue(
        mock(ConsensusReqReader.class), 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    final Set<Integer> writers = Set.of(1, 5, 7);
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(2, 5, true, writers));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(3, 1, true, writers));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(4, 7, true, writers));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(5, 7, true, writers));
    tracker.recordRemoteAppliedProgress(1500, 5, 1);
    tracker.observePendingWriterSafeTimeBarrier(3000, 1, 0);
    tracker.observePendingWriterSafeTimeBarrier(1000, 5, 0);
    assertTrue(pending().offer(request(1, 7, 2000)));

    assertEquals(PrefetchRoundResult.Type.RESCHEDULE_NOW, queue.drivePrefetchOnce().getType());

    assertNull(queue.poll("consumer"));
    assertEquals(Set.of(5, 7), queue.getActiveWriterNodeIds());
    queue.drivePrefetchOnce();
    assertNull(queue.poll("consumer"));

    tracker.recordAppliedProgress(1500, 5, 1);
    tracker.observePendingWriterSafeTimeBarrier(3000, 5, 1);
    assertTrue(pending().offer(request(-1, 5, 1500, 1)));
    queue.drivePrefetchOnce();

    assertEvent(5, 1500);
    assertEvent(7, 2000);
    assertNull(queue.poll("consumer"));
  }

  @Test
  public void testLeaderOnlyReplayKeepsPreviousWriterWhenSafeTimeIsUnavailable() throws Exception {
    newQueue(
        mock(ConsensusReqReader.class), 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.setActiveWriterNodeIds(Set.of(5));
    queue.setPreferredWriterNodeId(5);
    queue.setPreferredWriterNodeId(1);
    tracker.recordAppliedProgress(0, 5, 0);
    assertTrue(pending().offer(request(1, 1, 0)));

    queue.drivePrefetchOnce();

    assertNull(queue.poll("consumer"));
    assertEquals(Set.of(1, 5), queue.getActiveWriterNodeIds());
  }

  @Test
  public void testLeaderOnlyReplayContinuesAfterProgressWithoutRetiredWriterRelease()
      throws Exception {
    newQueue(
        mock(ConsensusReqReader.class), 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(ConsensusRegionRuntimeState.leaderOnly(2, 1, true));
    assertTrue(pending().offer(request(1, 1, 2000)));

    final AtomicInteger safeFrontierSnapshots = new AtomicInteger();
    doAnswer(
            invocation -> {
              final int snapshot = safeFrontierSnapshots.getAndIncrement();
              final Object result = invocation.callRealMethod();
              if (snapshot == 0) {
                tracker.recordAppliedProgress(1000, 1, 1);
              } else if (snapshot == 1) {
                tracker.recordAppliedProgress(1000, 1, 2);
              }
              return result;
            })
        .when(tracker)
        .snapshotSafeFrontiersWithVersion();

    queue.drivePrefetchOnce();

    assertEvent(1, 2000);
    assertNull(queue.poll("consumer"));
    assertEquals(1, conversions.get());
  }

  @Test
  public void testLeaderOnlyReplayBoundsSafeFrontierRefreshAfterRetiredWriterRelease()
      throws Exception {
    newQueue(
        mock(ConsensusReqReader.class), 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(ConsensusRegionRuntimeState.leaderOnly(2, 1, true));
    final Method getOrCreateWriterReplay =
        ConsensusPrefetchingQueue.class.getDeclaredMethod("getOrCreateWriterReplay", int.class);
    getOrCreateWriterReplay.setAccessible(true);
    getOrCreateWriterReplay.invoke(queue, 5);
    assertTrue(pending().offer(request(1, 1, 2000)));

    final AtomicInteger safeFrontierSnapshots = new AtomicInteger();
    doAnswer(
            invocation -> {
              final int snapshot = safeFrontierSnapshots.getAndIncrement();
              final Object result = invocation.callRealMethod();
              if (snapshot < 4) {
                tracker.recordAppliedProgress(1000, 1, snapshot + 1L);
              }
              return result;
            })
        .when(tracker)
        .snapshotSafeFrontiersWithVersion();

    assertEquals(PrefetchRoundResult.Type.RESCHEDULE_NOW, queue.drivePrefetchOnce().getType());

    assertEquals(2, safeFrontierSnapshots.get());
    assertNull(queue.poll("consumer"));
  }

  @Test
  public void testLeaderOnlyReplayWaitsForUnreadRetiredWriterUntilWalVisibility() throws Exception {
    final File directory = temporaryFolder.newFolder("leader-only-unseen-writer-wal");
    newQueue(walNode(directory, 1), 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(2, 5, true, Set.of(1, 5, 7)));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(3, 1, true, Set.of(1, 5, 7)));
    tracker.recordAppliedProgress(0, 5, 0);
    tracker.observePendingWriterSafeTimeBarrier(3000, 1, 0);
    assertEquals(Set.of(1, 5), queue.getActiveWriterNodeIds());
    assertTrue(pending().offer(request(1, 1, 2000)));

    queue.drivePrefetchOnce();
    assertEquals(0, conversions.get());
    assertNull(queue.poll("consumer"));

    queue.applyRuntimeState(ConsensusRegionRuntimeState.leaderOnly(4, 1, true));
    assertEquals(Set.of(1), queue.getActiveWriterNodeIds());
    final AtomicInteger safeFrontierSnapshots = new AtomicInteger();
    doAnswer(
            invocation -> {
              final int snapshot = safeFrontierSnapshots.getAndIncrement();
              final Object result = invocation.callRealMethod();
              if (snapshot == 0) {
                tracker.recordAppliedProgress(5000, 1, 0);
              } else if (snapshot == 1) {
                tracker.recordAppliedProgress(0, 5, 1);
              }
              return result;
            })
        .when(tracker)
        .snapshotSafeFrontiersWithVersion();
    tracker.recordAppliedProgress(4000, 1, 0);

    for (int round = 0; round < 10; round++) {
      assertEquals(PrefetchRoundResult.Type.RESCHEDULE_LATER, queue.drivePrefetchOnce().getType());
    }
    assertEquals(3, safeFrontierSnapshots.get());
    assertEquals(0, conversions.get());
    assertEquals(0L, queue.getRetainedTabletBytes());
    assertNull(queue.poll("consumer"));

    final File data =
        new File(directory, WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX));
    try (WALWriter writer = new WALWriter(data, WALFileVersion.V3)) {
      writeEntry(writer, -1, 5, 1000, 1);
    }
    try (WALWriter ignored =
        new WALWriter(
            new File(
                directory, WALFileUtils.getLogFileName(1, 1, WALFileStatus.CONTAINS_SEARCH_INDEX)),
            WALFileVersion.V3)) {}
    queue.drivePrefetchOnce();

    assertEventEventually(5, 1000);
    assertEventEventually(1, 2000);
    assertNull(queue.poll("consumer"));
    assertEquals(2, conversions.get());
  }

  @Test
  public void testLeaderOnlyReplayReleasesRetiredCaughtUpWriterWithoutSafeTime() throws Exception {
    newQueue(
        mock(ConsensusReqReader.class), 1024 * 1024, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(2, 5, true, Set.of(1, 5)));
    queue.applyRuntimeState(new ConsensusRegionRuntimeState(3, 1, true, Set.of(1, 5)));
    tracker.recordAppliedProgress(0, 5, 0);
    assertTrue(pending().offer(request(1, 1, 2000)));

    queue.drivePrefetchOnce();
    assertNull(queue.poll("consumer"));
    assertEquals(0, conversions.get());

    queue.applyRuntimeState(ConsensusRegionRuntimeState.leaderOnly(4, 1, true));
    queue.drivePrefetchOnce();

    assertEvent(1, 2000);
    assertNull(queue.poll("consumer"));
    assertEquals(1, conversions.get());
    assertEquals(Set.of(1), queue.getActiveWriterNodeIds());
  }

  @Test
  public void testDefaultPendingBatchBoundaryKeepsWriterOrdering() throws Exception {
    config.setSubscriptionConsensusBatchMaxDelayInMs(50);
    newQueue(mock(ConsensusReqReader.class), 16 * 1024 * 1024);
    installSafeFrontiers(1024);
    for (int index = 1; index <= 1024; index++) {
      assertTrue(pending().offer(request(index, 7, 2000)));
    }
    assertTrue(pending().offer(request(-1, 8, 1000)));
    queue.drivePrefetchOnce();
    assertEvent(8, 1000);
    consumeRemainingWriterSeven(1024);
  }

  @Test
  public void testPendingOrderingFitsOneTabletMemoryBudget() throws Exception {
    newQueue(mock(ConsensusReqReader.class), oneTabletBudget());
    installSafeFrontiers(1024);
    for (int index = 1; index <= 1024; index++) {
      assertTrue(pending().offer(request(index, 7, 2000)));
    }
    assertTrue(pending().offer(request(-1, 8, 1000)));
    queue.drivePrefetchOnce();
    assertEvent(8, 1000);
    consumeRemainingWriterSeven(1024);
  }

  @Test
  public void testWalOrderingReadsOlderWriterBeyondRoundBudgetWithoutTabletBacklog()
      throws Exception {
    final File directory = writeWal(1024);
    final WALNode walNode = walNode(directory, 1024);
    config.setSubscriptionConsensusBatchMaxWalEntries(32);
    newQueue(walNode, oneTabletBudget());
    installSafeFrontiers(1024);
    queue.drivePrefetchOnce();
    assertEquals(0, conversions.get());
    assertEquals(0L, queue.getRetainedTabletBytes());
    SubscriptionEvent first = null;
    for (int round = 0; round < 500 && first == null; round++) {
      final int readsBefore = walReads.get();
      queue.drivePrefetchOnce();
      assertTrue(walReads.get() - readsBefore <= 32);
      first = queue.poll("consumer");
    }
    assertNotNull(first);
    assertEquals(8, first.getCommitContext().getWriterId().getNodeId());
    assertEquals(1000L, first.getCommitContext().getWriterProgress().getPhysicalTime());
    assertTrue(queue.ack("consumer", first.getCommitContext()));
    consumeRemainingWriterSeven(1024);
  }

  @Test
  public void testOrderedReplayResumesAfterSharedWalScanBudgetYields() throws Exception {
    newQueue(walNode(writeWal(1), 1), 1024 * 1024);
    installSafeFrontiers(1);
    final Method driveOrderedReplay =
        ConsensusPrefetchingQueue.class.getDeclaredMethod(
            "driveOrderedWriterReplay",
            long.class,
            int.class,
            int.class,
            long.class,
            int.class,
            ProgressWALIterator.ScanBudget.class);
    driveOrderedReplay.setAccessible(true);
    final ProgressWALIterator.ScanBudget scanBudget =
        new ProgressWALIterator.ScanBudget(1, Long.MAX_VALUE);
    final PrefetchRoundResult result =
        (PrefetchRoundResult)
            driveOrderedReplay.invoke(queue, 0L, 1024, 512, 16 * 1024 * 1024L, 0, scanBudget);

    assertTrue(scanBudget.hasYielded());
    assertEquals(PrefetchRoundResult.Type.RESCHEDULE_NOW, result.getType());
    // A single physical entry remains buffered until the next writer request establishes its end.
    assertEquals(0, walReads.get());
    assertEquals(0, conversions.get());
    assertEquals(0L, queue.getRetainedTabletBytes());
    assertNull(queue.poll("consumer"));

    for (int round = 0; round < 20 && queue.getPrefetchedEventCount() == 0; round++) {
      queue.drivePrefetchOnce();
    }
    assertEvent(8, 1000);
    consumeRemainingWriterSeven(1);
    assertEquals(2, conversions.get());
  }

  @Test
  public void testDeactivationReleasesRawWriterHeads() throws Exception {
    newQueue(walNode(writeWal(1), 1), oneTabletBudget());
    tracker.recordAppliedProgress(2000, 7, 1);
    tracker.observePendingWriterSafeTimeBarrier(500, 8, 0);
    queue.drivePrefetchOnce();
    assertTrue(queue.getRetainedRequestBytes() > 0);
    assertEquals(1, conversions.get());
    queue.setActive(false);
    assertEquals(0L, queue.getRetainedRequestBytes());
    assertEquals(0L, queue.getRetainedTabletBytes());
  }

  @Test
  public void testAppliedWriterWaitsForWalVisibilityAndResumesOnRefresh() throws Exception {
    final File directory = temporaryFolder.newFolder("delayed-wal");
    final WALNode walNode = walNode(directory, 1);
    newQueue(walNode, oneTabletBudget());
    installSafeFrontiers(1);
    assertTrue(pending().offer(request(1, 7, 2000)));
    for (int round = 0; round < 10; round++) {
      assertEquals(PrefetchRoundResult.Type.RESCHEDULE_LATER, queue.drivePrefetchOnce().getType());
    }
    assertEquals(0, conversions.get());
    assertEquals(0L, queue.getRetainedTabletBytes());
    final File data =
        new File(directory, WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX));
    try (WALWriter writer = new WALWriter(data, WALFileVersion.V3)) {
      writeEntry(writer, 1, 7, 2000, 1);
      writeEntry(writer, -1, 8, 1000, 1);
    }
    try (WALWriter ignored =
        new WALWriter(
            new File(
                directory, WALFileUtils.getLogFileName(1, 1, WALFileStatus.CONTAINS_SEARCH_INDEX)),
            WALFileVersion.V3)) {
      // The independent readers must refresh after previously exhausting an empty directory.
    }
    queue.drivePrefetchOnce();
    assertEventEventually(8, 1000);
    assertEventEventually(7, 2000);
    assertNull(queue.poll("consumer"));
  }

  @Test
  public void testWalAndPendingCopiesAreMaterializedOnce() throws Exception {
    newQueue(walNode(writeWal(2), 2), 1024 * 1024);
    installSafeFrontiers(2);
    assertTrue(pending().offer(request(1, 7, 2000)));
    assertTrue(pending().offer(request(2, 7, 2000)));
    assertTrue(pending().offer(request(-1, 8, 1000)));
    queue.drivePrefetchOnce();
    assertEventEventually(8, 1000);
    consumeRemainingWriterSeven(2);
    for (int round = 0; round < 10; round++) {
      queue.drivePrefetchOnce();
    }
    assertEquals(3, conversions.get());
    assertEquals(0, queue.getPendingEventCount());
    assertEquals(0, queue.getPrefetchedEventCount());
  }

  @Test
  public void testOrderedReadersReportBrokenWalFileOnlyOnce() throws Exception {
    final File directory = temporaryFolder.newFolder("broken-wal");
    final File broken =
        new File(directory, WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX));
    Files.write(broken.toPath(), new byte[128]);
    try (WALWriter writer =
        new WALWriter(
            new File(
                directory, WALFileUtils.getLogFileName(1, 1, WALFileStatus.CONTAINS_SEARCH_INDEX)),
            WALFileVersion.V3)) {
      writeEntry(writer, 2, 7, 2000, 2);
      writeEntry(writer, -1, 8, 1000, 1);
    }
    try (WALWriter ignored =
        new WALWriter(
            new File(
                directory, WALFileUtils.getLogFileName(2, 2, WALFileStatus.CONTAINS_SEARCH_INDEX)),
            WALFileVersion.V3)) {
      // Keep both the unreadable prefix and the intact data file historical.
    }
    final WALNode walNode = walNode(directory, 2);
    when(walNode.getCurrentWALFileVersion()).thenReturn(2L);
    newQueue(walNode, 1024 * 1024);
    installSafeFrontiers(2);
    // Retention initialization may recover an unreadable footer. Corrupt the sealed prefix after
    // initialization to exercise the subscription readers' error reporting, rather than recovery.
    Files.write(broken.toPath(), new byte[128]);
    queue.drivePrefetchOnce();
    final SubscriptionEvent error = queue.poll("consumer");
    assertNotNull(error);
    assertEquals(
        SubscriptionPollResponseType.ERROR.getType(), error.getCurrentResponse().getResponseType());
    assertEquals(1L, queue.getUnreadableWalFileCount());
    assertEventEventually(8, 1000);
    assertEventEventually(7, 2000);
    queue.drivePrefetchOnce();
    assertEquals(1L, queue.getUnreadableWalFileCount());
    assertEquals(1L, queue.getWalGapSkippedEntries());
    assertNull(queue.poll("consumer"));
  }

  private void consumeRemainingWriterSeven(final int expectedCount) throws Exception {
    int tablets = 0;
    long lastSeq = 0;
    for (int round = 0; round < expectedCount * 4 + 100 && tablets < expectedCount; round++) {
      final int readsBefore = walReads.get();
      queue.drivePrefetchOnce();
      assertTrue(
          walReads.get() - readsBefore <= config.getSubscriptionConsensusBatchMaxWalEntries());
      SubscriptionEvent event;
      while ((event = queue.poll("consumer")) != null) {
        assertEquals(7, event.getCommitContext().getWriterId().getNodeId());
        assertEquals(2000L, event.getCommitContext().getWriterProgress().getPhysicalTime());
        assertTrue(event.getCommitContext().getWriterProgress().getLocalSeq() > lastSeq);
        lastSeq = event.getCommitContext().getWriterProgress().getLocalSeq();
        tablets += ((TabletsPayload) event.getCurrentResponse().getPayload()).getTablets().size();
        assertTrue(queue.ack("consumer", event.getCommitContext()));
      }
      assertTrue(queue.getRetainedTabletBytes() <= queue.getSubscriptionMemoryLimitInBytes());
      if (tablets < expectedCount && config.getSubscriptionConsensusBatchMaxDelayInMs() > 0) {
        Thread.sleep(60);
      }
    }
    assertEquals(expectedCount, tablets);
    assertEquals(expectedCount, lastSeq);
    assertEquals(0L, queue.getRetainedTabletBytes());
  }

  private void assertEvent(final int writerNodeId, final long physicalTime) {
    assertEvent(queue.poll("consumer"), writerNodeId, physicalTime);
  }

  private void assertEventEventually(final int writerNodeId, final long physicalTime) {
    for (int round = 0; round < 100; round++) {
      final SubscriptionEvent event = queue.poll("consumer");
      if (event != null) {
        assertEvent(event, writerNodeId, physicalTime);
        return;
      }
      queue.drivePrefetchOnce();
    }
    assertEvent(writerNodeId, physicalTime);
  }

  private void assertEvent(
      final SubscriptionEvent event, final int writerNodeId, final long physicalTime) {
    assertNotNull(queue.coreReportMessage().toString(), event);
    assertEquals(writerNodeId, event.getCommitContext().getWriterId().getNodeId());
    assertEquals(physicalTime, event.getCommitContext().getWriterProgress().getPhysicalTime());
    assertTrue(queue.ack("consumer", event.getCommitContext()));
  }

  private void installSafeFrontiers(final long writerSevenSeq) {
    tracker.recordAppliedProgress(2000, 7, writerSevenSeq);
    tracker.recordAppliedProgress(1000, 8, 1);
    tracker.observePendingWriterSafeTimeBarrier(3000, 7, writerSevenSeq);
    tracker.observePendingWriterSafeTimeBarrier(3000, 8, 1);
  }

  private ProgressWALIterator.ScanBudget diagnosticScanBudget;

  private void newQueue(final ConsensusReqReader reader, final long memoryBytes) {
    newQueue(reader, memoryBytes, TopicConstant.ORDER_MODE_MULTI_WRITER_VALUE);
  }

  private void newQueue(
      final ConsensusReqReader reader, final long memoryBytes, final String orderMode) {
    final IoTConsensusServerImpl server = mock(IoTConsensusServerImpl.class);
    when(server.getConsensusReqReader()).thenReturn(reader);
    when(server.getWriterSafeFrontierTracker()).thenReturn(tracker);
    when(converter.getDatabaseName()).thenReturn("db");
    when(converter.convert(any()))
        .thenAnswer(
            ignored -> {
              conversions.incrementAndGet();
              return Collections.singletonList(tablet());
            });
    queue =
        new ConsensusPrefetchingQueue(
            "consumerGroup",
            "topic",
            orderMode,
            new DataRegionId(1),
            server,
            new SubscriptionWalRetentionPolicy(
                "topic",
                SubscriptionWalRetentionPolicy.UNBOUNDED,
                SubscriptionWalRetentionPolicy.UNBOUNDED),
            converter,
            new ConsensusSubscriptionCommitManager(
                (group, topic, id) ->
                    ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent()),
            new RegionProgress(Collections.emptyMap()),
            1,
            1,
            true) {
          @Override
          protected ProgressWALIterator createSubscriptionWALIterator(final long startSearchIndex) {
            final ProgressWALIterator iterator =
                super.createSubscriptionWALIterator(startSearchIndex);
            if (iterator == null) {
              return null;
            }
            final ProgressWALIterator tracked = spy(iterator);
            if (diagnosticScanBudget != null) {
              doAnswer(invocation -> tracked.hasNext(diagnosticScanBudget))
                  .when(tracked)
                  .hasNext(argThat(budget -> budget != null && budget != diagnosticScanBudget));
            }
            doAnswer(
                    invocation -> {
                      walReads.incrementAndGet();
                      return invocation.callRealMethod();
                    })
                .when(tracked)
                .next();
            return tracked;
          }
        };
    queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(memoryBytes));
    queue.setActiveWriterNodeIds(Set.of(7, 8));
    assertNull(queue.poll("consumer"));
  }

  private static long oneTabletBudget() {
    final long bytes = PipeMemoryWeightUtil.calculateTabletSizeInBytes(tablet());
    return bytes + bytes / 2;
  }

  private static Tablet tablet() {
    final Tablet tablet =
        new Tablet("root.test.device", List.of(new MeasurementSchema("s", TSDataType.INT64)), 1);
    tablet.addTimestamp(0, 1);
    tablet.addValue("s", 0, 1L);
    tablet.setRowSize(1);
    return tablet;
  }

  private static IndexedConsensusRequest request(
      final long searchIndex, final int writerNodeId, final long physicalTime) {
    return request(searchIndex, writerNodeId, physicalTime, writerNodeId == 8 ? 1 : searchIndex);
  }

  private static IndexedConsensusRequest request(
      final long searchIndex,
      final int writerNodeId,
      final long physicalTime,
      final long localSeq) {
    return new IndexedConsensusRequest(
            searchIndex,
            localSeq,
            Collections.singletonList(StatementTestUtils.genInsertRowNode(1)))
        .setNodeId(writerNodeId)
        .setPhysicalTime(physicalTime);
  }

  @SuppressWarnings("unchecked")
  private BlockingQueue<IndexedConsensusRequest> pending() throws Exception {
    final Field field = ConsensusPrefetchingQueue.class.getDeclaredField("pendingEntries");
    field.setAccessible(true);
    return (BlockingQueue<IndexedConsensusRequest>) field.get(queue);
  }

  @SuppressWarnings("unchecked")
  private Map<Integer, Object> orderedWriterReplay() throws Exception {
    final Field field = ConsensusPrefetchingQueue.class.getDeclaredField("orderedWriterReplay");
    field.setAccessible(true);
    return (Map<Integer, Object>) field.get(queue);
  }

  private ProgressWALIterator orderedWriterIterator(
      final Map<Integer, Object> replayStates, final int writerNodeId) throws Exception {
    final Object state = replayStates.get(writerNodeId);
    assertNotNull(state);
    final Field field = state.getClass().getDeclaredField("iterator");
    field.setAccessible(true);
    return (ProgressWALIterator) field.get(state);
  }

  private long orderedWriterConsumedLocalSeq(
      final Map<Integer, Object> replayStates, final int writerNodeId) throws Exception {
    final Object state = replayStates.get(writerNodeId);
    assertNotNull(state);
    final Field field = state.getClass().getDeclaredField("consumedLocalSeq");
    field.setAccessible(true);
    return field.getLong(state);
  }

  private static WALNode walNode(final File directory, final long currentIndex) {
    final WALNode walNode = mock(WALNode.class);
    when(walNode.getLogDirectory()).thenReturn(directory);
    when(walNode.getCurrentSearchIndex()).thenReturn(currentIndex);
    when(walNode.getCurrentWALFileVersion()).thenReturn(1L);
    when(walNode.getWALMetaDataSnapshot(1L)).thenReturn(new WALMetaData());
    return walNode;
  }

  private File writeWal(final int localCount) throws Exception {
    final File directory = temporaryFolder.newFolder("wal");
    final File data =
        new File(directory, WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX));
    try (WALWriter writer = new WALWriter(data, WALFileVersion.V3)) {
      for (int index = 1; index <= localCount; index++) {
        writeEntry(writer, index, 7, 2000, index);
      }
      writeEntry(writer, -1, 8, 1000, 1);
    }
    try (WALWriter ignored =
        new WALWriter(
            new File(
                directory,
                WALFileUtils.getLogFileName(1, localCount, WALFileStatus.CONTAINS_SEARCH_INDEX)),
            WALFileVersion.V3)) {
      // Seal the data file while keeping the live successor empty.
    }
    return directory;
  }

  private static void writeEntry(
      final WALWriter writer,
      final long searchIndex,
      final int writerNodeId,
      final long physicalTime,
      final long localSeq)
      throws Exception {
    final RelationalInsertRowNode node = StatementTestUtils.genInsertRowNode(1);
    node.setSearchIndex(searchIndex);
    node.setLastFragment(true);
    final WALInfoEntry entry = new WALInfoEntry(1, node);
    final ByteBuffer buffer = ByteBuffer.allocate(entry.serializedSize());
    entry.serialize(new WALByteBufferForTest(buffer));
    final WALMetaData metadata = new WALMetaData();
    metadata.add(entry.serializedSize(), searchIndex, 1, physicalTime, writerNodeId, localSeq);
    writer.write(buffer, metadata);
  }
}
