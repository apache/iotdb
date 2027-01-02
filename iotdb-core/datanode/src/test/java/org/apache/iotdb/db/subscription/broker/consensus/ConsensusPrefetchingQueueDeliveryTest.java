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
import org.apache.iotdb.commons.subscription.meta.consumer.CommitProgressKeeper;
import org.apache.iotdb.consensus.common.request.IndexedConsensusRequest;
import org.apache.iotdb.consensus.iot.IoTConsensusServerImpl;
import org.apache.iotdb.consensus.iot.SubscriptionWalRetentionPolicy;
import org.apache.iotdb.consensus.iot.WriterSafeFrontierTracker;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalInsertRowNode;
import org.apache.iotdb.db.queryengine.plan.statement.StatementTestUtils;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALInfoEntry;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALFileVersion;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALMetaData;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALWriter;
import org.apache.iotdb.db.storageengine.dataregion.wal.node.WALNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALByteBufferForTest;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileStatus;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileUtils;
import org.apache.iotdb.db.subscription.event.SubscriptionEvent;
import org.apache.iotdb.db.subscription.resource.SubscriptionMemoryManager;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;
import org.apache.iotdb.rpc.subscription.payload.poll.RegionProgress;
import org.apache.iotdb.rpc.subscription.payload.poll.SubscriptionCommitContext;
import org.apache.iotdb.rpc.subscription.payload.poll.SubscriptionPollResponse;
import org.apache.iotdb.rpc.subscription.payload.poll.TabletsPayload;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterId;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterProgress;
import org.apache.iotdb.session.subscription.util.PollTimer;

import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.write.record.Tablet;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ConsensusPrefetchingQueueDeliveryTest {

  private static final int WRITER = 7;
  private static final String CONSUMER = "consumer";
  private static final DataRegionId REGION = new DataRegionId(1);

  @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  private final CommonConfig config = CommonDescriptor.getInstance().getConfig();
  private final List<ConsensusPrefetchingQueue> queues = new ArrayList<>();
  private final AtomicLong walIteratorCreations = new AtomicLong();
  private String originalSystemDir;
  private int originalMaxDelay;
  private int originalMaxTablets;
  private int originalMaxEntries;
  private long originalMaxBytes;
  private File walDirectory;
  private WALNode walNode;
  private ConsensusLogToTabletConverter converter;
  private ConsensusSubscriptionCommitManager commitManager;
  private SubscriptionMemoryManager memoryManager;
  private WriterSafeFrontierTracker writerSafeFrontierTracker;
  private AtomicLong currentSearchIndex;
  private long tabletBytes;

  @Before
  public void setUp() throws Exception {
    originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    originalMaxDelay = config.getSubscriptionConsensusBatchMaxDelayInMs();
    originalMaxTablets = config.getSubscriptionConsensusBatchMaxTabletCount();
    originalMaxEntries = config.getSubscriptionConsensusBatchMaxWalEntries();
    originalMaxBytes = config.getSubscriptionConsensusBatchMaxSizeInBytes();
    config.setSubscriptionConsensusBatchMaxDelayInMs(0);
    config.setSubscriptionConsensusBatchMaxTabletCount(1);
    config.setSubscriptionConsensusBatchMaxWalEntries(128);
    config.setSubscriptionConsensusBatchMaxSizeInBytes(16 * 1024 * 1024);
    IoTDBDescriptor.getInstance()
        .getConfig()
        .setSystemDir(temporaryFolder.newFolder("system").getAbsolutePath());
    walDirectory = temporaryFolder.newFolder("wal");
    currentSearchIndex = new AtomicLong();
    walNode = mock(WALNode.class);
    when(walNode.getLogDirectory()).thenReturn(walDirectory);
    when(walNode.getCurrentSearchIndex()).thenAnswer(ignored -> currentSearchIndex.get());
    when(walNode.getCurrentWALFileVersion()).thenReturn(1L);
    when(walNode.getWALMetaDataSnapshot(1L)).thenReturn(new WALMetaData());
    when(walNode.getSortedWalFilesSnapshot())
        .thenAnswer(
            ignored -> {
              final File[] files = WALFileUtils.listAllWALFiles(walDirectory);
              WALFileUtils.ascSortByVersionId(files);
              return files;
            });
    converter = mock(ConsensusLogToTabletConverter.class);
    when(converter.getDatabaseName()).thenReturn("db");
    when(converter.isTableModel()).thenReturn(true);
    when(converter.convert(any()))
        .thenAnswer(
            invocation ->
                Collections.singletonList(
                    tablet(((InsertNode) invocation.getArgument(0)).getPhysicalTime())));
    tabletBytes = PipeMemoryWeightUtil.calculateTabletSizeInBytes(tablet(1001));
    memoryManager = new SubscriptionMemoryManager(tabletBytes * 2);
    commitManager =
        new ConsensusSubscriptionCommitManager(
            (group, topic, region) ->
                ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
  }

  @After
  public void tearDown() {
    try {
      queues.forEach(ConsensusPrefetchingQueue::close);
    } finally {
      config.setSubscriptionConsensusBatchMaxDelayInMs(originalMaxDelay);
      config.setSubscriptionConsensusBatchMaxTabletCount(originalMaxTablets);
      config.setSubscriptionConsensusBatchMaxWalEntries(originalMaxEntries);
      config.setSubscriptionConsensusBatchMaxSizeInBytes(originalMaxBytes);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testTenDeliveriesWithTwoBatchBudgetAndDelayedCommit() throws Exception {
    writeWal(10, true);
    final ConsensusPrefetchingQueue queue = newQueue();
    assertNull(queue.poll(CONSUMER));
    final List<SubscriptionCommitContext> contexts = new ArrayList<>();
    for (long index = 1; index <= 10; index++) {
      queue.drivePrefetchOnce();
      final SubscriptionEvent event = queue.poll(CONSUMER);
      assertNotNull(event);
      assertEquals(index, event.getCommitContext().getWriterProgress().getLocalSeq());
      assertEquals(Collections.singletonList(1000 + index), timestamps(deliver(event)));
      assertTrue(event.isPayloadDetached());
      assertTrue(((TabletsPayload) event.getCurrentResponse().getPayload()).getTablets().isEmpty());
      assertThrows(IOException.class, event::getCurrentResponseByteBuffer);
      contexts.add(event.getCommitContext());
      assertTrue(memoryManager.getUsedMemorySizeInBytes() <= tabletBytes * 2);
      assertEquals(queue.getRetainedTabletBytes(), memoryManager.getUsedMemorySizeInBytes());
      assertTrue(committedProgress().getWriterPositions().isEmpty());
      assertEquals(index, queue.getSubscriptionUncommittedEventCount());
      assertEquals(0L, requiredRetainedVersion(queue));
    }

    // An out-of-order ACK still waits for the preceding nine batches.
    assertTrue(queue.ack(CONSUMER, contexts.get(9)));
    assertTrue(committedProgress().getWriterPositions().isEmpty());
    for (int index = 0; index < 9; index++) {
      assertTrue(queue.ack(CONSUMER, contexts.get(index)));
    }
    assertEquals(
        new WriterProgress(1010, 10), committedProgress().getWriterPositions().get(writerId()));
    assertEquals(0L, queue.getSubscriptionUncommittedEventCount());
    assertEquals(0L, queue.getRetainedTabletBytes());
    assertEquals(1L, requiredRetainedVersion(queue));
    assertEquals(0, deliveryRecordCount(queue));
  }

  @Test
  public void testWalDeliveryReadsOnlyForRedelivery() throws Exception {
    writeWal(1, true);
    final ConsensusPrefetchingQueue queue = newQueue();
    assertNull(queue.poll(CONSUMER));
    queue.drivePrefetchOnce();
    final SubscriptionEvent event = queue.poll(CONSUMER);
    final long initialReads = walIteratorCreations.get();
    final SubscriptionPollResponse first = deliver(event);
    assertTrue(event.isPayloadDetached());
    assertEquals(0L, queue.getRetainedTabletBytes());
    assertEquals(initialReads, walIteratorCreations.get());

    assertTrue(queue.nack(CONSUMER, event.getCommitContext()));
    assertSame(event, queue.poll(CONSUMER));
    assertEquals(initialReads + 1, walIteratorCreations.get());
    assertEquals(first.getPayload(), deliver(event).getPayload());
    assertTrue(event.isPayloadDetached());
    // Restoration reads WAL once; delivering the restored response needs no validation scan.
    assertEquals(initialReads + 1, walIteratorCreations.get());
    assertTrue(queue.ack(CONSUMER, event.getCommitContext()));
  }

  @Test
  public void testFullQueueRetriesDetachedHeadOncePerPollAndResumesPrefetch() throws Exception {
    final int capacity = config.getSubscriptionConsensusPrefetchingQueueCapacity();
    final long watermarkInterval = config.getSubscriptionConsensusWatermarkIntervalMs();
    config.setSubscriptionConsensusWatermarkIntervalMs(0L);
    try {
      config.setSubscriptionConsensusBatchMaxWalEntries(capacity + 1);
      memoryManager = new SubscriptionMemoryManager(tabletBytes * (capacity + 1) * 4);
      currentSearchIndex.set(capacity + 1);
      final ConsensusPrefetchingQueue queue = newQueue();
      assertNull(queue.poll(CONSUMER));
      final BlockingQueue<IndexedConsensusRequest> pending = pendingEntries(queue);
      for (int index = 1; index <= capacity + 1; index++) {
        assertTrue(pending.offer(request(index, index, WRITER)));
      }
      queue.drivePrefetchOnce();
      assertEquals(capacity, queue.getPrefetchedEventCount());
      assertEquals(1, queue.getPendingEventCount());

      final SubscriptionEvent head = queue.poll(CONSUMER);
      final SubscriptionPollResponse first = deliver(head);
      assertEquals(1, queue.requeueInFlightEvents(CONSUMER));
      assertTrue(head.isPayloadDetached());
      final long retainedBytes = queue.getRetainedTabletBytes();
      final long reads = walIteratorCreations.get();
      assertNull(queue.poll(CONSUMER));
      assertEquals(reads + 1, walIteratorCreations.get());
      assertEquals(capacity, queue.getPrefetchedEventCount());
      assertEquals(retainedBytes, queue.getRetainedTabletBytes());
      assertTrue(committedProgress().getWriterPositions().isEmpty());

      writeWal(capacity + 1, true);
      assertSame(head, queue.poll(CONSUMER, null, new PollTimer(System.currentTimeMillis(), 250L)));
      assertEquals(first.getPayload(), deliver(head).getPayload());
      assertTrue(queue.ack(CONSUMER, head.getCommitContext()));
      queue.drivePrefetchOnce();
      assertEquals(0, queue.getPendingEventCount());
      assertEquals(capacity + 2L, queue.getCurrentReadSearchIndex());
      assertEquals(2L, queue.poll(CONSUMER).getCommitContext().getWriterProgress().getLocalSeq());
    } finally {
      config.setSubscriptionConsensusWatermarkIntervalMs(watermarkInterval);
    }
  }

  @Test
  public void testPendingDeliveryReleasesPayloadWithoutWalValidation() throws Exception {
    writeWal(1, true);
    final ConsensusPrefetchingQueue queue = newQueue();
    assertNull(queue.poll(CONSUMER));
    assertTrue(pendingEntries(queue).offer(request(1, 1, WRITER)));
    queue.drivePrefetchOnce();
    final SubscriptionEvent event = queue.poll(CONSUMER);
    final long initialReads = walIteratorCreations.get();
    deliver(event);
    assertEquals(initialReads, walIteratorCreations.get());
    assertTrue(event.isPayloadDetached());
    assertEquals(0L, queue.getRetainedTabletBytes());

    queue.drivePrefetchOnce();
    assertEquals(initialReads, walIteratorCreations.get());
    assertTrue(event.isPayloadDetached());
    assertEquals(0L, queue.getRetainedTabletBytes());
    assertTrue(committedProgress().getWriterPositions().isEmpty());
    assertTrue(queue.ack(CONSUMER, event.getCommitContext()));
  }

  @Test
  public void testMixedPendingAndWalBatchRetriesRedeliveryUntilAllMembersAreReadable()
      throws Exception {
    config.setSubscriptionConsensusBatchMaxTabletCount(2);
    writeWal(1, true);
    currentSearchIndex.set(2);
    // Keep the mixed batch deterministic when first-use class loading exhausts a scan slice.
    // Bounded scan yielding is covered by ConsensusPrefetchingQueueWalBackpressureTest.
    final ConsensusPrefetchingQueue queue = newQueue(true);
    assertNull(queue.poll(CONSUMER));
    assertTrue(pendingEntries(queue).offer(request(2, 2, WRITER)));
    queue.drivePrefetchOnce();
    final SubscriptionEvent event = queue.poll(CONSUMER);
    assertNotNull(event);
    final long initialReads = walIteratorCreations.get();
    final SubscriptionPollResponse first = deliver(event);
    assertEquals(Arrays.asList(1001L, 1002L), timestamps(first));
    assertTrue(event.isPayloadDetached());
    queue.drivePrefetchOnce();
    assertEquals(initialReads, walIteratorCreations.get());
    assertEquals(0L, queue.getRetainedTabletBytes());
    assertTrue(queue.nack(CONSUMER, event.getCommitContext()));
    assertNull(queue.poll(CONSUMER));
    assertTrue(event.isPayloadDetached());
    assertEquals(1, deliveryRecordCount(queue));
    assertEquals(0L, memoryManager.getUsedMemorySizeInBytes());
    assertTrue(committedProgress().getWriterPositions().isEmpty());

    writeWal(2, true);
    assertSame(event, queue.poll(CONSUMER));
    assertEquals(first.getPayload(), deliver(event).getPayload());
    assertTrue(event.isPayloadDetached());
    assertEquals(0L, queue.getRetainedTabletBytes());
    assertTrue(committedProgress().getWriterPositions().isEmpty());
    assertTrue(queue.ack(CONSUMER, event.getCommitContext()));
  }

  @Test
  public void testLingerBatchRemainsReplayableAfterAddingActiveWriter() throws Exception {
    config.setSubscriptionConsensusBatchMaxTabletCount(2);
    config.setSubscriptionConsensusBatchMaxDelayInMs(60_000);
    writeWal(2, true);
    final ConsensusPrefetchingQueue queue = newQueue();
    queue.setOrderMode(TopicConstant.ORDER_MODE_MULTI_WRITER_VALUE);
    queue.setActiveWriterNodeIds(Collections.singleton(WRITER));
    assertNull(queue.poll(CONSUMER));
    assertTrue(pendingEntries(queue).offer(request(1, 1, WRITER)));
    assertTrue(pendingEntries(queue).offer(request(2, 2, WRITER)));
    queue.drivePrefetchOnce();
    assertNull(queue.poll(CONSUMER));
    assertEquals(tabletBytes * 2, queue.getRetainedTabletBytes());

    writerSafeFrontierTracker.recordAppliedProgress(1002, WRITER, 2);
    writerSafeFrontierTracker.observePendingWriterSafeTimeBarrier(2000, WRITER, 2);
    writerSafeFrontierTracker.observePendingWriterSafeTimeBarrier(2000, 8, 0);
    queue.setActiveWriterNodeIds(Set.of(WRITER, 8));
    config.setSubscriptionConsensusBatchMaxDelayInMs(0);
    for (int round = 0; round < 20 && queue.getPrefetchedEventCount() == 0; round++) {
      queue.drivePrefetchOnce();
    }
    final SubscriptionEvent event = queue.poll(CONSUMER);
    assertNotNull(event);
    final SubscriptionPollResponse first = deliver(event);
    assertEquals(Arrays.asList(1001L, 1002L), timestamps(first));
    assertTrue(event.isPayloadDetached());
    assertEquals(0L, queue.getRetainedTabletBytes());

    assertTrue(queue.nack(CONSUMER, event.getCommitContext()));
    assertSame(event, queue.poll(CONSUMER));
    assertEquals(first.getPayload(), deliver(event).getPayload());
    assertEquals(0L, queue.getRetainedTabletBytes());
    assertTrue(queue.ack(CONSUMER, event.getCommitContext()));
  }

  @Test
  public void testFilteredEmptyEntriesMergeIntoLingerBatchOnOrderedReplayAndRedeliverCleanly()
      throws Exception {
    config.setSubscriptionConsensusBatchMaxTabletCount(8);
    config.setSubscriptionConsensusBatchMaxDelayInMs(60_000);
    memoryManager = new SubscriptionMemoryManager(tabletBytes * 8);
    doAnswer(
            invocation -> {
              final long physicalTime = ((InsertNode) invocation.getArgument(0)).getPhysicalTime();
              if (physicalTime >= 1002L && physicalTime <= 1004L) {
                return Collections.emptyList();
              }
              return Collections.singletonList(tablet(physicalTime));
            })
        .when(converter)
        .convert(any());
    writeWal(5, true);
    final ConsensusPrefetchingQueue queue = newQueue();
    queue.setOrderMode(TopicConstant.ORDER_MODE_MULTI_WRITER_VALUE);
    queue.setActiveWriterNodeIds(Set.of(WRITER, 8));
    writerSafeFrontierTracker.observePendingWriterSafeTimeBarrier(2000, 8, 0);
    assertNull(queue.poll(CONSUMER));

    // Process all 5 entries; filtered-empty entries 2..4 must merge into the active linger batch
    // instead of flushing entry 1 prematurely.
    for (int round = 0; round < 5; round++) {
      queue.drivePrefetchOnce();
    }
    assertEquals(0, queue.getPrefetchedEventCount());
    assertNull(queue.poll(CONSUMER));
    assertEquals(tabletBytes * 2, queue.getRetainedTabletBytes());
    assertTrue(committedProgress().getWriterPositions().isEmpty());

    config.setSubscriptionConsensusBatchMaxDelayInMs(0);
    writerSafeFrontierTracker.recordAppliedProgress(1005, WRITER, 5);
    writerSafeFrontierTracker.observePendingWriterSafeTimeBarrier(2000, WRITER, 5);
    for (int round = 0; round < 20 && queue.getPrefetchedEventCount() == 0; round++) {
      queue.drivePrefetchOnce();
    }

    final SubscriptionEvent event = queue.poll(CONSUMER);
    assertNotNull(event);
    assertNull(queue.poll(CONSUMER));
    assertEquals(new WriterProgress(1005, 5), event.getCommitContext().getWriterProgress());
    final SubscriptionPollResponse first = deliver(event);
    assertEquals(Arrays.asList(1001L, 1005L), timestamps(first));
    assertTrue(event.isPayloadDetached());
    assertEquals(0L, queue.getRetainedTabletBytes());

    assertTrue(queue.nack(CONSUMER, event.getCommitContext()));
    assertSame(event, queue.poll(CONSUMER));
    assertEquals(first.getPayload(), deliver(event).getPayload());
    assertTrue(queue.ack(CONSUMER, event.getCommitContext()));
    assertEquals(
        new WriterProgress(1005, 5), committedProgress().getWriterPositions().get(writerId()));
  }

  @Test
  public void testFilteredEmptyEntriesMergeIntoLingerBatchOnRealtimeDrain() throws Exception {
    config.setSubscriptionConsensusBatchMaxTabletCount(8);
    config.setSubscriptionConsensusBatchMaxDelayInMs(60_000);
    memoryManager = new SubscriptionMemoryManager(tabletBytes * 8);
    doAnswer(
            invocation -> {
              final long physicalTime = ((InsertNode) invocation.getArgument(0)).getPhysicalTime();
              if (physicalTime == 1001L
                  || physicalTime == 1003L
                  || physicalTime == 1004L
                  || physicalTime == 1006L) {
                return Collections.emptyList();
              }
              return Collections.singletonList(tablet(physicalTime));
            })
        .when(converter)
        .convert(any());

    final ConsensusPrefetchingQueue queue = newQueue();
    assertNull(queue.poll(CONSUMER));

    // 1. A leading empty entry when the linger batch is empty commits immediately.
    assertTrue(pendingEntries(queue).offer(request(-1, 1, WRITER)));
    queue.drivePrefetchOnce();
    assertEquals(0, queue.getPrefetchedEventCount());
    assertEquals(
        new WriterProgress(1001, 1), committedProgress().getWriterPositions().get(writerId()));

    // 2. Filtered-empty entries from the same writer ride along inside the active linger batch.
    assertTrue(pendingEntries(queue).offer(request(-1, 2, WRITER)));
    assertTrue(pendingEntries(queue).offer(request(-1, 3, WRITER)));
    assertTrue(pendingEntries(queue).offer(request(-1, 4, WRITER)));
    assertTrue(pendingEntries(queue).offer(request(-1, 5, WRITER)));
    queue.drivePrefetchOnce();
    assertEquals(0, queue.getPrefetchedEventCount());
    assertNull(queue.poll(CONSUMER));
    assertEquals(tabletBytes * 2, queue.getRetainedTabletBytes());
    // Filtered-empty entries must not inflate lag or remaining event count.
    assertEquals(2L, queue.getRemainingEventCount());
    assertEquals(2L, queue.getLag());

    // 3. An empty entry from a different writer must flush WRITER's linger batch before committing.
    final int otherWriter = WRITER + 1;
    final IndexedConsensusRequest otherEmpty =
        new IndexedConsensusRequest(
                -1, 1, Collections.singletonList(StatementTestUtils.genInsertRowNode(1)))
            .setPhysicalTime(1006L)
            .setNodeId(otherWriter);
    assertTrue(pendingEntries(queue).offer(otherEmpty));
    queue.drivePrefetchOnce();

    final SubscriptionEvent event = queue.poll(CONSUMER);
    assertNotNull(event);
    assertNull(queue.poll(CONSUMER));
    assertEquals(new WriterProgress(1005, 5), event.getCommitContext().getWriterProgress());
    assertEquals(Arrays.asList(1002L, 1005L), timestamps(deliver(event)));
    assertTrue(queue.ack(CONSUMER, event.getCommitContext()));
    assertEquals(
        new WriterProgress(1005, 5), committedProgress().getWriterPositions().get(writerId()));
    assertEquals(
        new WriterProgress(1006, 1),
        committedProgress().getWriterPositions().get(new WriterId(REGION.toString(), otherWriter)));
  }

  @Test
  public void testFullLingerBatchFlushesImmediatelyBeforeTrailingFilteredEmptyEntry()
      throws Exception {
    config.setSubscriptionConsensusBatchMaxTabletCount(2);
    config.setSubscriptionConsensusBatchMaxDelayInMs(60_000);
    memoryManager = new SubscriptionMemoryManager(tabletBytes * 8);
    doAnswer(
            invocation -> {
              final long physicalTime = ((InsertNode) invocation.getArgument(0)).getPhysicalTime();
              if (physicalTime >= 1003L) {
                return Collections.emptyList();
              }
              return Collections.singletonList(tablet(physicalTime));
            })
        .when(converter)
        .convert(any());

    final ConsensusPrefetchingQueue queue = newQueue();
    assertNull(queue.poll(CONSUMER));

    // Fill the batch to maxTablets=2, followed by filtered-empty entries from the same writer.
    // Because the batch is already full, entry 3 must flush [1001, 1002] immediately instead of
    // holding the full batch until batchMaxDelayMs expires.
    assertTrue(pendingEntries(queue).offer(request(-1, 1, WRITER)));
    assertTrue(pendingEntries(queue).offer(request(-1, 2, WRITER)));
    assertTrue(pendingEntries(queue).offer(request(-1, 3, WRITER)));
    assertTrue(pendingEntries(queue).offer(request(-1, 4, WRITER)));
    queue.drivePrefetchOnce();

    final SubscriptionEvent event = queue.poll(CONSUMER);
    assertNotNull(event);
    assertNull(queue.poll(CONSUMER));
    assertEquals(new WriterProgress(1002, 2), event.getCommitContext().getWriterProgress());
    assertEquals(Arrays.asList(1001L, 1002L), timestamps(deliver(event)));
    assertTrue(queue.ack(CONSUMER, event.getCommitContext()));
    assertEquals(
        new WriterProgress(1004, 4), committedProgress().getWriterPositions().get(writerId()));
  }

  @Test
  public void testNackTimeoutDisconnectAndLateAckAfterReclamation() throws Exception {
    writeWal(1, true);
    final ConsensusPrefetchingQueue queue = newQueue();
    assertNull(queue.poll(CONSUMER));
    queue.drivePrefetchOnce();
    final SubscriptionEvent event = queue.poll(CONSUMER);
    final SubscriptionCommitContext context = event.getCommitContext();
    final SubscriptionPollResponse first = deliver(event);
    assertEquals(0L, queue.getRetainedTabletBytes());

    assertTrue(queue.nack(CONSUMER, context));
    assertSame(event, queue.poll(CONSUMER));
    assertFalse(event.isPayloadDetached());
    assertEquals(tabletBytes, queue.getRetainedTabletBytes());
    final SubscriptionPollResponse second = deliver(event);
    assertEquals(first.getPayload(), second.getPayload());
    assertEquals(first.getCommitContext(), second.getCommitContext());

    // Force the timeout without sleeping or changing the process-wide recycle interval.
    final Field timestamp = SubscriptionEvent.class.getDeclaredField("lastPolledTimestamp");
    timestamp.setAccessible(true);
    ((AtomicLong) timestamp.get(event)).set(0L);
    queue.drivePrefetchOnce();
    assertSame(event, queue.poll("replacement"));
    assertEquals(first.getPayload(), deliver(event).getPayload());

    assertEquals(1, queue.requeueInFlightEvents("replacement"));
    assertSame(event, queue.poll("replacement"));
    assertEquals(first.getPayload(), deliver(event).getPayload());
    assertEquals(1, queue.requeueInFlightEvents("replacement"));
    // A late ACK may commit a queued, detached event without reading WAL again.
    assertTrue(queue.ack("replacement", context));
    assertNull(queue.poll(CONSUMER));
    assertEquals(0, deliveryRecordCount(queue));
    assertEquals(0L, memoryManager.getUsedMemorySizeInBytes());
  }

  @Test
  public void testIncompleteOrNotYetVisibleWalRetriesRedeliveryWithoutRetainingPayload()
      throws Exception {
    currentSearchIndex.set(1);
    final ConsensusPrefetchingQueue queue = newQueue();
    assertNull(queue.poll(CONSUMER));
    assertTrue(pendingEntries(queue).offer(request(1, 1, WRITER)));
    queue.drivePrefetchOnce();
    final SubscriptionEvent event = queue.poll(CONSUMER);
    final long initialReads = walIteratorCreations.get();
    final SubscriptionPollResponse first = deliver(event);
    assertEquals(initialReads, walIteratorCreations.get());
    assertTrue(event.isPayloadDetached());
    assertEquals(0L, queue.getRetainedTabletBytes());
    assertTrue(queue.nack(CONSUMER, event.getCommitContext()));
    assertNull(queue.poll(CONSUMER));
    assertEquals(1, deliveryRecordCount(queue));
    assertEquals(0L, memoryManager.getUsedMemorySizeInBytes());
    assertTrue(committedProgress().getWriterPositions().isEmpty());

    writeWal(1, false);
    assertNull(queue.poll(CONSUMER));
    assertTrue(event.isPayloadDetached());
    assertEquals(1, deliveryRecordCount(queue));
    assertEquals(0L, memoryManager.getUsedMemorySizeInBytes());
    assertTrue(committedProgress().getWriterPositions().isEmpty());

    writeWal(1, true);
    assertSame(event, queue.poll(CONSUMER));
    assertEquals(first.getPayload(), deliver(event).getPayload());
    assertTrue(event.isPayloadDetached());
    assertEquals(0L, queue.getRetainedTabletBytes());
    assertTrue(committedProgress().getWriterPositions().isEmpty());
    assertTrue(queue.ack(CONSUMER, event.getCommitContext()));
  }

  @Test
  public void testUnreadableReplayKeepsRecordAndRetriesWithoutAdvancingCommit() throws Exception {
    writeWal(1, true);
    final ConsensusPrefetchingQueue queue = newQueue();
    assertNull(queue.poll(CONSUMER));
    queue.drivePrefetchOnce();
    final SubscriptionEvent event = queue.poll(CONSUMER);
    final SubscriptionPollResponse first = deliver(event);
    assertTrue(queue.nack(CONSUMER, event.getCommitContext()));
    final File hidden = new File(temporaryFolder.getRoot(), "hidden.wal");
    Files.move(dataWal().toPath(), hidden.toPath());
    assertNull(queue.poll(CONSUMER));
    assertTrue(event.isPayloadDetached());
    assertEquals(1, deliveryRecordCount(queue));
    assertEquals(0L, queue.getRetainedTabletBytes());
    assertTrue(committedProgress().getWriterPositions().isEmpty());
    Files.move(hidden.toPath(), dataWal().toPath());
    assertSame(event, queue.poll(CONSUMER));
    assertEquals(first.getPayload(), deliver(event).getPayload());
    assertTrue(queue.ack(CONSUMER, event.getCommitContext()));
  }

  @Test
  public void testSparseBatchReplaysOnlyItsOriginalMembers() throws Exception {
    config.setSubscriptionConsensusBatchMaxTabletCount(8);
    config.setSubscriptionConsensusBatchMaxDelayInMs(60_000);
    memoryManager = new SubscriptionMemoryManager(tabletBytes * 8);
    writeWal(3, true);
    final ConsensusPrefetchingQueue queue = newQueue();
    assertNull(queue.poll(CONSUMER));
    // Build a batch with members 1 and 3, as writer reordering can do for interleaved WAL records.
    // Replaying the inclusive [1, 3] range would silently add entry 2 to the redelivery.
    final Field linger = ConsensusPrefetchingQueue.class.getDeclaredField("lingerBatch");
    linger.setAccessible(true);
    final Object batch = linger.get(queue);
    final Class<?> entryClass =
        Class.forName(ConsensusPrefetchingQueue.class.getName() + "$PreparedEntry");
    final Constructor<?> constructor =
        entryClass.getDeclaredConstructor(
            List.class, long.class, long.class, int.class, long.class, long.class);
    constructor.setAccessible(true);
    final Method append =
        batch
            .getClass()
            .getDeclaredMethod(
                "append",
                Class.forName(ConsensusPrefetchingQueue.class.getName() + "$WriterBufferedEntry"),
                long.class,
                boolean.class);
    append.setAccessible(true);
    final Method reserve =
        ConsensusPrefetchingQueue.class.getDeclaredMethod("tryReserveTabletMemory", long.class);
    reserve.setAccessible(true);
    for (final long index : new long[] {1, 3}) {
      assertTrue((boolean) reserve.invoke(queue, tabletBytes));
      append.invoke(
          batch,
          constructor.newInstance(
              Collections.singletonList(tablet(1000 + index)),
              tabletBytes,
              1000 + index,
              WRITER,
              index,
              index),
          tabletBytes,
          true);
    }
    final Method flush =
        ConsensusPrefetchingQueue.class.getDeclaredMethod(
            "flushBatch", batch.getClass(), long.class);
    flush.setAccessible(true);
    assertTrue((boolean) flush.invoke(queue, batch, queue.getCurrentSeekGeneration()));
    // Manual batch construction bypasses the WAL pump. Advance its local cursor past the consumed
    // range so normal prefetch does not enqueue it again.
    final Field cursor =
        ConsensusPrefetchingQueue.class.getDeclaredField("nextExpectedSearchIndex");
    cursor.setAccessible(true);
    ((AtomicLong) cursor.get(queue)).set(4L);
    final SubscriptionEvent event = queue.poll(CONSUMER);
    final SubscriptionPollResponse first = deliver(event);
    assertEquals(Arrays.asList(1001L, 1003L), timestamps(first));
    queue.drivePrefetchOnce();
    assertTrue(event.isPayloadDetached());
    assertTrue(queue.nack(CONSUMER, event.getCommitContext()));
    assertSame(event, queue.poll(CONSUMER));
    assertEquals(first.getPayload(), deliver(event).getPayload());
  }

  @Test
  public void testRestartReplaysAllUncommittedBatchesFromCommittedProgress() throws Exception {
    writeWal(10, true);
    ConsensusPrefetchingQueue queue = newQueue();
    assertNull(queue.poll(CONSUMER));
    for (int index = 1; index <= 10; index++) {
      queue.drivePrefetchOnce();
      final SubscriptionEvent event = queue.poll(CONSUMER);
      deliver(event);
      if (index <= 2) {
        assertTrue(queue.ack(CONSUMER, event.getCommitContext()));
      }
    }
    final RegionProgress committed = committedProgress();
    commitManager.persistAll();
    queue.close();
    assertEquals(0, deliveryRecordCount(queue));

    commitManager =
        new ConsensusSubscriptionCommitManager(
            (group, topic, region) ->
                ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.unavailable());
    queue = newQueue();
    assertNull(queue.poll(CONSUMER));
    final List<Long> received = new ArrayList<>();
    for (int index = 3; index <= 10; index++) {
      queue.drivePrefetchOnce();
      final SubscriptionEvent event = queue.poll(CONSUMER);
      assertNotNull(event);
      received.addAll(timestamps(deliver(event)));
      assertTrue(queue.ack(CONSUMER, event.getCommitContext()));
    }
    assertEquals(Arrays.asList(1003L, 1004L, 1005L, 1006L, 1007L, 1008L, 1009L, 1010L), received);
    assertEquals(new WriterProgress(1002, 2), committed.getWriterPositions().get(writerId()));
    assertEquals(
        new WriterProgress(1010, 10), committedProgress().getWriterPositions().get(writerId()));
  }

  @Test
  public void testRecoveredWriterSkipsOnlyRowsBeforeBind() throws Exception {
    final RegionProgress boundary =
        new RegionProgress(Collections.singletonMap(writerId(), new WriterProgress(1001L, 1L)));
    commitManager.initializeStateFromTailProposal("group", "topic", REGION, boundary, 2L);

    // The writer goes offline before the initial pull. The other replica has no rows yet.
    final AtomicReference<ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult>
        progress =
            new AtomicReference<>(
                ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
    final String writerDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    IoTDBDescriptor.getInstance()
        .getConfig()
        .setSystemDir(temporaryFolder.newFolder("replica").getAbsolutePath());
    commitManager =
        new ConsensusSubscriptionCommitManager((group, topic, region) -> progress.get());
    commitManager.initializeStateFromTailProposal(
        "group", "topic", REGION, new RegionProgress(Collections.emptyMap()), 1L);
    final ConsensusPrefetchingQueue queue = newQueue();
    assertNull(queue.poll(CONSUMER));
    assertTrue(commitManager.isInitialProgressPending("group", "topic", REGION));

    // The retry must use the persisted bind-time position, even if the writer now has row 2.
    IoTDBDescriptor.getInstance().getConfig().setSystemDir(writerDir);
    final ConsensusSubscriptionCommitManager recoveredWriter =
        new ConsensusSubscriptionCommitManager((group, topic, region) -> progress.get());
    recoveredWriter.initializeStateFromTailProposal(
        "group",
        "topic",
        REGION,
        new RegionProgress(Collections.singletonMap(writerId(), new WriterProgress(1002L, 2L))),
        3L);
    final RegionProgress reported =
        RegionProgress.deserialize(
            recoveredWriter
                .collectAllRegionProgress(WRITER, "group", Collections.singleton("topic"))
                .get(CommitProgressKeeper.generateKey("group", "topic", REGION.toString(), WRITER))
                .slice());
    assertEquals(boundary, reported);
    progress.set(
        ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(reported));
    writeWal(2, true, false);
    assertNull(queue.poll(CONSUMER));
    queue.drivePrefetchOnce();
    final SubscriptionEvent event = queue.poll(CONSUMER);
    assertNotNull(event);
    assertEquals(Collections.singletonList(1002L), timestamps(deliver(event)));
    assertTrue(queue.ack(CONSUMER, event.getCommitContext()));
    assertEquals(
        new WriterProgress(1002L, 2L), committedProgress().getWriterPositions().get(writerId()));
  }

  @Test
  public void testReplicatedEntryWithoutLocalIndexReplaysByWriterPosition() throws Exception {
    writeWal(1, true, false);
    final ConsensusPrefetchingQueue queue = newQueue();
    assertNull(queue.poll(CONSUMER));
    queue.drivePrefetchOnce();
    final SubscriptionEvent event = queue.poll(CONSUMER);
    final SubscriptionPollResponse first = deliver(event);
    assertTrue(event.isPayloadDetached());
    assertEquals(0L, queue.getRetainedTabletBytes());
    assertEquals(0L, requiredRetainedVersion(queue));
    assertTrue(queue.nack(CONSUMER, event.getCommitContext()));
    assertSame(event, queue.poll(CONSUMER));
    assertEquals(first.getPayload(), deliver(event).getPayload());
    assertTrue(queue.ack(CONSUMER, event.getCommitContext()));
  }

  @Test
  public void testSeekResetDiscardsDetachedStateAndRejectsOldCallbacksAndAcks() throws Exception {
    writeWal(1, true);
    final ConsensusPrefetchingQueue queue = newQueue();
    assertNull(queue.poll(CONSUMER));
    queue.drivePrefetchOnce();
    final SubscriptionEvent event = queue.poll(CONSUMER);
    final SubscriptionPollResponse oldResponse = event.getCurrentResponse();
    deliver(event);
    assertTrue(event.isPayloadDetached());

    // Install the request a public seek hands to the serial worker. Drive it synchronously so the
    // test does not depend on a process-wide executor being enabled.
    final long oldGeneration = queue.getCurrentSeekGeneration();
    final Method enqueueSeek =
        ConsensusPrefetchingQueue.class.getDeclaredMethod(
            "enqueueResolvedSeekUnderWriteLock",
            long.class,
            RegionProgress.class,
            String.class,
            boolean.class);
    enqueueSeek.setAccessible(true);
    enqueueSeek.invoke(queue, 1L, new RegionProgress(Collections.emptyMap()), "beginning", true);
    assertEquals(oldGeneration + 1, queue.getCurrentSeekGeneration());
    queue.drivePrefetchOnce();

    assertEquals(0, deliveryRecordCount(queue));
    assertEquals(0L, memoryManager.getUsedMemorySizeInBytes());
    event.markResponseDelivered(oldResponse);
    assertFalse(queue.ack(CONSUMER, event.getCommitContext()));
    queue.drivePrefetchOnce();
    final SubscriptionEvent replayed = queue.poll(CONSUMER);
    assertEquals(0L, oldResponse.getSeekEpoch());
    assertEquals(1L, replayed.getCurrentResponse().getSeekEpoch());
    assertEquals(Collections.singletonList(1001L), timestamps(deliver(replayed)));
    assertTrue(queue.ack(CONSUMER, replayed.getCommitContext()));
  }

  @Test
  public void testLateDeliveryCallbackCannotDetachAnotherAttemptAndCloseWaitsForSerialization()
      throws Exception {
    writeWal(1, true);
    final ConsensusPrefetchingQueue queue = newQueue();
    assertNull(queue.poll(CONSUMER));
    queue.drivePrefetchOnce();
    final SubscriptionEvent event = queue.poll(CONSUMER);
    final SubscriptionPollResponse oldResponse = event.getCurrentResponse();
    event.getResponseByteBuffer(oldResponse);
    assertTrue(queue.requeue(CONSUMER, event.getCommitContext()));
    assertSame(event, queue.poll(CONSUMER));
    event.markResponseDelivered(oldResponse);
    assertFalse(event.isPayloadDetached());
    assertEquals(tabletBytes, queue.getRetainedTabletBytes());

    final ExecutorService executor = Executors.newSingleThreadExecutor();
    final CountDownLatch started = new CountDownLatch(1);
    try {
      final Future<?> cleanup;
      synchronized (event) {
        cleanup =
            executor.submit(
                () -> {
                  started.countDown();
                  queue.cleanUp();
                });
        assertTrue(started.await(5, TimeUnit.SECONDS));
        assertFalse(cleanup.isDone());
        assertNotNull(event.getCurrentResponseByteBuffer());
      }
      cleanup.get(5, TimeUnit.SECONDS);
      event.markResponseDelivered(oldResponse);
      assertEquals(0, deliveryRecordCount(queue));
      assertEquals(0L, memoryManager.getUsedMemorySizeInBytes());
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testReopenWithRetainedProgressAndRebatchingAdvancesCommittedFrontier()
      throws Exception {
    writeWal(4, true);
    memoryManager = new SubscriptionMemoryManager(tabletBytes * 8);
    final ConsensusPrefetchingQueue queue1 = newQueue();
    assertNull(queue1.poll(CONSUMER));

    final List<SubscriptionEvent> events = new ArrayList<>();
    for (int index = 1; index <= 4; index++) {
      queue1.drivePrefetchOnce();
      final SubscriptionEvent event = queue1.poll(CONSUMER);
      assertNotNull(event);
      events.add(event);
    }
    assertTrue(queue1.ack(CONSUMER, events.get(0).getCommitContext()));
    // Commit seq 3 out of order while leaving seq 2 and seq 4 unacknowledged.
    assertTrue(queue1.ack(CONSUMER, events.get(2).getCommitContext()));
    assertEquals(
        new WriterProgress(1001, 1), committedProgress().getWriterPositions().get(writerId()));

    queue1.close(false, true);

    config.setSubscriptionConsensusBatchMaxTabletCount(3);
    final ConsensusPrefetchingQueue queue2 = newQueue();
    assertNull(queue2.poll(CONSUMER));
    queue2.drivePrefetchOnce();
    final SubscriptionEvent mergedEvent = queue2.poll(CONSUMER);
    assertNotNull(mergedEvent);
    assertEquals(4L, mergedEvent.getCommitContext().getWriterProgress().getLocalSeq());
    assertEquals(Arrays.asList(1002L, 1003L, 1004L), timestamps(deliver(mergedEvent)));
    assertTrue(queue2.ack(CONSUMER, mergedEvent.getCommitContext()));
    assertEquals(
        new WriterProgress(1004, 4), committedProgress().getWriterPositions().get(writerId()));
  }

  @Test
  public void testDeactivationAndReactivationWithRebatchingAdvancesCommittedFrontier()
      throws Exception {
    writeWal(4, true);
    memoryManager = new SubscriptionMemoryManager(tabletBytes * 8);
    final ConsensusPrefetchingQueue queue = newQueue();
    assertNull(queue.poll(CONSUMER));

    final List<SubscriptionEvent> events = new ArrayList<>();
    for (int index = 1; index <= 4; index++) {
      queue.drivePrefetchOnce();
      final SubscriptionEvent event = queue.poll(CONSUMER);
      assertNotNull(event);
      events.add(event);
    }
    assertTrue(queue.ack(CONSUMER, events.get(0).getCommitContext()));
    assertTrue(queue.ack(CONSUMER, events.get(2).getCommitContext()));
    assertEquals(
        new WriterProgress(1001, 1), committedProgress().getWriterPositions().get(writerId()));

    queue.setActive(false);
    config.setSubscriptionConsensusBatchMaxTabletCount(3);
    queue.setActive(true);
    assertNull(queue.poll(CONSUMER));

    queue.drivePrefetchOnce();
    final SubscriptionEvent mergedEvent = queue.poll(CONSUMER);
    assertNotNull(mergedEvent);
    assertEquals(4L, mergedEvent.getCommitContext().getWriterProgress().getLocalSeq());
    assertEquals(Arrays.asList(1002L, 1003L, 1004L), timestamps(deliver(mergedEvent)));
    assertTrue(queue.ack(CONSUMER, mergedEvent.getCommitContext()));
    assertEquals(
        new WriterProgress(1004, 4), committedProgress().getWriterPositions().get(writerId()));
  }

  @Test
  public void testSupersededQueueStopsRetryingPendingEntry() throws Exception {
    final ConsensusPrefetchingQueue oldQueue = newQueue();
    assertNull(oldQueue.poll(CONSUMER));
    assertTrue(pendingEntries(oldQueue).offer(request(1, 1, WRITER)));
    final ConsensusPrefetchingQueue replacement = newQueue();

    // Claim ownership between conversion and publication. A filtered entry needs a mapping
    // immediately, while the original request is still at the head of the pending queue.
    doAnswer(
            invocation -> {
              assertNull(replacement.poll(CONSUMER));
              return Collections.emptyList();
            })
        .when(converter)
        .convert(any());

    for (int round = 0; round < 3; round++) {
      assertEquals(PrefetchRoundResult.Type.DORMANT, oldQueue.drivePrefetchOnce().getType());
    }
    verify(converter).convert(any());
    assertEquals(1, pendingEntries(oldQueue).size());
    assertEquals(0L, oldQueue.getPendingPathAcceptedEntries());
    assertFalse(pendingEntries(oldQueue).offer(request(2, 2, WRITER)));
    assertTrue(committedProgress().getWriterPositions().isEmpty());
  }

  @Test
  public void testRejectedBatchReleasesMemoryAndLeavesReplacementUsable() throws Exception {
    final ConsensusPrefetchingQueue oldQueue = newQueue();
    assertNull(oldQueue.poll(CONSUMER));
    assertTrue(pendingEntries(oldQueue).offer(request(1, 1, WRITER)));
    final ConsensusPrefetchingQueue replacement = newQueue();
    assertNull(replacement.poll(CONSUMER));

    // The non-empty tablet reaches the end-of-round flush after leaving pendingEntries.
    assertEquals(PrefetchRoundResult.Type.DORMANT, oldQueue.drivePrefetchOnce().getType());
    verify(converter).convert(any());
    assertEquals(0L, oldQueue.getRetainedTabletBytes());
    assertEquals(0L, oldQueue.getPrefetchedEventCount());
    assertTrue(pendingEntries(replacement).offer(request(1, 1, WRITER)));
    replacement.drivePrefetchOnce();
    final SubscriptionEvent event = replacement.poll(CONSUMER);
    assertNotNull(event);
    assertTrue(replacement.ack(CONSUMER, event.getCommitContext()));
    assertEquals(
        new WriterProgress(1001, 1), committedProgress().getWriterPositions().get(writerId()));
  }

  @Test
  public void testDelayedOldQueueCleanUpDoesNotClearReplacementQueueOutstandingState()
      throws Exception {
    writeWal(4, true);
    memoryManager = new SubscriptionMemoryManager(tabletBytes * 8);
    final ConsensusPrefetchingQueue queue1 = newQueue();
    assertNull(queue1.poll(CONSUMER));

    queue1.drivePrefetchOnce();
    final SubscriptionEvent firstEvent = queue1.poll(CONSUMER);
    assertNotNull(firstEvent);
    assertTrue(queue1.ack(CONSUMER, firstEvent.getCommitContext()));
    // Leave seq 2 unacknowledged on queue1 while replacement queue2 starts before queue1 cleans up.
    queue1.drivePrefetchOnce();
    assertNotNull(queue1.poll(CONSUMER));
    assertEquals(
        new WriterProgress(1001, 1), committedProgress().getWriterPositions().get(writerId()));

    config.setSubscriptionConsensusBatchMaxTabletCount(3);
    final ConsensusPrefetchingQueue queue2 = newQueue();
    assertNull(queue2.poll(CONSUMER));
    queue2.drivePrefetchOnce();
    final SubscriptionEvent mergedEvent = queue2.poll(CONSUMER);
    assertNotNull(mergedEvent);
    assertEquals(4L, mergedEvent.getCommitContext().getWriterProgress().getLocalSeq());

    // Simulate delayed closeAsync cleanup of queue1 after queue2 already recorded seq 4.
    queue1.cleanUp();
    queue1.close(false, true);

    assertTrue(queue2.ack(CONSUMER, mergedEvent.getCommitContext()));
    assertEquals(
        new WriterProgress(1004, 4), committedProgress().getWriterPositions().get(writerId()));
  }

  private ConsensusPrefetchingQueue newQueue() {
    return newQueue(false);
  }

  private ConsensusPrefetchingQueue newQueue(final boolean unboundedWalFixture) {
    final IoTConsensusServerImpl server = mock(IoTConsensusServerImpl.class);
    when(server.getConsensusReqReader()).thenReturn(walNode);
    writerSafeFrontierTracker = new WriterSafeFrontierTracker();
    when(server.getWriterSafeFrontierTracker()).thenReturn(writerSafeFrontierTracker);
    final ConsensusPrefetchingQueue queue =
        new ConsensusPrefetchingQueue(
            "group",
            "topic",
            TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
            REGION,
            server,
            new SubscriptionWalRetentionPolicy(
                "topic",
                SubscriptionWalRetentionPolicy.UNBOUNDED,
                SubscriptionWalRetentionPolicy.UNBOUNDED),
            converter,
            commitManager,
            new RegionProgress(Collections.emptyMap()),
            1L,
            1L,
            true) {
          @Override
          protected ProgressWALIterator createSubscriptionWALIterator(final long startSearchIndex) {
            walIteratorCreations.incrementAndGet();
            if (unboundedWalFixture) {
              return new ProgressWALIterator(walNode, startSearchIndex) {
                @Override
                boolean hasNext(final ScanBudget scanBudget) {
                  return super.hasNext(null);
                }
              };
            }
            return super.createSubscriptionWALIterator(startSearchIndex);
          }

          @Override
          ProgressWALIterator createDeliveryWALIterator(
              final ProgressWALIterator.DeliveryRange range) {
            walIteratorCreations.incrementAndGet();
            return super.createDeliveryWALIterator(range);
          }
        };
    queue.setSubscriptionMemoryManager(memoryManager);
    queues.add(queue);
    return queue;
  }

  private void writeWal(final int count, final boolean complete) throws Exception {
    writeWal(count, complete, true);
  }

  private void writeWal(final int count, final boolean complete, final boolean local)
      throws Exception {
    currentSearchIndex.set(local ? count : 0);
    // WALWriter appends to existing files; replacing a visibility fixture needs a fresh segment.
    Files.deleteIfExists(dataWal().toPath());
    try (WALWriter writer = new WALWriter(dataWal(), WALFileVersion.V3)) {
      for (long index = 1; index <= count; index++) {
        final RelationalInsertRowNode node = StatementTestUtils.genInsertRowNode((int) index);
        node.setSearchIndex(local ? index : -1L);
        node.setLastFragment(complete);
        final WALInfoEntry entry = new WALInfoEntry(1L, node);
        final ByteBuffer buffer = ByteBuffer.allocate(entry.serializedSize());
        entry.serialize(new WALByteBufferForTest(buffer));
        final WALMetaData metadata = new WALMetaData();
        metadata.add(entry.serializedSize(), local ? index : -1L, 1L, 1000 + index, WRITER, index);
        writer.write(buffer, metadata);
      }
    }
    try (WALWriter ignored =
        new WALWriter(
            new File(
                walDirectory,
                WALFileUtils.getLogFileName(1L, count, WALFileStatus.CONTAINS_SEARCH_INDEX)),
            WALFileVersion.V3)) {
      // The data file is sealed; the live successor contains no requests.
    }
  }

  private File dataWal() {
    return new File(
        walDirectory, WALFileUtils.getLogFileName(0L, 0L, WALFileStatus.CONTAINS_SEARCH_INDEX));
  }

  private static IndexedConsensusRequest request(
      final long index, final long sequence, final int writer) {
    return new IndexedConsensusRequest(
            index,
            sequence,
            Collections.singletonList(StatementTestUtils.genInsertRowNode((int) sequence)))
        .setPhysicalTime(1000 + sequence)
        .setNodeId(writer);
  }

  private static Tablet tablet(final long timestamp) {
    final Tablet tablet =
        new Tablet(
            "sensors",
            Arrays.asList("device", "temperature"),
            Arrays.asList(TSDataType.STRING, TSDataType.DOUBLE),
            Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD),
            1);
    tablet.addTimestamp(0, timestamp);
    tablet.addValue(0, 0, "d1");
    tablet.addValue(0, 1, (double) timestamp);
    tablet.setRowSize(1);
    return tablet;
  }

  private static SubscriptionPollResponse deliver(final SubscriptionEvent event) throws Exception {
    final SubscriptionPollResponse response = event.getCurrentResponse();
    final ByteBuffer bytes = event.getResponseByteBuffer(response);
    event.invalidateCurrentResponseByteBuffer();
    event.markResponseDelivered(response);
    return SubscriptionPollResponse.deserialize(bytes.duplicate());
  }

  private static List<Long> timestamps(final SubscriptionPollResponse response) {
    final List<Long> result = new ArrayList<>();
    for (final Tablet tablet : ((TabletsPayload) response.getPayload()).getTablets()) {
      result.add(tablet.getTimestamps()[0]);
    }
    return result;
  }

  private RegionProgress committedProgress() {
    return commitManager.getCommittedRegionProgress("group", "topic", REGION);
  }

  private static WriterId writerId() {
    return new WriterId(REGION.toString(), WRITER);
  }

  private static long requiredRetainedVersion(final ConsensusPrefetchingQueue queue)
      throws Exception {
    final Method method =
        ConsensusPrefetchingQueue.class.getDeclaredMethod("getRequiredRetainedMinVersionId");
    method.setAccessible(true);
    return (long) method.invoke(queue);
  }

  private static int deliveryRecordCount(final ConsensusPrefetchingQueue queue) throws Exception {
    final Field field = ConsensusPrefetchingQueue.class.getDeclaredField("deliveryBatches");
    field.setAccessible(true);
    return ((java.util.Map<?, ?>) field.get(queue)).size();
  }

  @SuppressWarnings("unchecked")
  private static BlockingQueue<IndexedConsensusRequest> pendingEntries(
      final ConsensusPrefetchingQueue queue) throws Exception {
    final Field field = ConsensusPrefetchingQueue.class.getDeclaredField("pendingEntries");
    field.setAccessible(true);
    return (BlockingQueue<IndexedConsensusRequest>) field.get(queue);
  }
}
