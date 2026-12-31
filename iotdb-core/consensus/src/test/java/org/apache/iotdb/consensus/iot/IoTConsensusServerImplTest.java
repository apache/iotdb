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

package org.apache.iotdb.consensus.iot;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.audit.UserDataTransferAuditHandler;
import org.apache.iotdb.commons.consensus.ConsensusGroupId;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.disk.strategy.DirectoryStrategyType;
import org.apache.iotdb.commons.request.IConsensusRequest;
import org.apache.iotdb.consensus.common.DataSet;
import org.apache.iotdb.consensus.common.Peer;
import org.apache.iotdb.consensus.common.request.DeserializedBatchIndexedConsensusRequest;
import org.apache.iotdb.consensus.common.request.IndexedConsensusRequest;
import org.apache.iotdb.consensus.config.IoTConsensusConfig;
import org.apache.iotdb.consensus.config.UserDataTransferAuditClassifier;
import org.apache.iotdb.consensus.exception.ConsensusGroupModifyPeerException;
import org.apache.iotdb.consensus.iot.log.ConsensusReqReader;
import org.apache.iotdb.consensus.iot.logdispatcher.LogDispatcher;
import org.apache.iotdb.consensus.iot.util.FakeConsensusReqReader;
import org.apache.iotdb.consensus.iot.util.TestEntry;
import org.apache.iotdb.consensus.iot.util.TestStateMachine;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.Spliterator;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class IoTConsensusServerImplTest {

  private static final int WRITER_COUNT = 4;
  private static final int READER_COUNT = 4;
  private static final int PEERS_PER_WRITER = 1_000;

  @Rule
  public final TemporaryFolder temporaryFolder =
      new TemporaryFolder(new File(System.getProperty("user.dir")));

  @Test
  public void testNewPeerImmediatelyProtectsWALAndCatchupTimesOut() throws Exception {
    FakeConsensusReqReader reader = mock(FakeConsensusReqReader.class);
    AtomicLong boundary = new AtomicLong();
    doAnswer(
            invocation -> {
              boundary.set(invocation.getArgument(0));
              return null;
            })
        .when(reader)
        .setSafelyDeletedSearchIndex(anyLong());
    ScheduledExecutorService background = Executors.newSingleThreadScheduledExecutor();
    Peer self = new Peer(new DataRegionId(1), 0, new TEndPoint("127.0.0.1", 6667));
    Peer peer = new Peer(new DataRegionId(1), 1, new TEndPoint("127.0.0.1", 6668));
    IoTConsensusServerImpl server = newRetentionTestServer(self, reader, background);
    try {
      server.getIndexObject().set(10);
      server.checkAndUpdateSafeDeletedSearchIndex();
      assertEquals(Long.MAX_VALUE, boundary.get());
      server.buildSyncLogChannel(peer, false);
      assertEquals(10, boundary.get());
      server.getLogDispatcher().waitUntilSyncLogCompleted(peer, 10, 100);
      assertThrows(
          ConsensusGroupModifyPeerException.class,
          () -> server.getLogDispatcher().waitUntilSyncLogCompleted(peer, 11, 1));
    } finally {
      server.stop();
      background.shutdownNow();
    }
  }

  @Test
  public void testMissingWALCannotProduceAnAcknowledgableBatch() throws Exception {
    FakeConsensusReqReader reader = mock(FakeConsensusReqReader.class);
    ConsensusReqReader.ReqIterator iterator = mock(ConsensusReqReader.ReqIterator.class);
    when(reader.getReqIterator(anyLong())).thenReturn(iterator);
    when(iterator.next()).thenReturn(new IndexedConsensusRequest(4, Collections.emptyList()));
    ScheduledExecutorService background = Executors.newSingleThreadScheduledExecutor();
    Peer self = new Peer(new DataRegionId(1), 0, new TEndPoint("127.0.0.1", 6667));
    Peer peer = new Peer(new DataRegionId(1), 1, new TEndPoint("127.0.0.1", 6668));
    IoTConsensusServerImpl server = newRetentionTestServer(self, reader, background);
    try {
      server.getIndexObject().set(4);
      server.buildSyncLogChannel(peer, 0, false);
      Field threadsField = LogDispatcher.class.getDeclaredField("threads");
      threadsField.setAccessible(true);
      @SuppressWarnings("unchecked")
      List<LogDispatcher.LogDispatcherThread> threads =
          (List<LogDispatcher.LogDispatcherThread>) threadsField.get(server.getLogDispatcher());
      LogDispatcher.LogDispatcherThread thread = threads.get(0);
      assertThrows(IllegalStateException.class, thread::getBatch);
      assertEquals(0, thread.getCurrentSyncIndex());
      // The real dispatcher loop must expose the failure to the add-peer waiter as well.
      thread.run();
      assertThrows(
          ConsensusGroupModifyPeerException.class,
          () -> server.getLogDispatcher().waitUntilSyncLogCompleted(peer, 4, 100));
    } finally {
      server.stop();
      background.shutdownNow();
    }
  }

  // A successful write without an active subscription queue must not synchronously persist writer
  // metadata.
  @Test
  public void testWriteSkipsWriterMetaPersistenceWithoutSubscriptionConsumers() throws Exception {
    FakeConsensusReqReader reader = mock(FakeConsensusReqReader.class);
    ScheduledExecutorService background = Executors.newSingleThreadScheduledExecutor();
    Peer self = new Peer(new DataRegionId(1), 0, new TEndPoint("127.0.0.1", 6667));
    IoTConsensusServerImpl server = newRetentionTestServer(self, reader, background);
    try {
      assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          server.write(new TestEntry(1, self)).getCode());
      assertFalse(Files.exists(temporaryFolder.getRoot().toPath().resolve("writer.meta")));
    } finally {
      server.stop();
      background.shutdownNow();
    }
  }

  // A successful write with an active subscription queue must continue persisting writer metadata.
  @Test
  public void testWritePersistsWriterMetaWithSubscriptionConsumers() throws Exception {
    FakeConsensusReqReader reader = mock(FakeConsensusReqReader.class);
    ScheduledExecutorService background = Executors.newSingleThreadScheduledExecutor();
    Peer self = new Peer(new DataRegionId(1), 0, new TEndPoint("127.0.0.1", 6667));
    IoTConsensusServerImpl server = newRetentionTestServer(self, reader, background);
    BlockingQueue<IndexedConsensusRequest> queue = new LinkedBlockingQueue<>();
    try {
      server.registerSubscriptionQueue(
          queue, new SubscriptionWalRetentionPolicy("topic", -1, -1), () -> Long.MAX_VALUE);
      assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          server.write(new TestEntry(1, self)).getCode());
      assertTrue(Files.exists(temporaryFolder.getRoot().toPath().resolve("writer.meta")));
    } finally {
      server.deregisterSubscriptionQueue(queue);
      server.stop();
      background.shutdownNow();
    }
  }

  // Writes made while subscriptions are closed must be persisted when a queue reopens, even inside
  // the normal metadata persistence throttle window.
  @Test
  public void testOpeningSubscriptionPersistsLatestWriterMeta() throws Exception {
    FakeConsensusReqReader reader = mock(FakeConsensusReqReader.class);
    ScheduledExecutorService background = Executors.newSingleThreadScheduledExecutor();
    Peer self = new Peer(new DataRegionId(1), 0, new TEndPoint("127.0.0.1", 6667));
    IoTConsensusServerImpl server = newRetentionTestServer(self, reader, background);
    BlockingQueue<IndexedConsensusRequest> queue = new LinkedBlockingQueue<>();
    try {
      assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          server.write(new TestEntry(1, self)).getCode());
      final Path writerMetaPath = temporaryFolder.getRoot().toPath().resolve("writer.meta");
      assertFalse(Files.exists(writerMetaPath));

      server.registerSubscriptionQueue(
          queue, new SubscriptionWalRetentionPolicy("topic", -1, -1), () -> Long.MAX_VALUE);
      assertEquals(1L, WriterMeta.load(writerMetaPath).orElseThrow().getLastAllocatedLocalSeq());

      server.deregisterSubscriptionQueue(queue);
      final Field persistAttemptTimeField =
          IoTConsensusServerImpl.class.getDeclaredField("lastWriterMetaPersistAttemptTimeMs");
      persistAttemptTimeField.setAccessible(true);
      persistAttemptTimeField.setLong(server, System.currentTimeMillis());
      assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          server.write(new TestEntry(2, self)).getCode());
      assertEquals(1L, WriterMeta.load(writerMetaPath).orElseThrow().getLastAllocatedLocalSeq());

      server.registerSubscriptionQueue(
          queue, new SubscriptionWalRetentionPolicy("topic", -1, -1), () -> Long.MAX_VALUE);
      assertEquals(2L, WriterMeta.load(writerMetaPath).orElseThrow().getLastAllocatedLocalSeq());
    } finally {
      server.deregisterSubscriptionQueue(queue);
      server.stop();
      background.shutdownNow();
    }
  }

  // When writer.meta is absent, startup must recover the latest physical-time bound from WAL
  // metadata and persist it before activating a subscription queue.
  @Test
  public void testStartupRecoversWriterPhysicalTimeFromWAL() throws Exception {
    FakeConsensusReqReader reader = mock(FakeConsensusReqReader.class);
    final long walPhysicalTime = System.currentTimeMillis() + TimeUnit.DAYS.toMillis(1);
    when(reader.getMaxWriterPhysicalTime()).thenReturn(walPhysicalTime);
    ScheduledExecutorService background = Executors.newSingleThreadScheduledExecutor();
    Peer self = new Peer(new DataRegionId(1), 0, new TEndPoint("127.0.0.1", 6667));
    IoTConsensusServerImpl server = newRetentionTestServer(self, reader, background);
    BlockingQueue<IndexedConsensusRequest> queue = new LinkedBlockingQueue<>();
    try {
      final Path writerMetaPath = temporaryFolder.getRoot().toPath().resolve("writer.meta");
      assertTrue(Files.exists(writerMetaPath));
      assertEquals(
          walPhysicalTime,
          WriterMeta.load(writerMetaPath).orElseThrow().getLastAssignedPhysicalTimeMs());
      server.registerSubscriptionQueue(
          queue, new SubscriptionWalRetentionPolicy("topic", -1, -1), () -> Long.MAX_VALUE);

      assertEquals(
          walPhysicalTime,
          WriterMeta.load(writerMetaPath).orElseThrow().getLastAssignedPhysicalTimeMs());
      assertEquals(
          walPhysicalTime,
          server
              .buildIndexedConsensusRequestForLocalRequest(new TestEntry(1, self))
              .getPhysicalTime());
    } finally {
      server.deregisterSubscriptionQueue(queue);
      server.stop();
      background.shutdownNow();
    }
  }

  // WAL metadata newer than a stale writer.meta must advance the persisted bound before startup
  // enables WAL cleanup.
  @Test
  public void testStartupAdvancesStaleWriterMetaFromWAL() throws Exception {
    FakeConsensusReqReader reader = mock(FakeConsensusReqReader.class);
    final long walPhysicalTime = System.currentTimeMillis() + TimeUnit.DAYS.toMillis(1);
    when(reader.getCurrentSearchIndex()).thenReturn(12L);
    when(reader.getMaxWriterPhysicalTime()).thenReturn(walPhysicalTime);
    ScheduledExecutorService background = Executors.newSingleThreadScheduledExecutor();
    Peer self = new Peer(new DataRegionId(1), 0, new TEndPoint("127.0.0.1", 6667));
    final Path writerMetaPath = temporaryFolder.getRoot().toPath().resolve("writer.meta");
    new WriterMeta(7L, walPhysicalTime - 1L).persist(writerMetaPath);
    IoTConsensusServerImpl server = newRetentionTestServer(self, reader, background);
    try {
      final WriterMeta recoveredWriterMeta = WriterMeta.load(writerMetaPath).orElseThrow();
      assertEquals(12L, recoveredWriterMeta.getLastAllocatedLocalSeq());
      assertEquals(walPhysicalTime, recoveredWriterMeta.getLastAssignedPhysicalTimeMs());
    } finally {
      server.stop();
      background.shutdownNow();
    }
  }

  // Promoting detached subscription retention to a live queue must persist prior writes before
  // realtime delivery resumes.
  @Test
  public void testReplacingDetachedRetentionPersistsLatestWriterMeta() throws Exception {
    FakeConsensusReqReader reader = mock(FakeConsensusReqReader.class);
    ScheduledExecutorService background = Executors.newSingleThreadScheduledExecutor();
    Peer self = new Peer(new DataRegionId(1), 0, new TEndPoint("127.0.0.1", 6667));
    IoTConsensusServerImpl server = newRetentionTestServer(self, reader, background);
    BlockingQueue<IndexedConsensusRequest> queue = new LinkedBlockingQueue<>();
    SubscriptionWalRetentionPolicy retentionPolicy =
        new SubscriptionWalRetentionPolicy("topic", -1, -1);
    try {
      assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          server.write(new TestEntry(1, self)).getCode());
      final Path writerMetaPath = temporaryFolder.getRoot().toPath().resolve("writer.meta");
      assertFalse(Files.exists(writerMetaPath));
      server.registerDetachedSubscriptionRetention(
          "retention", retentionPolicy, () -> Long.MAX_VALUE);

      server.replaceDetachedSubscriptionRetentionWithQueue(
          "retention", queue, retentionPolicy, () -> Long.MAX_VALUE);

      assertEquals(1L, WriterMeta.load(writerMetaPath).orElseThrow().getLastAllocatedLocalSeq());
    } finally {
      server.deregisterSubscriptionQueue(queue);
      server.stop();
      background.shutdownNow();
    }
  }

  // Closing the last queue while a write is applying must wait until that write captures the active
  // queue state and persists its writer metadata.
  @Test
  public void testDeregisterLastSubscriptionQueueWaitsForWrite() throws Exception {
    FakeConsensusReqReader reader = mock(FakeConsensusReqReader.class);
    CountDownLatch writeEntered = new CountDownLatch(1);
    CountDownLatch allowWriteToFinish = new CountDownLatch(1);
    ScheduledExecutorService background = Executors.newSingleThreadScheduledExecutor();
    Peer self = new Peer(new DataRegionId(1), 0, new TEndPoint("127.0.0.1", 6667));
    TestStateMachine stateMachine =
        new TestStateMachine() {
          @Override
          public TSStatus write(IConsensusRequest request) {
            writeEntered.countDown();
            try {
              assertTrue(allowWriteToFinish.await(5, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new AssertionError(e);
            }
            return super.write(request);
          }

          @Override
          public synchronized DataSet read(IConsensusRequest request) {
            return reader;
          }
        };
    IoTConsensusServerImpl server =
        new IoTConsensusServerImpl(
            temporaryFolder.getRoot().getAbsolutePath(),
            null,
            DirectoryStrategyType.SEQUENCE_STRATEGY,
            self,
            Collections.singletonList(self),
            stateMachine,
            background,
            null,
            null,
            IoTConsensusConfig.newBuilder().build());
    BlockingQueue<IndexedConsensusRequest> queue = new LinkedBlockingQueue<>();
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      server.registerSubscriptionQueue(
          queue, new SubscriptionWalRetentionPolicy("topic", -1, -1), () -> Long.MAX_VALUE);
      Future<TSStatus> writeFuture = executor.submit(() -> server.write(new TestEntry(1, self)));
      assertTrue(writeEntered.await(5, TimeUnit.SECONDS));

      CountDownLatch deregistrationStarted = new CountDownLatch(1);
      AtomicReference<Thread> deregistrationThread = new AtomicReference<>();
      Future<?> deregistrationFuture =
          executor.submit(
              () -> {
                deregistrationThread.set(Thread.currentThread());
                deregistrationStarted.countDown();
                server.deregisterSubscriptionQueue(queue);
              });
      assertTrue(deregistrationStarted.await(5, TimeUnit.SECONDS));
      final long lockWaitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (deregistrationThread.get().getState() != Thread.State.WAITING
          && !deregistrationFuture.isDone()
          && System.nanoTime() < lockWaitDeadline) {
        Thread.yield();
      }
      assertEquals(Thread.State.WAITING, deregistrationThread.get().getState());
      assertThrows(
          TimeoutException.class, () -> deregistrationFuture.get(100, TimeUnit.MILLISECONDS));

      allowWriteToFinish.countDown();
      assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          writeFuture.get(5, TimeUnit.SECONDS).getCode());
      deregistrationFuture.get(5, TimeUnit.SECONDS);
      assertTrue(Files.exists(temporaryFolder.getRoot().toPath().resolve("writer.meta")));
    } finally {
      allowWriteToFinish.countDown();
      executor.shutdownNow();
      server.deregisterSubscriptionQueue(queue);
      server.stop();
      background.shutdownNow();
    }
  }

  private IoTConsensusServerImpl newRetentionTestServer(
      Peer self, FakeConsensusReqReader reader, ScheduledExecutorService background)
      throws Exception {
    return new IoTConsensusServerImpl(
        temporaryFolder.getRoot().getAbsolutePath(),
        null,
        DirectoryStrategyType.SEQUENCE_STRATEGY,
        self,
        Collections.singletonList(self),
        new TestStateMachine() {
          @Override
          public synchronized DataSet read(IConsensusRequest request) {
            return reader;
          }
        },
        background,
        null,
        null,
        IoTConsensusConfig.newBuilder().build());
  }

  @Test
  public void testSyncLogContinuesWhenReadOnlyWhileWaiting() throws Exception {
    final ScheduledExecutorService backgroundTaskService =
        Executors.newSingleThreadScheduledExecutor();
    final AtomicBoolean readOnly = new AtomicBoolean();
    final TestStateMachine stateMachine =
        new TestStateMachine() {
          @Override
          public boolean isReadOnly() {
            return readOnly.get();
          }
        };
    final Peer thisNode = new Peer(new DataRegionId(1), 0, new TEndPoint("127.0.0.1", 6667));
    final IoTConsensusServerImpl server =
        new IoTConsensusServerImpl(
            temporaryFolder.getRoot().getAbsolutePath(),
            null,
            DirectoryStrategyType.SEQUENCE_STRATEGY,
            thisNode,
            Collections.singletonList(thisNode),
            stateMachine,
            backgroundTaskService,
            null,
            null,
            IoTConsensusConfig.newBuilder()
                .setReplication(
                    IoTConsensusConfig.Replication.newBuilder()
                        .setMaxWaitingTimeForWaitBatchInMs(100)
                        .build())
                .build());
    final DeserializedBatchIndexedConsensusRequest request =
        new DeserializedBatchIndexedConsensusRequest(1, 2, 2, 1, 2);
    for (int index = 1; index <= 2; index++) {
      request.add(
          new IndexedConsensusRequest(
              index, index, Collections.singletonList(new TestEntry(index, thisNode))));
    }
    final AtomicReference<TSStatus> status = new AtomicReference<>();
    final Thread syncLogThread = new Thread(() -> status.set(server.syncLog(1, request)));
    try {
      assertFalse(server.isReadOnly());
      syncLogThread.start();
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (syncLogThread.getState() != Thread.State.TIMED_WAITING
          && System.nanoTime() < deadline) {
        Thread.sleep(10);
      }
      assertEquals(Thread.State.TIMED_WAITING, syncLogThread.getState());
      readOnly.set(true);
      syncLogThread.join(TimeUnit.SECONDS.toMillis(15));
      assertFalse(syncLogThread.isAlive());
      assertEquals(2, status.get().getSubStatusSize());
      assertTrue(
          status.get().getSubStatus().stream()
              .allMatch(s -> s.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()));
      assertEquals(2, stateMachine.getRequestSet().size());
    } finally {
      syncLogThread.interrupt();
      syncLogThread.join(TimeUnit.SECONDS.toMillis(5));
      backgroundTaskService.shutdownNow();
    }
  }

  @Test
  public void testSyncLogRetriesDiskFullBatchWithoutAdvancingSafeTime() throws Exception {
    final ScheduledExecutorService backgroundTaskService =
        Executors.newSingleThreadScheduledExecutor();
    final AtomicBoolean diskFull = new AtomicBoolean(true);
    final TestStateMachine stateMachine =
        new TestStateMachine() {
          @Override
          public TSStatus write(IConsensusRequest request) {
            return diskFull.get()
                ? new TSStatus(TSStatusCode.DISK_SPACE_INSUFFICIENT.getStatusCode())
                : super.write(request);
          }
        };
    final Peer thisNode = new Peer(new DataRegionId(1), 0, new TEndPoint("127.0.0.1", 6667));
    final IoTConsensusServerImpl server =
        new IoTConsensusServerImpl(
            temporaryFolder.getRoot().getAbsolutePath(),
            null,
            DirectoryStrategyType.SEQUENCE_STRATEGY,
            thisNode,
            Collections.singletonList(thisNode),
            stateMachine,
            backgroundTaskService,
            null,
            null,
            IoTConsensusConfig.newBuilder().build());
    final DeserializedBatchIndexedConsensusRequest request =
        new DeserializedBatchIndexedConsensusRequest(1, 2, 2, 1, 2);
    for (int index = 1; index <= 2; index++) {
      request.add(
          new IndexedConsensusRequest(
              index, index, Collections.singletonList(new TestEntry(index, thisNode))));
    }

    try {
      TSStatus status = server.syncLog(1, request);
      assertEquals(2, status.getSubStatusSize());
      assertEquals(
          TSStatusCode.DISK_SPACE_INSUFFICIENT.getStatusCode(),
          status.getSubStatus().get(0).getCode());
      assertEquals(
          TSStatusCode.WRITE_PROCESS_REJECT.getStatusCode(),
          status.getSubStatus().get(1).getCode());
      assertEquals(0, server.getEffectiveSafePhysicalTime(1));
      assertTrue(stateMachine.getRequestSet().isEmpty());

      diskFull.set(false);
      status = server.syncLog(1, request);
      assertTrue(
          status.getSubStatus().stream()
              .allMatch(s -> s.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()));
      assertEquals(2, stateMachine.getRequestSet().size());
      assertEquals(2, server.getEffectiveSafePhysicalTime(1));
    } finally {
      server.stop();
      backgroundTaskService.shutdownNow();
    }
  }

  @Test
  public void testSnapshotTransferAppliesGroupClassifier() {
    final DataRegionId groupId = new DataRegionId(1);
    final UserDataTransferAuditHandler enabledHandler = event -> {};
    final UserDataTransferAuditClassifier auditDatabaseClassifier =
        new UserDataTransferAuditClassifier() {
          @Override
          public boolean containsUserData(
              ConsensusGroupId ignoredGroupId, IConsensusRequest request) {
            return false;
          }

          @Override
          public boolean containsUserData(ConsensusGroupId ignoredGroupId) {
            return false;
          }
        };

    assertTrue(
        IoTConsensusServerImpl.shouldAuditSnapshotTransfer(
            enabledHandler, (ignoredGroupId, request) -> false, groupId));
    assertFalse(
        IoTConsensusServerImpl.shouldAuditSnapshotTransfer(
            enabledHandler, auditDatabaseClassifier, groupId));
    assertFalse(
        IoTConsensusServerImpl.shouldAuditSnapshotTransfer(
            UserDataTransferAuditHandler.NO_OP,
            UserDataTransferAuditClassifier.NO_USER_DATA,
            groupId));
  }

  /**
   * Verifies that configuration snapshots can be read while several writers concurrently add and
   * remove distinct peers. Every snapshot must remain duplicate-free and sorted, and the final
   * configuration must contain exactly the peers that were not removed.
   */
  @Test
  public void testConfigurationConcurrentReadAndWrite() throws Exception {
    final ScheduledExecutorService backgroundTaskService =
        Executors.newSingleThreadScheduledExecutor();
    final ExecutorService executorService =
        Executors.newFixedThreadPool(WRITER_COUNT + READER_COUNT);
    try {
      final Peer thisNode = new Peer(new DataRegionId(1), 0, new TEndPoint("127.0.0.1", 6667));
      final IoTConsensusServerImpl server =
          new IoTConsensusServerImpl(
              temporaryFolder.getRoot().getAbsolutePath(),
              null,
              DirectoryStrategyType.SEQUENCE_STRATEGY,
              thisNode,
              Collections.singletonList(thisNode),
              new TestStateMachine(),
              backgroundTaskService,
              null,
              null,
              IoTConsensusConfig.newBuilder().build());
      final Set<Peer> configuration = getConfiguration(server);
      assertTrue(configuration.spliterator().hasCharacteristics(Spliterator.CONCURRENT));

      final CountDownLatch startLatch = new CountDownLatch(1);
      final CountDownLatch writersDoneLatch = new CountDownLatch(WRITER_COUNT);
      final Set<Peer> expectedConfiguration = new HashSet<>();
      expectedConfiguration.add(thisNode);

      final Future<?>[] writerFutures = new Future<?>[WRITER_COUNT];
      for (int writerIndex = 0; writerIndex < WRITER_COUNT; writerIndex++) {
        final int currentWriterIndex = writerIndex;
        writerFutures[writerIndex] =
            executorService.submit(
                () -> {
                  startLatch.await();
                  try {
                    for (int peerIndex = 0; peerIndex < PEERS_PER_WRITER; peerIndex++) {
                      final Peer peer = createPeer(currentWriterIndex, peerIndex);
                      configuration.add(peer);
                      if ((peerIndex & 1) == 0) {
                        configuration.remove(peer);
                      }
                    }
                  } finally {
                    writersDoneLatch.countDown();
                  }
                  return null;
                });
        for (int peerIndex = 1; peerIndex < PEERS_PER_WRITER; peerIndex += 2) {
          expectedConfiguration.add(createPeer(writerIndex, peerIndex));
        }
      }

      final Future<?>[] readerFutures = new Future<?>[READER_COUNT];
      for (int readerIndex = 0; readerIndex < READER_COUNT; readerIndex++) {
        readerFutures[readerIndex] =
            executorService.submit(
                () -> {
                  startLatch.await();
                  do {
                    assertValidSnapshot(server.getConfiguration());
                  } while (writersDoneLatch.getCount() > 0);
                  assertValidSnapshot(server.getConfiguration());
                  return null;
                });
      }

      startLatch.countDown();
      for (Future<?> writerFuture : writerFutures) {
        writerFuture.get(30, TimeUnit.SECONDS);
      }
      for (Future<?> readerFuture : readerFutures) {
        readerFuture.get(30, TimeUnit.SECONDS);
      }

      assertEquals(expectedConfiguration, new HashSet<>(server.getConfiguration()));
    } finally {
      executorService.shutdownNow();
      backgroundTaskService.shutdownNow();
    }
  }

  @SuppressWarnings("unchecked")
  private static Set<Peer> getConfiguration(IoTConsensusServerImpl server) throws Exception {
    final Field configurationField = IoTConsensusServerImpl.class.getDeclaredField("configuration");
    configurationField.setAccessible(true);
    return (Set<Peer>) configurationField.get(server);
  }

  private static Peer createPeer(int writerIndex, int peerIndex) {
    final int nodeId = writerIndex * PEERS_PER_WRITER + peerIndex + 1;
    return new Peer(new DataRegionId(1), nodeId, new TEndPoint("127.0.0.1", 10_000 + nodeId));
  }

  private static void assertValidSnapshot(List<Peer> snapshot) {
    assertEquals(snapshot.size(), new HashSet<>(snapshot).size());
    for (int index = 1; index < snapshot.size(); index++) {
      assertTrue(snapshot.get(index - 1).compareTo(snapshot.get(index)) < 0);
    }
  }
}
