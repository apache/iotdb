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

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.memory.AtomicLongMemoryBlock;
import org.apache.iotdb.commons.memory.IMemoryBlock;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeType;
import org.apache.iotdb.commons.request.IConsensusRequest;
import org.apache.iotdb.commons.subscription.meta.topic.TopicMeta;
import org.apache.iotdb.consensus.common.request.IndexedConsensusRequest;
import org.apache.iotdb.consensus.iot.IoTConsensusServerImpl;
import org.apache.iotdb.consensus.iot.SubscriptionWalRetentionPolicy;
import org.apache.iotdb.consensus.iot.WriterSafeFrontierTracker;
import org.apache.iotdb.consensus.iot.log.ConsensusReqReader;
import org.apache.iotdb.consensus.iot.logdispatcher.IoTConsensusMemoryManager;
import org.apache.iotdb.consensus.iot.subscription.SubscriptionQueueAdmission;
import org.apache.iotdb.consensus.iot.subscription.SubscriptionQueueRegistry;
import org.apache.iotdb.consensus.iot.subscription.SubscriptionQueueRejectionReason;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.queryengine.plan.statement.StatementTestUtils;
import org.apache.iotdb.db.service.metrics.WritingMetrics;
import org.apache.iotdb.db.storageengine.dataregion.wal.WALTestUtils;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntryType;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.ProgressWALReader;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALFileVersion;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALMetaData;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALWriter;
import org.apache.iotdb.db.storageengine.dataregion.wal.node.WALNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileStatus;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileUtils;
import org.apache.iotdb.db.subscription.agent.SubscriptionAgent;
import org.apache.iotdb.db.subscription.agent.SubscriptionConsumerAgent;
import org.apache.iotdb.db.subscription.event.SubscriptionEvent;
import org.apache.iotdb.db.subscription.resource.SubscriptionMemoryManager;
import org.apache.iotdb.db.subscription.task.execution.ConsensusSubscriptionPrefetchExecutor;
import org.apache.iotdb.db.subscription.task.subtask.ConsensusPrefetchSubtask;
import org.apache.iotdb.metrics.type.Histogram;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;
import org.apache.iotdb.rpc.subscription.payload.poll.ErrorPayload;
import org.apache.iotdb.rpc.subscription.payload.poll.RegionProgress;
import org.apache.iotdb.rpc.subscription.payload.poll.SubscriptionPollResponseType;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterId;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterProgress;
import org.apache.iotdb.session.subscription.util.PollTimer;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.record.Tablet;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ConsensusPrefetchingQueueTest {

  private static final long TEST_TIMEOUT_SECONDS = 5L;

  @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testToWriterIdReusesConsensusGroupIdString() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final CountingDataRegionId consensusGroupId = new CountingDataRegionId(1);
    ConsensusPrefetchingQueue queue = null;
    try {
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      reader.currentSearchIndex = 1L;
      final IoTConsensusServerImpl server = mock(IoTConsensusServerImpl.class);
      when(server.getConsensusReqReader()).thenReturn(reader);
      when(server.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_MULTI_WRITER_VALUE,
              consensusGroupId,
              server,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(temporaryFolder.newFolder("writer-id-cache")),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              false);

      final int toStringCallCount = consensusGroupId.toStringCallCount;
      final Method toWriterId =
          ConsensusPrefetchingQueue.class.getDeclaredMethod(
              "toWriterId", IndexedConsensusRequest.class);
      toWriterId.setAccessible(true);
      final IndexedConsensusRequest request =
          new IndexedConsensusRequest(1L, Collections.emptyList()).setNodeId(7);
      for (int i = 0; i < 1000; i++) {
        final WriterId writerId = (WriterId) toWriterId.invoke(queue, request);
        assertEquals("DataRegion[1]", writerId.getRegionId());
        assertEquals(7, writerId.getNodeId());
      }
      assertEquals(toStringCallCount, consensusGroupId.toStringCallCount);
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  private static final class CountingDataRegionId extends DataRegionId {

    private int toStringCallCount;

    private CountingDataRegionId(final int id) {
      super(id);
    }

    @Override
    public String toString() {
      toStringCallCount++;
      return super.toString();
    }
  }

  @Test
  public void testReplayStallWarningIsThrottledAndResetsAfterProgress() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final Logger logger = (Logger) LoggerFactory.getLogger(ConsensusPrefetchingQueue.class);
    final Level originalLevel = logger.getLevel();
    logger.setLevel(Level.WARN);
    final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    ConsensusPrefetchingQueue queue = null;
    try {
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      reader.currentSearchIndex = 10L;
      final IoTConsensusServerImpl server = mock(IoTConsensusServerImpl.class);
      when(server.getConsensusReqReader()).thenReturn(reader);
      when(server.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_MULTI_WRITER_VALUE,
              new DataRegionId(1),
              server,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(temporaryFolder.newFolder("replay-stall-warning")),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      final Field initialized =
          ConsensusPrefetchingQueue.class.getDeclaredField("prefetchInitialized");
      initialized.setAccessible(true);
      initialized.setBoolean(queue, true);
      queue.setActiveWriterNodeIds(Set.of(1, 2, 3, 4, 5, 6, 7, 8));
      final Method report =
          ConsensusPrefetchingQueue.class.getDeclaredMethod(
              "reportReplayStallIfNecessary", long.class);
      report.setAccessible(true);
      final Supplier<Long> warningCount =
          () ->
              appender.list.stream()
                  .filter(
                      event ->
                          event
                              .getMessage()
                              .equals(
                                  DataNodePipeMessages
                                      .LOG_SUBSCRIPTION_REPLAY_STALLED_FOR_ARG_MS_ARG_DIAGNOSTICS_ARG_INSPECT_PREFETCH_WORKER_STACKS_AND_WAL_I_O_CB012F98))
                  .count();
      report.invoke(queue, 0L);
      report.invoke(queue, TimeUnit.SECONDS.toNanos(59L));
      assertEquals(Long.valueOf(0L), warningCount.get());
      report.invoke(queue, TimeUnit.SECONDS.toNanos(60L));
      report.invoke(queue, TimeUnit.SECONDS.toNanos(89L));
      assertEquals(Long.valueOf(1L), warningCount.get());
      final Map<?, ?> diagnostics =
          (Map<?, ?>)
              appender.list.stream()
                  .filter(
                      event ->
                          event
                              .getMessage()
                              .equals(
                                  DataNodePipeMessages
                                      .LOG_SUBSCRIPTION_REPLAY_STALLED_FOR_ARG_MS_ARG_DIAGNOSTICS_ARG_INSPECT_PREFETCH_WORKER_STACKS_AND_WAL_I_O_CB012F98))
                  .findFirst()
                  .get()
                  .getArgumentArray()[2];
      assertEquals(8, diagnostics.get("activeWriterCount"));
      assertEquals(4, ((List<?>) diagnostics.get("activeWriters")).size());
      assertTrue(((List<?>) diagnostics.get("realtimeWriters")).isEmpty());
      assertTrue(((List<?>) diagnostics.get("orderedWriters")).isEmpty());
      report.invoke(queue, TimeUnit.SECONDS.toNanos(90L));
      assertEquals(Long.valueOf(2L), warningCount.get());

      final Field cursorField =
          ConsensusPrefetchingQueue.class.getDeclaredField("nextExpectedSearchIndex");
      cursorField.setAccessible(true);
      ((AtomicLong) cursorField.get(queue)).incrementAndGet();
      report.invoke(queue, TimeUnit.SECONDS.toNanos(91L));
      report.invoke(queue, TimeUnit.SECONDS.toNanos(150L));
      assertEquals(Long.valueOf(2L), warningCount.get());
      report.invoke(queue, TimeUnit.SECONDS.toNanos(151L));
      assertEquals(Long.valueOf(3L), warningCount.get());

      reader.currentSearchIndex = 0L;
      report.invoke(queue, TimeUnit.SECONDS.toNanos(250L));
      report.invoke(queue, TimeUnit.SECONDS.toNanos(350L));
      reader.currentSearchIndex = 10L;
      // A backlog appearing after an idle period starts a new observation window.
      report.invoke(queue, TimeUnit.SECONDS.toNanos(450L));
      report.invoke(queue, TimeUnit.SECONDS.toNanos(509L));
      assertEquals(Long.valueOf(3L), warningCount.get());
      queue.setActive(false);
      report.invoke(queue, TimeUnit.SECONDS.toNanos(600L));
      assertEquals(Long.valueOf(3L), warningCount.get());
    } finally {
      logger.detachAppender(appender);
      logger.setLevel(originalLevel);
      appender.stop();
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testLateOldPrefetchDeregistrationKeepsReplacementTask() {
    final ConsensusSubscriptionPrefetchExecutor executor =
        new ConsensusSubscriptionPrefetchExecutor();
    try {
      final ConsensusPrefetchSubtask oldSubtask = mock(ConsensusPrefetchSubtask.class);
      final ConsensusPrefetchSubtask replacementSubtask = mock(ConsensusPrefetchSubtask.class);
      when(oldSubtask.getTaskId()).thenReturn("same-task-id");
      when(replacementSubtask.getTaskId()).thenReturn("same-task-id");

      assertTrue(executor.register(oldSubtask));
      executor.deregister(oldSubtask);
      assertTrue(executor.register(replacementSubtask));

      executor.deregister(oldSubtask);
      verify(replacementSubtask, never()).close();
      verify(replacementSubtask, never()).cancelPendingExecution();
    } finally {
      executor.shutdown();
    }
  }

  @Test
  public void testCloseDetachesBlockedPrefetchCleanup() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("async-prefetch-close");
    final CountDownLatch cleanupStarted = new CountDownLatch(1);
    final CountDownLatch releaseCleanup = new CountDownLatch(1);
    ConsensusPrefetchingQueue queue = null;
    try {
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.getDatabaseName()).thenReturn("db");
      when(converter.isTableModel()).thenReturn(true);

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              new DataRegionId(1),
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);

      final ConsensusPrefetchSubtask subtask = mock(ConsensusPrefetchSubtask.class);
      final ConsensusSubscriptionPrefetchExecutor prefetchExecutor =
          mock(ConsensusSubscriptionPrefetchExecutor.class);
      when(subtask.isScheduledOrRunning()).thenReturn(true);
      when(prefetchExecutor.isShutdown()).thenReturn(true);
      doAnswer(
              invocation -> {
                cleanupStarted.countDown();
                releaseCleanup.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                return null;
              })
          .when(subtask)
          .awaitIdle();
      setPrefetchBinding(queue, prefetchExecutor, subtask);

      final long closeStartNanos = System.nanoTime();
      queue.close();
      final long closeElapsedMillis =
          TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStartNanos);

      assertTrue(closeElapsedMillis < 1000L);
      assertTrue(cleanupStarted.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS));
      assertFalse(queue.isClosed());

      releaseCleanup.countDown();
      verify(subtask, timeout(TimeUnit.SECONDS.toMillis(TEST_TIMEOUT_SECONDS))).close();
      awaitCloseFinished(queue);
      assertTrue(queue.isClosed());
    } finally {
      releaseCleanup.countDown();
      if (queue != null && !queue.isClosed()) {
        queue.close();
      }
      if (queue != null) {
        awaitCloseFinished(queue);
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testCloseDoesNotWaitForActivePrefetchReadLock() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("async-prefetch-read-lock");
    final ExecutorService closeExecutor = Executors.newSingleThreadExecutor();
    ConsensusPrefetchingQueue queue = null;
    ReentrantReadWriteLock queueLock = null;
    try {
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.getDatabaseName()).thenReturn("db");
      when(converter.isTableModel()).thenReturn(true);

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              new DataRegionId(1),
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);

      final Field lockField = ConsensusPrefetchingQueue.class.getDeclaredField("lock");
      lockField.setAccessible(true);
      queueLock = (ReentrantReadWriteLock) lockField.get(queue);
      queueLock.readLock().lock();

      final ConsensusPrefetchingQueue queueToClose = queue;
      final Future<?> closeFuture = closeExecutor.submit((Runnable) queueToClose::close);
      closeFuture.get(1, TimeUnit.SECONDS);
      assertFalse(queue.isClosed());
    } finally {
      if (queueLock != null && queueLock.getReadHoldCount() > 0) {
        queueLock.readLock().unlock();
      }
      closeExecutor.shutdownNow();
      closeExecutor.awaitTermination(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
      if (queue != null && !queue.isClosed()) {
        queue.close();
      }
      if (queue != null) {
        awaitCloseFinished(queue);
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
    assertTrue(queue.isClosed());
  }

  @Test
  public void testCloseDetachesBlockedConsensusQueueDeregistration() throws Exception {
    assertCloseDetachesBlockedConsensusRegistration(false);
  }

  @Test
  public void testRetainingCloseDetachesBlockedConsensusQueueReplacement() throws Exception {
    assertCloseDetachesBlockedConsensusRegistration(true);
  }

  @Test
  public void testRetainingAsyncCloseDoesNotRecreateCancelledWalRetention() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final SubscriptionQueueRegistry registry = new SubscriptionQueueRegistry("DataRegion[1]");
    final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
    when(serverImpl.getConsensusReqReader()).thenReturn(new FakeConsensusReqReader());
    final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
    when(converter.isTableModel()).thenReturn(true);
    doAnswer(
            invocation -> {
              registry.register(
                  invocation.getArgument(0),
                  invocation.getArgument(1),
                  invocation.getArgument(2),
                  invocation.getArgument(3));
              return null;
            })
        .when(serverImpl)
        .registerSubscriptionQueue(any(), any(), any(), any());
    doAnswer(
            invocation -> {
              registry.replaceQueueWithDetachedRetention(
                  invocation.getArgument(0),
                  invocation.getArgument(1),
                  invocation.getArgument(2),
                  invocation.getArgument(3));
              return null;
            })
        .when(serverImpl)
        .replaceSubscriptionQueueWithDetachedRetention(any(), any(), any(), any());
    ConsensusPrefetchingQueue queue = null;
    ReentrantReadWriteLock queueLock = null;
    try {
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              new DataRegionId(1),
              serverImpl,
              new SubscriptionWalRetentionPolicy("topic", -1L, -1L),
              converter,
              newCommitManager(temporaryFolder.newFolder("cancelled-retention")),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      final Field lockField = ConsensusPrefetchingQueue.class.getDeclaredField("lock");
      lockField.setAccessible(true);
      queueLock = (ReentrantReadWriteLock) lockField.get(queue);
      queueLock.readLock().lock();
      queue.closeAsync(false, true);
      registry.unregisterDetachedRetention(
          ConsensusSubscriptionWalRetention.generateRetentionId(
              "consumerGroup", "topic", new DataRegionId(1)));
      queueLock.readLock().unlock();
      awaitCloseFinished(queue);
      assertTrue(registry.isEmpty());
    } finally {
      if (queueLock != null && queueLock.getReadHoldCount() > 0) {
        queueLock.readLock().unlock();
      }
      if (queue != null) {
        queue.close();
        awaitCloseFinished(queue);
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  private void assertCloseDetachesBlockedConsensusRegistration(
      final boolean retainProgressAfterUnsubscribe) throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("async-prefetch-deregister");
    final CountDownLatch deregistrationStarted = new CountDownLatch(1);
    final CountDownLatch releaseDeregistration = new CountDownLatch(1);
    ConsensusPrefetchingQueue queue = null;
    try {
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      final IoTConsensusServerImpl blockedServer =
          doAnswer(
                  invocation -> {
                    deregistrationStarted.countDown();
                    releaseDeregistration.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    return null;
                  })
              .when(serverImpl);
      if (retainProgressAfterUnsubscribe) {
        blockedServer.replaceSubscriptionQueueWithDetachedRetention(any(), any(), any(), any());
      } else {
        blockedServer.deregisterSubscriptionQueue(any());
      }

      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.getDatabaseName()).thenReturn("db");
      when(converter.isTableModel()).thenReturn(true);

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              new DataRegionId(1),
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);

      final ConsensusPrefetchSubtask subtask = mock(ConsensusPrefetchSubtask.class);
      final ConsensusSubscriptionPrefetchExecutor prefetchExecutor =
          mock(ConsensusSubscriptionPrefetchExecutor.class);
      when(subtask.isScheduledOrRunning()).thenReturn(false);
      when(prefetchExecutor.isShutdown()).thenReturn(true);
      setPrefetchBinding(queue, prefetchExecutor, subtask);

      final long closeStartNanos = System.nanoTime();
      queue.closeAsync(false, retainProgressAfterUnsubscribe);
      final long closeElapsedMillis =
          TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closeStartNanos);

      assertTrue(closeElapsedMillis < 1000L);
      assertTrue(deregistrationStarted.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS));
      assertFalse(queue.isClosed());

      releaseDeregistration.countDown();
      verify(subtask, timeout(TimeUnit.SECONDS.toMillis(TEST_TIMEOUT_SECONDS))).close();
      awaitCloseFinished(queue);
      assertTrue(queue.isClosed());
    } finally {
      releaseDeregistration.countDown();
      if (queue != null && !queue.isClosed()) {
        queue.close();
      }
      if (queue != null) {
        awaitCloseFinished(queue);
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testInitializationAndActivationUseIndependentMonitors() throws Exception {
    assertFalse(
        Modifier.isSynchronized(
            ConsensusPrefetchingQueue.class
                .getDeclaredMethod("initPrefetch", RegionProgress.class)
                .getModifiers()));
    assertFalse(
        Modifier.isSynchronized(
            ConsensusPrefetchingQueue.class
                .getDeclaredMethod("setActive", boolean.class)
                .getModifiers()));
  }

  @Test
  public void testUnreadableWalReplayIsVisibleAsPollError() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("system-unreadable-wal-poll-error");
    ConsensusPrefetchingQueue queue = null;
    try {
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.getDatabaseName()).thenReturn("db");
      when(converter.isTableModel()).thenReturn(true);

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              new DataRegionId(1),
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);

      final ProgressWALIterator iterator = mock(ProgressWALIterator.class);
      when(iterator.getSkippedBrokenWalEntryCounts()).thenReturn(Map.of(0L, 5L));
      when(iterator.getSkippedBrokenWalFileDetails(0))
          .thenReturn("file=_0-0-1.wal, versionId=0, error=EOFException");
      setSubscriptionWalIterator(queue, iterator);
      invokeReportUnreadableWalReplayIfNecessary(queue);
      invokeReportUnreadableWalReplayIfNecessary(queue);
      assertEquals(1L, queue.getUnreadableWalFileCount());
      assertEquals(5L, queue.getUnreadableWalEntryCount());
      assertEquals(0L, queue.getWalGapSkippedEntries());

      final SubscriptionEvent event = queue.poll("consumer");
      assertNotNull(event);
      assertEquals(
          SubscriptionPollResponseType.ERROR.getType(),
          event.getCurrentResponse().getResponseType());
      assertTrue(event.getCurrentResponse().getPayload() instanceof ErrorPayload);
      final ErrorPayload error = (ErrorPayload) event.getCurrentResponse().getPayload();
      assertTrue(error.isCritical());
      assertTrue(error.getErrorMessage().contains("_0-0-1.wal"));
      assertTrue(error.getErrorMessage().contains("EOFException"));
      assertTrue(error.getErrorMessage().contains(queue.getPrefetchingQueueId()));
      assertTrue(error.getErrorMessage().contains(queue.getConsensusGroupId().toString()));
      assertNull(queue.poll("consumer"));

      final Method reset =
          ConsensusPrefetchingQueue.class.getDeclaredMethod(
              "resetSubscriptionWALPosition", long.class);
      reset.setAccessible(true);
      reset.invoke(queue, 1L);
      assertEquals(1L, queue.getUnreadableWalFileCount());
      assertEquals(5L, queue.getUnreadableWalEntryCount());
      final ProgressWALIterator replacement = mock(ProgressWALIterator.class);
      when(replacement.getSkippedBrokenWalEntryCounts()).thenReturn(Map.of(0L, 5L, 1L, 0L, 2L, 0L));
      // No readable footer: file skips remain observable even when entry counts are unknown.
      when(replacement.getSkippedBrokenWalFileDetails(0))
          .thenReturn("file=_1-1-1.wal, skippedEntries=unknown, error=BrokenWALFileException");
      setSubscriptionWalIterator(queue, replacement);
      invokeReportUnreadableWalReplayIfNecessary(queue);
      assertEquals(3L, queue.getUnreadableWalFileCount());
      assertEquals(5L, queue.getUnreadableWalEntryCount());
      assertTrue(
          ((ErrorPayload) queue.poll("consumer").getCurrentResponse().getPayload()).isCritical());

      // A round can observe the new generation before the old reader is closed.
      final Field generation = ConsensusPrefetchingQueue.class.getDeclaredField("seekGeneration");
      generation.setAccessible(true);
      final long nextGeneration = ((AtomicLong) generation.get(queue)).incrementAndGet();
      final Method resetRound =
          ConsensusPrefetchingQueue.class.getDeclaredMethod("resetRoundStateForSeek", long.class);
      resetRound.setAccessible(true);
      resetRound.invoke(queue, nextGeneration);
      reset.invoke(queue, 1L);
      verify(replacement).close();
      assertEquals(3L, queue.getUnreadableWalFileCount());
      assertEquals(5L, queue.getUnreadableWalEntryCount());
      assertNull(queue.poll("consumer"));

      final ProgressWALIterator afterSeek = mock(ProgressWALIterator.class);
      when(afterSeek.getSkippedBrokenWalEntryCounts()).thenReturn(Map.of(0L, 5L));
      setSubscriptionWalIterator(queue, afterSeek);
      invokeReportUnreadableWalReplayIfNecessary(queue);
      invokeReportUnreadableWalReplayIfNecessary(queue);
      assertEquals(4L, queue.getUnreadableWalFileCount());
      assertEquals(10L, queue.getUnreadableWalEntryCount());
      assertTrue(
          ((ErrorPayload) queue.poll("consumer").getCurrentResponse().getPayload()).isCritical());
      assertNull(queue.poll("consumer"));
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testPrefetchDoesNotDependOnConsumerMetaReadLock() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("prefetch-with-consumer-meta-write-lock");
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    ConsensusPrefetchingQueue queue = null;
    boolean consumerMetaWriteLockAcquired = false;
    try {
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      reader.currentSearchIndex = 1L;
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any())).thenReturn(Collections.singletonList(createTablet()));
      when(converter.getDatabaseName()).thenReturn("db");
      when(converter.isTableModel()).thenReturn(true);

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              new DataRegionId(1),
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      // Consumer-group metadata pushes hold this write lock while closing consensus queues and
      // waiting for an in-flight prefetch round to finish. The prefetch round must therefore not
      // try to reacquire the metadata read lock when it materializes an event.
      acquireConsumerMetaWriteLock();
      consumerMetaWriteLockAcquired = true;

      final ConsensusPrefetchingQueue queueToMaterialize = queue;
      final Future<Boolean> materialized =
          executor.submit(
              () ->
                  invokeCreateAndEnqueueEvent(
                      queueToMaterialize, Collections.singletonList(createTablet())));
      assertTrue(materialized.get(5, TimeUnit.SECONDS));
      assertEquals(1, queue.getPrefetchedEventCount());
    } finally {
      if (consumerMetaWriteLockAcquired) {
        releaseConsumerMetaWriteLock();
      }
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testWalFileCommitRequirementUsesPerWriterMaximum() {
    final String regionId = "DataRegion[1]";
    final WALMetaData metadata = new WALMetaData();
    metadata.add(1, -1L, 0L, 0L, -1, -1L);
    metadata.add(1, 1L, 0L, 100L, 7, 1L);
    metadata.add(1, 2L, 0L, 100L, 7, 2L);
    metadata.add(1, -1L, 0L, 200L, 8, 1L);

    final ConsensusPrefetchingQueue.WalFileCommitRequirement requirement =
        ConsensusPrefetchingQueue.WalFileCommitRequirement.fromMetadata(regionId, metadata);

    assertFalse(
        requirement.isCoveredBy(
            new RegionProgress(
                Collections.singletonMap(
                    new WriterId(regionId, 7), new WriterProgress(100L, 2L)))));
    assertFalse(
        requirement.isCoveredBy(
            new RegionProgress(
                java.util.Map.of(
                    new WriterId(regionId, 7),
                    new WriterProgress(100L, 1L),
                    new WriterId(regionId, 8),
                    new WriterProgress(200L, 1L)))));
    assertTrue(
        requirement.isCoveredBy(
            new RegionProgress(
                java.util.Map.of(
                    new WriterId(regionId, 7),
                    new WriterProgress(100L, 2L),
                    new WriterId(regionId, 8),
                    new WriterProgress(200L, 1L)))));
  }

  @Test
  public void testWalFileCommitRequirementRejectsUnsupportedWriterMetadata() {
    final WALMetaData metadata = new WALMetaData();
    metadata.add(1, 1L, 0L, 0L, -1, 1L);

    final ConsensusPrefetchingQueue.WalFileCommitRequirement requirement =
        ConsensusPrefetchingQueue.WalFileCommitRequirement.fromMetadata("DataRegion[1]", metadata);

    assertFalse(requirement.isCoveredBy(new RegionProgress(Collections.emptyMap())));
  }

  @Test
  public void testReplayCursorBoundsWalRetentionWhenCommittedProgressIsAhead() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("replay-cursor-retention-system");
    final File walDirectory = temporaryFolder.newFolder("replay-cursor-retention-wal");
    ConsensusPrefetchingQueue queue = null;
    try {
      final File firstWal =
          new File(
              walDirectory,
              WALFileUtils.getLogFileName(0L, 0L, WALFileStatus.CONTAINS_SEARCH_INDEX));
      final File unreadWal =
          new File(
              walDirectory,
              WALFileUtils.getLogFileName(1L, 100L, WALFileStatus.CONTAINS_SEARCH_INDEX));
      final File liveWal =
          new File(
              walDirectory,
              WALFileUtils.getLogFileName(2L, 200L, WALFileStatus.CONTAINS_SEARCH_INDEX));
      writeWalMetadata(firstWal, 1L, 1L, 1001L, 7);
      writeWalMetadata(unreadWal, 101L, 101L, 1101L, 7);
      try (WALWriter ignored = new WALWriter(liveWal, WALFileVersion.V3)) {
        // Keep an empty live successor so both data files are eligible for deletion.
      }

      final DataRegionId regionId = new DataRegionId(1);
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getLogDirectory()).thenReturn(walDirectory);
      when(walNode.getSortedWalFilesSnapshot())
          .thenReturn(new File[] {firstWal, unreadWal, liveWal});
      when(walNode.getCurrentWALFileVersion()).thenReturn(2L);

      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(walNode);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      final AtomicReference<LongSupplier> retentionSupplier = new AtomicReference<>();
      doAnswer(
              invocation -> {
                retentionSupplier.set(invocation.getArgument(2));
                return null;
              })
          .when(serverImpl)
          .registerSubscriptionQueue(any(), any(), any(), any());

      final ConsensusSubscriptionCommitManager commitManager =
          mock(ConsensusSubscriptionCommitManager.class);
      when(commitManager.getCommittedRegionProgress("consumerGroup", "topic", regionId))
          .thenReturn(
              new RegionProgress(
                  Collections.singletonMap(
                      new WriterId(regionId.toString(), 7), new WriterProgress(1101L, 101L))));

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              commitManager,
              new RegionProgress(Collections.emptyMap()),
              101L,
              1L,
              true);

      assertNotNull(retentionSupplier.get());
      assertEquals(1L, retentionSupplier.get().getAsLong());
      final Field committedBound =
          ConsensusPrefetchingQueue.class.getDeclaredField("committedRetainedMinVersionId");
      committedBound.setAccessible(true);
      assertEquals(2L, committedBound.getLong(queue));
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testCommittedWalRetentionReusesUncoveredBoundaryRequirement() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("retention-boundary-cache-system");
    final File walDirectory = temporaryFolder.newFolder("retention-boundary-cache-wal");
    ConsensusPrefetchingQueue queue = null;
    try {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(systemDir.getAbsolutePath());
      final File firstWal =
          new File(
              walDirectory,
              WALFileUtils.getLogFileName(0L, 1L, WALFileStatus.CONTAINS_SEARCH_INDEX));
      final File nextWal =
          new File(
              walDirectory,
              WALFileUtils.getLogFileName(1L, 2L, WALFileStatus.CONTAINS_SEARCH_INDEX));
      final File liveWal =
          new File(
              walDirectory,
              WALFileUtils.getLogFileName(2L, 3L, WALFileStatus.CONTAINS_SEARCH_INDEX));
      writeWalMetadata(firstWal, 1L, 2L, 1002L, 7);
      writeWalMetadata(nextWal, 2L, 4L, 1004L, 7);
      // The v2 metadata becomes eligible for retention checks only after the mocked WAL rolls.
      writeWalMetadata(liveWal, 3L, 7L, 1007L, 7);
      assertEquals(3, WALFileUtils.listAllWALFiles(walDirectory).length);
      assertFalse(ProgressWALIterator.isHeaderOnlyWalFile(firstWal));

      final DataRegionId regionId = new DataRegionId(1);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final AtomicReference<RegionProgress> committedProgress =
          new AtomicReference<>(
              new RegionProgress(
                  Collections.singletonMap(writerId, new WriterProgress(1000L, 0L))));
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getLogDirectory()).thenReturn(walDirectory);
      when(walNode.getSortedWalFilesSnapshot()).thenReturn(new File[] {firstWal, nextWal, liveWal});
      final AtomicLong currentWalVersion = new AtomicLong(2L);
      when(walNode.getCurrentWALFileVersion()).thenAnswer(ignored -> currentWalVersion.get());
      assertEquals(2L, walNode.getCurrentWALFileVersion());

      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(walNode);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      final AtomicReference<LongSupplier> retentionSupplier = new AtomicReference<>();
      doAnswer(
              invocation -> {
                retentionSupplier.set(invocation.getArgument(2));
                return null;
              })
          .when(serverImpl)
          .registerSubscriptionQueue(any(), any(), any(), any());

      final ConsensusSubscriptionCommitManager commitManager =
          mock(ConsensusSubscriptionCommitManager.class);
      when(commitManager.getCommittedRegionProgress("consumerGroup", "topic", regionId))
          .thenAnswer(ignored -> committedProgress.get());

      final AtomicInteger progressWalReaderOpenCount = new AtomicInteger();
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              commitManager,
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true) {
            @Override
            ProgressWALReader openProgressWALReader(final File walFile) throws IOException {
              progressWalReaderOpenCount.incrementAndGet();
              return super.openProgressWALReader(walFile);
            }
          };

      assertEquals(0L, retentionSupplier.get().getAsLong());
      assertEquals(1, progressWalReaderOpenCount.get());

      committedProgress.set(
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(1001L, 1L))));
      final Method refreshRetentionBound =
          ConsensusPrefetchingQueue.class.getDeclaredMethod("refreshCommittedWalRetentionBound");
      refreshRetentionBound.setAccessible(true);
      assertFalse((Boolean) refreshRetentionBound.invoke(queue));
      assertEquals(1, progressWalReaderOpenCount.get());
      assertEquals(0L, retentionSupplier.get().getAsLong());

      committedProgress.set(
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(1002L, 2L))));
      assertTrue((Boolean) refreshRetentionBound.invoke(queue));
      assertEquals(2, progressWalReaderOpenCount.get());

      final Field committedBound =
          ConsensusPrefetchingQueue.class.getDeclaredField("committedRetainedMinVersionId");
      committedBound.setAccessible(true);
      assertEquals(1L, committedBound.getLong(queue));
      // The committed boundary advanced, but the uninspected replay cursor still protects v0.
      assertEquals(0L, retentionSupplier.get().getAsLong());

      committedProgress.set(
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(1004L, 4L))));
      assertTrue((Boolean) refreshRetentionBound.invoke(queue));
      // Advancing past v1 must not reopen v0, which is still retained for replay.
      assertEquals(2, progressWalReaderOpenCount.get());
      assertEquals(2L, committedBound.getLong(queue));

      committedProgress.set(
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(1005L, 5L))));
      assertFalse((Boolean) refreshRetentionBound.invoke(queue));
      // The current WAL file stays retained without repeatedly scanning the sealed prefix.
      assertEquals(2, progressWalReaderOpenCount.get());
      assertEquals(0L, retentionSupplier.get().getAsLong());

      final File nextLiveWal =
          new File(
              walDirectory,
              WALFileUtils.getLogFileName(3L, 4L, WALFileStatus.CONTAINS_SEARCH_INDEX));
      writeWalMetadata(nextLiveWal, 4L, 8L, 1008L, 7);
      // Rolling v2 makes its previously live metadata a sealed retention requirement.
      currentWalVersion.set(3L);
      committedProgress.set(
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(1006L, 6L))));
      assertFalse((Boolean) refreshRetentionBound.invoke(queue));
      assertEquals(3, progressWalReaderOpenCount.get());
      assertEquals(2L, committedBound.getLong(queue));

      committedProgress.set(
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(1007L, 7L))));
      assertTrue((Boolean) refreshRetentionBound.invoke(queue));
      assertEquals(3, progressWalReaderOpenCount.get());
      assertEquals(3L, committedBound.getLong(queue));

      committedProgress.set(
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(1008L, 8L))));
      assertFalse((Boolean) refreshRetentionBound.invoke(queue));
      assertEquals(3, progressWalReaderOpenCount.get());
      final File finalLiveWal =
          new File(
              walDirectory,
              WALFileUtils.getLogFileName(4L, 5L, WALFileStatus.CONTAINS_SEARCH_INDEX));
      try (WALWriter ignored = new WALWriter(finalLiveWal, WALFileVersion.V3)) {
        // No new ACK follows this roll: the same committed progress must release sealed v3.
      }
      currentWalVersion.set(4L);
      assertTrue((Boolean) refreshRetentionBound.invoke(queue));
      assertEquals(4, progressWalReaderOpenCount.get());
      assertEquals(4L, committedBound.getLong(queue));
      assertFalse((Boolean) refreshRetentionBound.invoke(queue));
      assertEquals(4, progressWalReaderOpenCount.get());

      committedProgress.set(
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(1001L, 1L))));
      assertTrue((Boolean) refreshRetentionBound.invoke(queue));
      assertEquals(5, progressWalReaderOpenCount.get());
      assertEquals(0L, committedBound.getLong(queue));
      assertEquals(0L, retentionSupplier.get().getAsLong());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testReplayStartPreservesUncoveredFollowerEntries() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("replay-start-with-follower-entry");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(1);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      reader.currentSearchIndex = 1L;
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);

      final WriterId formerLeader = new WriterId(regionId.toString(), 8);
      final WriterProgress committedProgress = new WriterProgress(100L, 10L);
      final RegionProgress regionProgress =
          new RegionProgress(Collections.singletonMap(formerLeader, committedProgress));
      final List<IndexedConsensusRequest> requests =
          Arrays.asList(
              createRequest(-1L, 10L, 100L, 8),
              createRequest(-1L, 11L, 101L, 8),
              createRequest(1L, 1L, 200L, 7));

      final ConsensusPrefetchingQueue.ReplayLocateDecision decision =
          queue.scanReplayStartForRequests(requests.iterator(), regionProgress, true);

      assertEquals(ConsensusPrefetchingQueue.ReplayLocateStatus.FOUND, decision.getStatus());
      assertEquals(1L, decision.getStartSearchIndex());
      assertEquals(
          committedProgress,
          decision.getRecoveryRegionProgress().getWriterPositions().get(formerLeader));

      // With no uncovered local request, keep the local cursor at the tail without advancing the
      // recovery progress past the still-uncovered follower request.
      reader.currentSearchIndex = 5L;
      final ConsensusPrefetchingQueue.ReplayLocateDecision tailDecision =
          queue.scanReplayStartForRequests(
              Arrays.asList(createRequest(5L, 10L, 100L, 8), createRequest(-1L, 11L, 101L, 8))
                  .iterator(),
              regionProgress,
              true);

      assertEquals(ConsensusPrefetchingQueue.ReplayLocateStatus.AT_END, tailDecision.getStatus());
      assertEquals(6L, tailDecision.getStartSearchIndex());
      assertEquals(
          committedProgress,
          tailDecision.getRecoveryRegionProgress().getWriterPositions().get(formerLeader));
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testReplayStartRetriesOnlyWhileVisibleWalMayBePending() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("replay-start-before-visible-wal-tail");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(1);
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getCurrentSearchIndex()).thenReturn(20L);
      when(walNode.isAllWALEntriesConsumed()).thenReturn(false);
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(walNode);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);

      final WriterId writerId = new WriterId(regionId.toString(), 1);
      final RegionProgress committedProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(110L, 10L)));
      final List<IndexedConsensusRequest> visibleRequests = new ArrayList<>();
      for (long localSeq = 1L; localSeq <= 10L; localSeq++) {
        visibleRequests.add(createRequest(localSeq, localSeq, 100L + localSeq, 1));
      }

      final ConsensusPrefetchingQueue.ReplayLocateDecision decision =
          queue.scanReplayStartForRequests(visibleRequests.iterator(), committedProgress, true);

      assertEquals(ConsensusPrefetchingQueue.ReplayLocateStatus.RETRY_LATER, decision.getStatus());
      assertEquals(11L, decision.getStartSearchIndex());
      assertEquals(committedProgress, decision.getRecoveryRegionProgress());

      when(walNode.isAllWALEntriesConsumed()).thenReturn(true);
      final ConsensusPrefetchingQueue.ReplayLocateDecision drainedDecision =
          queue.scanReplayStartForRequests(visibleRequests.iterator(), committedProgress, true);

      assertEquals(
          ConsensusPrefetchingQueue.ReplayLocateStatus.AT_END, drainedDecision.getStatus());
      assertEquals(21L, drainedDecision.getStartSearchIndex());
      assertEquals(committedProgress, drainedDecision.getRecoveryRegionProgress());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testAdmissionClearCannotLeaveEntryEnqueuedAfterFence() throws Exception {
    final Class<?> queueClass =
        Class.forName(ConsensusPrefetchingQueue.class.getName() + "$WakeableIndexedConsensusQueue");
    final Constructor<?> constructor =
        queueClass.getDeclaredConstructor(
            int.class, Runnable.class, Supplier.class, Consumer.class);
    constructor.setAccessible(true);

    final AtomicBoolean admissionEnabled = new AtomicBoolean(true);
    final CountDownLatch admissionChecked = new CountDownLatch(1);
    final CountDownLatch finishAdmissionCheck = new CountDownLatch(1);
    final CountDownLatch clearInvoked = new CountDownLatch(1);
    final CountDownLatch clearCompleted = new CountDownLatch(1);
    final AtomicReference<Boolean> offered = new AtomicReference<>();
    final AtomicReference<Throwable> asyncFailure = new AtomicReference<>();
    final Supplier<SubscriptionQueueRejectionReason> admissionSupplier =
        () -> {
          final boolean admitted = admissionEnabled.get();
          admissionChecked.countDown();
          try {
            if (!finishAdmissionCheck.await(5, TimeUnit.SECONDS)) {
              throw new AssertionError();
            }
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
          }
          return admitted
              ? SubscriptionQueueRejectionReason.NONE
              : SubscriptionQueueRejectionReason.INACTIVE_OR_CLOSED;
        };
    final BlockingQueue<IndexedConsensusRequest> queue =
        (BlockingQueue<IndexedConsensusRequest>)
            constructor.newInstance(
                8,
                (Runnable) () -> {},
                admissionSupplier,
                (Consumer<SubscriptionQueueRejectionReason>) reason -> {});

    final Thread offerThread =
        new Thread(
            () -> {
              try {
                offered.set(queue.offer(createRequest(1L)));
              } catch (final Throwable t) {
                asyncFailure.compareAndSet(null, t);
              }
            });
    final Thread clearThread =
        new Thread(
            () -> {
              try {
                clearInvoked.countDown();
                queue.clear();
              } catch (final Throwable t) {
                asyncFailure.compareAndSet(null, t);
              } finally {
                clearCompleted.countDown();
              }
            });
    offerThread.setDaemon(true);
    clearThread.setDaemon(true);

    offerThread.start();
    try {
      assertTrue(admissionChecked.await(5, TimeUnit.SECONDS));
      admissionEnabled.set(false);
      clearThread.start();
      assertTrue(clearInvoked.await(5, TimeUnit.SECONDS));

      final long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (clearCompleted.getCount() > 0
          && clearThread.getState() != Thread.State.BLOCKED
          && System.nanoTime() < deadlineNanos) {
        Thread.yield();
      }
      assertTrue(clearCompleted.getCount() == 0 || clearThread.getState() == Thread.State.BLOCKED);
    } finally {
      finishAdmissionCheck.countDown();
      offerThread.join(TimeUnit.SECONDS.toMillis(5));
      clearThread.join(TimeUnit.SECONDS.toMillis(5));
    }

    assertFalse(offerThread.isAlive());
    assertFalse(clearThread.isAlive());
    if (asyncFailure.get() != null) {
      throw new AssertionError(asyncFailure.get());
    }
    assertTrue(Boolean.TRUE.equals(offered.get()));
    assertTrue(queue.isEmpty());
    assertFalse(queue.offer(createRequest(2L)));
    assertEquals(
        SubscriptionQueueRejectionReason.INACTIVE_OR_CLOSED,
        ((SubscriptionQueueAdmission) queue).getLastRejectionReason());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testConcurrentOffersKeepTheirOwnRejectionReasons() throws Exception {
    final Class<?> queueClass =
        Class.forName(ConsensusPrefetchingQueue.class.getName() + "$WakeableIndexedConsensusQueue");
    final Constructor<?> constructor =
        queueClass.getDeclaredConstructor(
            int.class, Runnable.class, Supplier.class, Consumer.class);
    constructor.setAccessible(true);
    final BlockingQueue<IndexedConsensusRequest> queue =
        (BlockingQueue<IndexedConsensusRequest>)
            constructor.newInstance(
                8,
                (Runnable) () -> {},
                (Supplier<SubscriptionQueueRejectionReason>)
                    () ->
                        Thread.currentThread().getName().equals("first-offer")
                            ? SubscriptionQueueRejectionReason.SUBSCRIPTION_MEMORY_QUOTA
                            : SubscriptionQueueRejectionReason.WRITER_BACKLOG,
                (Consumer<SubscriptionQueueRejectionReason>) reason -> {});
    final CountDownLatch firstOffered = new CountDownLatch(1);
    final CountDownLatch secondOffered = new CountDownLatch(1);
    final AtomicReference<SubscriptionQueueRejectionReason> firstReason = new AtomicReference<>();
    final AtomicReference<SubscriptionQueueRejectionReason> secondReason = new AtomicReference<>();
    final AtomicReference<Throwable> asyncFailure = new AtomicReference<>();
    final Thread first =
        new Thread(
            () -> {
              try {
                assertFalse(queue.offer(createRequest(1L)));
                firstOffered.countDown();
                assertTrue(secondOffered.await(5, TimeUnit.SECONDS));
                firstReason.set(((SubscriptionQueueAdmission) queue).getLastRejectionReason());
              } catch (final Throwable t) {
                asyncFailure.compareAndSet(null, t);
              }
            },
            "first-offer");
    final Thread second =
        new Thread(
            () -> {
              try {
                assertTrue(firstOffered.await(5, TimeUnit.SECONDS));
                assertFalse(queue.offer(createRequest(2L)));
                secondReason.set(((SubscriptionQueueAdmission) queue).getLastRejectionReason());
              } catch (final Throwable t) {
                asyncFailure.compareAndSet(null, t);
              } finally {
                secondOffered.countDown();
              }
            },
            "second-offer");
    first.setDaemon(true);
    second.setDaemon(true);
    first.start();
    second.start();
    first.join(TimeUnit.SECONDS.toMillis(5));
    second.join(TimeUnit.SECONDS.toMillis(5));
    assertFalse(first.isAlive());
    assertFalse(second.isAlive());
    if (asyncFailure.get() != null) {
      throw new AssertionError(asyncFailure.get());
    }
    assertEquals(SubscriptionQueueRejectionReason.SUBSCRIPTION_MEMORY_QUOTA, firstReason.get());
    assertEquals(SubscriptionQueueRejectionReason.WRITER_BACKLOG, secondReason.get());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testPendingQueueUsesSharedConsensusMemoryBudgetAndClearReleasesIt() throws Exception {
    final Class<?> queueClass =
        Class.forName(ConsensusPrefetchingQueue.class.getName() + "$WakeableIndexedConsensusQueue");
    final Constructor<?> constructor =
        queueClass.getDeclaredConstructor(
            int.class, Runnable.class, Supplier.class, Consumer.class);
    constructor.setAccessible(true);
    final Method retainedBytesMethod = queueClass.getDeclaredMethod("getRetainedRequestBytes");
    retainedBytesMethod.setAccessible(true);

    final IoTConsensusMemoryManager memoryManager = IoTConsensusMemoryManager.getInstance();
    final IMemoryBlock previousMemoryBlock = memoryManager.getMemoryBlock();
    final double previousQueueRatio = memoryManager.getMaxMemoryRatioForQueue();
    final AtomicLongMemoryBlock testMemoryBlock =
        new AtomicLongMemoryBlock("SubscriptionPendingTest", null, 100L);
    final AtomicInteger firstQueueWakeups = new AtomicInteger();
    final BlockingQueue<IndexedConsensusRequest> firstQueue =
        (BlockingQueue<IndexedConsensusRequest>)
            constructor.newInstance(
                8,
                (Runnable) () -> firstQueueWakeups.incrementAndGet(),
                (Supplier<SubscriptionQueueRejectionReason>)
                    () -> SubscriptionQueueRejectionReason.NONE,
                (Consumer<SubscriptionQueueRejectionReason>) reason -> {});
    final BlockingQueue<IndexedConsensusRequest> secondQueue =
        (BlockingQueue<IndexedConsensusRequest>)
            constructor.newInstance(
                8,
                (Runnable) () -> {},
                (Supplier<SubscriptionQueueRejectionReason>)
                    () -> SubscriptionQueueRejectionReason.NONE,
                (Consumer<SubscriptionQueueRejectionReason>) reason -> {});

    memoryManager.init(testMemoryBlock, 0.6);
    try {
      final IndexedConsensusRequest sharedRequest = createSizedRequest(1L, 10L, 30);
      assertTrue(firstQueue.offer(sharedRequest));
      assertEquals(1, firstQueueWakeups.get());
      assertTrue(secondQueue.offer(sharedRequest));
      assertEquals(40L, testMemoryBlock.getUsedMemoryInBytes());
      assertEquals(40L, retainedBytesMethod.invoke(firstQueue));
      assertEquals(40L, retainedBytesMethod.invoke(secondQueue));

      assertFalse(firstQueue.offer(createSizedRequest(2L, 10L, 30)));
      assertEquals(2, firstQueueWakeups.get());
      assertEquals(
          SubscriptionQueueRejectionReason.CONSENSUS_REQUEST_MEMORY_LIMIT,
          ((SubscriptionQueueAdmission) firstQueue).getLastRejectionReason());
      assertEquals(40L, testMemoryBlock.getUsedMemoryInBytes());

      firstQueue.clear();
      assertEquals(40L, testMemoryBlock.getUsedMemoryInBytes());
      assertEquals(0L, retainedBytesMethod.invoke(firstQueue));
      secondQueue.clear();
      assertEquals(0L, testMemoryBlock.getUsedMemoryInBytes());
      assertEquals(0L, retainedBytesMethod.invoke(secondQueue));
    } finally {
      firstQueue.clear();
      secondQueue.clear();
      memoryManager.init(previousMemoryBlock, previousQueueRatio);
    }
  }

  @Test
  public void testLagIncludesLingeringBatchUntilCommitted() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final int originalBatchMaxDelay =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxDelayInMs();
    final File systemDir = temporaryFolder.newFolder("lagWithLingeringBatch");
    ConsensusPrefetchingQueue queue = null;
    try {
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxDelayInMs(60_000);
      final DataRegionId regionId = new DataRegionId(9);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      reader.currentSearchIndex = 1L;
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any())).thenReturn(Collections.singletonList(createTablet()));
      when(converter.getDatabaseName()).thenReturn("db");
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(16L * 1024 * 1024));
      final IndexedConsensusRequest request =
          new IndexedConsensusRequest(
                  1L, Collections.singletonList(StatementTestUtils.genInsertRowNode(1)))
              .setPhysicalTime(1000L)
              .setNodeId(7);

      assertNull(queue.poll("consumer"));
      assertTrue(pendingEntries(queue).offer(request));
      assertEquals(request.getRetainedMemorySize(), queue.getRetainedRequestBytes());
      assertEquals(
          String.valueOf(request.getRetainedMemorySize()),
          queue.coreReportMessage().get("retainedRequestBytes"));
      queue.drivePrefetchOnce();
      assertEquals(0L, queue.getRetainedRequestBytes());

      assertEquals(0, queue.getPrefetchedEventCount());
      assertEquals(1L, queue.getLag());

      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxDelayInMs(0);
      queue.drivePrefetchOnce();
      assertEquals(1, queue.getPrefetchedEventCount());
      assertEquals(1L, queue.getLag());

      final SubscriptionEvent event = queue.poll("consumer");
      assertNotNull(event);
      assertEquals(1L, queue.getLag());
      assertTrue(queue.ack("consumer", event.getCommitContext()));
      assertEquals(0L, queue.getLag());
    } finally {
      if (queue != null) {
        queue.close();
      }
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxDelayInMs(originalBatchMaxDelay);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testLagIncludesUnreadWalSearchIndexDistance() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("lagWithUnreadWal");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(9);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      reader.currentSearchIndex = 300_000L;
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.getDatabaseName()).thenReturn("db");
      when(converter.convert(any())).thenReturn(Collections.singletonList(createTablet()));
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(16L * 1024 * 1024));

      assertEquals(300_000L, queue.getRawWalGap());
      assertEquals(300_000L, queue.getLag());

      assertNull(queue.poll("consumer"));
      assertTrue(pendingEntries(queue).offer(createRequest(1L)));
      queue.drivePrefetchOnce();

      assertEquals(2L, queue.getCurrentReadSearchIndex());
      assertEquals(299_999L, queue.getRawWalGap());
      assertEquals(1L, queue.getRemainingEventCount());
      assertEquals(300_000L, queue.getLag());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testFilteredEmptyEntryAdvancesProgressWithoutEvent() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("system");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(1);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any())).thenReturn(Collections.emptyList());

      final ConsensusSubscriptionCommitManager commitManager = newCommitManager(systemDir);
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              commitManager,
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);

      final IndexedConsensusRequest request =
          new IndexedConsensusRequest(
                  1L, Collections.singletonList(StatementTestUtils.genInsertRowNode(1)))
              .setPhysicalTime(1000L)
              .setNodeId(7);
      reader.currentSearchIndex = 1L;
      pendingEntries(queue).offer(request);

      assertNull(queue.poll("consumer"));
      queue.drivePrefetchOnce();

      assertEquals(0, queue.getPrefetchedEventCount());
      assertEquals(2L, queue.getCurrentReadSearchIndex());
      assertEquals(
          new WriterProgress(1000L, 1L),
          commitManager
              .getCommittedRegionProgress("consumerGroup", "topic", regionId)
              .getWriterPositions()
              .get(new WriterId(regionId.toString(), 7)));
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testFilteredEmptyEntryDoesNotAdvanceAcrossUncommittedData() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final int originalBatchMaxDelay =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxDelayInMs();
    final File systemDir = temporaryFolder.newFolder("system-with-data-before-empty");
    ConsensusPrefetchingQueue queue = null;
    try {
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxDelayInMs(60_000);
      final DataRegionId regionId = new DataRegionId(1);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any()))
          .thenReturn(Collections.singletonList(createTablet()), Collections.emptyList());
      when(converter.getDatabaseName()).thenReturn("db");

      final ConsensusSubscriptionCommitManager commitManager = newCommitManager(systemDir);
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              commitManager,
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(1024L * 1024L));

      final IndexedConsensusRequest dataRequest =
          new IndexedConsensusRequest(
                  1L, Collections.singletonList(StatementTestUtils.genInsertRowNode(1)))
              .setPhysicalTime(1000L)
              .setNodeId(7);
      final IndexedConsensusRequest requestWithEmptyConversionResult =
          new IndexedConsensusRequest(
                  2L, Collections.singletonList(StatementTestUtils.genInsertRowNode(2)))
              .setPhysicalTime(1001L)
              .setNodeId(7);
      reader.currentSearchIndex = 2L;

      assertNull(queue.poll("consumer"));
      pendingEntries(queue).offer(dataRequest);
      pendingEntries(queue).offer(requestWithEmptyConversionResult);
      queue.drivePrefetchOnce();

      final WriterId writerId = new WriterId(regionId.toString(), 7);
      assertEquals(0, queue.getPrefetchedEventCount());
      assertFalse(
          commitManager
              .getCommittedRegionProgress("consumerGroup", "topic", regionId)
              .getWriterPositions()
              .containsKey(writerId));

      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxDelayInMs(0);
      queue.drivePrefetchOnce();

      assertEquals(1, queue.getPrefetchedEventCount());
      assertEquals(3L, queue.getCurrentReadSearchIndex());
      assertFalse(
          commitManager
              .getCommittedRegionProgress("consumerGroup", "topic", regionId)
              .getWriterPositions()
              .containsKey(writerId));

      final SubscriptionEvent event = queue.poll("consumer");
      assertNotNull(event);
      assertTrue(queue.ack("consumer", event.getCommitContext()));
      assertEquals(
          new WriterProgress(1001L, 2L),
          commitManager
              .getCommittedRegionProgress("consumerGroup", "topic", regionId)
              .getWriterPositions()
              .get(writerId));
    } finally {
      if (queue != null) {
        queue.close();
      }
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxDelayInMs(originalBatchMaxDelay);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testPendingInitialProposalKeepsFirstPollDormantUntilExplicitProgress()
      throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("pendingInitialQueue");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(2);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      reader.currentSearchIndex = 49L;
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      final AtomicReference<ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult>
          queryResult =
              new AtomicReference<>(
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
      final ConsensusSubscriptionCommitManager commitManager =
          newCommitManager(systemDir, (consumerGroupId, topicName, ignored) -> queryResult.get());
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              commitManager,
              null,
              50L,
              1L,
              true,
              false,
              false);
      commitManager.initializeStateFromTailProposal(
          "consumerGroup", "topic", regionId, new RegionProgress(Collections.emptyMap()));

      assertNull(queue.poll("consumer"));
      assertEquals(50L, queue.getCurrentReadSearchIndex());

      queryResult.set(
          ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
              new RegionProgress(Collections.emptyMap())));
      assertNull(queue.poll("consumer"));
      assertEquals(50L, queue.getCurrentReadSearchIndex());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testPersistedEmptyProgressStartsFromBeginningAfterQueueReinitialization()
      throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("persistedEmptyQueueProgress");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(2);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      reader.currentSearchIndex = 49L;
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      final ConsensusSubscriptionCommitManager commitManager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignored) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      new RegionProgress(Collections.emptyMap())));
      commitManager.initializeStateWithoutTailProposal("consumerGroup", "topic", regionId);

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              commitManager,
              new RegionProgress(Collections.emptyMap()),
              50L,
              1L,
              true,
              false,
              true);

      assertNull(queue.poll("consumer"));
      assertEquals(1L, queue.getCurrentReadSearchIndex());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testPersistedEmptyTailProgressOverridesQueueBeginningFallback() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("persistedEmptyTailQueueProgress");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(41);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      reader.currentSearchIndex = 49L;
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      final ConsensusSubscriptionCommitManager commitManager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignored) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      new RegionProgress(Collections.emptyMap())));
      commitManager.initializeStateFromTailProposal(
          "consumerGroup",
          "topic",
          regionId,
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(200L, 2L))),
          50L);
      final ConsensusSubscriptionCommitManager recoveredCommitManager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignored) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      new RegionProgress(Collections.emptyMap())));
      recoveredCommitManager.initializeStateFromTailProposal(
          "consumerGroup",
          "topic",
          regionId,
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(300L, 3L))),
          70L);

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              recoveredCommitManager,
              new RegionProgress(Collections.emptyMap()),
              70L,
              1L,
              true,
              false,
              true);

      assertNull(queue.poll("consumer"));
      assertEquals(50L, queue.getCurrentReadSearchIndex());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testQueueReinitializationAfterBeginningSeekUsesPersistedBeginningMode()
      throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("seekBeginningQueueProgress");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(42);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      reader.currentSearchIndex = 49L;
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      final ConsensusSubscriptionCommitManager commitManager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignored) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      new RegionProgress(Collections.emptyMap())));
      final RegionProgress tail =
          new RegionProgress(
              Collections.singletonMap(
                  new WriterId(regionId.toString(), 7), new WriterProgress(200L, 2L)));
      commitManager.initializeStateFromTailProposal("consumerGroup", "topic", regionId, tail, 40L);
      commitManager.resetState(
          "consumerGroup", "topic", regionId, new RegionProgress(Collections.emptyMap()));
      final SubscriptionConsensusProgress afterSeek =
          commitManager.getOrCreateState("consumerGroup", "topic", regionId).getProgress();
      assertFalse(afterSeek.hasEmptyReplayStartAnchor());
      assertTrue(afterSeek.getEmptyReplayStartRegionProgress().getWriterPositions().isEmpty());
      assertEquals(-1L, afterSeek.getEmptyReplayStartSearchIndex());

      // Simulate a file written before beginning seeks cleared the old bind-time tail.
      afterSeek.setEmptyReplayStartAnchor(tail, 40L);
      commitManager.persistAll();
      final ConsensusSubscriptionCommitManager recovered =
          newCommitManager(
              systemDir,
              (group, topic, ignored) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      new RegionProgress(Collections.emptyMap())));
      recovered.initializeStateFromTailProposal("consumerGroup", "topic", regionId, tail, 50L);

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              recovered,
              new RegionProgress(Collections.emptyMap()),
              50L,
              1L,
              true,
              false,
              false);

      assertNull(queue.poll("consumer"));
      assertEquals(1L, queue.getCurrentReadSearchIndex());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testClientConfirmedPollProgressOverridesConfigNodeRecoveryFrontier()
      throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("clientConfirmedQueueProgress");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(24);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final RegionProgress configNodeProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(100L, 1L)));
      final RegionProgress clientCommittedProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(200L, 2L)));
      final RegionProgress deliveredProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(400L, 4L)));
      final ConsensusSubscriptionCommitManager commitManager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignored) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      configNodeProgress));
      commitManager.initializeStateFromTailProposal(
          "consumerGroup",
          "topic",
          regionId,
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(300L, 3L))));

      final WALNode walNode = mock(WALNode.class);
      when(walNode.getCurrentSearchIndex()).thenReturn(5L);
      when(walNode.getLogDirectory()).thenReturn(systemDir);
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(walNode);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      final AtomicReference<RegionProgress> replayProgress = new AtomicReference<>();
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              commitManager,
              new RegionProgress(Collections.emptyMap()),
              6L,
              1L,
              true) {
            @Override
            protected ReplayLocateDecision locateReplayStartForRegionProgress(
                final RegionProgress regionProgress, final boolean seekAfter) {
              replayProgress.set(regionProgress);
              return ReplayLocateDecision.atEnd(6L, regionProgress, "test replay frontier");
            }
          };

      queue.poll(
          "consumer",
          deliveredProgress,
          clientCommittedProgress,
          new PollTimer(System.currentTimeMillis(), 1_000L));

      assertEquals(clientCommittedProgress, replayProgress.get());
      assertEquals(
          clientCommittedProgress,
          commitManager.getCommittedRegionProgress("consumerGroup", "topic", regionId));
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testAtEndReplayLookupPreservesRequestedWriterFrontier() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("atEndWriterFrontier");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(3);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      reader.currentSearchIndex = 5L;
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(
                  systemDir,
                  (consumerGroupId, topicName, ignored) ->
                      ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult
                          .unavailable()),
              null,
              6L,
              1L,
              true);
      final RegionProgress requestedProgress =
          new RegionProgress(
              Collections.singletonMap(
                  new WriterId(regionId.toString(), 9), new WriterProgress(1000L, 100L)));

      final ConsensusPrefetchingQueue.ReplayLocateDecision decision =
          queue.scanReplayStartForRequests(Collections.emptyIterator(), requestedProgress, true);

      assertEquals(ConsensusPrefetchingQueue.ReplayLocateStatus.AT_END, decision.getStatus());
      assertEquals(6L, decision.getStartSearchIndex());
      assertEquals(requestedProgress, decision.getRecoveryRegionProgress());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testAtEndInitializationHasNoTailGap() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("atEndNoTailGap");
    final File walDirectory = temporaryFolder.newFolder("atEndNoTailGapWal");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(7);
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getLogDirectory()).thenReturn(walDirectory);
      when(walNode.getCurrentSearchIndex()).thenReturn(5L);
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(walNode);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      final RegionProgress committedProgress =
          new RegionProgress(
              Collections.singletonMap(
                  new WriterId(regionId.toString(), 7), new WriterProgress(1000L, 5L)));
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(systemDir),
              committedProgress,
              6L,
              1L,
              true);

      assertNull(queue.poll("consumer"));
      assertEquals(6L, queue.getCurrentReadSearchIndex());
      assertEquals(0L, queue.getRawWalGap());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testAtEndInitializationPreservesPendingQueueRegistrationBoundary() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("atEndPendingBoundary");
    final File walDirectory = temporaryFolder.newFolder("atEndPendingWal");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(7);
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getLogDirectory()).thenReturn(walDirectory);
      when(walNode.getCurrentSearchIndex()).thenReturn(4L);
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(walNode);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any())).thenReturn(Collections.emptyList());
      final RegionProgress committedProgress =
          new RegionProgress(
              Collections.singletonMap(
                  new WriterId(regionId.toString(), 7), new WriterProgress(1000L, 2L)));
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              committedProgress,
              3L,
              1L,
              true) {
            @Override
            protected ReplayLocateDecision locateReplayStartForRegionProgress(
                final RegionProgress regionProgress, final boolean seekAfter) {
              return ReplayLocateDecision.atEnd(
                  walNode.getCurrentSearchIndex(), regionProgress, "empty sealed WAL");
            }
          };

      pendingEntries(queue)
          .offer(
              new IndexedConsensusRequest(
                      3L, Collections.singletonList(StatementTestUtils.genInsertRowNode(3)))
                  .setPhysicalTime(1000L)
                  .setNodeId(7));
      pendingEntries(queue)
          .offer(
              new IndexedConsensusRequest(
                      4L, Collections.singletonList(StatementTestUtils.genInsertRowNode(4)))
                  .setPhysicalTime(1000L)
                  .setNodeId(7));

      assertNull(queue.poll("consumer"));
      assertEquals(3L, queue.getCurrentReadSearchIndex());

      queue.drivePrefetchOnce();
      assertEquals(2L, queue.getPendingPathAcceptedEntries());
      assertEquals(5L, queue.getCurrentReadSearchIndex());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testZeroPhysicalTimeUsesWriterLocalSequenceForReplayLookup() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("zeroPhysicalTimeReplay");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(4);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      reader.currentSearchIndex = 2L;
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(systemDir),
              null,
              1L,
              1L,
              true);

      final IndexedConsensusRequest committedRequest =
          new IndexedConsensusRequest(
                  1L, Collections.singletonList(StatementTestUtils.genInsertRowNode(1)))
              .setPhysicalTime(0L)
              .setNodeId(7);
      final IndexedConsensusRequest nextRequest =
          new IndexedConsensusRequest(
                  2L, Collections.singletonList(StatementTestUtils.genInsertRowNode(2)))
              .setPhysicalTime(0L)
              .setNodeId(7);
      final RegionProgress committedProgress =
          new RegionProgress(
              Collections.singletonMap(
                  new WriterId(regionId.toString(), 7), new WriterProgress(0L, 1L)));

      final ConsensusPrefetchingQueue.ReplayLocateDecision decision =
          queue.scanReplayStartForRequests(
              Arrays.asList(committedRequest, nextRequest).iterator(), committedProgress, true);

      assertEquals(ConsensusPrefetchingQueue.ReplayLocateStatus.FOUND, decision.getStatus());
      assertEquals(2L, decision.getStartSearchIndex());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testTailProgressFlushesPendingWalMetadataBeforeSnapshot() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("tailProgressAfterWalRoll");
    final File walDirectory = temporaryFolder.newFolder("tailProgressWal");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(6);
      final WALNode walNode = mock(WALNode.class);
      final AtomicBoolean rolled = new AtomicBoolean(false);
      final WALMetaData flushedMetadata = new WALMetaData();
      flushedMetadata.add(Integer.BYTES, 1L, 0L, 0L, 7, 1L);
      when(walNode.getLogDirectory()).thenReturn(walDirectory);
      when(walNode.getCurrentWALFileVersion()).thenReturn(0L);
      when(walNode.getWALMetaDataSnapshot(anyLong()))
          .thenAnswer(ignored -> rolled.get() ? flushedMetadata.copy() : new WALMetaData());
      doAnswer(
              ignored -> {
                rolled.set(true);
                return null;
              })
          .when(walNode)
          .rollWALFile();

      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(walNode);
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(systemDir),
              null,
              2L,
              1L,
              false);

      final RegionProgress tailProgress = queue.computeTailRegionProgress();

      verify(walNode).rollWALFile();
      assertEquals(
          new WriterProgress(0L, 1L),
          tailProgress.getWriterPositions().get(new WriterId(regionId.toString(), 7)));
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testTailProgressSkipsHeaderOnlyWalFile() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("tailProgressHeaderOnly");
    final File walDirectory = temporaryFolder.newFolder("tailProgressHeaderOnlyWal");
    final File headerOnlyWal =
        new File(
            walDirectory, WALFileUtils.getLogFileName(0L, 0L, WALFileStatus.CONTAINS_SEARCH_INDEX));
    ConsensusPrefetchingQueue queue = null;
    try {
      try (WALWriter ignored = new WALWriter(headerOnlyWal, WALFileVersion.V3)) {
        // The WAL version header is intentionally the only content.
      }
      assertTrue(ProgressWALIterator.isHeaderOnlyWalFile(headerOnlyWal));

      final DataRegionId regionId = new DataRegionId(8);
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getLogDirectory()).thenReturn(walDirectory);
      when(walNode.getCurrentWALFileVersion()).thenReturn(1L);
      when(walNode.getWALMetaDataSnapshot(anyLong())).thenReturn(new WALMetaData());
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(walNode);
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(systemDir),
              null,
              1L,
              1L,
              false) {
            @Override
            ProgressWALReader openProgressWALReader(final File walFile) throws IOException {
              throw new AssertionError("header-only WAL must not be parsed");
            }
          };

      assertTrue(queue.computeTailRegionProgress().getWriterPositions().isEmpty());
      verify(walNode).rollWALFile();
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testPausedRoundsReleaseWalReadBuffers() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File dir = temporaryFolder.newFolder("paused-wal-buffers");
    final IoTConsensusServerImpl server = mock(IoTConsensusServerImpl.class);
    when(server.getConsensusReqReader()).thenReturn(new FakeConsensusReqReader());
    when(server.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
    final ConsensusPrefetchingQueue queue =
        new ConsensusPrefetchingQueue(
            "consumerGroup",
            "topic",
            TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
            new DataRegionId(12),
            server,
            new SubscriptionWalRetentionPolicy(
                "topic",
                SubscriptionWalRetentionPolicy.UNBOUNDED,
                SubscriptionWalRetentionPolicy.UNBOUNDED),
            mock(ConsensusLogToTabletConverter.class),
            newCommitManager(dir),
            new RegionProgress(Collections.emptyMap()),
            1L,
            1L,
            true);
    try {
      queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(0));
      final Field initialized =
          ConsensusPrefetchingQueue.class.getDeclaredField("prefetchInitialized");
      initialized.setAccessible(true);
      initialized.setBoolean(queue, true);
      final Field blockedEntryBytes =
          ConsensusPrefetchingQueue.class.getDeclaredField("memoryBlockedEntryBytes");
      blockedEntryBytes.setAccessible(true);
      blockedEntryBytes.setLong(queue, 1L);
      final ProgressWALIterator iterator = mock(ProgressWALIterator.class);
      setSubscriptionWalIterator(queue, iterator);

      assertEquals(PrefetchRoundResult.Type.RESCHEDULE_LATER, queue.drivePrefetchOnce().getType());
      verify(iterator).releaseReadBuffers();
      verify(iterator, never()).hasNext(any(ProgressWALIterator.ScanBudget.class));

      initialized.setBoolean(queue, false);
      assertEquals(PrefetchRoundResult.Type.DORMANT, queue.drivePrefetchOnce().getType());
      verify(iterator, times(2)).releaseReadBuffers();
    } finally {
      queue.close();
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testWalScanSlicesDoNotReloadSegment() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final int originalBatchMaxWalEntries =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxWalEntries();
    final CompressionType originalCompression =
        IoTDBDescriptor.getInstance().getConfig().getWALCompressionAlgorithm();
    final long originalMinCompressionSize = WALTestUtils.getMinCompressionSize();
    final WritingMetrics metrics = WritingMetrics.getInstance();
    final Field readSizeField = WritingMetrics.class.getDeclaredField("readWALBufferSizeHistogram");
    final Field uncompressField =
        WritingMetrics.class.getDeclaredField("walUncompressCostHistogram");
    readSizeField.setAccessible(true);
    uncompressField.setAccessible(true);
    final Object originalReadSize = readSizeField.get(metrics);
    final Object originalUncompress = uncompressField.get(metrics);
    try {
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxWalEntries(1);
      WALTestUtils.setMinCompressionSize(0);
      for (final CompressionType compression :
          new CompressionType[] {CompressionType.UNCOMPRESSED, CompressionType.LZ4}) {
        IoTDBDescriptor.getInstance().getConfig().setWALCompressionAlgorithm(compression);
        final File dir = temporaryFolder.newFolder("scan-slices-" + compression);
        final File walFile =
            new File(dir, WALFileUtils.getLogFileName(0, 1, WALFileStatus.CONTAINS_SEARCH_INDEX));
        final int entryCount = 128;
        final int entrySize = 1024;
        final ByteBuffer segment = ByteBuffer.allocate(entryCount * entrySize);
        final WALMetaData metadata = new WALMetaData();
        for (int index = 1; index <= entryCount; index++) {
          segment.put(WALEntryType.INSERT_ROW_NODE.getCode());
          segment.putLong(1L);
          segment.putShort(PlanNodeType.INSERT_ROW.getNodeType());
          segment.putLong(index);
          segment.position(index * entrySize);
          metadata.add(entrySize, index, 1L, 1000L + index, 7, index);
        }
        try (WALWriter writer = new WALWriter(walFile, WALFileVersion.V3)) {
          writer.setCompressedByteBuffer(ByteBuffer.allocate(segment.capacity() * 2));
          writer.write(segment, metadata);
        }

        final FakeConsensusReqReader reader = new FakeConsensusReqReader();
        reader.currentSearchIndex = entryCount;
        final IoTConsensusServerImpl server = mock(IoTConsensusServerImpl.class);
        when(server.getConsensusReqReader()).thenReturn(reader);
        when(server.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
        final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
        when(converter.convert(any())).thenReturn(Collections.emptyList());
        when(converter.getDatabaseName()).thenReturn("db");
        final AtomicLong bytesRead = new AtomicLong();
        final Histogram readSizes = mock(Histogram.class);
        doAnswer(
                invocation -> {
                  bytesRead.addAndGet(invocation.getArgument(0));
                  return null;
                })
            .when(readSizes)
            .update(anyLong());
        final Histogram uncompressCosts = mock(Histogram.class);
        readSizeField.set(metrics, readSizes);
        uncompressField.set(metrics, uncompressCosts);
        final ConsensusPrefetchingQueue queue =
            new ConsensusPrefetchingQueue(
                "consumerGroup",
                "topic",
                TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
                new DataRegionId(12),
                server,
                new SubscriptionWalRetentionPolicy(
                    "topic",
                    SubscriptionWalRetentionPolicy.UNBOUNDED,
                    SubscriptionWalRetentionPolicy.UNBOUNDED),
                converter,
                newCommitManager(
                    dir,
                    (group, topic, region) ->
                        ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                            new RegionProgress(Collections.emptyMap()))),
                new RegionProgress(Collections.emptyMap()),
                1L,
                1L,
                true) {
              @Override
              protected ProgressWALIterator createSubscriptionWALIterator(
                  final long startSearchIndex) {
                return new ProgressWALIterator(dir, startSearchIndex);
              }
            };
        queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(16L * 1024 * 1024));
        try {
          assertNull(queue.poll("consumer"));
          long firstReadSize = 0;
          int rounds = 0;
          while (queue.getCurrentReadSearchIndex() <= entryCount && rounds++ < entryCount + 5) {
            queue.drivePrefetchOnce();
            if (firstReadSize == 0) {
              firstReadSize = bytesRead.get();
            } else {
              // The segment contains 128 entries, but a round can read only one physical entry.
              // The body must be read/decompressed once, rather than once per prefetch round.
              assertEquals(firstReadSize, bytesRead.get());
            }
          }
          assertTrue(firstReadSize > 0);
          assertTrue(rounds >= entryCount);
          assertEquals(entryCount + 1L, queue.getCurrentReadSearchIndex());
          verify(uncompressCosts, times(compression == CompressionType.LZ4 ? 1 : 0))
              .update(anyLong());
          verify(converter, times(entryCount)).convert(any());
        } finally {
          queue.close();
        }
      }
    } finally {
      readSizeField.set(metrics, originalReadSize);
      uncompressField.set(metrics, originalUncompress);
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxWalEntries(originalBatchMaxWalEntries);
      IoTDBDescriptor.getInstance().getConfig().setWALCompressionAlgorithm(originalCompression);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
      WALTestUtils.setMinCompressionSize(originalMinCompressionSize);
    }
  }

  @Test
  public void testPendingGapReplayHonorsPerRoundWalEntryLimit() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final int originalBatchMaxWalEntries =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxWalEntries();
    final File systemDir = temporaryFolder.newFolder("bounded-pending-gap-replay");
    ConsensusPrefetchingQueue queue = null;
    try {
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxWalEntries(2);

      final DataRegionId regionId = new DataRegionId(12);
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getCurrentSearchIndex()).thenReturn(5L);
      when(walNode.getLogDirectory()).thenReturn(systemDir);
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(walNode);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final AtomicInteger conversionCount = new AtomicInteger();
      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any()))
          .thenAnswer(
              ignored -> {
                conversionCount.incrementAndGet();
                return Collections.emptyList();
              });
      when(converter.getDatabaseName()).thenReturn("db");

      final Iterator<IndexedConsensusRequest> walEntries =
          Arrays.asList(
                  createRequest(1L),
                  createRequest(2L),
                  createRequest(3L),
                  createRequest(4L),
                  createRequest(5L))
              .iterator();
      final ProgressWALIterator iterator = mock(ProgressWALIterator.class);
      when(iterator.hasNext(any(ProgressWALIterator.ScanBudget.class)))
          .thenAnswer(ignored -> walEntries.hasNext());
      when(iterator.next()).thenAnswer(ignored -> walEntries.next());

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true) {
            @Override
            protected ProgressWALIterator createSubscriptionWALIterator(
                final long startSearchIndex) {
              return iterator;
            }
          };
      queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(16L * 1024 * 1024));

      assertNull(queue.poll("consumer"));
      assertTrue(pendingEntries(queue).offer(createRequest(5L)));

      queue.drivePrefetchOnce();
      assertEquals(2, conversionCount.get());
      assertEquals(3L, queue.getCurrentReadSearchIndex());
      assertEquals(1, pendingEntries(queue).size());
      assertTrue(queue.getRetainedRequestBytes() > 0L);
      verify(iterator, times(2)).next();

      queue.drivePrefetchOnce();
      assertEquals(5, conversionCount.get());
      assertEquals(6L, queue.getCurrentReadSearchIndex());
      assertTrue(pendingEntries(queue).isEmpty());
      assertEquals(0L, queue.getRetainedRequestBytes());
      assertEquals(1L, queue.getPendingPathAcceptedEntries());
      assertEquals(4L, queue.getWalPathAcceptedEntries());
      verify(iterator, times(4)).next();

      queue.drivePrefetchOnce();
      assertEquals(5, conversionCount.get());
      assertEquals(6L, queue.getCurrentReadSearchIndex());
    } finally {
      if (queue != null) {
        queue.close();
      }
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxWalEntries(originalBatchMaxWalEntries);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testWalReplayCountsOnlyUnavailableSearchIndexes() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("wal-replay-gap-counter");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(9);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);

      final Method advanceWalReplayCursorIfPresent =
          ConsensusPrefetchingQueue.class.getDeclaredMethod(
              "advanceWalReplayCursorIfPresent", IndexedConsensusRequest.class);
      advanceWalReplayCursorIfPresent.setAccessible(true);

      advanceWalReplayCursorIfPresent.invoke(queue, createRequest(1L));
      assertEquals(0L, queue.getWalGapSkippedEntries());
      assertEquals(2L, queue.getCurrentReadSearchIndex());

      advanceWalReplayCursorIfPresent.invoke(queue, createRequest(4L));
      assertEquals(2L, queue.getWalGapSkippedEntries());
      assertEquals(5L, queue.getCurrentReadSearchIndex());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testPendingWalGapFlushesLingerBatchBeforeRetry() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final int originalBatchMaxWalEntries =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxWalEntries();
    final int originalBatchMaxDelay =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxDelayInMs();
    final File systemDir = temporaryFolder.newFolder("pending-gap-flush-linger-batch");
    ConsensusPrefetchingQueue queue = null;
    try {
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxWalEntries(2);
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxDelayInMs(60_000);

      final DataRegionId regionId = new DataRegionId(13);
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getCurrentSearchIndex()).thenReturn(5L);
      when(walNode.getLogDirectory()).thenReturn(systemDir);
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(walNode);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any())).thenReturn(Collections.singletonList(createTablet()));
      when(converter.getDatabaseName()).thenReturn("db");

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true) {
            @Override
            protected ProgressWALIterator createSubscriptionWALIterator(
                final long startSearchIndex) {
              final Iterator<IndexedConsensusRequest> walEntries =
                  Arrays.asList(
                          createRequest(1L),
                          createRequest(2L),
                          createRequest(3L),
                          createRequest(4L),
                          createRequest(5L))
                      .iterator();
              final ProgressWALIterator iterator = mock(ProgressWALIterator.class);
              when(iterator.hasNext(any(ProgressWALIterator.ScanBudget.class)))
                  .thenAnswer(ignored -> walEntries.hasNext());
              when(iterator.next()).thenAnswer(ignored -> walEntries.next());
              return iterator;
            }
          };
      queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(16L * 1024 * 1024));

      assertNull(queue.poll("consumer"));
      assertTrue(pendingEntries(queue).offer(createRequest(5L)));

      queue.drivePrefetchOnce();

      assertEquals(3L, queue.getCurrentReadSearchIndex());
      assertEquals(1, queue.getPrefetchedEventCount());
      final SubscriptionEvent event = queue.poll("consumer");
      assertNotNull(event);
      assertEquals(
          SubscriptionPollResponseType.TABLETS.getType(),
          event.getCurrentResponse().getResponseType());
      assertTrue(queue.ack("consumer", event.getCommitContext()));
    } finally {
      if (queue != null) {
        queue.close();
      }
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxWalEntries(originalBatchMaxWalEntries);
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxDelayInMs(originalBatchMaxDelay);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testActivationRetriesUntilConfigNodeProgressIsExplicitlyAvailable() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("activationWithoutAuthority");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(4);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      final AtomicReference<ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult>
          queryResult =
              new AtomicReference<>(
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(
                  systemDir, (consumerGroupId, topicName, ignored) -> queryResult.get()),
              null,
              1L,
              1L,
              false);

      queue.applyRuntimeState(
          new ConsensusRegionRuntimeState(2L, 7, true, Collections.singleton(7)));
      assertFalse(queue.isActive());
      assertEquals(1L, queue.getEpochChangeCount());
      assertEquals(Collections.singleton(7), queue.getActiveWriterNodeIds());
      assertEquals("7", queue.coreReportMessage().get("preferredWriterNodeId"));

      queryResult.set(
          ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
              new RegionProgress(Collections.emptyMap())));
      final ConsensusPrefetchingQueue activationQueue = queue;
      await()
          .atMost(5L, TimeUnit.SECONDS)
          .until(
              () -> {
                assertNull(activationQueue.poll("consumer"));
                return activationQueue.isActive();
              });
      assertTrue(queue.isActive());
      assertEquals(1L, queue.getCurrentReadSearchIndex());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testActivationInstallsRuntimeStateBeforeRefreshingAuthoritativeProgress()
      throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("activationStateOrdering");
    final AtomicReference<ConsensusPrefetchingQueue> queueReference = new AtomicReference<>();
    final AtomicBoolean progressRequested = new AtomicBoolean(false);
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(5);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(
                  systemDir,
                  (consumerGroupId, topicName, ignored) -> {
                    final ConsensusPrefetchingQueue activatingQueue = queueReference.get();
                    assertNotNull(activatingQueue);
                    assertFalse(activatingQueue.isActive());
                    assertEquals(1L, activatingQueue.getEpochChangeCount());
                    assertEquals(
                        Collections.singleton(7), activatingQueue.getActiveWriterNodeIds());
                    assertEquals(
                        "7", activatingQueue.coreReportMessage().get("preferredWriterNodeId"));
                    progressRequested.set(true);
                    return ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult
                        .available(new RegionProgress(Collections.emptyMap()));
                  }),
              null,
              1L,
              1L,
              false);
      queueReference.set(queue);

      queue.applyRuntimeState(
          new ConsensusRegionRuntimeState(2L, 7, true, Collections.singleton(7)));

      assertTrue(progressRequested.get());
      assertTrue(queue.isActive());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testTabletMemoryReleasedAfterAck() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final int originalBatchMaxDelay =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxDelayInMs();
    final File systemDir = temporaryFolder.newFolder("system-memory-release");
    ConsensusPrefetchingQueue queue = null;
    try {
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxDelayInMs(0);
      final DataRegionId regionId = new DataRegionId(1);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any()))
          .thenReturn(Collections.singletonList(createTablet()), Collections.emptyList());
      when(converter.getDatabaseName()).thenReturn("db");

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(1024L * 1024L));

      final IndexedConsensusRequest dataRequest =
          new IndexedConsensusRequest(
                  1L, Collections.singletonList(StatementTestUtils.genInsertRowNode(1)))
              .setPhysicalTime(1000L)
              .setNodeId(7);
      final IndexedConsensusRequest requestWithEmptyConversionResult =
          new IndexedConsensusRequest(
                  2L, Collections.singletonList(StatementTestUtils.genInsertRowNode(2)))
              .setPhysicalTime(1001L)
              .setNodeId(7);
      reader.currentSearchIndex = 2L;
      pendingEntries(queue).offer(dataRequest);
      pendingEntries(queue).offer(requestWithEmptyConversionResult);

      assertNull(queue.poll("consumer"));
      queue.drivePrefetchOnce();

      final long retainedBytes = queue.getRetainedTabletBytes();
      assertTrue(retainedBytes > 0L);
      final SubscriptionEvent event = queue.poll("consumer");
      assertNotNull(event);
      assertEquals(retainedBytes, queue.getRetainedTabletBytes());

      assertTrue(queue.ack("consumer", event.getCommitContext()));
      assertEquals(0L, queue.getRetainedTabletBytes());
    } finally {
      if (queue != null) {
        queue.close();
      }
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxDelayInMs(originalBatchMaxDelay);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testAckRetentionRefreshDoesNotBlockEventRecycling() throws Exception {
    for (final boolean silent : new boolean[] {false, true}) {
      final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
      final int originalBatchMaxDelay =
          CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxDelayInMs();
      final File systemDir = temporaryFolder.newFolder("ack-retention-system-" + silent);
      final File walDirectory = temporaryFolder.newFolder("ack-retention-wal-" + silent);
      final int originalRecycleInterval =
          CommonDescriptor.getInstance()
              .getConfig()
              .getSubscriptionRecycleUncommittedEventIntervalMs();
      final CountDownLatch retentionReadStarted = new CountDownLatch(1);
      final CountDownLatch releaseRetentionRead = new CountDownLatch(1);
      final AtomicBoolean blockRetentionRead = new AtomicBoolean(false);
      final ExecutorService executor = Executors.newFixedThreadPool(2);
      ConsensusPrefetchingQueue queue = null;
      try {
        CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxDelayInMs(0);
        IoTDBDescriptor.getInstance().getConfig().setSystemDir(systemDir.getAbsolutePath());
        final File firstWal =
            new File(
                walDirectory,
                WALFileUtils.getLogFileName(0L, 0L, WALFileStatus.CONTAINS_SEARCH_INDEX));
        final File nextWal =
            new File(
                walDirectory,
                WALFileUtils.getLogFileName(1L, 1L, WALFileStatus.CONTAINS_SEARCH_INDEX));
        final File liveWal =
            new File(
                walDirectory,
                WALFileUtils.getLogFileName(2L, 2L, WALFileStatus.CONTAINS_SEARCH_INDEX));
        writeWalMetadata(firstWal, 1L, 1L, 1001L, 7);
        writeWalMetadata(nextWal, 2L, 2L, 1002L, 7);
        try (WALWriter ignored = new WALWriter(liveWal, WALFileVersion.V3)) {
          // Keep both data files sealed for retention checks.
        }
        final WALNode walNode = mock(WALNode.class);
        when(walNode.getLogDirectory()).thenReturn(walDirectory);
        when(walNode.getSortedWalFilesSnapshot())
            .thenReturn(new File[] {firstWal, nextWal, liveWal});
        when(walNode.getCurrentWALFileVersion()).thenReturn(2L);
        when(walNode.getCurrentSearchIndex()).thenReturn(2L);
        final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
        when(serverImpl.getConsensusReqReader()).thenReturn(walNode);
        when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
        final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
        when(converter.convert(any()))
            .thenReturn(Collections.singletonList(createTablet()), Collections.emptyList());
        when(converter.getDatabaseName()).thenReturn("db");
        queue =
            new ConsensusPrefetchingQueue(
                "consumerGroup",
                "topic",
                TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
                new DataRegionId(1),
                serverImpl,
                new SubscriptionWalRetentionPolicy(
                    "topic",
                    SubscriptionWalRetentionPolicy.UNBOUNDED,
                    SubscriptionWalRetentionPolicy.UNBOUNDED),
                converter,
                newCommitManager(systemDir),
                new RegionProgress(Collections.emptyMap()),
                1L,
                1L,
                true) {
              @Override
              ProgressWALReader openProgressWALReader(final File walFile) throws IOException {
                if (blockRetentionRead.get()) {
                  retentionReadStarted.countDown();
                  try {
                    assertTrue(releaseRetentionRead.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS));
                  } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                  }
                }
                return super.openProgressWALReader(walFile);
              }
            };
        queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(1024L * 1024L));
        assertNull(queue.poll("consumer"));
        assertTrue(pendingEntries(queue).offer(createRequest(1L)));
        assertTrue(pendingEntries(queue).offer(createRequest(2L)));
        queue.drivePrefetchOnce();
        final Method commitAndRetention =
            ConsensusPrefetchingQueue.class.getDeclaredMethod(
                "commitAndRefreshWalRetention", WriterId.class, WriterProgress.class);
        commitAndRetention.setAccessible(true);
        commitAndRetention.invoke(
            queue, new WriterId("DataRegion[1]", 7), new WriterProgress(1000L, 0L));
        final SubscriptionEvent event = queue.poll("consumer");
        assertNotNull(event);
        assertTrue(queue.getRetainedTabletBytes() > 0L);
        final Field timestampField =
            SubscriptionEvent.class.getDeclaredField("lastPolledTimestamp");
        timestampField.setAccessible(true);
        ((AtomicLong) timestampField.get(event)).set(System.currentTimeMillis() - 1000L);
        CommonDescriptor.getInstance()
            .getConfig()
            .setSubscriptionRecycleUncommittedEventIntervalMs(1);

        final ConsensusPrefetchingQueue activeQueue = queue;
        blockRetentionRead.set(true);
        final Future<Boolean> ack =
            executor.submit(
                () ->
                    silent
                        ? activeQueue.ackSilent("consumer", event.getCommitContext())
                        : activeQueue.ack("consumer", event.getCommitContext()));
        assertTrue(retentionReadStarted.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        final Method recycle =
            ConsensusPrefetchingQueue.class.getDeclaredMethod("recycleInFlightEvents");
        recycle.setAccessible(true);
        // A slow retention read must not keep the event-map bucket locked by ACK and stall
        // a shared prefetch worker trying to recycle that event.
        executor.submit(() -> recycle.invoke(activeQueue)).get(5, TimeUnit.SECONDS);
        assertTrue(event.isCommitted());
        assertEquals(0L, activeQueue.getSubscriptionUncommittedEventCount());
        assertEquals(0L, activeQueue.getRetainedTabletBytes());
        assertFalse(ack.isDone());
        releaseRetentionRead.countDown();
        assertTrue(ack.get(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS));
      } finally {
        releaseRetentionRead.countDown();
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        if (queue != null) {
          queue.close();
        }
        CommonDescriptor.getInstance()
            .getConfig()
            .setSubscriptionRecycleUncommittedEventIntervalMs(originalRecycleInterval);
        CommonDescriptor.getInstance()
            .getConfig()
            .setSubscriptionConsensusBatchMaxDelayInMs(originalBatchMaxDelay);
        IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
      }
    }
  }

  @Test
  public void testLateAckDoesNotWaitForPrefetchReadLock() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final int originalBatchMaxDelay =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxDelayInMs();
    final File systemDir = temporaryFolder.newFolder("late-ack-read-lock");
    ConsensusPrefetchingQueue queue = null;
    try {
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxDelayInMs(0);
      final DataRegionId regionId = new DataRegionId(1);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any()))
          .thenReturn(Collections.singletonList(createTablet()), Collections.emptyList());
      when(converter.getDatabaseName()).thenReturn("db");

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(1024L * 1024L));

      final IndexedConsensusRequest dataRequest =
          new IndexedConsensusRequest(
                  1L, Collections.singletonList(StatementTestUtils.genInsertRowNode(1)))
              .setPhysicalTime(1000L)
              .setNodeId(7);
      final IndexedConsensusRequest requestWithEmptyConversionResult =
          new IndexedConsensusRequest(
                  2L, Collections.singletonList(StatementTestUtils.genInsertRowNode(2)))
              .setPhysicalTime(1001L)
              .setNodeId(7);
      reader.currentSearchIndex = 2L;
      assertTrue(pendingEntries(queue).offer(dataRequest));
      assertTrue(pendingEntries(queue).offer(requestWithEmptyConversionResult));
      assertNull(queue.poll("consumer"));
      queue.drivePrefetchOnce();

      final SubscriptionEvent event = queue.poll("consumer");
      assertNotNull(event);
      assertTrue(queue.ackSilent("consumer", event.getCommitContext()));

      final ConsensusPrefetchingQueue activeQueue = queue;
      final ReentrantReadWriteLock queueLock = queueLock(queue);
      final CountDownLatch ackStarted = new CountDownLatch(1);
      final CountDownLatch ackCompleted = new CountDownLatch(1);
      final AtomicReference<Boolean> lateAckResult = new AtomicReference<>();
      final AtomicReference<Throwable> asyncFailure = new AtomicReference<>();
      final Thread lateAckThread =
          new Thread(
              () -> {
                ackStarted.countDown();
                try {
                  lateAckResult.set(activeQueue.ackSilent("consumer", event.getCommitContext()));
                } catch (final Throwable t) {
                  asyncFailure.set(t);
                } finally {
                  ackCompleted.countDown();
                }
              });
      lateAckThread.setDaemon(true);

      final boolean completedWhileReadLocked;
      queueLock.readLock().lock();
      try {
        lateAckThread.start();
        assertTrue(ackStarted.await(5, TimeUnit.SECONDS));
        completedWhileReadLocked = ackCompleted.await(5, TimeUnit.SECONDS);
      } finally {
        queueLock.readLock().unlock();
      }
      lateAckThread.join(TimeUnit.SECONDS.toMillis(5));

      assertTrue(completedWhileReadLocked);
      assertFalse(lateAckThread.isAlive());
      if (asyncFailure.get() != null) {
        throw new AssertionError(asyncFailure.get());
      }
      assertTrue(Boolean.TRUE.equals(lateAckResult.get()));
    } finally {
      if (queue != null) {
        queue.close();
      }
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxDelayInMs(originalBatchMaxDelay);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testWalCatchUpReusesIteratorAcrossRounds() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("reuse-wal-iterator");
    ConsensusPrefetchingQueue queue = null;
    try {
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              new DataRegionId(1),
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);

      final ProgressWALIterator iterator = mock(ProgressWALIterator.class);
      when(iterator.hasNext(any(ProgressWALIterator.ScanBudget.class))).thenReturn(false);
      setSubscriptionWalIterator(queue, iterator);

      final Method tryCatchUpFromWAL =
          ConsensusPrefetchingQueue.class.getDeclaredMethod(
              "tryCatchUpFromWAL", long.class, ProgressWALIterator.ScanBudget.class);
      tryCatchUpFromWAL.setAccessible(true);
      tryCatchUpFromWAL.invoke(
          queue,
          queue.getCurrentSeekGeneration(),
          new ProgressWALIterator.ScanBudget(128, Long.MAX_VALUE));
      tryCatchUpFromWAL.invoke(
          queue,
          queue.getCurrentSeekGeneration(),
          new ProgressWALIterator.ScanBudget(128, Long.MAX_VALUE));

      assertSame(iterator, subscriptionWalIterator(queue));
      verify(iterator, times(2)).refresh();
      verify(iterator, never()).close();
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testReadableWalIteratorSkipsFileListRefresh() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("skip-readable-wal-refresh");
    ConsensusPrefetchingQueue queue = null;
    try {
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              new DataRegionId(1),
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);

      final ProgressWALIterator iterator = mock(ProgressWALIterator.class);
      when(iterator.hasNext(any(ProgressWALIterator.ScanBudget.class))).thenReturn(true);
      setSubscriptionWalIterator(queue, iterator);

      invokeEnsureSubscriptionWalReadable(queue);

      verify(iterator).hasNext(any(ProgressWALIterator.ScanBudget.class));
      verify(iterator, never()).refresh();
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testWalRollDoesNotRefreshNewIteratorTwice() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("skip-new-iterator-refresh");
    final File walDirectory = temporaryFolder.newFolder("skip-new-iterator-refresh-wal");
    ConsensusPrefetchingQueue queue = null;
    try {
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getLogDirectory()).thenReturn(walDirectory);
      when(walNode.getCurrentSearchIndex()).thenReturn(1L);
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(walNode);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final ProgressWALIterator replacementIterator = mock(ProgressWALIterator.class);
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              new DataRegionId(1),
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true) {
            @Override
            protected ProgressWALIterator createSubscriptionWALIterator(
                final long startSearchIndex) {
              assertEquals(1L, startSearchIndex);
              return replacementIterator;
            }
          };

      final ProgressWALIterator exhaustedIterator = mock(ProgressWALIterator.class);
      when(exhaustedIterator.hasNext(any(ProgressWALIterator.ScanBudget.class))).thenReturn(false);
      setSubscriptionWalIterator(queue, exhaustedIterator);

      invokeEnsureSubscriptionWalReadable(queue);

      verify(exhaustedIterator, times(2)).hasNext(any(ProgressWALIterator.ScanBudget.class));
      verify(exhaustedIterator).refresh();
      verify(exhaustedIterator).close();
      verify(walNode).rollWALFile();
      verify(replacementIterator, never()).refresh();
      assertSame(replacementIterator, subscriptionWalIterator(queue));
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testPeriodicStatsDoNotReadWal() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("stats-without-wal-read");
    ConsensusPrefetchingQueue queue = null;
    try {
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(new FakeConsensusReqReader());
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              new DataRegionId(1),
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);

      final ProgressWALIterator iterator = mock(ProgressWALIterator.class);
      setSubscriptionWalIterator(queue, iterator);
      final Field lastStatsLogTime =
          ConsensusPrefetchingQueue.class.getDeclaredField("lastStatsLogTimeMs");
      lastStatsLogTime.setAccessible(true);
      lastStatsLogTime.setLong(queue, 0L);
      final Method logStats =
          ConsensusPrefetchingQueue.class.getDeclaredMethod("logPeriodicStatsIfNecessary");
      logStats.setAccessible(true);
      logStats.invoke(queue);

      verify(iterator).hasBufferedNext();
      verify(iterator, never()).hasNext();
      verify(iterator, never()).hasNext(any(ProgressWALIterator.ScanBudget.class));
      verify(iterator, never()).next();
      verify(iterator, never()).refresh();
      assertEquals(1L, queue.getCurrentReadSearchIndex());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testPendingCursorAdvanceFastForwardsWalIteratorInPlace() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("deferred-wal-realignment");
    ConsensusPrefetchingQueue queue = null;
    try {
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any())).thenReturn(Collections.emptyList());
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              new DataRegionId(1),
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);

      for (long searchIndex = 1L; searchIndex <= 7L; searchIndex++) {
        assertTrue(pendingEntries(queue).offer(createRequest(searchIndex)));
      }
      reader.currentSearchIndex = 7L;
      assertNull(queue.poll("consumer"));
      final ProgressWALIterator staleIterator = mock(ProgressWALIterator.class);
      setSubscriptionWalIterator(queue, staleIterator);
      queue.drivePrefetchOnce();

      assertEquals(8L, queue.getCurrentReadSearchIndex());
      verify(converter, times(7)).convert(any());
      verify(staleIterator)
          .advanceTo(eq(8L), any(ProgressWALIterator.WriterProgressCoverage.class));
      verify(staleIterator, never()).close();
      assertSame(staleIterator, subscriptionWalIterator(queue));
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testCleanupReconcilesUnindexedTabletReservation() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("system-orphan-memory-release");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(1);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              mock(ConsensusLogToTabletConverter.class),
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      final SubscriptionMemoryManager memoryManager = new SubscriptionMemoryManager(1024L);
      queue.setSubscriptionMemoryManager(memoryManager);

      final Method reserveTabletMemory =
          ConsensusPrefetchingQueue.class.getDeclaredMethod("tryReserveTabletMemory", long.class);
      reserveTabletMemory.setAccessible(true);
      assertTrue((Boolean) reserveTabletMemory.invoke(queue, 256L));
      assertEquals(256L, queue.getRetainedTabletBytes());
      assertEquals(256L, memoryManager.getUsedMemorySizeInBytes());

      queue.cleanUp();

      assertEquals(0L, queue.getRetainedTabletBytes());
      assertEquals(0L, memoryManager.getUsedMemorySizeInBytes());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testMemoryBackpressureStopsFurtherMaterializationUntilAck() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final int originalBatchMaxDelay =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxDelayInMs();
    final File systemDir = temporaryFolder.newFolder("system-memory-backpressure");
    ConsensusPrefetchingQueue queue = null;
    try {
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxDelayInMs(0);
      final DataRegionId regionId = new DataRegionId(1);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final AtomicInteger conversionCount = new AtomicInteger();
      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any()))
          .thenAnswer(
              ignored -> {
                conversionCount.incrementAndGet();
                return Collections.singletonList(createTablet());
              });
      when(converter.getDatabaseName()).thenReturn("db");

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      final long oneTabletBytes = createTablet().ramBytesUsed();
      final SubscriptionMemoryManager memoryManager =
          new SubscriptionMemoryManager(oneTabletBytes + Math.max(1L, oneTabletBytes / 2L));
      queue.setSubscriptionMemoryManager(memoryManager);

      final IndexedConsensusRequest firstRequest = createRequest(1L);
      final IndexedConsensusRequest secondRequest = createRequest(2L);
      final IndexedConsensusRequest thirdRequest = createRequest(3L);
      assertTrue(pendingEntries(queue).offer(firstRequest));
      assertTrue(pendingEntries(queue).offer(secondRequest));
      assertTrue(pendingEntries(queue).offer(thirdRequest));
      reader.currentSearchIndex = 3L;

      assertNull(queue.poll("consumer"));
      final ProgressWALIterator iterator = mock(ProgressWALIterator.class);
      setSubscriptionWalIterator(queue, iterator);
      queue.drivePrefetchOnce();

      assertEquals(2, conversionCount.get());
      assertEquals(2L, queue.getCurrentReadSearchIndex());
      verify(iterator).advanceTo(eq(2L), any(ProgressWALIterator.WriterProgressCoverage.class));
      verify(iterator, never()).close();
      assertEquals(oneTabletBytes, queue.getRetainedTabletBytes());
      assertTrue(memoryManager.getFreeMemorySizeInBytes() > 0L);
      assertEquals(1, queue.getPrefetchedEventCount());
      assertEquals(2, pendingEntries(queue).size());
      assertTrue(queue.getRetainedRequestBytes() > 0L);
      assertEquals("false", queue.coreReportMessage().get("realtimeAdmissionBlocked"));
      assertTrue(pendingEntries(queue).offer(createRequest(4L)));
      reader.currentSearchIndex = 4L;

      queue.drivePrefetchOnce();
      assertEquals(2, conversionCount.get());
      assertEquals(oneTabletBytes, queue.getRetainedTabletBytes());

      for (long index = 1L; index <= 4L; index++) {
        final SubscriptionEvent event = queue.poll("consumer");
        assertNotNull(event);
        assertEquals(index, event.getCommitContext().getWriterProgress().getLocalSeq());
        assertTrue(queue.ack("consumer", event.getCommitContext()));
        assertEquals(0L, queue.getRetainedTabletBytes());
        queue.drivePrefetchOnce();
      }

      assertEquals(7, conversionCount.get());
      assertEquals(5L, queue.getCurrentReadSearchIndex());
      assertEquals("0", queue.coreReportMessage().get("pendingEntriesSize"));
      assertEquals("0", queue.coreReportMessage().get("bufferedRealtimeEntryCount"));
      assertEquals(0L, queue.getRetainedRequestBytes());
      assertEquals(0L, queue.getRetainedTabletBytes());
      assertEquals(4L, queue.getPendingPathAcceptedEntries());
      assertEquals(0L, queue.getWalPathAcceptedEntries());
      assertEquals(0L, queue.getRealtimeAdmissionRejectionCount());

      queue.close();
      queue = null;
      assertEquals(0L, memoryManager.getUsedMemorySizeInBytes());
    } finally {
      if (queue != null) {
        queue.close();
      }
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxDelayInMs(originalBatchMaxDelay);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testPrefetchQueueCapacityDoesNotDisableRealtimeAdmission() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final int originalBatchMaxDelay =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxDelayInMs();
    final int originalBatchMaxTabletCount =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxTabletCount();
    final int originalBatchMaxWalEntries =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxWalEntries();
    final File systemDir = temporaryFolder.newFolder("system-prefetch-queue-capacity");
    ConsensusPrefetchingQueue queue = null;
    try {
      final int prefetchingQueueCapacity = getMaxPrefetchingQueueSize();
      final int requestCount = prefetchingQueueCapacity + 1;
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxDelayInMs(60_000);
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxTabletCount(1);
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxWalEntries(requestCount);

      final DataRegionId regionId = new DataRegionId(1);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final AtomicInteger conversionCount = new AtomicInteger();
      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any()))
          .thenAnswer(
              ignored -> {
                conversionCount.incrementAndGet();
                return Collections.singletonList(createTablet());
              });
      when(converter.getDatabaseName()).thenReturn("db");

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(16L * 1024 * 1024));

      reader.currentSearchIndex = requestCount + 1L;
      assertNull(queue.poll("consumer"));
      for (long searchIndex = 1L; searchIndex <= requestCount; searchIndex++) {
        assertTrue(pendingEntries(queue).offer(createRequest(searchIndex)));
      }

      queue.drivePrefetchOnce();

      assertEquals(prefetchingQueueCapacity, queue.getPrefetchedEventCount());
      assertEquals(1, pendingEntries(queue).size());
      assertTrue(queue.getRetainedRequestBytes() > 0L);
      assertEquals("false", queue.coreReportMessage().get("realtimeAdmissionBlocked"));
      assertTrue(pendingEntries(queue).offer(createRequest(requestCount + 1L)));

      assertNotNull(queue.poll("consumer"));
      queue.drivePrefetchOnce();

      assertEquals(prefetchingQueueCapacity, queue.getPrefetchedEventCount());
      assertEquals(requestCount, conversionCount.get());
      assertEquals(1, pendingEntries(queue).size());
      assertEquals("false", queue.coreReportMessage().get("realtimeAdmissionBlocked"));
      queue.close();
      assertEquals(0L, queue.getRetainedRequestBytes());
      queue = null;
    } finally {
      if (queue != null) {
        queue.close();
      }
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxDelayInMs(originalBatchMaxDelay);
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxTabletCount(originalBatchMaxTabletCount);
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxWalEntries(originalBatchMaxWalEntries);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testWideTablePausedConsumerKeepsMaterializedMemoryBounded() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("system-wide-table-memory-bound");
    ConsensusPrefetchingQueue queue = null;
    try {
      final DataRegionId regionId = new DataRegionId(1);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final int columnCount = 128;
      final int rowCount = 64;
      final long oneTabletBytes = createWideTablet(columnCount, rowCount).ramBytesUsed();
      final AtomicInteger conversionCount = new AtomicInteger();
      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any()))
          .thenAnswer(
              ignored -> {
                conversionCount.incrementAndGet();
                return Collections.singletonList(createWideTablet(columnCount, rowCount));
              });
      when(converter.getDatabaseName()).thenReturn("db");

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      final long memoryLimit = oneTabletBytes * 2L + oneTabletBytes / 2L;
      final SubscriptionMemoryManager memoryManager = new SubscriptionMemoryManager(memoryLimit);
      queue.setSubscriptionMemoryManager(memoryManager);

      final int writeCount = 256;
      // One scheduling attempt per submitted write proves repeated prefetch cannot bypass
      // backpressure.
      final int backpressureVerificationRounds = writeCount;
      for (long searchIndex = 1L; searchIndex <= writeCount; searchIndex++) {
        assertTrue(pendingEntries(queue).offer(createRequest(searchIndex)));
      }
      reader.currentSearchIndex = writeCount;

      assertNull(queue.poll("pausedConsumer"));
      queue.drivePrefetchOnce();

      assertEquals(3, conversionCount.get());
      assertEquals(3L, queue.getCurrentReadSearchIndex());
      assertEquals(oneTabletBytes * 2L, queue.getRetainedTabletBytes());
      assertTrue(queue.getRetainedTabletBytes() <= queue.getSubscriptionMemoryLimitInBytes());
      assertEquals(1, queue.getPrefetchedEventCount());
      assertEquals(
          String.valueOf(writeCount - 2), queue.coreReportMessage().get("pendingEntriesSize"));
      assertTrue(queue.getRetainedRequestBytes() > 0L);
      assertEquals("0", queue.coreReportMessage().get("bufferedRealtimeEntryCount"));
      assertEquals("false", queue.coreReportMessage().get("realtimeAdmissionBlocked"));

      for (int round = 0; round < backpressureVerificationRounds; round++) {
        queue.drivePrefetchOnce();
      }
      assertEquals(3, conversionCount.get());
      assertEquals(oneTabletBytes * 2L, queue.getRetainedTabletBytes());
      assertTrue(pendingEntries(queue).offer(createRequest(writeCount + 1L)));

      final SubscriptionEvent pausedEvent = queue.poll("pausedConsumer");
      assertNotNull(pausedEvent);
      assertEquals(0, queue.getPrefetchedEventCount());
      assertEquals(1L, queue.getSubscriptionUncommittedEventCount());
      for (int round = 0; round < backpressureVerificationRounds; round++) {
        queue.drivePrefetchOnce();
      }
      assertEquals(3, conversionCount.get());
      assertEquals(oneTabletBytes * 2L, queue.getRetainedTabletBytes());
      assertEquals(writeCount - 1, pendingEntries(queue).size());

      queue.close();
      assertEquals(0L, queue.getRetainedRequestBytes());
      queue = null;
      assertEquals(0L, memoryManager.getUsedMemorySizeInBytes());
    } finally {
      if (queue != null) {
        queue.close();
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testTopicRecycleIntervalOverridesGlobalAndAppliesUpdates() throws Exception {
    final String topicName = "consensus_recycle_topic";
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final int originalRecycleInterval =
        CommonDescriptor.getInstance()
            .getConfig()
            .getSubscriptionRecycleUncommittedEventIntervalMs();
    final long originalWatermarkInterval =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusWatermarkIntervalMs();
    final int originalBatchMaxDelay =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxDelayInMs();
    final File systemDir = temporaryFolder.newFolder("system-topic-recycle-interval");
    ConsensusPrefetchingQueue queue = null;
    try {
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxDelayInMs(0);
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionRecycleUncommittedEventIntervalMs(600000);
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusWatermarkIntervalMs(0L);
      assertNull(
          SubscriptionAgent.topic()
              .handleSingleTopicMetaChanges(
                  new TopicMeta(
                      topicName,
                      1L,
                      java.util.Map.of(
                          SystemConstant.SQL_DIALECT_KEY,
                          SystemConstant.SQL_DIALECT_TABLE_VALUE,
                          TopicConstant.RECYCLE_UNCOMMITTED_EVENT_INTERVAL_MS_KEY,
                          "1200000"))));
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());
      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any()))
          .thenReturn(Collections.singletonList(createTablet()), Collections.emptyList());
      when(converter.getDatabaseName()).thenReturn("db");
      when(converter.isTableModel()).thenReturn(true);
      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              topicName,
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              new DataRegionId(1),
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  topicName,
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      queue.setSubscriptionMemoryManager(
          new SubscriptionMemoryManager(createTablet().ramBytesUsed() * 2L));
      reader.currentSearchIndex = 2L;
      assertTrue(pendingEntries(queue).offer(createRequest(1L)));
      assertTrue(pendingEntries(queue).offer(createRequest(2L)));
      assertNull(queue.poll("oldConsumer"));
      queue.drivePrefetchOnce();
      final SubscriptionEvent event = queue.poll("oldConsumer");
      assertNotNull(event);
      final Field timestampField = SubscriptionEvent.class.getDeclaredField("lastPolledTimestamp");
      timestampField.setAccessible(true);
      ((AtomicLong) timestampField.get(event)).set(System.currentTimeMillis() - 900000L);
      assertTrue(event.pollable());

      final PrefetchRoundResult result = queue.drivePrefetchOnce();
      assertEquals(1L, queue.getSubscriptionUncommittedEventCount());
      assertEquals(0, queue.getPrefetchedEventCount());
      assertEquals(PrefetchRoundResult.Type.RESCHEDULE_LATER, result.getType());
      assertEquals(1200000L, result.getDelayMs());

      for (final long intervalMs : new long[] {0L, -1L, Long.MIN_VALUE}) {
        assertNull(
            SubscriptionAgent.topic()
                .handleSingleTopicMetaChanges(
                    new TopicMeta(
                        topicName,
                        1L,
                        java.util.Map.of(
                            SystemConstant.SQL_DIALECT_KEY,
                            SystemConstant.SQL_DIALECT_TABLE_VALUE,
                            TopicConstant.RECYCLE_UNCOMMITTED_EVENT_INTERVAL_MS_KEY,
                            Long.toString(intervalMs)))));
        assertEquals(PrefetchRoundResult.Type.DORMANT, queue.drivePrefetchOnce().getType());
        assertEquals(1L, queue.getSubscriptionUncommittedEventCount());
        assertEquals(0, queue.getPrefetchedEventCount());
        assertEquals(0L, event.getNackCount());
      }

      assertNull(
          SubscriptionAgent.topic()
              .handleSingleTopicMetaChanges(
                  new TopicMeta(
                      topicName,
                      1L,
                      java.util.Map.of(
                          SystemConstant.SQL_DIALECT_KEY,
                          SystemConstant.SQL_DIALECT_TABLE_VALUE))));
      for (final int intervalMs : new int[] {0, -1, Integer.MIN_VALUE}) {
        CommonDescriptor.getInstance()
            .getConfig()
            .setSubscriptionRecycleUncommittedEventIntervalMs(intervalMs);
        assertFalse(event.pollable());
        assertEquals(PrefetchRoundResult.Type.DORMANT, queue.drivePrefetchOnce().getType());
        assertEquals(1L, queue.getSubscriptionUncommittedEventCount());
        assertEquals(0, queue.getPrefetchedEventCount());
      }

      assertNull(
          SubscriptionAgent.topic()
              .handleSingleTopicMetaChanges(
                  new TopicMeta(
                      topicName,
                      1L,
                      java.util.Map.of(
                          SystemConstant.SQL_DIALECT_KEY,
                          SystemConstant.SQL_DIALECT_TABLE_VALUE,
                          TopicConstant.RECYCLE_UNCOMMITTED_EVENT_INTERVAL_MS_KEY,
                          "300000"))));
      queue.drivePrefetchOnce();
      assertEquals(0L, queue.getSubscriptionUncommittedEventCount());
      assertEquals(1, queue.getPrefetchedEventCount());
      assertSame(event, queue.poll("newConsumer"));
      assertEquals(1L, event.getNackCount());
      assertNull(
          SubscriptionAgent.topic()
              .handleSingleTopicMetaChanges(
                  new TopicMeta(
                      topicName,
                      1L,
                      java.util.Map.of(
                          SystemConstant.SQL_DIALECT_KEY,
                          SystemConstant.SQL_DIALECT_TABLE_VALUE,
                          TopicConstant.RECYCLE_UNCOMMITTED_EVENT_INTERVAL_MS_KEY,
                          "0"))));
      assertTrue(queue.nack("newConsumer", event.getCommitContext()));
      queue.drivePrefetchOnce();
      assertSame(event, queue.poll("newConsumer"));
      assertTrue(queue.ack("newConsumer", event.getCommitContext()));
    } finally {
      if (queue != null) {
        queue.close();
      }
      SubscriptionAgent.topic().handleDropTopic(topicName, true);
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionRecycleUncommittedEventIntervalMs(originalRecycleInterval);
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusWatermarkIntervalMs(originalWatermarkInterval);
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxDelayInMs(originalBatchMaxDelay);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testLateAckAfterRecycleReleasesQueuedTabletMemory() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final int originalRecycleInterval =
        CommonDescriptor.getInstance()
            .getConfig()
            .getSubscriptionRecycleUncommittedEventIntervalMs();
    final int originalBatchMaxDelay =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxDelayInMs();
    final File systemDir = temporaryFolder.newFolder("system-late-ack-memory-release");
    ConsensusPrefetchingQueue queue = null;
    try {
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxDelayInMs(0);
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionRecycleUncommittedEventIntervalMs(1);
      final DataRegionId regionId = new DataRegionId(1);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any()))
          .thenReturn(Collections.singletonList(createTablet()), Collections.emptyList());
      when(converter.getDatabaseName()).thenReturn("db");

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      final SubscriptionMemoryManager memoryManager =
          new SubscriptionMemoryManager(createTablet().ramBytesUsed() * 2L);
      queue.setSubscriptionMemoryManager(memoryManager);

      reader.currentSearchIndex = 2L;
      assertTrue(pendingEntries(queue).offer(createRequest(1L)));
      assertTrue(pendingEntries(queue).offer(createRequest(2L)));

      assertNull(queue.poll("consumer"));
      queue.drivePrefetchOnce();
      final SubscriptionEvent event = queue.poll("consumer");
      assertNotNull(event);
      assertTrue(queue.getRetainedTabletBytes() > 0L);
      assertEquals(1L, queue.getSubscriptionUncommittedEventCount());

      final Field timestampField = SubscriptionEvent.class.getDeclaredField("lastPolledTimestamp");
      timestampField.setAccessible(true);
      ((AtomicLong) timestampField.get(event)).set(System.currentTimeMillis() - 900000L);
      queue.drivePrefetchOnce();
      assertEquals(0L, queue.getSubscriptionUncommittedEventCount());
      assertEquals(1, queue.getPrefetchedEventCount());

      assertTrue(queue.ack("consumer", event.getCommitContext()));
      assertEquals(0, queue.getPrefetchedEventCount());
      assertEquals(0L, queue.getRetainedTabletBytes());
      assertEquals(0L, memoryManager.getUsedMemorySizeInBytes());
    } finally {
      if (queue != null) {
        queue.close();
      }
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionRecycleUncommittedEventIntervalMs(originalRecycleInterval);
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxDelayInMs(originalBatchMaxDelay);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testLateAckDoesNotStealRecycledEventFromNewConsumer() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final int originalRecycleInterval =
        CommonDescriptor.getInstance()
            .getConfig()
            .getSubscriptionRecycleUncommittedEventIntervalMs();
    final int originalBatchMaxDelay =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxDelayInMs();
    final File systemDir = temporaryFolder.newFolder("system-late-ack-new-owner");
    ConsensusPrefetchingQueue queue = null;
    try {
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxDelayInMs(0);
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionRecycleUncommittedEventIntervalMs(1);
      final DataRegionId regionId = new DataRegionId(1);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any()))
          .thenReturn(Collections.singletonList(createTablet()), Collections.emptyList());
      when(converter.getDatabaseName()).thenReturn("db");

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      final SubscriptionMemoryManager memoryManager =
          new SubscriptionMemoryManager(createTablet().ramBytesUsed() * 2L);
      queue.setSubscriptionMemoryManager(memoryManager);

      reader.currentSearchIndex = 2L;
      assertTrue(pendingEntries(queue).offer(createRequest(1L)));
      assertTrue(pendingEntries(queue).offer(createRequest(2L)));

      assertNull(queue.poll("oldConsumer"));
      queue.drivePrefetchOnce();
      final SubscriptionEvent event = queue.poll("oldConsumer");
      assertNotNull(event);
      final long retainedBytes = queue.getRetainedTabletBytes();
      assertTrue(retainedBytes > 0L);

      final Field timestampField = SubscriptionEvent.class.getDeclaredField("lastPolledTimestamp");
      timestampField.setAccessible(true);
      ((AtomicLong) timestampField.get(event)).set(System.currentTimeMillis() - 900000L);
      queue.drivePrefetchOnce();
      assertEquals(0L, queue.getSubscriptionUncommittedEventCount());
      assertEquals(1, queue.getPrefetchedEventCount());

      final SubscriptionEvent redeliveredEvent = queue.poll("newConsumer");
      assertTrue(redeliveredEvent == event);
      assertTrue(queue.ackSilent("oldConsumer", event.getCommitContext()));
      assertEquals(1L, queue.getSubscriptionUncommittedEventCount());
      assertEquals(0, queue.getPrefetchedEventCount());
      assertEquals(retainedBytes, queue.getRetainedTabletBytes());
      assertTrue(memoryManager.getUsedMemorySizeInBytes() > 0L);

      assertTrue(queue.ack("newConsumer", event.getCommitContext()));
      assertEquals(0L, queue.getSubscriptionUncommittedEventCount());
      assertEquals(0L, queue.getRetainedTabletBytes());
      assertEquals(0L, memoryManager.getUsedMemorySizeInBytes());
    } finally {
      if (queue != null) {
        queue.close();
      }
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionRecycleUncommittedEventIntervalMs(originalRecycleInterval);
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxDelayInMs(originalBatchMaxDelay);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testRequeueDoesNotIncrementNackCount() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final int originalBatchMaxDelay =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxDelayInMs();
    final File systemDir = temporaryFolder.newFolder("system-requeue-without-nack");
    ConsensusPrefetchingQueue queue = null;
    try {
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxDelayInMs(0);
      final DataRegionId regionId = new DataRegionId(1);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any()))
          .thenReturn(Collections.singletonList(createTablet()), Collections.emptyList());
      when(converter.getDatabaseName()).thenReturn("db");

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(1024L * 1024L));

      reader.currentSearchIndex = 2L;
      assertTrue(pendingEntries(queue).offer(createRequest(1L)));
      assertTrue(pendingEntries(queue).offer(createRequest(2L)));
      assertNull(queue.poll("consumer"));
      queue.drivePrefetchOnce();

      final SubscriptionEvent event = queue.poll("consumer");
      assertNotNull(event);
      assertEquals(1L, queue.getSubscriptionUncommittedEventCount());

      assertTrue(queue.requeue("consumer", event.getCommitContext()));
      assertEquals(0L, event.getNackCount());
      assertEquals(0L, queue.getSubscriptionUncommittedEventCount());
      assertEquals(1, queue.getPrefetchedEventCount());

      final SubscriptionEvent redeliveredEvent = queue.poll("consumer");
      assertSame(event, redeliveredEvent);
      assertEquals(0L, redeliveredEvent.getNackCount());
      assertTrue(queue.ack("consumer", redeliveredEvent.getCommitContext()));
    } finally {
      if (queue != null) {
        queue.close();
      }
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxDelayInMs(originalBatchMaxDelay);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testNackPoisonedEventAdvancesCommittedProgress() throws Exception {
    assertPoisonedEventProgress(false, false, false);
  }

  @Test
  public void testSilentNackPoisonedEventAdvancesCommittedProgress() throws Exception {
    assertPoisonedEventProgress(true, false, false);
  }

  @Test
  public void testRecycledPoisonedEventAdvancesCommittedProgress() throws Exception {
    assertPoisonedEventProgress(false, true, false);
  }

  @Test
  public void testPoisonedEventCommitFailureRetainsEvent() throws Exception {
    assertPoisonedEventProgress(false, false, true);
  }

  private void assertPoisonedEventProgress(
      final boolean silent, final boolean recycle, final boolean failCommit) throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final int originalRecycleInterval =
        CommonDescriptor.getInstance()
            .getConfig()
            .getSubscriptionRecycleUncommittedEventIntervalMs();
    final int originalBatchMaxTablets =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxTabletCount();
    final int originalBatchMaxDelay =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxDelayInMs();
    final File systemDir = temporaryFolder.newFolder("system-poisoned-event-progress");
    ConsensusPrefetchingQueue queue = null;
    try {
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxTabletCount(1);
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxDelayInMs(0);
      if (recycle) {
        CommonDescriptor.getInstance()
            .getConfig()
            .setSubscriptionRecycleUncommittedEventIntervalMs(1);
      }
      final DataRegionId regionId = new DataRegionId(1);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any()))
          .thenReturn(
              Collections.singletonList(createTablet()),
              Collections.emptyList(),
              Collections.singletonList(createTablet()));
      when(converter.getDatabaseName()).thenReturn("db");
      final ConsensusSubscriptionCommitManager manager =
          spy(
              newCommitManager(
                  systemDir,
                  (consumerGroupId, topicName, id) ->
                      ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                          new RegionProgress(Collections.emptyMap()))));

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              manager,
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      queue.setSubscriptionMemoryManager(new SubscriptionMemoryManager(1024L * 1024L));

      // The second request is filtered out, so its automatic commit waits behind the first event.
      reader.currentSearchIndex = 2L;
      assertTrue(pendingEntries(queue).offer(createRequest(1L)));
      assertTrue(pendingEntries(queue).offer(createRequest(2L)));
      assertNull(queue.poll("consumer"));
      queue.drivePrefetchOnce();
      final SubscriptionEvent event = queue.poll("consumer");
      assertNotNull(event);
      final long retainedBytes = queue.getRetainedTabletBytes();
      assertTrue(retainedBytes > 0L);
      final Field timestampField = SubscriptionEvent.class.getDeclaredField("lastPolledTimestamp");
      timestampField.setAccessible(true);

      if (failCommit) {
        final AtomicBoolean rejectFirstCommit = new AtomicBoolean(true);
        doAnswer(
                invocation ->
                    rejectFirstCommit.getAndSet(false) ? false : invocation.callRealMethod())
            .when(manager)
            .commit(
                eq("consumerGroup"),
                eq("topic"),
                eq(regionId),
                eq(event.getCommitContext().getWriterId()),
                eq(event.getCommitContext().getWriterProgress()),
                any(Object.class));
      }

      for (int retry = 1; retry <= 10; retry++) {
        if (recycle) {
          ((AtomicLong) timestampField.get(event)).set(System.currentTimeMillis() - 900000L);
          queue.drivePrefetchOnce();
        } else if (silent) {
          assertTrue(queue.nackSilent("consumer", event.getCommitContext()));
        } else {
          assertTrue(queue.nack("consumer", event.getCommitContext()));
        }
        assertEquals(retry, event.getNackCount());
        assertEquals(0L, queue.getSubscriptionUncommittedEventCount());
        if (retry < 10) {
          assertFalse(event.isCommitted());
          assertEquals(retainedBytes, queue.getRetainedTabletBytes());
          assertSame(event, queue.poll("consumer"));
        }
      }

      if (failCommit) {
        // A failed forced commit must leave the event and its memory available for a later ACK.
        assertFalse(event.isCommitted());
        assertEquals(retainedBytes, queue.getRetainedTabletBytes());
        assertSame(event, queue.poll("consumer"));
        assertTrue(queue.ack("consumer", event.getCommitContext()));
      }
      assertTrue(event.isCommitted());
      assertEquals(0, queue.getPrefetchedEventCount());
      assertEquals(0L, queue.getRetainedTabletBytes());
      assertEquals(
          new WriterProgress(1002L, 2L),
          manager
              .getCommittedRegionProgress("consumerGroup", "topic", regionId)
              .getWriterPositions()
              .get(event.getCommitContext().getWriterId()));

      // A later data event must remain committable after the poisoned event has been discarded.
      reader.currentSearchIndex = 3L;
      serverImpl.getWriterSafeFrontierTracker().recordAppliedProgress(1003L, 7, 3L);
      assertTrue(pendingEntries(queue).offer(createRequest(3L)));
      queue.drivePrefetchOnce();
      final SubscriptionEvent nextEvent = queue.poll("consumer");
      assertNotNull(nextEvent);
      assertTrue(queue.ack("consumer", nextEvent.getCommitContext()));
      assertEquals(
          new WriterProgress(1003L, 3L),
          manager
              .getCommittedRegionProgress("consumerGroup", "topic", regionId)
              .getWriterPositions()
              .get(nextEvent.getCommitContext().getWriterId()));
    } finally {
      if (queue != null) {
        queue.close();
      }
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionRecycleUncommittedEventIntervalMs(originalRecycleInterval);
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxTabletCount(originalBatchMaxTablets);
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxDelayInMs(originalBatchMaxDelay);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testDeactivationReleasesMaterializedTabletMemory() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final int originalBatchMaxDelay =
        CommonDescriptor.getInstance().getConfig().getSubscriptionConsensusBatchMaxDelayInMs();
    final File systemDir = temporaryFolder.newFolder("system-deactivation-memory-release");
    ConsensusPrefetchingQueue queue = null;
    try {
      CommonDescriptor.getInstance().getConfig().setSubscriptionConsensusBatchMaxDelayInMs(0);
      final DataRegionId regionId = new DataRegionId(1);
      final FakeConsensusReqReader reader = new FakeConsensusReqReader();
      final IoTConsensusServerImpl serverImpl = mock(IoTConsensusServerImpl.class);
      when(serverImpl.getConsensusReqReader()).thenReturn(reader);
      when(serverImpl.getWriterSafeFrontierTracker()).thenReturn(new WriterSafeFrontierTracker());

      final ConsensusLogToTabletConverter converter = mock(ConsensusLogToTabletConverter.class);
      when(converter.convert(any()))
          .thenReturn(Collections.singletonList(createTablet()), Collections.emptyList());
      when(converter.getDatabaseName()).thenReturn("db");

      queue =
          new ConsensusPrefetchingQueue(
              "consumerGroup",
              "topic",
              TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE,
              regionId,
              serverImpl,
              new SubscriptionWalRetentionPolicy(
                  "topic",
                  SubscriptionWalRetentionPolicy.UNBOUNDED,
                  SubscriptionWalRetentionPolicy.UNBOUNDED),
              converter,
              newCommitManager(systemDir),
              new RegionProgress(Collections.emptyMap()),
              1L,
              1L,
              true);
      final SubscriptionMemoryManager memoryManager =
          new SubscriptionMemoryManager(createTablet().ramBytesUsed() * 2L);
      queue.setSubscriptionMemoryManager(memoryManager);

      reader.currentSearchIndex = 2L;
      assertTrue(pendingEntries(queue).offer(createRequest(1L)));
      assertTrue(pendingEntries(queue).offer(createRequest(2L)));

      assertNull(queue.poll("consumer"));
      queue.drivePrefetchOnce();
      final SubscriptionEvent event = queue.poll("consumer");
      assertNotNull(event);
      assertTrue(queue.getRetainedTabletBytes() > 0L);
      assertEquals(1L, queue.getSubscriptionUncommittedEventCount());
      final long previousSeekGeneration = queue.getCurrentSeekGeneration();

      queue.setActive(false);

      assertFalse(queue.isActive());
      assertEquals(0L, queue.getInitializedStatus());
      assertEquals(previousSeekGeneration + 1L, queue.getCurrentSeekGeneration());
      assertEquals(0, queue.getPrefetchedEventCount());
      assertEquals(0L, queue.getSubscriptionUncommittedEventCount());
      assertEquals(0L, queue.getRetainedTabletBytes());
      assertEquals(0L, memoryManager.getUsedMemorySizeInBytes());
      assertFalse(pendingEntries(queue).offer(createRequest(3L)));
    } finally {
      if (queue != null) {
        queue.close();
      }
      CommonDescriptor.getInstance()
          .getConfig()
          .setSubscriptionConsensusBatchMaxDelayInMs(originalBatchMaxDelay);
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @SuppressWarnings("unchecked")
  private static BlockingQueue<IndexedConsensusRequest> pendingEntries(
      final ConsensusPrefetchingQueue queue) throws Exception {
    final Field field = ConsensusPrefetchingQueue.class.getDeclaredField("pendingEntries");
    field.setAccessible(true);
    return (BlockingQueue<IndexedConsensusRequest>) field.get(queue);
  }

  private static int getMaxPrefetchingQueueSize() throws Exception {
    final Field field =
        ConsensusPrefetchingQueue.class.getDeclaredField("MAX_PREFETCHING_QUEUE_SIZE");
    field.setAccessible(true);
    return field.getInt(null);
  }

  private static ReentrantReadWriteLock queueLock(final ConsensusPrefetchingQueue queue)
      throws Exception {
    final Field field = ConsensusPrefetchingQueue.class.getDeclaredField("lock");
    field.setAccessible(true);
    return (ReentrantReadWriteLock) field.get(queue);
  }

  private static void setPrefetchBinding(
      final ConsensusPrefetchingQueue queue,
      final ConsensusSubscriptionPrefetchExecutor executor,
      final ConsensusPrefetchSubtask subtask)
      throws Exception {
    final Field executorField =
        ConsensusPrefetchingQueue.class.getDeclaredField("prefetchExecutor");
    executorField.setAccessible(true);
    executorField.set(queue, executor);
    final Field subtaskField = ConsensusPrefetchingQueue.class.getDeclaredField("prefetchSubtask");
    subtaskField.setAccessible(true);
    subtaskField.set(queue, subtask);
  }

  private static void awaitCloseFinished(final ConsensusPrefetchingQueue queue) throws Exception {
    final Field closeLifecycleLockField =
        ConsensusPrefetchingQueue.class.getDeclaredField("closeLifecycleLock");
    closeLifecycleLockField.setAccessible(true);
    final Object closeLifecycleLock = closeLifecycleLockField.get(queue);

    final Field closeInProgressField =
        ConsensusPrefetchingQueue.class.getDeclaredField("closeInProgress");
    closeInProgressField.setAccessible(true);
    final long closeDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TEST_TIMEOUT_SECONDS);
    while (System.nanoTime() < closeDeadline) {
      synchronized (closeLifecycleLock) {
        if (!closeInProgressField.getBoolean(queue)) {
          return;
        }
      }
      Thread.sleep(10L);
    }
    throw new AssertionError("Timed out waiting for queue close cleanup");
  }

  private static ProgressWALIterator subscriptionWalIterator(final ConsensusPrefetchingQueue queue)
      throws Exception {
    final Field field = ConsensusPrefetchingQueue.class.getDeclaredField("subscriptionWALIterator");
    field.setAccessible(true);
    return (ProgressWALIterator) field.get(queue);
  }

  private static void setSubscriptionWalIterator(
      final ConsensusPrefetchingQueue queue, final ProgressWALIterator iterator) throws Exception {
    final Field field = ConsensusPrefetchingQueue.class.getDeclaredField("subscriptionWALIterator");
    field.setAccessible(true);
    field.set(queue, iterator);
  }

  private static void invokeEnsureSubscriptionWalReadable(final ConsensusPrefetchingQueue queue)
      throws Exception {
    final Method method =
        ConsensusPrefetchingQueue.class.getDeclaredMethod(
            "ensureSubscriptionWalReadable", ProgressWALIterator.ScanBudget.class);
    method.setAccessible(true);
    method.invoke(queue, new ProgressWALIterator.ScanBudget(128, Long.MAX_VALUE));
  }

  private static void invokeReportUnreadableWalReplayIfNecessary(
      final ConsensusPrefetchingQueue queue) throws Exception {
    final Method method =
        ConsensusPrefetchingQueue.class.getDeclaredMethod("reportUnreadableWalReplayIfNecessary");
    method.setAccessible(true);
    method.invoke(queue);
  }

  private static Tablet createTablet() {
    final List<String> columnNames = Arrays.asList("device", "temperature");
    final List<TSDataType> dataTypes = Arrays.asList(TSDataType.STRING, TSDataType.DOUBLE);
    final List<ColumnCategory> categories = Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD);
    final Tablet tablet = new Tablet("sensors", columnNames, dataTypes, categories, 1);
    tablet.addTimestamp(0, 1L);
    tablet.addValue(0, 0, "d1");
    tablet.addValue(0, 1, 36.5);
    tablet.setRowSize(1);
    return tablet;
  }

  private static Tablet createWideTablet(final int columnCount, final int rowCount) {
    final String[] columnNames = new String[columnCount];
    final TSDataType[] dataTypes = new TSDataType[columnCount];
    final ColumnCategory[] categories = new ColumnCategory[columnCount];
    Arrays.fill(dataTypes, TSDataType.DOUBLE);
    Arrays.fill(categories, ColumnCategory.FIELD);
    for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
      columnNames[columnIndex] = "field_" + columnIndex;
    }

    final Tablet tablet =
        new Tablet(
            "wide_table",
            Arrays.asList(columnNames),
            Arrays.asList(dataTypes),
            Arrays.asList(categories),
            rowCount);
    for (int rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      tablet.addTimestamp(rowIndex, rowIndex);
      for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
        tablet.addValue(rowIndex, columnIndex, (double) (rowIndex + columnIndex));
      }
    }
    tablet.setRowSize(rowCount);
    return tablet;
  }

  private static void writeWalMetadata(
      final File walFile,
      final long searchIndex,
      final long localSeq,
      final long physicalTime,
      final int writerNodeId)
      throws IOException {
    final WALMetaData metadata = new WALMetaData();
    metadata.add(1, searchIndex, 1L, physicalTime, writerNodeId, localSeq);
    try (WALWriter writer = new WALWriter(walFile, WALFileVersion.V3)) {
      final ByteBuffer entry = ByteBuffer.allocate(1);
      entry.put((byte) 0);
      writer.write(entry, metadata);
    }
  }

  private static IndexedConsensusRequest createRequest(final long searchIndex) {
    return new IndexedConsensusRequest(
            searchIndex,
            Collections.singletonList(
                StatementTestUtils.genInsertRowNode(Math.toIntExact(searchIndex))))
        .setPhysicalTime(1000L + searchIndex)
        .setNodeId(7);
  }

  private static IndexedConsensusRequest createRequest(
      final long searchIndex,
      final long localSeq,
      final long physicalTime,
      final int writerNodeId) {
    return new IndexedConsensusRequest(
            searchIndex,
            localSeq,
            Collections.singletonList(
                StatementTestUtils.genInsertRowNode(Math.toIntExact(localSeq))))
        .setPhysicalTime(physicalTime)
        .setNodeId(writerNodeId);
  }

  private static IndexedConsensusRequest createSizedRequest(
      final long searchIndex, final long rawMemorySize, final int serializedMemorySize) {
    final IndexedConsensusRequest request =
        new IndexedConsensusRequest(
            searchIndex,
            Collections.singletonList(
                new SizedConsensusRequest(rawMemorySize, serializedMemorySize)));
    request.buildSerializedRequests();
    return request;
  }

  private static ConsensusSubscriptionCommitManager newCommitManager(final File systemDir)
      throws Exception {
    IoTDBDescriptor.getInstance().getConfig().setSystemDir(systemDir.getAbsolutePath());
    final Constructor<ConsensusSubscriptionCommitManager> constructor =
        ConsensusSubscriptionCommitManager.class.getDeclaredConstructor();
    constructor.setAccessible(true);
    return constructor.newInstance();
  }

  private static ConsensusSubscriptionCommitManager newCommitManager(
      final File systemDir,
      final ConsensusSubscriptionCommitManager.ConfigNodeProgressFetcher progressFetcher) {
    IoTDBDescriptor.getInstance().getConfig().setSystemDir(systemDir.getAbsolutePath());
    return new ConsensusSubscriptionCommitManager(progressFetcher);
  }

  private static void acquireConsumerMetaWriteLock() throws Exception {
    invokeConsumerMetaLockMethod("acquireWriteLock");
  }

  private static void releaseConsumerMetaWriteLock() throws Exception {
    invokeConsumerMetaLockMethod("releaseWriteLock");
  }

  private static void invokeConsumerMetaLockMethod(final String methodName) throws Exception {
    final Method method = SubscriptionConsumerAgent.class.getDeclaredMethod(methodName);
    method.setAccessible(true);
    method.invoke(SubscriptionAgent.consumer());
  }

  private static boolean invokeCreateAndEnqueueEvent(
      final ConsensusPrefetchingQueue queue, final List<Tablet> tablets) throws Exception {
    final Method method =
        ConsensusPrefetchingQueue.class.getDeclaredMethod(
            "createAndEnqueueEvent",
            List.class,
            long.class,
            long.class,
            long.class,
            long.class,
            long.class);
    method.setAccessible(true);
    return (Boolean) method.invoke(queue, tablets, 1L, 1L, 1L, 0L, 0L);
  }

  private static final class FakeConsensusReqReader implements ConsensusReqReader {

    private long currentSearchIndex;

    @Override
    public void setSafelyDeletedSearchIndex(final long safelyDeletedSearchIndex) {
      // no-op
    }

    @Override
    public ReqIterator getReqIterator(final long startIndex) {
      throw new UnsupportedOperationException();
    }

    @Override
    public long getCurrentSearchIndex() {
      return currentSearchIndex;
    }

    @Override
    public long getCurrentWALFileVersion() {
      return 0;
    }

    @Override
    public long getTotalSize() {
      return 0;
    }

    @Override
    public Pair<Long, Long> getDeletionBoundToFreeAtLeast(final long bytesToFree) {
      return new Pair<>(DEFAULT_SAFELY_DELETED_SEARCH_INDEX, 0L);
    }
  }

  private static final class SizedConsensusRequest implements IConsensusRequest {

    private final long rawMemorySize;
    private final int serializedMemorySize;

    private SizedConsensusRequest(final long rawMemorySize, final int serializedMemorySize) {
      this.rawMemorySize = rawMemorySize;
      this.serializedMemorySize = serializedMemorySize;
    }

    @Override
    public ByteBuffer serializeToByteBuffer() {
      return ByteBuffer.allocate(serializedMemorySize);
    }

    @Override
    public long getMemorySize() {
      return rawMemorySize;
    }
  }
}
