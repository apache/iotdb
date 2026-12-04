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

package org.apache.iotdb.db.queryengine.execution.exchange;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.commons.client.sync.MPPDataExchangeClientManager;
import org.apache.iotdb.commons.memory.MemoryManager;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.common.PlanFragmentId;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.exchange.sink.DownStreamChannelIndex;
import org.apache.iotdb.db.queryengine.execution.exchange.sink.DownStreamChannelLocation;
import org.apache.iotdb.db.queryengine.execution.exchange.sink.ISinkHandle;
import org.apache.iotdb.db.queryengine.execution.exchange.sink.LocalSinkChannel;
import org.apache.iotdb.db.queryengine.execution.exchange.sink.ShuffleSinkHandle;
import org.apache.iotdb.db.queryengine.execution.exchange.source.ISourceHandle;
import org.apache.iotdb.db.queryengine.execution.exchange.source.LocalSourceHandle;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceState;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceStateMachine;
import org.apache.iotdb.db.queryengine.execution.memory.LocalMemoryManager;
import org.apache.iotdb.db.queryengine.execution.memory.MemoryPool;
import org.apache.iotdb.db.queryengine.execution.memory.MemorySide;
import org.apache.iotdb.mpp.rpc.thrift.TFragmentInstanceId;
import org.apache.iotdb.mpp.rpc.thrift.TNewDataBlockEvent;

import org.apache.tsfile.read.common.block.TsBlock;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class MPPDataExchangeManagerTest {
  @Test
  public void exchangeExecutorClosesClientsAfterItsLastTask() throws Exception {
    MPPDataExchangeClientManager clients = Mockito.mock(MPPDataExchangeClientManager.class);
    ExecutorService executor = MPPDataExchangeService.createExchangeExecutor(clients);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    try {
      TEndPoint endpoint = new TEndPoint("localhost", 1);
      Future<?> task =
          executor.submit(
              () -> {
                started.countDown();
                release.await();
                return clients.borrowClient(endpoint);
              });
      Assert.assertTrue(started.await(5, TimeUnit.SECONDS));
      executor.shutdown();
      Mockito.verify(clients, Mockito.never()).close();
      release.countDown();
      task.get(5, TimeUnit.SECONDS);
      Assert.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      org.mockito.InOrder order = Mockito.inOrder(clients);
      order.verify(clients).borrowClient(endpoint);
      order.verify(clients).close();
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void testNewDataBlockMemoryFailureMarksTargetFragmentFailed() throws Exception {
    final String queryId = "q_memory_reservation_failure";
    final String targetPlanNodeId = "root-exchange";
    final long dataBlockSize = 1024L;
    final TFragmentInstanceId targetFragmentInstanceId = new TFragmentInstanceId(queryId, 0, "0");
    final TFragmentInstanceId sourceFragmentInstanceId = new TFragmentInstanceId(queryId, 1, "0");
    final TEndPoint sourceEndpoint = new TEndPoint("remote-exchange", 10740);
    ExecutorService exchangeExecutor = Executors.newSingleThreadExecutor();
    ExecutorService notificationExecutor = Executors.newSingleThreadExecutor();

    try {
      LocalMemoryManager localMemoryManager = Mockito.mock(LocalMemoryManager.class);
      MemoryPool memoryPool = Mockito.mock(MemoryPool.class);
      Mockito.when(localMemoryManager.getQueryPool()).thenReturn(memoryPool);
      IllegalArgumentException expectedFailure =
          new IllegalArgumentException("injected memory reservation failure");
      Mockito.when(
              memoryPool.reserveWithPriority(
                  Mockito.eq(queryId),
                  Mockito.anyString(),
                  Mockito.eq(targetPlanNodeId),
                  Mockito.eq(dataBlockSize),
                  Mockito.anyLong(),
                  Mockito.eq(false)))
          .thenThrow(expectedFailure);

      FragmentInstanceId targetId =
          new FragmentInstanceId(new PlanFragmentId(new QueryId(queryId), 0), "0");
      FragmentInstanceStateMachine stateMachine =
          new FragmentInstanceStateMachine(targetId, notificationExecutor);
      FragmentInstanceContext context =
          FragmentInstanceContext.createFragmentInstanceContext(targetId, stateMachine);
      MPPDataExchangeManager exchangeManager =
          new MPPDataExchangeManager(
              localMemoryManager,
              new TsBlockSerdeFactory(),
              exchangeExecutor,
              Mockito.mock(MPPDataExchangeClientManager.class));
      ISourceHandle sourceHandle =
          exchangeManager.createSourceHandle(
              targetFragmentInstanceId,
              targetPlanNodeId,
              0,
              sourceEndpoint,
              sourceFragmentInstanceId,
              context::failed);
      sourceHandle.isBlocked();

      TNewDataBlockEvent event =
          new TNewDataBlockEvent(
              targetFragmentInstanceId,
              targetPlanNodeId,
              sourceFragmentInstanceId,
              0,
              Collections.singletonList(dataBlockSize));
      IllegalArgumentException actualFailure =
          Assert.assertThrows(
              IllegalArgumentException.class,
              () ->
                  exchangeManager
                      .getOrCreateMPPDataExchangeServiceImpl()
                      .onNewDataBlockEvent(event));

      Assert.assertSame(expectedFailure, actualFailure);
      Assert.assertEquals(FragmentInstanceState.FAILED, stateMachine.getState());
      Assert.assertSame(expectedFailure, stateMachine.getFailureCauses().peek());
    } finally {
      exchangeExecutor.shutdownNow();
      notificationExecutor.shutdownNow();
    }
  }

  @Test
  public void testCreateLocalSinkHandle() {
    final TFragmentInstanceId localFragmentInstanceId = new TFragmentInstanceId("q0", 1, "0");
    final TFragmentInstanceId remoteFragmentInstanceId = new TFragmentInstanceId("q0", 0, "0");
    final String remotePlanNodeId = "exchange_0";
    final String localPlanNodeId = "shuffleSink_0";
    final FragmentInstanceContext mockFragmentInstanceContext =
        Mockito.mock(FragmentInstanceContext.class);

    // Construct a mock LocalMemoryManager with capacity 5 * mockTsBlockSize per query.
    LocalMemoryManager mockLocalMemoryManager = Mockito.mock(LocalMemoryManager.class);
    MemoryManager memoryManager = Mockito.spy(new MemoryManager(10240L));
    MemoryPool spyMemoryPool = Mockito.spy(new MemoryPool("test", memoryManager, 5120L));
    Mockito.when(mockLocalMemoryManager.getQueryPool()).thenReturn(spyMemoryPool);

    MPPDataExchangeManager mppDataExchangeManager =
        new MPPDataExchangeManager(
            mockLocalMemoryManager,
            new TsBlockSerdeFactory(),
            Executors.newSingleThreadExecutor(),
            Mockito.mock(MPPDataExchangeClientManager.class));

    ISinkHandle shuffleSinkHandle =
        mppDataExchangeManager.createShuffleSinkHandle(
            Collections.singletonList(
                new DownStreamChannelLocation(
                    new TEndPoint(
                        IoTDBDescriptor.getInstance().getConfig().getInternalAddress(),
                        IoTDBDescriptor.getInstance().getConfig().getMppDataExchangePort()),
                    remoteFragmentInstanceId,
                    remotePlanNodeId)),
            new DownStreamChannelIndex(0),
            ShuffleSinkHandle.ShuffleStrategyEnum.PLAIN,
            localFragmentInstanceId,
            localPlanNodeId,
            mockFragmentInstanceContext);

    Assert.assertTrue(shuffleSinkHandle instanceof ShuffleSinkHandle);

    ISourceHandle localSourceHandle =
        mppDataExchangeManager.createLocalSourceHandleForFragment(
            remoteFragmentInstanceId,
            remotePlanNodeId,
            localPlanNodeId,
            localFragmentInstanceId,
            0,
            t -> {});

    Assert.assertTrue(localSourceHandle instanceof LocalSourceHandle);

    Assert.assertEquals(
        ((LocalSinkChannel) shuffleSinkHandle.getChannel(0)).getSharedTsBlockQueue(),
        ((LocalSourceHandle) localSourceHandle).getSharedTsBlockQueue());
    assertProducerOwnsQueue(
        spyMemoryPool,
        shuffleSinkHandle,
        localSourceHandle,
        localFragmentInstanceId,
        remoteFragmentInstanceId,
        localPlanNodeId);
  }

  @Test
  public void testCreateLocalSourceHandle() {
    final TFragmentInstanceId remoteFragmentInstanceId = new TFragmentInstanceId("q0", 1, "0");
    final TFragmentInstanceId localFragmentInstanceId = new TFragmentInstanceId("q0", 0, "0");
    final String remotePlanNodeId = "exchange_0";
    final String localPlanNodeId = "shuffleSink_0";
    final FragmentInstanceContext mockFragmentInstanceContext =
        Mockito.mock(FragmentInstanceContext.class);

    // Construct a mock LocalMemoryManager with capacity 5 * mockTsBlockSize per query.
    LocalMemoryManager mockLocalMemoryManager = Mockito.mock(LocalMemoryManager.class);
    MemoryManager memoryManager = Mockito.spy(new MemoryManager(10240L));
    MemoryPool spyMemoryPool = Mockito.spy(new MemoryPool("test", memoryManager, 5120L));
    Mockito.when(mockLocalMemoryManager.getQueryPool()).thenReturn(spyMemoryPool);

    MPPDataExchangeManager mppDataExchangeManager =
        new MPPDataExchangeManager(
            mockLocalMemoryManager,
            new TsBlockSerdeFactory(),
            Executors.newSingleThreadExecutor(),
            Mockito.mock(MPPDataExchangeClientManager.class));

    ISourceHandle localSourceHandle =
        mppDataExchangeManager.createLocalSourceHandleForFragment(
            remoteFragmentInstanceId,
            remotePlanNodeId,
            localPlanNodeId,
            localFragmentInstanceId,
            0,
            t -> {});

    Assert.assertTrue(localSourceHandle instanceof LocalSourceHandle);

    ISinkHandle shuffleSinkHandle =
        mppDataExchangeManager.createShuffleSinkHandle(
            Collections.singletonList(
                new DownStreamChannelLocation(
                    new TEndPoint(
                        IoTDBDescriptor.getInstance().getConfig().getInternalAddress(),
                        IoTDBDescriptor.getInstance().getConfig().getMppDataExchangePort()),
                    remoteFragmentInstanceId,
                    remotePlanNodeId)),
            new DownStreamChannelIndex(0),
            ShuffleSinkHandle.ShuffleStrategyEnum.PLAIN,
            localFragmentInstanceId,
            localPlanNodeId,
            mockFragmentInstanceContext);

    Assert.assertTrue(shuffleSinkHandle instanceof ShuffleSinkHandle);

    Assert.assertEquals(
        ((LocalSinkChannel) shuffleSinkHandle.getChannel(0)).getSharedTsBlockQueue(),
        ((LocalSourceHandle) localSourceHandle).getSharedTsBlockQueue());
    assertProducerOwnsQueue(
        spyMemoryPool,
        shuffleSinkHandle,
        localSourceHandle,
        localFragmentInstanceId,
        remoteFragmentInstanceId,
        localPlanNodeId);
  }

  private static void assertProducerOwnsQueue(
      MemoryPool pool,
      ISinkHandle sink,
      ISourceHandle source,
      TFragmentInstanceId producer,
      TFragmentInstanceId consumer,
      String planNodeId) {
    SharedTsBlockQueue queue = ((LocalSourceHandle) source).getSharedTsBlockQueue();
    sink.setMaxBytesCanReserve(512);
    source.setMaxBytesCanReserve(128);
    Assert.assertEquals(512, queue.getMaxBytesCanReserve());
    String producerId =
        FragmentInstanceId.createFragmentInstanceIdFromTFragmentInstanceId(producer);
    String consumerId =
        FragmentInstanceId.createFragmentInstanceIdFromTFragmentInstanceId(consumer);
    TsBlock block = Utils.createMockTsBlock(256);
    synchronized (queue) {
      Assert.assertTrue(queue.add(block).isDone());
      Assert.assertEquals(256, pool.getReservedBytes());
      Assert.assertEquals(
          256, pool.getPlanNodeMemoryReservedBytes(producer.queryId, producerId, planNodeId));
      Assert.assertEquals(
          256,
          pool.getFragmentMemoryReservedBytes(producer.queryId, producerId, MemorySide.OUTPUT));
      Assert.assertEquals(
          0, pool.getFragmentMemoryReservedBytes(producer.queryId, producerId, MemorySide.INPUT));
      Assert.assertEquals(
          0, pool.getFragmentMemoryReservedBytes(consumer.queryId, consumerId, MemorySide.INPUT));
      Assert.assertEquals(
          0, pool.getFragmentMemoryReservedBytes(consumer.queryId, consumerId, MemorySide.OUTPUT));
      Assert.assertSame(block, queue.remove());
      Assert.assertEquals(0, pool.getReservedBytes());
      Assert.assertEquals(
          0, pool.getFragmentMemoryReservedBytes(producer.queryId, producerId, MemorySide.OUTPUT));
    }
  }

  @Test
  public void testLocalSourceCloseBeforeShuffleSinkHandlePublishFinishesFragmentAndReleasesBudget()
      throws Exception {
    final String queryId = "q_publish_race";
    final long operatorBudgetBytes = 64 * 1024L;
    final FragmentInstanceId upstreamId =
        new FragmentInstanceId(new PlanFragmentId(new QueryId(queryId), 1), "0");
    final TFragmentInstanceId upstreamThriftId = upstreamId.toThrift();
    final TFragmentInstanceId downstreamThriftId = new TFragmentInstanceId(queryId, 0, "0");
    final TEndPoint localEndPoint =
        new TEndPoint(
            IoTDBDescriptor.getInstance().getConfig().getInternalAddress(),
            IoTDBDescriptor.getInstance().getConfig().getMppDataExchangePort());

    CountDownLatch readyToPublish = new CountDownLatch(1);
    CountDownLatch allowPublish = new CountDownLatch(1);
    AtomicLong freeOperatorBudget = new AtomicLong(0L);
    AtomicInteger finalTransitionCount = new AtomicInteger(0);
    ExecutorService registrationExecutor = Executors.newSingleThreadExecutor();
    ExecutorService exchangeExecutor = Executors.newSingleThreadExecutor();
    ExecutorService notificationExecutor = Executors.newSingleThreadExecutor();
    try {
      LocalMemoryManager localMemoryManager = Mockito.mock(LocalMemoryManager.class);
      MemoryManager memoryManager = new MemoryManager(1024 * 1024L);
      MemoryPool memoryPool = new MemoryPool("test", memoryManager, 512 * 1024L);
      Mockito.when(localMemoryManager.getQueryPool()).thenReturn(memoryPool);

      FragmentInstanceStateMachine stateMachine =
          new FragmentInstanceStateMachine(upstreamId, notificationExecutor);
      stateMachine.addFinalStateChangeListener(
          ignored -> {
            finalTransitionCount.incrementAndGet();
            freeOperatorBudget.addAndGet(operatorBudgetBytes);
          });
      FragmentInstanceContext context =
          FragmentInstanceContext.createFragmentInstanceContext(upstreamId, stateMachine);

      MPPDataExchangeManager exchangeManager =
          new MPPDataExchangeManager(
              localMemoryManager,
              new TsBlockSerdeFactory(),
              exchangeExecutor,
              Mockito.mock(MPPDataExchangeClientManager.class)) {
            @Override
            protected void onBeforePublishShuffleSinkHandle(
                TFragmentInstanceId localFragmentInstanceId) {
              if (upstreamThriftId.equals(localFragmentInstanceId)) {
                readyToPublish.countDown();
                try {
                  Assert.assertTrue(allowPublish.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
              }
            }
          };

      ISourceHandle sourceHandle =
          exchangeManager.createLocalSourceHandleForFragment(
              downstreamThriftId,
              "exchange_0",
              "sink_0",
              upstreamThriftId,
              0,
              context::failed,
              false);
      Future<ISinkHandle> sinkHandleFuture =
          registrationExecutor.submit(
              () ->
                  exchangeManager.createShuffleSinkHandle(
                      Collections.singletonList(
                          new DownStreamChannelLocation(
                              localEndPoint, downstreamThriftId, "exchange_0")),
                      new DownStreamChannelIndex(0),
                      ShuffleSinkHandle.ShuffleStrategyEnum.PLAIN,
                      upstreamThriftId,
                      "sink_0",
                      context));

      // Pause right after the LocalSinkChannel is attached to SharedTsBlockQueue and before the
      // parent ShuffleSinkHandle is inserted into shuffleSinkHandles.
      Assert.assertTrue(readyToPublish.await(5, TimeUnit.SECONDS));
      sourceHandle.close();

      // Resume registration: the registering thread must observe the completed channel, remove the
      // handle from shuffleSinkHandles, close it once, and release the full operator budget.
      allowPublish.countDown();
      ISinkHandle sinkHandle = sinkHandleFuture.get(5, TimeUnit.SECONDS);
      sinkHandle.setNoMoreTsBlocks();

      Assert.assertTrue(sinkHandle.isClosed());
      Assert.assertFalse(sinkHandle.isAborted());
      Assert.assertEquals(FragmentInstanceState.FINISHED, stateMachine.getState());
      Assert.assertEquals(1, finalTransitionCount.get());
      Assert.assertEquals(0, exchangeManager.getShuffleSinkHandleSize());
      Assert.assertEquals(0, exchangeManager.getSourceHandleSize());
      Assert.assertTrue(freeOperatorBudget.compareAndSet(operatorBudgetBytes, 0L));
      Assert.assertEquals(0L, memoryPool.getReservedBytes());
    } finally {
      allowPublish.countDown();
      registrationExecutor.shutdownNow();
      exchangeExecutor.shutdownNow();
      notificationExecutor.shutdownNow();
    }
  }

  @Test
  public void testLocalSourceCloseBeforeSinkChannelAttachFinishesFragmentOnceAndReleasesBudget()
      throws Exception {
    final String queryId = "q_attach_close_race";
    final long operatorBudgetBytes = 64 * 1024L;
    final FragmentInstanceId upstreamId =
        new FragmentInstanceId(new PlanFragmentId(new QueryId(queryId), 1), "0");
    final TFragmentInstanceId upstreamThriftId = upstreamId.toThrift();
    final TFragmentInstanceId downstreamThriftId = new TFragmentInstanceId(queryId, 0, "0");
    final TEndPoint localEndPoint =
        new TEndPoint(
            IoTDBDescriptor.getInstance().getConfig().getInternalAddress(),
            IoTDBDescriptor.getInstance().getConfig().getMppDataExchangePort());

    CountDownLatch queueSelected = new CountDownLatch(1);
    CountDownLatch allowAttach = new CountDownLatch(1);
    AtomicLong freeOperatorBudget = new AtomicLong(0L);
    AtomicInteger finalTransitionCount = new AtomicInteger(0);
    ExecutorService registrationExecutor = Executors.newSingleThreadExecutor();
    ExecutorService exchangeExecutor = Executors.newSingleThreadExecutor();
    ExecutorService notificationExecutor = Executors.newSingleThreadExecutor();
    try {
      LocalMemoryManager localMemoryManager = Mockito.mock(LocalMemoryManager.class);
      MemoryManager memoryManager = new MemoryManager(1024 * 1024L);
      MemoryPool memoryPool = new MemoryPool("test", memoryManager, 512 * 1024L);
      Mockito.when(localMemoryManager.getQueryPool()).thenReturn(memoryPool);

      FragmentInstanceStateMachine stateMachine =
          new FragmentInstanceStateMachine(upstreamId, notificationExecutor);
      stateMachine.addFinalStateChangeListener(
          ignored -> {
            finalTransitionCount.incrementAndGet();
            freeOperatorBudget.addAndGet(operatorBudgetBytes);
          });
      FragmentInstanceContext context =
          FragmentInstanceContext.createFragmentInstanceContext(upstreamId, stateMachine);

      MPPDataExchangeManager exchangeManager =
          new MPPDataExchangeManager(
              localMemoryManager,
              new TsBlockSerdeFactory(),
              exchangeExecutor,
              Mockito.mock(MPPDataExchangeClientManager.class)) {
            @Override
            protected void onBeforeAttachLocalSinkChannel(
                TFragmentInstanceId localFragmentInstanceId, SharedTsBlockQueue queue) {
              if (upstreamThriftId.equals(localFragmentInstanceId)) {
                queueSelected.countDown();
                try {
                  Assert.assertTrue(allowAttach.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
              }
            }
          };

      ISourceHandle sourceHandle =
          exchangeManager.createLocalSourceHandleForFragment(
              downstreamThriftId,
              "exchange_0",
              "sink_0",
              upstreamThriftId,
              0,
              context::failed,
              false);
      Future<ISinkHandle> sinkHandleFuture =
          registrationExecutor.submit(
              () ->
                  exchangeManager.createShuffleSinkHandle(
                      Collections.singletonList(
                          new DownStreamChannelLocation(
                              localEndPoint, downstreamThriftId, "exchange_0")),
                      new DownStreamChannelIndex(0),
                      ShuffleSinkHandle.ShuffleStrategyEnum.PLAIN,
                      upstreamThriftId,
                      "sink_0",
                      context));

      // Pause after createLocalSinkChannel() selected the shared queue and before
      // queue.setSinkChannel.
      Assert.assertTrue(queueSelected.await(5, TimeUnit.SECONDS));
      sourceHandle.close();
      Assert.assertTrue(
          ((LocalSourceHandle) sourceHandle).getSharedTsBlockQueue().isClosedNormally());

      // Resume construction: LocalSinkChannel.attachToQueue() must observe the completed normal
      // close and deliver it once so registration finishes the fragment and releases all 64 KiB.
      allowAttach.countDown();
      ISinkHandle sinkHandle = sinkHandleFuture.get(5, TimeUnit.SECONDS);
      sinkHandle.setNoMoreTsBlocks();

      Assert.assertTrue(sinkHandle.isClosed());
      Assert.assertFalse(sinkHandle.isAborted());
      Assert.assertEquals(FragmentInstanceState.FINISHED, stateMachine.getState());
      Assert.assertEquals(1, finalTransitionCount.get());
      Assert.assertEquals(0, exchangeManager.getShuffleSinkHandleSize());
      Assert.assertEquals(0, exchangeManager.getSourceHandleSize());
      Assert.assertTrue(freeOperatorBudget.compareAndSet(operatorBudgetBytes, 0L));
      Assert.assertEquals(0L, memoryPool.getReservedBytes());
    } finally {
      allowAttach.countDown();
      registrationExecutor.shutdownNow();
      exchangeExecutor.shutdownNow();
      notificationExecutor.shutdownNow();
    }
  }

  @Test
  public void testLocalSourceAbortBeforeSinkChannelAttachPreservesAbortPath() throws Exception {
    final String queryId = "q_attach_abort_race";
    final FragmentInstanceId upstreamId =
        new FragmentInstanceId(new PlanFragmentId(new QueryId(queryId), 1), "0");
    final TFragmentInstanceId upstreamThriftId = upstreamId.toThrift();
    final TFragmentInstanceId downstreamThriftId = new TFragmentInstanceId(queryId, 0, "0");
    final TEndPoint localEndPoint =
        new TEndPoint(
            IoTDBDescriptor.getInstance().getConfig().getInternalAddress(),
            IoTDBDescriptor.getInstance().getConfig().getMppDataExchangePort());

    CountDownLatch queueSelected = new CountDownLatch(1);
    CountDownLatch allowAttach = new CountDownLatch(1);
    ExecutorService registrationExecutor = Executors.newSingleThreadExecutor();
    ExecutorService exchangeExecutor = Executors.newSingleThreadExecutor();
    ExecutorService notificationExecutor = Executors.newSingleThreadExecutor();
    try {
      LocalMemoryManager localMemoryManager = Mockito.mock(LocalMemoryManager.class);
      MemoryManager memoryManager = new MemoryManager(1024 * 1024L);
      MemoryPool memoryPool = new MemoryPool("test", memoryManager, 512 * 1024L);
      Mockito.when(localMemoryManager.getQueryPool()).thenReturn(memoryPool);

      FragmentInstanceStateMachine stateMachine =
          new FragmentInstanceStateMachine(upstreamId, notificationExecutor);
      FragmentInstanceContext context =
          FragmentInstanceContext.createFragmentInstanceContext(upstreamId, stateMachine);

      MPPDataExchangeManager exchangeManager =
          new MPPDataExchangeManager(
              localMemoryManager,
              new TsBlockSerdeFactory(),
              exchangeExecutor,
              Mockito.mock(MPPDataExchangeClientManager.class)) {
            @Override
            protected void onBeforeAttachLocalSinkChannel(
                TFragmentInstanceId localFragmentInstanceId, SharedTsBlockQueue queue) {
              if (upstreamThriftId.equals(localFragmentInstanceId)) {
                queueSelected.countDown();
                try {
                  Assert.assertTrue(allowAttach.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
              }
            }
          };

      ISourceHandle sourceHandle =
          exchangeManager.createLocalSourceHandleForFragment(
              downstreamThriftId,
              "exchange_0",
              "sink_0",
              upstreamThriftId,
              0,
              context::failed,
              false);
      Future<ISinkHandle> sinkHandleFuture =
          registrationExecutor.submit(
              () ->
                  exchangeManager.createShuffleSinkHandle(
                      Collections.singletonList(
                          new DownStreamChannelLocation(
                              localEndPoint, downstreamThriftId, "exchange_0")),
                      new DownStreamChannelIndex(0),
                      ShuffleSinkHandle.ShuffleStrategyEnum.PLAIN,
                      upstreamThriftId,
                      "sink_0",
                      context));

      Assert.assertTrue(queueSelected.await(5, TimeUnit.SECONDS));
      sourceHandle.abort(new RuntimeException("downstream aborted"));

      allowAttach.countDown();
      ISinkHandle sinkHandle = sinkHandleFuture.get(5, TimeUnit.SECONDS);
      sinkHandle.setNoMoreTsBlocks();

      Assert.assertFalse(((LocalSinkChannel) sinkHandle.getChannel(0)).isClosedNormally());
      Assert.assertFalse(sinkHandle.isClosed());
      Assert.assertEquals(FragmentInstanceState.FLUSHING, stateMachine.getState());
      Assert.assertEquals(1, exchangeManager.getShuffleSinkHandleSize());

      Assert.assertTrue(sinkHandle.abort());
      Assert.assertTrue(sinkHandle.isAborted());
      Assert.assertEquals(0, exchangeManager.getShuffleSinkHandleSize());
    } finally {
      allowAttach.countDown();
      registrationExecutor.shutdownNow();
      exchangeExecutor.shutdownNow();
      notificationExecutor.shutdownNow();
    }
  }

  @Test
  public void testQueueCloseFailureBeforeSinkChannelAttachPreservesCleanupRetry() throws Exception {
    final String queryId = "q_attach_cleanup_retry";
    final long mockTsBlockSize = 64 * 1024L;
    final FragmentInstanceId upstreamId =
        new FragmentInstanceId(new PlanFragmentId(new QueryId(queryId), 1), "0");
    final TFragmentInstanceId upstreamThriftId = upstreamId.toThrift();
    final TFragmentInstanceId downstreamThriftId = new TFragmentInstanceId(queryId, 0, "0");
    final TEndPoint localEndPoint =
        new TEndPoint(
            IoTDBDescriptor.getInstance().getConfig().getInternalAddress(),
            IoTDBDescriptor.getInstance().getConfig().getMppDataExchangePort());

    ExecutorService exchangeExecutor = Executors.newSingleThreadExecutor();
    ExecutorService notificationExecutor = Executors.newSingleThreadExecutor();
    try {
      LocalMemoryManager localMemoryManager = Mockito.mock(LocalMemoryManager.class);
      MemoryManager memoryManager = new MemoryManager(1024 * 1024L);
      MemoryPool spyMemoryPool = Mockito.spy(new MemoryPool("test", memoryManager, 512 * 1024L));
      Mockito.doThrow(new RuntimeException("injected first free failure"))
          .doCallRealMethod()
          .when(spyMemoryPool)
          .free(
              Mockito.eq(queryId),
              Mockito.eq(upstreamId.getFragmentInstanceId()),
              Mockito.eq("sink_0"),
              Mockito.eq(mockTsBlockSize));
      Mockito.when(localMemoryManager.getQueryPool()).thenReturn(spyMemoryPool);

      FragmentInstanceStateMachine stateMachine =
          new FragmentInstanceStateMachine(upstreamId, notificationExecutor);
      FragmentInstanceContext context =
          FragmentInstanceContext.createFragmentInstanceContext(upstreamId, stateMachine);
      MPPDataExchangeManager exchangeManager =
          new MPPDataExchangeManager(
              localMemoryManager,
              new TsBlockSerdeFactory(),
              exchangeExecutor,
              Mockito.mock(MPPDataExchangeClientManager.class));

      ISourceHandle sourceHandle =
          exchangeManager.createLocalSourceHandleForFragment(
              downstreamThriftId,
              "exchange_0",
              "sink_0",
              upstreamThriftId,
              0,
              context::failed,
              false);
      SharedTsBlockQueue queue = ((LocalSourceHandle) sourceHandle).getSharedTsBlockQueue();
      synchronized (queue) {
        queue.allowAddingTsBlock();
        queue.add(Utils.createMockTsBlock(mockTsBlockSize));
      }
      Assert.assertEquals(mockTsBlockSize, spyMemoryPool.getReservedBytes());

      // First source close fails inside MemoryPool.free() while sinkChannel is still null.
      Assert.assertThrows(RuntimeException.class, sourceHandle::close);
      Assert.assertFalse(queue.isClosedNormally());
      Assert.assertEquals(mockTsBlockSize, spyMemoryPool.getReservedBytes());

      // Attaching the producer afterwards must not treat the incomplete close as completed.
      ISinkHandle sinkHandle =
          exchangeManager.createShuffleSinkHandle(
              Collections.singletonList(
                  new DownStreamChannelLocation(localEndPoint, downstreamThriftId, "exchange_0")),
              new DownStreamChannelIndex(0),
              ShuffleSinkHandle.ShuffleStrategyEnum.PLAIN,
              upstreamThriftId,
              "sink_0",
              context);
      Assert.assertFalse(((LocalSinkChannel) sinkHandle.getChannel(0)).isClosedNormally());
      Assert.assertFalse(sinkHandle.isClosed());
      Assert.assertNotEquals(FragmentInstanceState.FINISHED, stateMachine.getState());
      Assert.assertEquals(mockTsBlockSize, spyMemoryPool.getReservedBytes());

      // Retrying close finishes releasing the 64 KiB reservation and transitions to FINISHED.
      sourceHandle.close();
      Assert.assertEquals(0L, spyMemoryPool.getReservedBytes());
      Assert.assertTrue(queue.isClosedNormally());
      Assert.assertTrue(sinkHandle.isClosed());
      Assert.assertEquals(FragmentInstanceState.FINISHED, stateMachine.getState());
      Assert.assertEquals(0, exchangeManager.getShuffleSinkHandleSize());
      Assert.assertEquals(0, exchangeManager.getSourceHandleSize());
    } finally {
      exchangeExecutor.shutdownNow();
      notificationExecutor.shutdownNow();
    }
  }
}
