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
import org.apache.iotdb.db.queryengine.execution.exchange.sink.ISinkChannel;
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
import org.apache.iotdb.mpp.rpc.thrift.TFragmentInstanceId;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.ratis.thirdparty.com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;

public class ShuffleSinkHandleTest {
  @Test
  public void testClosePreventsConcurrentAbort() throws Exception {
    TFragmentInstanceId fragmentInstanceId = new TFragmentInstanceId("q0", 0, "0");
    ISinkChannel channel = Mockito.mock(ISinkChannel.class);
    MPPDataExchangeManager.SinkListener sinkListener =
        Mockito.mock(MPPDataExchangeManager.SinkListener.class);
    CountDownLatch closeStarted = new CountDownLatch(1);
    CountDownLatch allowCloseToFinish = new CountDownLatch(1);
    Mockito.when(channel.close())
        .thenAnswer(
            invocation -> {
              closeStarted.countDown();
              Assert.assertTrue(allowCloseToFinish.await(5, TimeUnit.SECONDS));
              return true;
            });

    ShuffleSinkHandle shuffleSinkHandle =
        new ShuffleSinkHandle(
            fragmentInstanceId,
            Collections.singletonList(channel),
            new DownStreamChannelIndex(0),
            ShuffleSinkHandle.ShuffleStrategyEnum.PLAIN,
            sinkListener);
    ExecutorService executor = Executors.newFixedThreadPool(2);

    try {
      Future<Boolean> closeResult = executor.submit(shuffleSinkHandle::close);
      Assert.assertTrue(closeStarted.await(5, TimeUnit.SECONDS));

      CountDownLatch abortCalled = new CountDownLatch(1);
      Future<Boolean> abortResult =
          executor.submit(
              () -> {
                abortCalled.countDown();
                return shuffleSinkHandle.abort();
              });
      Assert.assertTrue(abortCalled.await(5, TimeUnit.SECONDS));
      Assert.assertFalse(abortResult.isDone());
      allowCloseToFinish.countDown();

      Assert.assertTrue(closeResult.get(5, TimeUnit.SECONDS));
      Assert.assertFalse(abortResult.get(5, TimeUnit.SECONDS));
      Assert.assertTrue(shuffleSinkHandle.isClosed());
      Assert.assertFalse(shuffleSinkHandle.isAborted());
      Mockito.verify(channel).close();
      Mockito.verify(channel, Mockito.never()).abort();
      Mockito.verify(sinkListener).onFinish(shuffleSinkHandle);
      Mockito.verify(sinkListener, Mockito.never()).onAborted(shuffleSinkHandle);
    } finally {
      allowCloseToFinish.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void testAbortPreventsConcurrentClose() throws Exception {
    TFragmentInstanceId fragmentInstanceId = new TFragmentInstanceId("q0", 0, "0");
    ISinkChannel channel = Mockito.mock(ISinkChannel.class);
    MPPDataExchangeManager.SinkListener sinkListener =
        Mockito.mock(MPPDataExchangeManager.SinkListener.class);
    CountDownLatch abortStarted = new CountDownLatch(1);
    CountDownLatch allowAbortToFinish = new CountDownLatch(1);
    Mockito.when(channel.abort())
        .thenAnswer(
            invocation -> {
              abortStarted.countDown();
              Assert.assertTrue(allowAbortToFinish.await(5, TimeUnit.SECONDS));
              return true;
            });

    ShuffleSinkHandle shuffleSinkHandle =
        new ShuffleSinkHandle(
            fragmentInstanceId,
            Collections.singletonList(channel),
            new DownStreamChannelIndex(0),
            ShuffleSinkHandle.ShuffleStrategyEnum.PLAIN,
            sinkListener);
    ExecutorService executor = Executors.newSingleThreadExecutor();

    try {
      Future<Boolean> abortResult = executor.submit(shuffleSinkHandle::abort);
      Assert.assertTrue(abortStarted.await(5, TimeUnit.SECONDS));

      Assert.assertFalse(shuffleSinkHandle.close());
      allowAbortToFinish.countDown();

      Assert.assertTrue(abortResult.get(5, TimeUnit.SECONDS));
      Assert.assertTrue(shuffleSinkHandle.isAborted());
      Assert.assertFalse(shuffleSinkHandle.isClosed());
      Mockito.verify(channel).abort();
      Mockito.verify(channel, Mockito.never()).close();
      Mockito.verify(sinkListener).onAborted(shuffleSinkHandle);
      Mockito.verify(sinkListener, Mockito.never()).onFinish(shuffleSinkHandle);
    } finally {
      allowAbortToFinish.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void testConcurrentAbortWaitsForCompletion() throws Exception {
    TFragmentInstanceId fragmentInstanceId = new TFragmentInstanceId("q0", 0, "0");
    ISinkChannel channel = Mockito.mock(ISinkChannel.class);
    MPPDataExchangeManager.SinkListener sinkListener =
        Mockito.mock(MPPDataExchangeManager.SinkListener.class);
    CountDownLatch abortStarted = new CountDownLatch(1);
    CountDownLatch allowAbortToFinish = new CountDownLatch(1);
    Mockito.when(channel.abort())
        .thenAnswer(
            invocation -> {
              abortStarted.countDown();
              Assert.assertTrue(allowAbortToFinish.await(5, TimeUnit.SECONDS));
              return true;
            });

    ShuffleSinkHandle shuffleSinkHandle =
        new ShuffleSinkHandle(
            fragmentInstanceId,
            Collections.singletonList(channel),
            new DownStreamChannelIndex(0),
            ShuffleSinkHandle.ShuffleStrategyEnum.PLAIN,
            sinkListener);
    ExecutorService executor = Executors.newFixedThreadPool(2);

    try {
      Future<Boolean> firstAbortResult = executor.submit(shuffleSinkHandle::abort);
      Assert.assertTrue(abortStarted.await(5, TimeUnit.SECONDS));

      CountDownLatch secondAbortCalled = new CountDownLatch(1);
      Future<Boolean> secondAbortResult =
          executor.submit(
              () -> {
                secondAbortCalled.countDown();
                return shuffleSinkHandle.abort();
              });
      Assert.assertTrue(secondAbortCalled.await(5, TimeUnit.SECONDS));
      Assert.assertFalse(secondAbortResult.isDone());
      allowAbortToFinish.countDown();

      Assert.assertTrue(firstAbortResult.get(5, TimeUnit.SECONDS));
      Assert.assertFalse(secondAbortResult.get(5, TimeUnit.SECONDS));
      Mockito.verify(channel).abort();
      Mockito.verify(sinkListener).onAborted(shuffleSinkHandle);
    } finally {
      allowAbortToFinish.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void testAbortPreventsConcurrentSetNoMoreTsBlocks() throws Exception {
    TFragmentInstanceId fragmentInstanceId = new TFragmentInstanceId("q0", 0, "0");
    ISinkChannel channel = Mockito.mock(ISinkChannel.class);
    MPPDataExchangeManager.SinkListener sinkListener =
        Mockito.mock(MPPDataExchangeManager.SinkListener.class);
    CountDownLatch abortStarted = new CountDownLatch(1);
    CountDownLatch allowAbortToFinish = new CountDownLatch(1);
    Mockito.when(channel.abort())
        .thenAnswer(
            invocation -> {
              abortStarted.countDown();
              Assert.assertTrue(allowAbortToFinish.await(5, TimeUnit.SECONDS));
              return true;
            });

    ShuffleSinkHandle shuffleSinkHandle =
        new ShuffleSinkHandle(
            fragmentInstanceId,
            Collections.singletonList(channel),
            new DownStreamChannelIndex(0),
            ShuffleSinkHandle.ShuffleStrategyEnum.PLAIN,
            sinkListener);
    ExecutorService executor = Executors.newSingleThreadExecutor();

    try {
      Future<Boolean> abortResult = executor.submit(shuffleSinkHandle::abort);
      Assert.assertTrue(abortStarted.await(5, TimeUnit.SECONDS));

      shuffleSinkHandle.setNoMoreTsBlocks();

      Mockito.verify(channel, Mockito.never()).setNoMoreTsBlocks();
      Mockito.verify(sinkListener, Mockito.never()).onEndOfBlocks(shuffleSinkHandle);
      allowAbortToFinish.countDown();
      Assert.assertTrue(abortResult.get(5, TimeUnit.SECONDS));
    } finally {
      allowAbortToFinish.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void testCloseDoesNotWaitOnReentrantCall() {
    TFragmentInstanceId fragmentInstanceId = new TFragmentInstanceId("q0", 0, "0");
    ISinkChannel channel = Mockito.mock(ISinkChannel.class);
    MPPDataExchangeManager.SinkListener sinkListener =
        Mockito.mock(MPPDataExchangeManager.SinkListener.class);
    AtomicReference<ShuffleSinkHandle> shuffleSinkHandleReference = new AtomicReference<>();
    Mockito.when(channel.close())
        .thenAnswer(
            invocation -> {
              Assert.assertFalse(shuffleSinkHandleReference.get().close());
              return true;
            });

    ShuffleSinkHandle shuffleSinkHandle =
        new ShuffleSinkHandle(
            fragmentInstanceId,
            Collections.singletonList(channel),
            new DownStreamChannelIndex(0),
            ShuffleSinkHandle.ShuffleStrategyEnum.PLAIN,
            sinkListener);
    shuffleSinkHandleReference.set(shuffleSinkHandle);

    Assert.assertTrue(shuffleSinkHandle.close());
    Assert.assertTrue(shuffleSinkHandle.isClosed());
    Mockito.verify(channel).close();
    Mockito.verify(sinkListener).onFinish(shuffleSinkHandle);
  }

  @Test
  public void testAbort() {
    final String queryId = "q0";
    final long mockTsBlockSize = 1024L * 1024L;
    final TFragmentInstanceId remoteFragmentInstanceId = new TFragmentInstanceId(queryId, 0, "0");
    final String remotePlanNodeId = "exchange_0";
    final TFragmentInstanceId localFragmentInstanceId = new TFragmentInstanceId(queryId, 1, "0");

    // Construct a mock LocalMemoryManager with capacity 5 * mockTsBlockSize per read.
    LocalMemoryManager mockLocalMemoryManager = Mockito.mock(LocalMemoryManager.class);
    MemoryManager memoryManager = Mockito.spy(new MemoryManager(10 * mockTsBlockSize));
    MemoryPool spyMemoryPool =
        Mockito.spy(new MemoryPool("test", memoryManager, 5 * mockTsBlockSize));
    Mockito.when(mockLocalMemoryManager.getQueryPool()).thenReturn(spyMemoryPool);
    // Construct a mock SinkListener.
    MPPDataExchangeManager.SinkListener mockSinkListener =
        Mockito.mock(MPPDataExchangeManager.SinkListener.class);
    // Construct a shared tsblock queue.
    SharedTsBlockQueue queue =
        new SharedTsBlockQueue(
            remoteFragmentInstanceId,
            remotePlanNodeId,
            mockLocalMemoryManager,
            newDirectExecutorService());

    // Construct SinkChannel.
    LocalSinkChannel localSinkChannel =
        new LocalSinkChannel(localFragmentInstanceId, queue, mockSinkListener);

    queue.setMaxBytesCanReserve(Long.MAX_VALUE);
    ShuffleSinkHandle shuffleSinkHandle =
        new ShuffleSinkHandle(
            remoteFragmentInstanceId,
            Collections.singletonList(localSinkChannel),
            new DownStreamChannelIndex(0),
            ShuffleSinkHandle.ShuffleStrategyEnum.SIMPLE_ROUND_ROBIN,
            mockSinkListener);

    // Construct SourceHandle
    LocalSourceHandle localSourceHandle =
        new LocalSourceHandle(
            localFragmentInstanceId,
            remotePlanNodeId,
            queue,
            Mockito.mock(MPPDataExchangeManager.SourceHandleListener.class));

    Assert.assertFalse(localSinkChannel.isFull().isDone());
    localSourceHandle.isBlocked();
    // blocked of LocalSinkChannel should be completed after calling isBlocked() of corresponding
    // LocalSourceHandle
    Assert.assertTrue(localSinkChannel.isFull().isDone());
    Assert.assertFalse(localSinkChannel.isFinished());
    Assert.assertFalse(localSinkChannel.isAborted());
    Assert.assertEquals(0L, localSinkChannel.getBufferRetainedSizeInBytes());

    // Send TsBlocks.
    int numOfSentTsblocks = 0;
    while (shuffleSinkHandle.isFull().isDone()) {
      shuffleSinkHandle.send(Utils.createMockTsBlock(mockTsBlockSize));
      numOfSentTsblocks += 1;
    }
    Assert.assertEquals(11, numOfSentTsblocks);
    ListenableFuture<?> blocked = localSinkChannel.isFull();
    Assert.assertFalse(blocked.isDone());
    Assert.assertFalse(localSinkChannel.isFinished());
    Assert.assertEquals(11 * mockTsBlockSize, localSinkChannel.getBufferRetainedSizeInBytes());
    Mockito.verify(spyMemoryPool, Mockito.times(11))
        .reserveWithPriority(
            queryId,
            FragmentInstanceId.createFragmentInstanceIdFromTFragmentInstanceId(
                remoteFragmentInstanceId),
            remotePlanNodeId,
            mockTsBlockSize,
            Long.MAX_VALUE,
            false);

    // Abort.
    shuffleSinkHandle.abort();
    Assert.assertTrue(blocked.isDone());
    Assert.assertFalse(localSinkChannel.isFinished());
    Assert.assertTrue(localSinkChannel.isAborted());
    Mockito.verify(mockSinkListener, Mockito.times(1)).onAborted(localSinkChannel);
  }

  @Test
  public void testDownstreamSourceCloseCompletesFragmentImmediately() {
    final String queryId = "q_reentrant_close";
    final long mockTsBlockSize = 64 * 1024L;
    final FragmentInstanceId upstreamId =
        new FragmentInstanceId(new PlanFragmentId(new QueryId(queryId), 1), "0");
    final TFragmentInstanceId upstreamThriftId = upstreamId.toThrift();
    final TFragmentInstanceId downstreamThriftId = new TFragmentInstanceId(queryId, 0, "0");
    final TEndPoint localEndPoint =
        new TEndPoint(
            IoTDBDescriptor.getInstance().getConfig().getInternalAddress(),
            IoTDBDescriptor.getInstance().getConfig().getMppDataExchangePort());

    ExecutorService exchangeExecutor = newDirectExecutorService();
    ExecutorService notificationExecutor = Executors.newSingleThreadExecutor();
    try {
      LocalMemoryManager localMemoryManager = Mockito.mock(LocalMemoryManager.class);
      MemoryManager memoryManager = new MemoryManager(10 * mockTsBlockSize);
      MemoryPool memoryPool = new MemoryPool("test", memoryManager, 5 * mockTsBlockSize);
      Mockito.when(localMemoryManager.getQueryPool()).thenReturn(memoryPool);

      FragmentInstanceStateMachine stateMachine =
          new FragmentInstanceStateMachine(upstreamId, notificationExecutor);
      AtomicBoolean operatorMemoryReleased = new AtomicBoolean(false);
      stateMachine.addFinalStateChangeListener(ignored -> operatorMemoryReleased.set(true));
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
      ISinkHandle sinkHandle =
          exchangeManager.createShuffleSinkHandle(
              Collections.singletonList(
                  new DownStreamChannelLocation(localEndPoint, downstreamThriftId, "exchange_0")),
              new DownStreamChannelIndex(0),
              ShuffleSinkHandle.ShuffleStrategyEnum.PLAIN,
              upstreamThriftId,
              "sink_0",
              context);

      sourceHandle.isBlocked();
      Assert.assertTrue(sinkHandle.isFull().isDone());
      sinkHandle.send(Utils.createMockTsBlock(mockTsBlockSize));
      Assert.assertEquals(mockTsBlockSize, memoryPool.getReservedBytes());

      // Downstream closes early (or races right after final TsBlock wakeup), triggering re-entrant
      // LocalSourceHandle.close() -> SharedTsBlockQueue.close() -> LocalSinkChannel.close() ->
      // ShuffleSinkHandle.close().
      sourceHandle.close();

      Assert.assertTrue(sinkHandle.isClosed());
      Assert.assertFalse(sinkHandle.isAborted());
      Assert.assertEquals(FragmentInstanceState.FINISHED, stateMachine.getState());
      Assert.assertTrue(operatorMemoryReleased.get());
      Assert.assertEquals(0L, memoryPool.getReservedBytes());
      Assert.assertEquals(0, exchangeManager.getShuffleSinkHandleSize());
      Assert.assertEquals(0, exchangeManager.getSourceHandleSize());

      exchangeManager.deRegisterFragmentInstanceFromMemoryPool(
          queryId, upstreamId.getFragmentInstanceId(), true);
      Assert.assertEquals(0L, memoryPool.getReservedBytes());
    } finally {
      notificationExecutor.shutdownNow();
    }
  }

  @Test
  public void testMultiChannelCloseWorksInBothChannelOrders() {
    verifyMultiChannelCloseOrder(true);
    verifyMultiChannelCloseOrder(false);
  }

  private void verifyMultiChannelCloseOrder(boolean closeFirstChannelEarly) {
    final String queryId = "q_multi_close_" + closeFirstChannelEarly;
    final FragmentInstanceId upstreamId =
        new FragmentInstanceId(new PlanFragmentId(new QueryId(queryId), 1), "0");
    final TFragmentInstanceId upstreamThriftId = upstreamId.toThrift();
    final TFragmentInstanceId downstream0 = new TFragmentInstanceId(queryId, 0, "0");
    final TFragmentInstanceId downstream1 = new TFragmentInstanceId(queryId, 0, "1");
    final TEndPoint localEndPoint =
        new TEndPoint(
            IoTDBDescriptor.getInstance().getConfig().getInternalAddress(),
            IoTDBDescriptor.getInstance().getConfig().getMppDataExchangePort());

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
              newDirectExecutorService(),
              Mockito.mock(MPPDataExchangeClientManager.class));

      ISourceHandle source0 =
          exchangeManager.createLocalSourceHandleForFragment(
              downstream0, "exchange_0", "sink_0", upstreamThriftId, 0, context::failed, false);
      ISourceHandle source1 =
          exchangeManager.createLocalSourceHandleForFragment(
              downstream1, "exchange_1", "sink_0", upstreamThriftId, 1, context::failed, false);
      ISinkHandle sinkHandle =
          exchangeManager.createShuffleSinkHandle(
              Arrays.asList(
                  new DownStreamChannelLocation(localEndPoint, downstream0, "exchange_0"),
                  new DownStreamChannelLocation(localEndPoint, downstream1, "exchange_1")),
              new DownStreamChannelIndex(0),
              ShuffleSinkHandle.ShuffleStrategyEnum.SIMPLE_ROUND_ROBIN,
              upstreamThriftId,
              "sink_0",
              context);

      if (closeFirstChannelEarly) {
        source0.close();
        Assert.assertFalse(sinkHandle.isClosed());
        sinkHandle.setNoMoreTsBlocks();
        source1.close();
      } else {
        source1.close();
        Assert.assertFalse(sinkHandle.isClosed());
        sinkHandle.setNoMoreTsBlocks();
        source0.close();
      }

      Assert.assertTrue(sinkHandle.isClosed());
      Assert.assertFalse(sinkHandle.isAborted());
      Assert.assertEquals(FragmentInstanceState.FINISHED, stateMachine.getState());
      Assert.assertEquals(0, exchangeManager.getShuffleSinkHandleSize());
      Assert.assertEquals(0L, memoryPool.getReservedBytes());
    } finally {
      notificationExecutor.shutdownNow();
    }
  }

  @Test
  public void testConcurrentSetNoMoreTsBlocksAndSourceCloseAlwaysFinishesHandle() throws Exception {
    final TEndPoint localEndPoint =
        new TEndPoint(
            IoTDBDescriptor.getInstance().getConfig().getInternalAddress(),
            IoTDBDescriptor.getInstance().getConfig().getMppDataExchangePort());
    ExecutorService raceExecutor = Executors.newFixedThreadPool(2);
    ExecutorService notificationExecutor = Executors.newSingleThreadExecutor();
    try {
      LocalMemoryManager localMemoryManager = Mockito.mock(LocalMemoryManager.class);
      MemoryManager memoryManager = new MemoryManager(4 * 1024 * 1024L);
      MemoryPool memoryPool = new MemoryPool("test", memoryManager, 2 * 1024 * 1024L);
      Mockito.when(localMemoryManager.getQueryPool()).thenReturn(memoryPool);
      MPPDataExchangeManager exchangeManager =
          new MPPDataExchangeManager(
              localMemoryManager,
              new TsBlockSerdeFactory(),
              newDirectExecutorService(),
              Mockito.mock(MPPDataExchangeClientManager.class));

      for (int i = 0; i < 200; i++) {
        String queryId = "q_race_" + i;
        FragmentInstanceId upstreamId =
            new FragmentInstanceId(new PlanFragmentId(new QueryId(queryId), 1), "0");
        TFragmentInstanceId upstreamThriftId = upstreamId.toThrift();
        TFragmentInstanceId downstreamThriftId = new TFragmentInstanceId(queryId, 0, "0");

        FragmentInstanceStateMachine stateMachine =
            new FragmentInstanceStateMachine(upstreamId, notificationExecutor);
        AtomicBoolean operatorMemoryReleased = new AtomicBoolean(false);
        stateMachine.addFinalStateChangeListener(ignored -> operatorMemoryReleased.set(true));
        FragmentInstanceContext context =
            FragmentInstanceContext.createFragmentInstanceContext(upstreamId, stateMachine);

        ISourceHandle sourceHandle =
            exchangeManager.createLocalSourceHandleForFragment(
                downstreamThriftId,
                "exchange_0",
                "sink_0",
                upstreamThriftId,
                0,
                context::failed,
                false);
        ISinkHandle sinkHandle =
            exchangeManager.createShuffleSinkHandle(
                Collections.singletonList(
                    new DownStreamChannelLocation(localEndPoint, downstreamThriftId, "exchange_0")),
                new DownStreamChannelIndex(0),
                ShuffleSinkHandle.ShuffleStrategyEnum.PLAIN,
                upstreamThriftId,
                "sink_0",
                context);

        ListenableFuture<?> blocked = sourceHandle.isBlocked();
        if (i % 2 == 0) {
          sinkHandle.send(Utils.createMockTsBlock(4096L));
          Assert.assertNotNull(sourceHandle.receive());
          blocked = sourceHandle.isBlocked();
        }
        ListenableFuture<?> waitFuture = blocked;
        CountDownLatch startLatch = new CountDownLatch(1);
        Future<?> driverFuture =
            raceExecutor.submit(
                () -> {
                  startLatch.await();
                  sinkHandle.setNoMoreTsBlocks();
                  return null;
                });
        Future<?> clientFuture =
            raceExecutor.submit(
                () -> {
                  startLatch.await();
                  waitFuture.get(5, TimeUnit.SECONDS);
                  Assert.assertTrue(sourceHandle.isFinished());
                  sourceHandle.close();
                  return null;
                });
        startLatch.countDown();
        driverFuture.get(5, TimeUnit.SECONDS);
        clientFuture.get(5, TimeUnit.SECONDS);

        Assert.assertTrue("Iteration " + i + " failed to close sinkHandle", sinkHandle.isClosed());
        Assert.assertEquals(FragmentInstanceState.FINISHED, stateMachine.getState());
        Assert.assertTrue(operatorMemoryReleased.get());
        exchangeManager.deRegisterFragmentInstanceFromMemoryPool(
            queryId, upstreamId.getFragmentInstanceId(), true);
        Assert.assertEquals(0L, memoryPool.getReservedBytes());
      }
    } finally {
      raceExecutor.shutdownNow();
      notificationExecutor.shutdownNow();
    }
  }

  @Test
  public void testAbortWaitsForInFlightChannelCloseMemoryReleaseBeforeDeregister()
      throws Exception {
    final String queryId = "q_close_abort_barrier";
    final long mockTsBlockSize = 64 * 1024L;
    final FragmentInstanceId upstreamId =
        new FragmentInstanceId(new PlanFragmentId(new QueryId(queryId), 1), "0");
    final TFragmentInstanceId upstreamThriftId = upstreamId.toThrift();
    final TFragmentInstanceId downstreamThriftId = new TFragmentInstanceId(queryId, 0, "0");
    final TEndPoint localEndPoint =
        new TEndPoint(
            IoTDBDescriptor.getInstance().getConfig().getInternalAddress(),
            IoTDBDescriptor.getInstance().getConfig().getMppDataExchangePort());

    CountDownLatch freeEntered = new CountDownLatch(1);
    CountDownLatch allowFreeToComplete = new CountDownLatch(1);
    AtomicBoolean freeCompletedBeforeAbortReturned = new AtomicBoolean(false);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    ExecutorService notificationExecutor = Executors.newSingleThreadExecutor();
    try {
      LocalMemoryManager localMemoryManager = Mockito.mock(LocalMemoryManager.class);
      MemoryManager memoryManager = new MemoryManager(10 * mockTsBlockSize);
      MemoryPool spyMemoryPool =
          Mockito.spy(new MemoryPool("test", memoryManager, 5 * mockTsBlockSize));
      Mockito.doAnswer(
              invocation -> {
                freeEntered.countDown();
                Assert.assertTrue(allowFreeToComplete.await(5, TimeUnit.SECONDS));
                Object res = invocation.callRealMethod();
                freeCompletedBeforeAbortReturned.set(true);
                return res;
              })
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
              newDirectExecutorService(),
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
      ISinkHandle sinkHandle =
          exchangeManager.createShuffleSinkHandle(
              Collections.singletonList(
                  new DownStreamChannelLocation(localEndPoint, downstreamThriftId, "exchange_0")),
              new DownStreamChannelIndex(0),
              ShuffleSinkHandle.ShuffleStrategyEnum.PLAIN,
              upstreamThriftId,
              "sink_0",
              context);

      sourceHandle.isBlocked();
      sinkHandle.send(Utils.createMockTsBlock(mockTsBlockSize));

      Future<?> closeFuture =
          executor.submit(
              () -> {
                sourceHandle.close();
                return null;
              });
      Assert.assertTrue(freeEntered.await(5, TimeUnit.SECONDS));

      CountDownLatch abortStarted = new CountDownLatch(1);
      Future<?> abortAndDeregisterFuture =
          executor.submit(
              () -> {
                abortStarted.countDown();
                sinkHandle.abort();
                Assert.assertTrue(freeCompletedBeforeAbortReturned.get());
                exchangeManager.deRegisterFragmentInstanceFromMemoryPool(
                    queryId, upstreamId.getFragmentInstanceId(), true);
                return null;
              });
      Assert.assertTrue(abortStarted.await(5, TimeUnit.SECONDS));
      Assert.assertFalse(abortAndDeregisterFuture.isDone());

      allowFreeToComplete.countDown();
      closeFuture.get(5, TimeUnit.SECONDS);
      abortAndDeregisterFuture.get(5, TimeUnit.SECONDS);
      Assert.assertEquals(0L, spyMemoryPool.getReservedBytes());
    } finally {
      allowFreeToComplete.countDown();
      executor.shutdownNow();
      notificationExecutor.shutdownNow();
    }
  }
}
