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

package org.apache.iotdb.db.pipe.sink.protocol.thrift.async;

import org.apache.iotdb.commons.client.async.AsyncPipeDataTransferServiceClient;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeSinkCriticalException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeSinkResourceException;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.resource.PipeResourceFailureType;
import org.apache.iotdb.db.pipe.agent.task.subtask.sink.PipeRealtimePriorityBlockingQueue;
import org.apache.iotdb.db.pipe.event.common.heartbeat.PipeHeartbeatEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.sink.client.IoTDBDataNodeAsyncClientManager;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.batch.PipeTransferBatchReqBuilder;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.handler.PipeTransferTsFileHandler;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.event.dml.insertion.TsFileInsertionEvent;
import org.apache.iotdb.pipe.api.exception.PipeConnectionException;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.apache.thrift.transport.TTransportException;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.io.File;
import java.io.FileNotFoundException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.SocketException;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;

public class IoTDBDataRegionAsyncSinkTest {

  private static class UnbatchedIoTDBDataRegionAsyncSink extends IoTDBDataRegionAsyncSink {

    private UnbatchedIoTDBDataRegionAsyncSink() {
      isTabletBatchModeEnabled = false;
    }
  }

  @Test
  public void testTsFileTransferWaitsForTsFileClose() throws Exception {
    final IoTDBDataRegionAsyncSink sink = new UnbatchedIoTDBDataRegionAsyncSink();
    final PipeTsFileInsertionEvent event = Mockito.mock(PipeTsFileInsertionEvent.class);
    Mockito.when(event.waitForTsFileClose()).thenReturn(true);

    try {
      sink.transfer(event);

      final InOrder inOrder = Mockito.inOrder(event);
      inOrder.verify(event).waitForTsFileClose();
      inOrder.verify(event).increaseReferenceCount(IoTDBDataRegionAsyncSink.class.getName());
    } finally {
      sink.close();
    }
  }

  @Test
  public void testEmptyTsFileIsSkippedAfterWaitingForClose() throws Exception {
    final IoTDBDataRegionAsyncSink sink = new UnbatchedIoTDBDataRegionAsyncSink();
    final PipeTsFileInsertionEvent event = Mockito.mock(PipeTsFileInsertionEvent.class);
    Mockito.when(event.waitForTsFileClose()).thenReturn(false);

    try {
      sink.transfer(event);

      Mockito.verify(event).waitForTsFileClose();
      Mockito.verify(event, Mockito.never()).increaseReferenceCount(Mockito.anyString());
    } finally {
      sink.close();
    }
  }

  @Test
  public void testEmptyTsFileRetryReleasesQueueReference() throws Exception {
    final IoTDBDataRegionAsyncSink sink = new UnbatchedIoTDBDataRegionAsyncSink();
    final PipeTsFileInsertionEvent event = Mockito.mock(PipeTsFileInsertionEvent.class);
    Mockito.when(event.waitForTsFileClose()).thenReturn(false);

    try {
      sink.addFailureEventToRetryQueue(event, null);
      Assert.assertEquals(1, sink.getRetryEventQueueSize());

      sink.transfer(Mockito.mock(Event.class));

      Assert.assertEquals(0, sink.getRetryEventQueueSize());
      Assert.assertEquals(0, sink.transferTsFileCounter.get());
      Mockito.verify(event, Mockito.times(1))
          .decreaseReferenceCount(IoTDBDataRegionAsyncSink.class.getName(), false);
    } finally {
      sink.clearRetryEventsReferenceCount();
      sink.close();
    }
  }

  @Test
  public void testInterruptedTsFileRetryRetainsEventAndRestoresInterrupt() throws Exception {
    final IoTDBDataRegionAsyncSink sink = new UnbatchedIoTDBDataRegionAsyncSink();
    final PipeTsFileInsertionEvent event = Mockito.mock(PipeTsFileInsertionEvent.class);
    Mockito.doThrow(new InterruptedException("wait interrupted")).when(event).waitForTsFileClose();

    try {
      sink.addFailureEventToRetryQueue(event, null);

      Assert.assertThrows(
          InterruptedException.class, () -> sink.transfer(Mockito.mock(Event.class)));

      Assert.assertTrue(Thread.currentThread().isInterrupted());
      Assert.assertEquals(1, sink.getRetryEventQueueSize());
      Assert.assertEquals(0, sink.transferTsFileCounter.get());
      Mockito.verify(event, Mockito.never())
          .decreaseReferenceCount(Mockito.anyString(), Mockito.anyBoolean());
    } finally {
      Thread.interrupted();
      sink.clearRetryEventsReferenceCount();
      sink.close();
    }
  }

  @Test
  public void testUnsupportedTsFileReleasesStartupReservation() throws Exception {
    final AtomicInteger counter = new AtomicInteger(0);
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue();
    queue.setOfferTsFileCounter(counter);
    queue.enableTsFileStartupReservation();

    final TsFileInsertionEvent event = Mockito.mock(TsFileInsertionEvent.class);
    Assert.assertTrue(queue.offer(event));
    Assert.assertSame(event, queue.directPoll());
    Assert.assertEquals(1, counter.get());

    final IoTDBDataRegionAsyncSink sink = new IoTDBDataRegionAsyncSink();
    sink.setTransferTsFileCounter(counter);
    sink.setTransferTsFileStartupReservationQueue(queue);
    final PipeTransferBatchReqBuilder tabletBatchBuilder =
        Mockito.mock(PipeTransferBatchReqBuilder.class);
    Mockito.when(tabletBatchBuilder.isEmpty()).thenReturn(true);
    final Field tabletBatchBuilderField =
        IoTDBDataRegionAsyncSink.class.getDeclaredField("tabletBatchBuilder");
    tabletBatchBuilderField.setAccessible(true);
    tabletBatchBuilderField.set(sink, tabletBatchBuilder);
    sink.transfer(event);

    Assert.assertEquals(0, counter.get());
  }

  @Test
  public void testTsFileStartupWakesBackpressuredQueueBeforeTransferCompletes() throws Exception {
    assertTsFileStartupWakesBackpressuredQueue(false, false);
  }

  @Test
  public void testRejectedTsFileStartupWakesBackpressuredQueue() throws Exception {
    assertTsFileStartupWakesBackpressuredQueue(true, false);
  }

  @Test
  public void testPreReservedTsFileStartupDoesNotIncrementCounterAgain() throws Exception {
    assertTsFileStartupWakesBackpressuredQueue(false, true);
  }

  private void assertTsFileStartupWakesBackpressuredQueue(
      final boolean rejectStartup, final boolean startupCountReserved) throws Exception {
    final long previousBlockingTimeMs =
        PipeConfig.getInstance().getPipeSubtaskExecutorPendingQueueMaxBlockingTimeMs();
    final int initialCounter =
        PipeConfig.getInstance().getPipeRealTimeQueueMaxWaitingTsFileSize() - 1;
    final AtomicInteger counter =
        new AtomicInteger(initialCounter + (startupCountReserved ? 1 : 0));
    final IoTDBDataRegionAsyncSink sink = new IoTDBDataRegionAsyncSink();
    sink.setTransferTsFileCounter(counter);
    // Also cover the default realtime-first queue with compaction disabled.
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue();
    queue.setOfferTsFileCounter(counter);
    final Event event = Mockito.mock(PipeTsFileInsertionEvent.class);
    Assert.assertTrue(queue.offer(event));

    final CountDownLatch startupEntered = new CountDownLatch(1);
    final CountDownLatch allowStartup = new CountDownLatch(1);
    final ExecutorService startupExecutor =
        rejectStartup ? Mockito.mock(ExecutorService.class) : Executors.newSingleThreadExecutor();
    final ExecutorService submittingExecutor = Executors.newSingleThreadExecutor();
    final IoTDBDataNodeAsyncClientManager clientManager =
        Mockito.mock(IoTDBDataNodeAsyncClientManager.class);
    final AsyncPipeDataTransferServiceClient client =
        Mockito.mock(AsyncPipeDataTransferServiceClient.class);
    final PipeTransferTsFileHandler handler = Mockito.mock(PipeTransferTsFileHandler.class);
    Mockito.when(clientManager.getExecutor()).thenReturn(startupExecutor);
    if (rejectStartup) {
      Mockito.doAnswer(
              invocation -> {
                startupEntered.countDown();
                Assert.assertTrue(allowStartup.await(5, TimeUnit.SECONDS));
                throw new RejectedExecutionException("startup rejected");
              })
          .when(startupExecutor)
          .execute(Mockito.any(Runnable.class));
    } else {
      Mockito.when(clientManager.borrowClient())
          .thenAnswer(
              invocation -> {
                startupEntered.countDown();
                Assert.assertTrue(allowStartup.await(5, TimeUnit.SECONDS));
                return client;
              });
    }
    final Field clientManagerField =
        IoTDBDataRegionAsyncSink.class.getDeclaredField("transferTsFileClientManager");
    clientManagerField.setAccessible(true);
    clientManagerField.set(sink, clientManager);
    final Method transfer =
        startupCountReserved
            ? IoTDBDataRegionAsyncSink.class.getDeclaredMethod(
                "transfer", PipeTransferTsFileHandler.class, boolean.class)
            : IoTDBDataRegionAsyncSink.class.getDeclaredMethod(
                "transfer", PipeTransferTsFileHandler.class);
    transfer.setAccessible(true);
    final FutureTask<Event> poll = new FutureTask<>(queue::waitedPoll);
    final Thread pollingThread = new Thread(poll);
    try {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSubtaskExecutorPendingQueueMaxBlockingTimeMs(10_000);
      final Future<?> submission =
          submittingExecutor.submit(
              () -> {
                if (startupCountReserved) {
                  transfer.invoke(sink, handler, true);
                } else {
                  transfer.invoke(sink, handler);
                }
                return null;
              });
      Assert.assertTrue(startupEntered.await(5, TimeUnit.SECONDS));
      Assert.assertEquals(initialCounter + 1, counter.get());
      pollingThread.start();
      await()
          .atMost(5, TimeUnit.SECONDS)
          .until(() -> pollingThread.getState() == Thread.State.TIMED_WAITING);

      allowStartup.countDown();
      Assert.assertSame(event, poll.get(1, TimeUnit.SECONDS));
      submission.get(1, TimeUnit.SECONDS);
      Assert.assertEquals(initialCounter, counter.get());
      if (rejectStartup) {
        Mockito.verify(handler).onError(Mockito.any(RejectedExecutionException.class));
      } else {
        Mockito.verify(handler).transfer(clientManager, client);
        // No completion callback has run: capacity tracks startup, not the file's lifecycle.
        Mockito.verify(handler, Mockito.never()).onComplete(Mockito.any());
      }
    } finally {
      allowStartup.countDown();
      pollingThread.interrupt();
      pollingThread.join(5_000);
      startupExecutor.shutdownNow();
      submittingExecutor.shutdownNow();
      if (!rejectStartup) {
        startupExecutor.awaitTermination(5, TimeUnit.SECONDS);
      }
      submittingExecutor.awaitTermination(5, TimeUnit.SECONDS);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSubtaskExecutorPendingQueueMaxBlockingTimeMs(previousBlockingTimeMs);
    }
  }

  @Test
  public void testRetryQueueFailureMessageIncludesRootCauseAndIsCleared() {
    final IoTDBDataRegionAsyncSink sink = new IoTDBDataRegionAsyncSink();
    final Event event = Mockito.mock(Event.class);

    sink.addFailureEventToRetryQueue(
        event,
        new PipeException(
            "sink transfer wrapper", new IllegalStateException("receiver rejected request")));

    Assert.assertEquals("receiver rejected request", sink.getLastRetryFailureMessage());
    Assert.assertTrue(
        IoTDBDataRegionAsyncSink.formatRetryQueueFailureMessage(
                1, 1, 0, sink.getLastRetryFailureMessage())
            .contains("receiver rejected request"));

    sink.clearRetryEventsReferenceCount();

    Assert.assertNull(sink.getLastRetryFailureMessage());
    Assert.assertFalse(
        IoTDBDataRegionAsyncSink.formatRetryQueueFailureMessage(
                0, 0, 0, sink.getLastRetryFailureMessage())
            .contains("receiver rejected request"));
  }

  @Test
  public void testRetryQueueFailureMessageKeepsRootCauseTypeWhenMessageIsMissing() {
    final IoTDBDataRegionAsyncSink sink = new IoTDBDataRegionAsyncSink();
    final Event event = Mockito.mock(Event.class);

    sink.addFailureEventToRetryQueue(
        event, new PipeException("sink transfer wrapper", new NullPointerException()));

    Assert.assertEquals("java.lang.NullPointerException", sink.getLastRetryFailureMessage());
  }

  @Test
  public void testConnectionResetIsRetainedAsResourceFailureInRetryQueue() throws Exception {
    final IoTDBDataRegionAsyncSink sink = new IoTDBDataRegionAsyncSink();
    final Event event = Mockito.mock(Event.class);
    final PipeConnectionException failure =
        new PipeConnectionException(
            "transfer failed", new TTransportException(new SocketException("Connection reset")));

    sink.addFailureEventToRetryQueue(event, failure);

    final Method getRetryQueueResourceFailureType =
        IoTDBDataRegionAsyncSink.class.getDeclaredMethod("getRetryQueueResourceFailureType");
    getRetryQueueResourceFailureType.setAccessible(true);
    Assert.assertEquals(
        PipeResourceFailureType.NETWORK_TIMEOUT, getRetryQueueResourceFailureType.invoke(sink));
    sink.clearRetryEventsReferenceCount();
  }

  @Test
  public void testForcedRetryQueueThresholdPreservesTransportResourceFailure() throws Exception {
    final CommonConfig config = CommonDescriptor.getInstance().getConfig();
    final int originalTabletQueueSize = config.getPipeAsyncSinkForcedRetryTabletEventQueueSize();
    final int originalTsFileQueueSize = config.getPipeAsyncSinkForcedRetryTsFileEventQueueSize();
    final int originalTotalQueueSize = config.getPipeAsyncSinkForcedRetryTotalEventQueueSize();
    final long originalRetryExecutionTimeMs =
        config.getPipeAsyncSinkMaxRetryExecutionTimeMsPerCall();
    final IoTDBDataRegionAsyncSink sink = new UnbatchedIoTDBDataRegionAsyncSink();
    try {
      config.setPipeAsyncSinkForcedRetryTabletEventQueueSize(2);
      config.setPipeAsyncSinkForcedRetryTsFileEventQueueSize(1);
      config.setPipeAsyncSinkForcedRetryTotalEventQueueSize(2);
      config.setPipeAsyncSinkMaxRetryExecutionTimeMsPerCall(100);

      final PipeRawTabletInsertionEvent blockedEvent =
          Mockito.mock(PipeRawTabletInsertionEvent.class);
      Mockito.when(blockedEvent.increaseReferenceCount(Mockito.anyString()))
          .thenAnswer(
              invocation -> {
                Thread.sleep(150);
                return false;
              });
      sink.addFailureEventToRetryQueue(blockedEvent, null);

      final PipeRawTabletInsertionEvent resourceFailureEvent =
          Mockito.mock(PipeRawTabletInsertionEvent.class);
      sink.addFailureEventToRetryQueue(resourceFailureEvent, null);

      final Field resourceFailureTypesField =
          IoTDBDataRegionAsyncSink.class.getDeclaredField("retryEvent2ResourceFailureType");
      resourceFailureTypesField.setAccessible(true);
      @SuppressWarnings("unchecked")
      final Map<Event, PipeResourceFailureType> resourceFailureTypes =
          (Map<Event, PipeResourceFailureType>) resourceFailureTypesField.get(sink);
      resourceFailureTypes.put(resourceFailureEvent, PipeResourceFailureType.NETWORK_TIMEOUT);

      final PipeRuntimeSinkResourceException failure =
          Assert.assertThrows(
              PipeRuntimeSinkResourceException.class,
              () -> sink.transfer(new PipeHeartbeatEvent(-1, false)));

      Assert.assertEquals(PipeResourceFailureType.NETWORK_TIMEOUT, failure.getFailureType());
      Assert.assertTrue(failure.isFailureRecorded());
    } finally {
      sink.clearRetryEventsReferenceCount();
      sink.close();
      config.setPipeAsyncSinkForcedRetryTabletEventQueueSize(originalTabletQueueSize);
      config.setPipeAsyncSinkForcedRetryTsFileEventQueueSize(originalTsFileQueueSize);
      config.setPipeAsyncSinkForcedRetryTotalEventQueueSize(originalTotalQueueSize);
      config.setPipeAsyncSinkMaxRetryExecutionTimeMsPerCall(originalRetryExecutionTimeMs);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testMissingTsFileRetryLimitKeepsEventQueuedAndStopsSink() throws Exception {
    final IoTDBDataRegionAsyncSink sink = new IoTDBDataRegionAsyncSink();
    final PipeTsFileInsertionEvent event = Mockito.mock(PipeTsFileInsertionEvent.class);
    final File missingTsFile = new File("missing-retry-limit.tsfile").getAbsoluteFile();
    Mockito.when(event.getTsFile()).thenReturn(missingTsFile);

    final Field retryLimitField =
        IoTDBDataRegionAsyncSink.class.getDeclaredField("MAX_FILE_NOT_FOUND_RETRY_TIMES");
    retryLimitField.setAccessible(true);
    final int retryLimit = retryLimitField.getInt(null);

    final Field retryTimesField =
        IoTDBDataRegionAsyncSink.class.getDeclaredField("missingFileRetryTimes");
    retryTimesField.setAccessible(true);
    ((Map<Event, Integer>) retryTimesField.get(sink)).put(event, retryLimit);

    try {
      sink.addFailureEventToRetryQueue(
          event, new FileNotFoundException(missingTsFile.getAbsolutePath()));

      Assert.assertEquals(1, sink.getRetryEventQueueSize());
      Assert.assertTrue(
          sink.getLastRetryFailureMessage().contains(missingTsFile.getAbsolutePath()));
      Assert.assertTrue(sink.getLastRetryFailureMessage().contains(String.valueOf(retryLimit)));
      Mockito.verify(event, Mockito.never())
          .clearReferenceCount(IoTDBDataRegionAsyncSink.class.getName());

      try {
        sink.transfer(Mockito.mock(Event.class));
        Assert.fail("The sink should stop transferring after the missing-file retry limit.");
      } catch (final PipeRuntimeSinkCriticalException e) {
        Assert.assertTrue(e.getMessage().contains(missingTsFile.getAbsolutePath()));
      }
    } finally {
      sink.clearRetryEventsReferenceCount();
    }

    Mockito.verify(event).clearReferenceCount(IoTDBDataRegionAsyncSink.class.getName());
  }
}
