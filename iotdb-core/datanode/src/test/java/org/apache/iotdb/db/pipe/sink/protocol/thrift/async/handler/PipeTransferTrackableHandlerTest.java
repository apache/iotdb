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

package org.apache.iotdb.db.pipe.sink.protocol.thrift.async.handler;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.async.AsyncPipeDataTransferServiceClient;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeSinkNonReportTimeConfigurableException;
import org.apache.iotdb.commons.pipe.agent.task.PipeTaskAgent;
import org.apache.iotdb.commons.pipe.sink.limiter.PipeEndPointRateLimiter;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.IoTDBSinkRequestVersion;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeRequestType;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferSliceReq;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.IoTDBDataRegionAsyncSink;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.apache.thrift.TException;
import org.apache.thrift.async.AsyncMethodCallback;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class PipeTransferTrackableHandlerTest {

  private final CommonConfig commonConfig = CommonDescriptor.getInstance().getConfig();

  private int originalRequestSliceThresholdBytes;
  private long originalRetryMaxDurationMs;
  private long originalRetryProbeIntervalMs;
  private long originalSinkSubtaskSleepIntervalInitMs;
  private long originalSinkSubtaskSleepIntervalMaxMs;

  @Before
  public void setUp() {
    originalRequestSliceThresholdBytes = commonConfig.getPipeSinkRequestSliceThresholdBytes();
    originalRetryMaxDurationMs = commonConfig.getPipeAsyncSinkRetryMaxDurationMs();
    originalRetryProbeIntervalMs = commonConfig.getPipeAsyncSinkRetryProbeIntervalMs();
    originalSinkSubtaskSleepIntervalInitMs = commonConfig.getPipeSinkSubtaskSleepIntervalInitMs();
    originalSinkSubtaskSleepIntervalMaxMs = commonConfig.getPipeSinkSubtaskSleepIntervalMaxMs();
    commonConfig.setPipeSinkRequestSliceThresholdBytes(4);
  }

  @After
  public void tearDown() {
    commonConfig.setPipeSinkRequestSliceThresholdBytes(originalRequestSliceThresholdBytes);
    commonConfig.setPipeAsyncSinkRetryMaxDurationMs(originalRetryMaxDurationMs);
    commonConfig.setPipeAsyncSinkRetryProbeIntervalMs(originalRetryProbeIntervalMs);
    commonConfig.setPipeSinkSubtaskSleepIntervalInitMs(originalSinkSubtaskSleepIntervalInitMs);
    commonConfig.setPipeSinkSubtaskSleepIntervalMaxMs(originalSinkSubtaskSleepIntervalMaxMs);
  }

  @Test
  public void testLargeRequestWillBeSlicedForAsyncTransfer() throws Exception {
    final IoTDBDataRegionAsyncSink sink = Mockito.mock(IoTDBDataRegionAsyncSink.class);
    final AsyncPipeDataTransferServiceClient client =
        Mockito.mock(AsyncPipeDataTransferServiceClient.class);
    Mockito.when(client.shouldReturnSelf()).thenReturn(true);

    final List<TPipeTransferReq> transferredRequests = new ArrayList<>();
    Mockito.doAnswer(
            invocation -> {
              final TPipeTransferReq req = invocation.getArgument(0);
              final AsyncMethodCallback<TPipeTransferResp> callback = invocation.getArgument(1);
              transferredRequests.add(req);
              callback.onComplete(successResp());
              return null;
            })
        .when(client)
        .pipeTransfer(Mockito.any(TPipeTransferReq.class), Mockito.any());

    final TestPipeTransferTrackableHandler handler = new TestPipeTransferTrackableHandler(sink);
    final TPipeTransferReq originalReq = createReq(10);

    handler.transfer(client, originalReq);

    Assert.assertEquals(3, transferredRequests.size());
    Assert.assertEquals(1, handler.completeCount);
    Assert.assertEquals(0, handler.errorCount);

    final PipeTransferSliceReq firstSlice =
        PipeTransferSliceReq.fromTPipeTransferReq(transferredRequests.get(0));
    final PipeTransferSliceReq secondSlice =
        PipeTransferSliceReq.fromTPipeTransferReq(transferredRequests.get(1));
    final PipeTransferSliceReq thirdSlice =
        PipeTransferSliceReq.fromTPipeTransferReq(transferredRequests.get(2));

    Assert.assertEquals(
        PipeRequestType.TRANSFER_SLICE.getType(), transferredRequests.get(0).getType());
    Assert.assertEquals(firstSlice.getOrderId(), secondSlice.getOrderId());
    Assert.assertEquals(firstSlice.getOrderId(), thirdSlice.getOrderId());
    Assert.assertEquals(originalReq.getType(), firstSlice.getOriginReqType());
    Assert.assertEquals(10, firstSlice.getOriginBodySize());
    Assert.assertEquals(3, firstSlice.getSliceCount());
    Assert.assertEquals(0, firstSlice.getSliceIndex());
    Assert.assertEquals(1, secondSlice.getSliceIndex());
    Assert.assertEquals(2, thirdSlice.getSliceIndex());
    Assert.assertEquals(4, firstSlice.getSliceBody().length);
    Assert.assertEquals(4, secondSlice.getSliceBody().length);
    Assert.assertEquals(2, thirdSlice.getSliceBody().length);

    final ArgumentCaptor<Boolean> shouldReturnSelfCaptor = ArgumentCaptor.forClass(Boolean.class);
    Mockito.verify(client, Mockito.times(3)).setShouldReturnSelf(shouldReturnSelfCaptor.capture());
    Assert.assertEquals(Arrays.asList(false, false, true), shouldReturnSelfCaptor.getAllValues());
  }

  @Test
  public void testLargeRequestFallsBackToWholeRequestWhenSliceTransferFails() throws Exception {
    final IoTDBDataRegionAsyncSink sink = Mockito.mock(IoTDBDataRegionAsyncSink.class);
    final AsyncPipeDataTransferServiceClient client =
        Mockito.mock(AsyncPipeDataTransferServiceClient.class);
    Mockito.when(client.shouldReturnSelf()).thenReturn(true);

    final List<TPipeTransferReq> transferredRequests = new ArrayList<>();
    Mockito.doAnswer(
            invocation -> {
              final TPipeTransferReq req = invocation.getArgument(0);
              final AsyncMethodCallback<TPipeTransferResp> callback = invocation.getArgument(1);
              transferredRequests.add(req);
              if (req.getType() == PipeRequestType.TRANSFER_SLICE.getType()) {
                callback.onComplete(failedResp());
              } else {
                callback.onComplete(successResp());
              }
              return null;
            })
        .when(client)
        .pipeTransfer(Mockito.any(TPipeTransferReq.class), Mockito.any());

    final TestPipeTransferTrackableHandler handler = new TestPipeTransferTrackableHandler(sink);
    final TPipeTransferReq originalReq = createReq(10);

    handler.transfer(client, originalReq);

    Assert.assertEquals(2, transferredRequests.size());
    Assert.assertEquals(
        PipeRequestType.TRANSFER_SLICE.getType(), transferredRequests.get(0).getType());
    Assert.assertEquals(originalReq.getType(), transferredRequests.get(1).getType());
    Assert.assertEquals(originalReq.getVersion(), transferredRequests.get(1).getVersion());
    Assert.assertArrayEquals(originalReq.getBody(), transferredRequests.get(1).getBody());
    Assert.assertEquals(1, handler.completeCount);
    Assert.assertEquals(0, handler.errorCount);
  }

  @Test
  public void testDroppedPipeDuringWholeRequestFallbackDoesNotTransfer() throws Exception {
    commonConfig.setPipeSinkRequestSliceThresholdBytes(4);
    final IoTDBDataRegionAsyncSink sink = Mockito.mock(IoTDBDataRegionAsyncSink.class);
    final AsyncPipeDataTransferServiceClient client =
        Mockito.mock(AsyncPipeDataTransferServiceClient.class);
    final AtomicBoolean pipeAlive = new AtomicBoolean(true);
    Mockito.when(client.shouldReturnSelf()).thenReturn(true);
    Mockito.when(client.getBorrowId()).thenReturn(17L);

    final List<TPipeTransferReq> transferredRequests = new ArrayList<>();
    Mockito.doAnswer(
            invocation -> {
              final TPipeTransferReq req = invocation.getArgument(0);
              final AsyncMethodCallback<TPipeTransferResp> callback = invocation.getArgument(1);
              transferredRequests.add(req);
              pipeAlive.set(false);
              callback.onComplete(failedResp());
              return null;
            })
        .when(client)
        .pipeTransfer(Mockito.any(TPipeTransferReq.class), Mockito.any());

    final TestPipeTransferTrackableHandler handler =
        new TestPipeTransferTrackableHandler(sink) {
          @Override
          protected boolean arePipeGenerationsAlive() {
            return pipeAlive.get();
          }
        };

    handler.transfer(client, createReq(10));

    Assert.assertEquals(1, transferredRequests.size());
    Assert.assertEquals(
        PipeRequestType.TRANSFER_SLICE.getType(), transferredRequests.get(0).getType());
    Mockito.verify(client).returnSelf(Mockito.eq(17L), any());
    Mockito.verify(sink).eliminateHandler(handler, false);
  }

  @Test
  public void testTransferWaitsForReceiverBackoffAndRecordsStatus() throws Exception {
    final IoTDBDataRegionAsyncSink sink = Mockito.mock(IoTDBDataRegionAsyncSink.class);
    final AsyncPipeDataTransferServiceClient client =
        Mockito.mock(AsyncPipeDataTransferServiceClient.class);
    final TEndPoint endPoint = new TEndPoint("127.0.0.1", 6667);
    final TSStatus status =
        new TSStatus()
            .setCode(TSStatusCode.PIPE_RECEIVER_TEMPORARY_UNAVAILABLE_EXCEPTION.getStatusCode());

    Mockito.when(client.getEndPoint()).thenReturn(endPoint);
    Mockito.doAnswer(
            invocation -> {
              final AsyncMethodCallback<TPipeTransferResp> callback = invocation.getArgument(1);
              callback.onComplete(resp(status));
              return null;
            })
        .when(client)
        .pipeTransfer(Mockito.any(TPipeTransferReq.class), Mockito.any());

    final TestPipeTransferTrackableHandler handler = new TestPipeTransferTrackableHandler(sink);

    handler.transfer(client, createReq(1));

    final InOrder inOrder = Mockito.inOrder(sink, client);
    inOrder.verify(sink).waitIfReceiverRetryIsBackedOff(endPoint);
    inOrder.verify(client).pipeTransfer(Mockito.any(TPipeTransferReq.class), Mockito.any());
    Mockito.verify(sink).recordReceiverStatus(endPoint, status);
  }

  @Test
  public void testDroppedPipeDuringReceiverBackoffDoesNotTransfer() throws Exception {
    final IoTDBDataRegionAsyncSink sink = Mockito.mock(IoTDBDataRegionAsyncSink.class);
    final AsyncPipeDataTransferServiceClient client =
        Mockito.mock(AsyncPipeDataTransferServiceClient.class);
    final TEndPoint endPoint = new TEndPoint("127.0.0.1", 6667);
    final AtomicBoolean pipeAlive = new AtomicBoolean(true);
    Mockito.when(client.getEndPoint()).thenReturn(endPoint);
    Mockito.when(client.getBorrowId()).thenReturn(17L);
    Mockito.doAnswer(
            invocation -> {
              pipeAlive.set(false);
              return null;
            })
        .when(sink)
        .waitIfReceiverRetryIsBackedOff(endPoint);

    final TestPipeTransferTrackableHandler handler =
        new TestPipeTransferTrackableHandler(sink) {
          @Override
          protected boolean arePipeGenerationsAlive() {
            return pipeAlive.get();
          }
        };

    handler.transfer(client, createReq(1));

    Mockito.verify(client, Mockito.never())
        .pipeTransfer(Mockito.any(TPipeTransferReq.class), Mockito.any());
    Mockito.verify(client).returnSelf(Mockito.eq(17L), any());
    Mockito.verify(sink).eliminateHandler(handler, false);
  }

  @Test
  public void testClientIsReturnedWhenReceiverProbeIsDelayed() throws Exception {
    final IoTDBDataRegionAsyncSink sink = Mockito.mock(IoTDBDataRegionAsyncSink.class);
    final AsyncPipeDataTransferServiceClient client =
        Mockito.mock(AsyncPipeDataTransferServiceClient.class);
    final TEndPoint endPoint = new TEndPoint("127.0.0.1", 6667);
    final PipeRuntimeSinkNonReportTimeConfigurableException exception =
        new PipeRuntimeSinkNonReportTimeConfigurableException("probe delayed", Long.MAX_VALUE);
    Mockito.when(client.getEndPoint()).thenReturn(endPoint);
    Mockito.doThrow(exception).when(sink).waitIfReceiverRetryIsBackedOff(endPoint);

    final TestPipeTransferTrackableHandler handler = new TestPipeTransferTrackableHandler(sink);

    handler.transfer(client, createReq(1));
    Assert.assertEquals(1, handler.errorCount);
    Mockito.verify(client).setShouldReturnSelf(true);
    Mockito.verify(client).returnSelf(Mockito.anyLong(), Mockito.any());
    Mockito.verify(client, Mockito.never())
        .pipeTransfer(Mockito.any(TPipeTransferReq.class), Mockito.any());
  }

  @Test
  public void testClosingHandlerDoesNotCancelClientBorrowedByNewHandler() throws Exception {
    final IoTDBDataRegionAsyncSink sink = Mockito.mock(IoTDBDataRegionAsyncSink.class);
    final AsyncPipeDataTransferServiceClient client =
        Mockito.mock(AsyncPipeDataTransferServiceClient.class);
    Mockito.when(client.getBorrowId()).thenReturn(1L, 2L);
    final TestPipeTransferTrackableHandler droppedHandler =
        new TestPipeTransferTrackableHandler(sink);
    final TestPipeTransferTrackableHandler replacementHandler =
        new TestPipeTransferTrackableHandler(sink);

    droppedHandler.bindClient(client);
    replacementHandler.bindClient(client);
    droppedHandler.closeClient();

    Mockito.verify(client).cancelBorrow(1L);
    Mockito.verify(client, Mockito.never()).cancelBorrow(2L);
  }

  @Test
  public void testTerminalCallbacksAreIdempotent() {
    final IoTDBDataRegionAsyncSink sink = Mockito.mock(IoTDBDataRegionAsyncSink.class);
    final TestPipeTransferTrackableHandler completeHandler =
        new TestPipeTransferTrackableHandler(sink);

    completeHandler.onComplete(successResp());
    completeHandler.onComplete(successResp());

    Assert.assertEquals(1, completeHandler.completeCount);
    Mockito.verify(sink, Mockito.times(1)).eliminateHandler(completeHandler, false);

    final TestPipeTransferTrackableHandler errorHandler =
        new TestPipeTransferTrackableHandler(sink);
    errorHandler.onError(new PipeException("first"));
    errorHandler.onError(new PipeException("second"));

    Assert.assertEquals(1, errorHandler.errorCount);
    Mockito.verify(sink, Mockito.times(1)).eliminateHandler(errorHandler, false);
  }

  @Test
  public void testCompletionFailureReachesErrorCallback() throws Exception {
    commonConfig.setPipeSinkRequestSliceThresholdBytes(1024);
    final IoTDBDataRegionAsyncSink sink = Mockito.mock(IoTDBDataRegionAsyncSink.class);
    final AsyncPipeDataTransferServiceClient client =
        Mockito.mock(AsyncPipeDataTransferServiceClient.class);
    final TEndPoint endPoint = new TEndPoint("127.0.0.1", 6667);
    final PipeException exception = new PipeException("recording receiver status failed");
    Mockito.when(client.getEndPoint()).thenReturn(endPoint);
    Mockito.doThrow(exception)
        .when(sink)
        .recordReceiverStatus(Mockito.eq(endPoint), Mockito.any(TSStatus.class));
    Mockito.doAnswer(
            invocation -> {
              final AsyncMethodCallback<TPipeTransferResp> callback = invocation.getArgument(1);
              // TAsyncMethodCall reports exceptions from onComplete through onError.
              try {
                callback.onComplete(successResp());
              } catch (final Exception e) {
                callback.onError(e);
              }
              return null;
            })
        .when(client)
        .pipeTransfer(Mockito.any(TPipeTransferReq.class), Mockito.any());

    final TestPipeTransferTrackableHandler handler = new TestPipeTransferTrackableHandler(sink);
    handler.transfer(client, createReq(1));

    Assert.assertEquals(0, handler.completeCount);
    Assert.assertEquals(1, handler.errorCount);
    Mockito.verify(sink).eliminateHandler(handler, false);
  }

  @Test
  public void testSinkCloseDoesNotDeadlockWithHandlerCallback() throws Exception {
    final CloseAwareAsyncSink sink = new CloseAwareAsyncSink();
    final CountDownLatch callbackEntered = new CountDownLatch(1);
    final CountDownLatch allowCallbackToFinish = new CountDownLatch(1);
    final PipeTransferTrackableHandler handler =
        new PipeTransferTrackableHandler(sink) {
          @Override
          protected boolean onCompleteInternal(final TPipeTransferResp response) {
            callbackEntered.countDown();
            try {
              allowCallbackToFinish.await();
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
              return false;
            }
            return true;
          }

          @Override
          protected void onErrorInternal(final Exception exception) {
            // No-op.
          }

          @Override
          protected void doTransfer(
              final AsyncPipeDataTransferServiceClient client, final TPipeTransferReq req) {
            // No-op.
          }

          @Override
          public void clearEventsReferenceCount() {
            // No-op.
          }
        };
    sink.trackHandler(handler);

    final Thread callbackThread =
        new Thread(() -> handler.onComplete(successResp()), "pipe-handler-callback");
    callbackThread.setDaemon(true);
    final Thread closeThread = new Thread(sink::close, "pipe-sink-close");
    closeThread.setDaemon(true);

    try {
      callbackThread.start();
      Assert.assertTrue(callbackEntered.await(30, TimeUnit.SECONDS));
      closeThread.start();
      Assert.assertTrue(sink.closeEliminationStarted.await(30, TimeUnit.SECONDS));

      allowCallbackToFinish.countDown();
      callbackThread.join(TimeUnit.SECONDS.toMillis(30));
      closeThread.join(TimeUnit.SECONDS.toMillis(30));
      Assert.assertFalse(callbackThread.isAlive());
      Assert.assertFalse(closeThread.isAlive());
      Assert.assertTrue(sink.isClosed());
    } finally {
      allowCallbackToFinish.countDown();
      callbackThread.interrupt();
      closeThread.interrupt();
      callbackThread.join(TimeUnit.SECONDS.toMillis(30));
      closeThread.join(TimeUnit.SECONDS.toMillis(30));
    }
  }

  @Test
  public void testReceiverRetriesAreSerializedForAnyFailureStatus() {
    commonConfig.setPipeSinkSubtaskSleepIntervalInitMs(40);
    commonConfig.setPipeSinkSubtaskSleepIntervalMaxMs(40);
    commonConfig.setPipeAsyncSinkRetryMaxDurationMs(5000);

    final IoTDBDataRegionAsyncSink sink = new IoTDBDataRegionAsyncSink();
    final TEndPoint endPoint = new TEndPoint("127.0.0.1", 6667);
    sink.recordReceiverStatus(
        endPoint, new TSStatus().setCode(TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode()));

    final long startTimeInMs = System.currentTimeMillis();
    sink.waitIfReceiverRetryIsBackedOff(endPoint);
    sink.waitIfReceiverRetryIsBackedOff(endPoint);

    Assert.assertTrue(System.currentTimeMillis() - startTimeInMs >= 60);
  }

  @Test
  public void testReceiverRetryFallsBackToSingleProbeAfterMaxDuration() {
    commonConfig.setPipeAsyncSinkRetryMaxDurationMs(0);
    commonConfig.setPipeAsyncSinkRetryProbeIntervalMs(1000);

    final IoTDBDataRegionAsyncSink sink = new IoTDBDataRegionAsyncSink();
    final TEndPoint endPoint = new TEndPoint("127.0.0.1", 6667);
    sink.recordReceiverStatus(endPoint, temporarilyUnavailableStatus());

    sink.waitIfReceiverRetryIsBackedOff(endPoint);
    Assert.assertThrows(
        PipeRuntimeSinkNonReportTimeConfigurableException.class,
        () -> sink.waitIfReceiverRetryIsBackedOff(endPoint));
    Assert.assertTrue(sink.peekSchedulingDelayMs() > 0);

    sink.recordReceiverStatus(
        endPoint, new TSStatus().setCode(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    sink.waitIfReceiverRetryIsBackedOff(endPoint);
  }

  @Test
  public void testDroppedRateLimitedTransferReleasesHandlerAndClient() throws Exception {
    final IoTDBDataRegionAsyncSink sink = new IoTDBDataRegionAsyncSink();
    final String pipeName = "droppedPipe";
    final long creationTime = 1L;
    final Tablet tablet =
        new Tablet("root.test.d1", List.of(new MeasurementSchema("s1", TSDataType.INT32)), 1);
    tablet.addTimestamp(0, 1L);
    tablet.addValue("s1", 0, 1);
    final PipeRawTabletInsertionEvent event =
        new PipeRawTabletInsertionEvent(
            false,
            "root.test",
            null,
            "root.test",
            tablet,
            false,
            pipeName,
            creationTime,
            null,
            null,
            false);
    final AsyncPipeDataTransferServiceClient client =
        mock(AsyncPipeDataTransferServiceClient.class);
    when(client.getEndPoint()).thenReturn(new TEndPoint("127.0.0.1", 6667));
    when(client.getBorrowId()).thenReturn(17L);
    final PipeTaskAgent taskAgent = mock(PipeTaskAgent.class);
    when(taskAgent.isPipeAlive(pipeName, creationTime)).thenReturn(false);
    final Field taskAgentField = PipeEndPointRateLimiter.class.getDeclaredField("taskAgent");
    taskAgentField.setAccessible(true);
    final PipeTaskAgent originalTaskAgent = (PipeTaskAgent) taskAgentField.get(null);
    final PipeTransferTabletRawEventHandler handler =
        new PipeTransferTabletRawEventHandler(event, createReq(1), sink);
    final String holder = getClass().getName();

    PipeEndPointRateLimiter.setTaskAgent(taskAgent);
    try {
      Assert.assertTrue(event.increaseReferenceCount(holder));
      handler.transfer(client);

      Assert.assertFalse(sink.hasPendingHandlers());
      Assert.assertTrue(event.isReleased());
      verify(client).setShouldReturnSelf(true);
      verify(client).returnSelf(Mockito.eq(17L), any());
      Mockito.verify(client, Mockito.never())
          .pipeTransfer(Mockito.any(TPipeTransferReq.class), Mockito.any());
    } finally {
      PipeEndPointRateLimiter.setTaskAgent(originalTaskAgent);
      event.clearReferenceCount(holder);
    }
  }

  private static TSStatus temporarilyUnavailableStatus() {
    return new TSStatus()
        .setCode(TSStatusCode.PIPE_RECEIVER_TEMPORARY_UNAVAILABLE_EXCEPTION.getStatusCode());
  }

  private static TPipeTransferReq createReq(final int bodySize) {
    final byte[] body = new byte[bodySize];
    for (int i = 0; i < body.length; ++i) {
      body[i] = (byte) i;
    }

    final TPipeTransferReq req = new TPipeTransferReq();
    req.version = IoTDBSinkRequestVersion.VERSION_1.getVersion();
    req.type = (short) 123;
    req.body = ByteBuffer.wrap(body);
    return req;
  }

  private static TPipeTransferResp successResp() {
    return resp(new TSStatus().setCode(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
  }

  private static TPipeTransferResp resp(final TSStatus status) {
    final TPipeTransferResp resp = new TPipeTransferResp();
    resp.setStatus(status);
    return resp;
  }

  private static TPipeTransferResp failedResp() {
    final TPipeTransferResp resp = new TPipeTransferResp();
    resp.setStatus(
        new TSStatus().setCode(TSStatusCode.PIPE_TRANSFER_SLICE_OUT_OF_ORDER.getStatusCode()));
    return resp;
  }

  private static class TestPipeTransferTrackableHandler extends PipeTransferTrackableHandler {

    private int completeCount;
    private int errorCount;

    private TestPipeTransferTrackableHandler(final IoTDBDataRegionAsyncSink sink) {
      super(sink);
    }

    private void transfer(
        final AsyncPipeDataTransferServiceClient client, final TPipeTransferReq req)
        throws TException {
      tryTransfer(client, req);
    }

    @Override
    protected boolean onCompleteInternal(final TPipeTransferResp response) {
      completeCount++;
      return true;
    }

    @Override
    protected void onErrorInternal(final Exception exception) {
      errorCount++;
    }

    @Override
    protected void doTransfer(
        final AsyncPipeDataTransferServiceClient client, final TPipeTransferReq req)
        throws TException {
      transferWithOptionalRequestSlicing(client, req);
    }

    @Override
    public void clearEventsReferenceCount() {
      // Do nothing
    }
  }

  private static class CloseAwareAsyncSink extends IoTDBDataRegionAsyncSink {
    private final CountDownLatch closeEliminationStarted = new CountDownLatch(1);
    private volatile Thread closeThread;

    @Override
    public void close() {
      closeThread = Thread.currentThread();
      super.close();
    }

    @Override
    public void eliminateHandler(
        final PipeTransferTrackableHandler handler, final boolean closeClient) {
      if (Thread.currentThread() == closeThread) {
        closeEliminationStarted.countDown();
      }
      super.eliminateHandler(handler, closeClient);
    }
  }
}
