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

package org.apache.iotdb.commons.pipe.sink.protocol;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.commons.pipe.agent.task.PipeTaskAgent;
import org.apache.iotdb.commons.pipe.sink.limiter.PipeEndPointRateLimiter;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;

import org.apache.tsfile.utils.Pair;
import org.junit.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongPredicate;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class IoTDBSinkRateLimiterTest {

  @Test
  public void testRegionTaskDiscardKeepsPipeWideRateLimiter() throws Exception {
    final String pipeName = "rate_limiter_lifecycle_test";
    final long creationTime = System.nanoTime();
    final Pair<String, Long> pipeKey = new Pair<>(pipeName, creationTime);
    final Map<Pair<String, Long>, PipeEndPointRateLimiter> limiters = getRateLimiterMap();
    final PipeEndPointRateLimiter limiter = mock(PipeEndPointRateLimiter.class);
    final IoTDBSink sink = mock(IoTDBSink.class, CALLS_REAL_METHODS);
    limiters.put(pipeKey, limiter);

    try {
      sink.discardEventsOfPipe(pipeName, creationTime, 1);

      assertSame(limiter, limiters.get(pipeKey));

      IoTDBSink.clearPipeRateLimiter(pipeName, creationTime);

      assertFalse(limiters.containsKey(pipeKey));
    } finally {
      IoTDBSink.clearPipeRateLimiter(pipeName, creationTime);
    }
  }

  @Test
  public void testLateTransferDoesNotRecreateRateLimiterAfterDrop() throws Exception {
    final String pipeName = "late_rate_limiter_lifecycle_test";
    final long creationTime = System.nanoTime();
    final Pair<String, Long> pipeKey = new Pair<>(pipeName, creationTime);
    final Map<Pair<String, Long>, PipeEndPointRateLimiter> limiters = getRateLimiterMap();
    final IoTDBSink sink = mock(IoTDBSink.class, CALLS_REAL_METHODS);
    final PipeTaskAgent taskAgent = mock(PipeTaskAgent.class);
    when(taskAgent.isPipeAlive(pipeName, creationTime)).thenReturn(false);

    final Field taskAgentField = PipeEndPointRateLimiter.class.getDeclaredField("taskAgent");
    taskAgentField.setAccessible(true);
    final PipeTaskAgent originalTaskAgent = (PipeTaskAgent) taskAgentField.get(null);
    final Field rateLimitField =
        IoTDBSink.class.getDeclaredField("endPointRateLimitBytesPerSecond");
    rateLimitField.setAccessible(true);
    rateLimitField.setDouble(sink, 1.0);

    PipeEndPointRateLimiter.setTaskAgent(taskAgent);
    try {
      sink.rateLimitIfNeeded(pipeName, creationTime, new TEndPoint("localhost", 1), 0);

      assertFalse(limiters.containsKey(pipeKey));
    } finally {
      IoTDBSink.clearPipeRateLimiter(pipeName, creationTime);
      PipeEndPointRateLimiter.setTaskAgent(originalTaskAgent);
    }
  }

  @Test
  public void testRateLimitedTransferDetectsPipeDropBeforeSending() throws Exception {
    final String pipeName = "rate_limiter_transfer_after_drop_test";
    final long creationTime = System.nanoTime();
    final Pair<String, Long> pipeKey = new Pair<>(pipeName, creationTime);
    final TEndPoint endPoint = new TEndPoint("localhost", 1);
    final Map<Pair<String, Long>, PipeEndPointRateLimiter> limiters = getRateLimiterMap();
    final PipeEndPointRateLimiter limiter = mock(PipeEndPointRateLimiter.class);
    final IoTDBSink sink = mock(IoTDBSink.class, CALLS_REAL_METHODS);
    final PipeTaskAgent taskAgent = mock(PipeTaskAgent.class);
    final AtomicBoolean pipeAlive = new AtomicBoolean(true);
    when(taskAgent.isPipeAlive(pipeName, creationTime)).thenAnswer(invocation -> pipeAlive.get());
    doAnswer(
            invocation -> {
              pipeAlive.set(false);
              return null;
            })
        .when(limiter)
        .acquire(endPoint, 0);

    final Field taskAgentField = PipeEndPointRateLimiter.class.getDeclaredField("taskAgent");
    taskAgentField.setAccessible(true);
    final PipeTaskAgent originalTaskAgent = (PipeTaskAgent) taskAgentField.get(null);
    final Field rateLimitField =
        IoTDBSink.class.getDeclaredField("endPointRateLimitBytesPerSecond");
    rateLimitField.setAccessible(true);
    rateLimitField.setDouble(sink, 1.0);

    limiters.put(pipeKey, limiter);
    PipeEndPointRateLimiter.setTaskAgent(taskAgent);
    try {
      assertFalse(sink.rateLimitIfNeededAndCheckPipeAlive(pipeName, creationTime, endPoint, 0));
      verify(limiter).acquire(endPoint, 0);
    } finally {
      IoTDBSink.clearPipeRateLimiter(pipeName, creationTime);
      PipeEndPointRateLimiter.setTaskAgent(originalTaskAgent);
    }
  }

  @Test
  public void testAirGapTransferDoesNotSendAfterPipeDropsDuringRateLimit() throws Exception {
    final String pipeName = "air_gap_rate_limiter_transfer_after_drop_test";
    final long creationTime = System.nanoTime();
    final Pair<String, Long> pipeKey = new Pair<>(pipeName, creationTime);
    final TEndPoint endPoint = new TEndPoint("localhost", 1);
    final Map<Pair<String, Long>, PipeEndPointRateLimiter> limiters = getRateLimiterMap();
    final PipeEndPointRateLimiter limiter = mock(PipeEndPointRateLimiter.class);
    final PipeTaskAgent taskAgent = mock(PipeTaskAgent.class);
    final AtomicBoolean pipeAlive = new AtomicBoolean(true);
    when(taskAgent.isPipeAlive(pipeName, creationTime)).thenAnswer(invocation -> pipeAlive.get());
    doAnswer(
            invocation -> {
              pipeAlive.set(false);
              return null;
            })
        .when(limiter)
        .acquire(endPoint, 1);

    final Field taskAgentField = PipeEndPointRateLimiter.class.getDeclaredField("taskAgent");
    taskAgentField.setAccessible(true);
    final PipeTaskAgent originalTaskAgent = (PipeTaskAgent) taskAgentField.get(null);
    final Field rateLimitField =
        IoTDBSink.class.getDeclaredField("endPointRateLimitBytesPerSecond");
    rateLimitField.setAccessible(true);
    final IoTDBAirGapSinkTestSink sink = new IoTDBAirGapSinkTestSink();
    final double originalRateLimit = rateLimitField.getDouble(sink);
    rateLimitField.setDouble(sink, 1.0);

    limiters.put(pipeKey, limiter);
    PipeEndPointRateLimiter.setTaskAgent(taskAgent);
    try {
      assertTrue(sink.sendPipeRequest(pipeName, creationTime));
      assertFalse(sink.sentRequest);
      verify(limiter).acquire(endPoint, 1);
    } finally {
      rateLimitField.setDouble(sink, originalRateLimit);
      IoTDBSink.clearPipeRateLimiter(pipeName, creationTime);
      PipeEndPointRateLimiter.setTaskAgent(originalTaskAgent);
    }
  }

  @Test
  public void testAirGapTransferDiscardsDroppedPipeBeforeCheckingSocket() throws Exception {
    final String pipeName = "air_gap_dropped_pipe_before_socket_check_test";
    final long creationTime = System.nanoTime();
    final PipeTaskAgent taskAgent = mock(PipeTaskAgent.class);
    when(taskAgent.isPipeAlive(pipeName, creationTime)).thenReturn(false);

    final Field taskAgentField = PipeEndPointRateLimiter.class.getDeclaredField("taskAgent");
    taskAgentField.setAccessible(true);
    final PipeTaskAgent originalTaskAgent = (PipeTaskAgent) taskAgentField.get(null);
    PipeEndPointRateLimiter.setTaskAgent(taskAgent);
    try {
      assertTrue(new IoTDBAirGapSinkTestSink(true).sendPipeRequest(pipeName, creationTime));
    } finally {
      PipeEndPointRateLimiter.setTaskAgent(originalTaskAgent);
    }
  }

  @Test
  public void testAirGapAbortClosesActiveSocketAndUnblocksTransfer() throws Exception {
    final IoTDBAirGapSinkTestSink sink = new IoTDBAirGapSinkTestSink();
    final ExecutorService executor =
        Executors.newSingleThreadExecutor(
            runnable -> {
              final Thread thread = new Thread(runnable, "air-gap-sink-abort-test");
              thread.setDaemon(true);
              return thread;
            });

    try (ServerSocket serverSocket = new ServerSocket(0)) {
      final IoTDBAirGapSink.AirGapSocket socket =
          new IoTDBAirGapSink.AirGapSocket("127.0.0.1", serverSocket.getLocalPort());
      socket.connect(new InetSocketAddress("127.0.0.1", serverSocket.getLocalPort()), 1000);
      try (Socket ignored = serverSocket.accept()) {
        sink.addSocket(socket);
        final Future<Boolean> transferFuture =
            executor.submit(() -> sink.blockOnSocketResponse(socket));

        assertTrue(sink.readStarted.await(1, TimeUnit.SECONDS));
        sink.abortTransfers();

        assertFalse(transferFuture.get(1, TimeUnit.SECONDS));
        assertTrue(socket.isClosed());
      }
    } finally {
      executor.shutdownNow();
      executor.awaitTermination(1, TimeUnit.SECONDS);
    }
  }

  @Test
  public void testClearingOldPipeGenerationKeepsReplacementRateLimiter() throws Exception {
    final String pipeName = "same_name_rate_limiter_lifecycle_test";
    final long oldCreationTime = System.nanoTime();
    final long newCreationTime = oldCreationTime + 1;
    final Pair<String, Long> oldPipeKey = new Pair<>(pipeName, oldCreationTime);
    final Pair<String, Long> newPipeKey = new Pair<>(pipeName, newCreationTime);
    final Map<Pair<String, Long>, PipeEndPointRateLimiter> limiters = getRateLimiterMap();
    final PipeEndPointRateLimiter oldLimiter = mock(PipeEndPointRateLimiter.class);
    final PipeEndPointRateLimiter newLimiter = mock(PipeEndPointRateLimiter.class);
    limiters.put(oldPipeKey, oldLimiter);
    limiters.put(newPipeKey, newLimiter);
    try {
      IoTDBSink.clearPipeRateLimiter(pipeName, oldCreationTime);

      assertFalse(limiters.containsKey(oldPipeKey));
      assertSame(newLimiter, limiters.get(newPipeKey));
    } finally {
      IoTDBSink.clearPipeRateLimiter(pipeName, oldCreationTime);
      IoTDBSink.clearPipeRateLimiter(pipeName, newCreationTime);
    }
  }

  @SuppressWarnings("unchecked")
  private static Map<Pair<String, Long>, PipeEndPointRateLimiter> getRateLimiterMap()
      throws ReflectiveOperationException {
    final Field field = IoTDBSink.class.getDeclaredField("PIPE_END_POINT_RATE_LIMITER_MAP");
    field.setAccessible(true);
    return (Map<Pair<String, Long>, PipeEndPointRateLimiter>) field.get(null);
  }

  private static class IoTDBAirGapSinkTestSink extends IoTDBAirGapSink {

    private final boolean useRealSend;
    private boolean sentRequest;
    private final CountDownLatch readStarted = new CountDownLatch(1);

    private IoTDBAirGapSinkTestSink() {
      this(false);
    }

    private IoTDBAirGapSinkTestSink(final boolean useRealSend) {
      this.useRealSend = useRealSend;
    }

    private void addSocket(final AirGapSocket socket) {
      sockets.add(socket);
    }

    private boolean blockOnSocketResponse(final AirGapSocket socket) {
      readStarted.countDown();
      try {
        socket.getInputStream().read();
      } catch (final IOException e) {
        return false;
      }
      return false;
    }

    private boolean sendPipeRequest(final String pipeName, final long creationTime)
        throws IOException {
      return send(pipeName, creationTime, new AirGapSocket("localhost", 1), new byte[] {1});
    }

    @Override
    protected boolean sendBytesWithRateLimitCheck(
        final AirGapSocket socket, byte[] bytes, final LongPredicate rateLimit) throws IOException {
      if (useRealSend) {
        return super.sendBytesWithRateLimitCheck(socket, bytes, rateLimit);
      }
      if (!rateLimit.test(bytes.length)) {
        // A dropped Pipe is intentionally discarded, not a receiver error.
        return true;
      }
      sentRequest = true;
      return true;
    }

    @Override
    protected byte[] generateHandShakeV1Payload() {
      return new byte[0];
    }

    @Override
    protected byte[] generateHandShakeV2Payload() {
      return new byte[0];
    }

    @Override
    protected void mayLimitRateAndRecordIO(final long requiredBytes) {}

    @Override
    protected boolean mayNeedHandshakeWhenFail() {
      return false;
    }

    @Override
    protected byte[] getTransferSingleFilePieceBytes(
        final String fileName, final long position, final byte[] payLoad) {
      return payLoad;
    }

    @Override
    protected byte[] getTransferMultiFilePieceBytes(
        final String fileName, final long position, final byte[] payLoad) {
      return payLoad;
    }

    @Override
    public void transfer(final Event event) {}

    @Override
    public void transfer(final TabletInsertionEvent tabletInsertionEvent) {}
  }
}
