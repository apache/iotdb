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
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.pipe.agent.task.PipeTaskAgent;
import org.apache.iotdb.commons.pipe.sink.limiter.PipeEndPointRateLimiter;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.IoTDBDataRegionAsyncSink;

import org.apache.tsfile.utils.Pair;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.io.RandomAccessFile;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class PipeTransferTsFileHandlerRateLimitTest {

  @Test
  public void testDroppedPipeIsCheckedBeforeSinkRateLimiting() throws Exception {
    final PipeTaskAgent taskAgent = mock(PipeTaskAgent.class);
    when(taskAgent.isPipeAlive("pipeA", 1L)).thenReturn(false);
    final Field taskAgentField = PipeEndPointRateLimiter.class.getDeclaredField("taskAgent");
    taskAgentField.setAccessible(true);
    final PipeTaskAgent originalTaskAgent = (PipeTaskAgent) taskAgentField.get(null);
    PipeEndPointRateLimiter.setTaskAgent(taskAgent);

    final RecordingAsyncSink sink = new RecordingAsyncSink();
    try {
      Assert.assertFalse(
          sink.rateLimitAndCheckPipeAlive("pipeA", 1L, new TEndPoint("127.0.0.1", 6667), 1024));
      Assert.assertEquals(0, sink.rateLimitInvocationCount);
    } finally {
      PipeEndPointRateLimiter.setTaskAgent(originalTaskAgent);
    }
  }

  @Test
  public void testRateLimitUsesActualReadLengthAndSkipsEndOfFile() throws Exception {
    final File file = Files.createTempFile("pipe-transfer-rate-limit", ".tsfile").toFile();
    Files.write(file.toPath(), new byte[7]);

    final RecordingPipeTransferTsFileHandler handler = new RecordingPipeTransferTsFileHandler(file);
    try (final RandomAccessFile reader = new RandomAccessFile(file, "r")) {
      final byte[] readBuffer = new byte[4];

      Assert.assertEquals(4, handler.readNextFilePiece(reader, readBuffer));
      Assert.assertEquals(3, handler.readNextFilePiece(reader, readBuffer));
      Assert.assertEquals(-1, handler.readNextFilePiece(reader, readBuffer));

      Assert.assertEquals(file.length(), handler.rateLimitedBytes.get());
      Assert.assertEquals(2, handler.rateLimitInvocationCount.get());
    } finally {
      handler.close();
      Assert.assertTrue(file.delete());
    }
  }

  @Test
  public void testReadStopsWhenPipeIsDroppedDuringTsFileRateLimit() throws Exception {
    final CommonConfig config = CommonDescriptor.getInstance().getConfig();
    final double originalRateLimit = config.getPipeSendTsFileRateLimitBytesPerSecond();
    final int originalCheckInterval = config.getRateLimiterHotReloadCheckIntervalMs();
    config.setPipeSendTsFileRateLimitBytesPerSecond(1.0);
    config.setRateLimiterHotReloadCheckIntervalMs(10);

    final PipeTaskAgent taskAgent = mock(PipeTaskAgent.class);
    final AtomicBoolean pipeAlive = new AtomicBoolean(true);
    final CountDownLatch acquireStarted = new CountDownLatch(1);
    when(taskAgent.isPipeAlive("pipeA", 1L))
        .thenAnswer(
            invocation -> {
              acquireStarted.countDown();
              return pipeAlive.get();
            });
    final Field taskAgentField = PipeEndPointRateLimiter.class.getDeclaredField("taskAgent");
    taskAgentField.setAccessible(true);
    final PipeTaskAgent originalTaskAgent = (PipeTaskAgent) taskAgentField.get(null);
    PipeEndPointRateLimiter.setTaskAgent(taskAgent);

    final IoTDBDataRegionAsyncSink sink = mock(IoTDBDataRegionAsyncSink.class);
    when(sink.isEnableSendTsFileLimit()).thenReturn(true);
    final File file = Files.createTempFile("pipe-transfer-rate-limit-drop", ".tsfile").toFile();
    Files.write(file.toPath(), new byte[1000]);
    final RecordingPipeTransferTsFileHandler handler =
        new RecordingPipeTransferTsFileHandler(
            sink, Collections.singletonMap(new Pair<>("pipeA", 1L), 1.0), file);
    final ExecutorService executor = Executors.newSingleThreadExecutor();

    try {
      final Future<Integer> readFuture =
          executor.submit(
              () -> {
                try (final RandomAccessFile reader = new RandomAccessFile(file, "r")) {
                  return handler.readNextFilePiece(reader, new byte[1000]);
                }
              });

      Assert.assertTrue(acquireStarted.await(1, TimeUnit.SECONDS));
      Thread.sleep(50);
      pipeAlive.set(false);

      final int readLength = readFuture.get(1, TimeUnit.SECONDS);
      Assert.assertEquals(-2, readLength);
    } finally {
      pipeAlive.set(false);
      executor.shutdownNow();
      executor.awaitTermination(1, TimeUnit.SECONDS);
      handler.close();
      Assert.assertTrue(file.delete());
      PipeEndPointRateLimiter.setTaskAgent(originalTaskAgent);
      config.setPipeSendTsFileRateLimitBytesPerSecond(originalRateLimit);
      config.setRateLimiterHotReloadCheckIntervalMs(originalCheckInterval);
    }
  }

  private static class RecordingPipeTransferTsFileHandler extends PipeTransferTsFileHandler {

    private final AtomicLong rateLimitedBytes = new AtomicLong(0);
    private final AtomicInteger rateLimitInvocationCount = new AtomicInteger(0);

    private RecordingPipeTransferTsFileHandler(final File file) throws InterruptedException {
      this(Mockito.mock(IoTDBDataRegionAsyncSink.class), Collections.emptyMap(), file);
    }

    private RecordingPipeTransferTsFileHandler(
        final IoTDBDataRegionAsyncSink sink,
        final Map<Pair<String, Long>, Double> pipeName2WeightMap,
        final File file)
        throws InterruptedException {
      super(
          sink,
          pipeName2WeightMap,
          Collections.emptyList(),
          new AtomicInteger(1),
          new AtomicBoolean(false),
          file,
          null,
          false,
          null);
    }

    @Override
    protected void mayLimitRateAndRecordIO(final long requiredBytes) {
      rateLimitedBytes.addAndGet(requiredBytes);
      rateLimitInvocationCount.incrementAndGet();
    }
  }

  private static class RecordingAsyncSink extends IoTDBDataRegionAsyncSink {

    private int rateLimitInvocationCount;

    private boolean rateLimitAndCheckPipeAlive(
        final String pipeName,
        final long creationTime,
        final TEndPoint endPoint,
        final long bytesLength) {
      return rateLimitIfNeededAndCheckPipeAlive(pipeName, creationTime, endPoint, bytesLength);
    }

    @Override
    public void rateLimitIfNeeded(
        final String pipeName,
        final long creationTime,
        final TEndPoint endPoint,
        final long bytesLength) {
      rateLimitInvocationCount++;
    }
  }
}
