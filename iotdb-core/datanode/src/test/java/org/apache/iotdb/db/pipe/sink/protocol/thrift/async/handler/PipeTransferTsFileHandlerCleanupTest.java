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
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.log.LoggerPeriodicalLogReducer;
import org.apache.iotdb.commons.pipe.event.EnrichedEvent;
import org.apache.iotdb.commons.pipe.receiver.PipeReceiverStatusHandler;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferIntegrityUtils;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.sink.client.IoTDBDataNodeAsyncClientManager;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.IoTDBDataRegionAsyncSink;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.UrlUtils;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.util.Collections;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;

public class PipeTransferTsFileHandlerCleanupTest {

  private final Logger handlerLogger =
      (Logger) LoggerFactory.getLogger(PipeTransferTsFileHandler.class);
  private final ListAppender<ILoggingEvent> logAppender = new ListAppender<>();

  @Before
  public void setUpLogger() {
    logAppender.start();
    handlerLogger.addAppender(logAppender);
  }

  @After
  public void tearDownLogger() {
    handlerLogger.detachAppender(logAppender);
  }

  @Test
  public void testClientPoolBorrowTimeoutIsLoggedAtInfoWithoutStackTrace() throws Exception {
    final File file = Files.createTempFile("pipe-transfer-client-pool-timeout", ".tsfile").toFile();
    final EnrichedEvent event = Mockito.mock(EnrichedEvent.class);
    try {
      final PipeTransferTsFileHandler handler = createHandler(file, event);
      final TEndPoint endPoint = uniqueEndPoint();
      logClientPoolBorrowTimeout(handler, endPoint, "TRANSFER_TS_FILE_SEAL=32");

      final ILoggingEvent logEvent =
          logAppender.list.stream()
              .filter(loggingEvent -> loggingEvent.getFormattedMessage().contains(file.toString()))
              .findFirst()
              .orElseThrow();
      Assert.assertEquals(Level.INFO, logEvent.getLevel());
      Assert.assertFalse(logEvent.getFormattedMessage().contains("\n\tat "));
      Assert.assertNull(logEvent.getThrowableProxy());
      Assert.assertEquals(
          LoggerPeriodicalLogReducer.formatMessage(
              DataNodePipeMessages
                  .LOG_TSFILEINSERTIONEVENT_ARG_COULD_NOT_BORROW_A_CLIENT_ARG_THE_TARGET_ENDPOINT_ARG_HAD_NO_IDLE_CLIENT_USUALLY_BECAUSE_ITS_CLIENT_LIMIT_WAS_REACHED_AND_ALL_CLIENTS_WERE_BORROWED_IN_FLIGHT_PIPE_RPC_COUNTS_BY_TYPE_ACROSS_THE_SHARED_POOL_ARE_ARG_CLIENTS_MAY_STAY_BORROWED_BETWEEN_REQUESTS_WHILE_A_TSFILE_IS_PROCESSED_SO_ACTIVE_COUNTS_CAN_BE_LOWER_THAN_BORROWED_CLIENT_COUNTS_LARGE_HISTORICAL_TSFILES_CAN_PROLONG_CLIENT_USE_THIS_TEMPORARY_SHORTAGE_DOES_NOT_INDICATE_SYNCHRONIZATION_FAILURE_THE_EVENT_WILL_BE_RETRIED_6977850E,
              file,
              ClientManagerException.class.getName()
                  + ": java.util.NoSuchElementException: Timeout waiting for idle object, "
                  + "borrowMaxWaitMillis=30000",
              UrlUtils.convertTEndPointIpv4AndIpv6Url(endPoint),
              "TRANSFER_TS_FILE_SEAL=32"),
          logEvent.getFormattedMessage());
    } finally {
      Files.deleteIfExists(file.toPath());
    }
  }

  @Test
  public void testClientPoolBorrowTimeoutIsDeduplicatedPerEndPoint() throws Exception {
    final File firstFile =
        Files.createTempFile("pipe-transfer-client-pool-timeout-a", ".tsfile").toFile();
    final File duplicateFile =
        Files.createTempFile("pipe-transfer-client-pool-timeout-b", ".tsfile").toFile();
    final File otherEndPointFile =
        Files.createTempFile("pipe-transfer-client-pool-timeout-c", ".tsfile").toFile();
    final int firstPort = (int) (System.nanoTime() % 50000) + 10000;
    final TEndPoint firstEndPoint = new TEndPoint("127.0.0.1", firstPort);
    final TEndPoint otherEndPoint =
        new TEndPoint("127.0.0.1", firstPort == 59999 ? 10000 : firstPort + 1);
    try {
      logClientPoolBorrowTimeout(
          createHandler(firstFile, Mockito.mock(EnrichedEvent.class)), firstEndPoint, "-");
      logClientPoolBorrowTimeout(
          createHandler(duplicateFile, Mockito.mock(EnrichedEvent.class)), firstEndPoint, "-");
      logClientPoolBorrowTimeout(
          createHandler(otherEndPointFile, Mockito.mock(EnrichedEvent.class)), otherEndPoint, "-");

      Assert.assertEquals(2, logAppender.list.size());
      Assert.assertTrue(
          logAppender.list.get(0).getFormattedMessage().contains(firstFile.toString()));
      Assert.assertTrue(
          logAppender
              .list
              .get(0)
              .getFormattedMessage()
              .contains(UrlUtils.convertTEndPointIpv4AndIpv6Url(firstEndPoint)));
      Assert.assertTrue(
          logAppender.list.get(1).getFormattedMessage().contains(otherEndPointFile.toString()));
      Assert.assertTrue(
          logAppender
              .list
              .get(1)
              .getFormattedMessage()
              .contains(UrlUtils.convertTEndPointIpv4AndIpv6Url(otherEndPoint)));
      Assert.assertFalse(
          logAppender.list.stream()
              .anyMatch(event -> event.getFormattedMessage().contains(duplicateFile.toString())));
    } finally {
      Files.deleteIfExists(firstFile.toPath());
      Files.deleteIfExists(duplicateFile.toPath());
      Files.deleteIfExists(otherEndPointFile.toPath());
    }
  }

  private static TEndPoint uniqueEndPoint() {
    return new TEndPoint("127.0.0.1", (int) (System.nanoTime() % 50000) + 10000);
  }

  private static void logClientPoolBorrowTimeout(
      final PipeTransferTsFileHandler handler,
      final TEndPoint endPoint,
      final String inFlightRequests)
      throws Exception {
    final IoTDBDataNodeAsyncClientManager clientManager =
        Mockito.mock(IoTDBDataNodeAsyncClientManager.class);
    Mockito.when(clientManager.getInFlightPipeTransferRequestsByType())
        .thenReturn(inFlightRequests);
    setHandlerField(handler, "clientManager", clientManager);
    handler.onError(
        new IoTDBDataNodeAsyncClientManager.ClientPoolBorrowException(
            endPoint,
            new ClientManagerException(
                new NoSuchElementException(
                    "Timeout waiting for idle object, borrowMaxWaitMillis=30000"))));
  }

  @Test
  public void testCloseDeletesBatchFile() throws Exception {
    final File file = Files.createTempFile("pipe-transfer-batch", ".tsfile").toFile();
    final EnrichedEvent event = Mockito.mock(EnrichedEvent.class);

    createHandler(file, event).close();

    Assert.assertFalse(file.exists());
  }

  @Test
  public void testCloseDeletesBatchFileWhenReaderCloseFails() throws Exception {
    final File file = Files.createTempFile("pipe-transfer-close-failure", ".tsfile").toFile();
    final EnrichedEvent event = Mockito.mock(EnrichedEvent.class);
    final PipeTransferTsFileHandler handler = createHandler(file, event);
    final RandomAccessFile reader = Mockito.mock(RandomAccessFile.class);
    Mockito.doThrow(new IOException("close failed")).when(reader).close();
    final Field readerField = PipeTransferTsFileHandler.class.getDeclaredField("reader");
    readerField.setAccessible(true);
    readerField.set(handler, reader);

    handler.close();

    Mockito.verify(reader, Mockito.atLeastOnce()).close();
    Assert.assertFalse(file.exists());
  }

  @Test
  public void testDiscardBeforeTransferCleansGeneratedFileAndReturnsClient() throws Exception {
    final File file = Files.createTempFile("pipe-transfer-discard", ".tsfile").toFile();
    final EnrichedEvent event = Mockito.mock(EnrichedEvent.class);
    final IoTDBDataRegionAsyncSink sink = new IoTDBDataRegionAsyncSink();
    final AsyncPipeDataTransferServiceClient client =
        Mockito.mock(AsyncPipeDataTransferServiceClient.class);
    final PipeTransferTsFileHandler handler = createHandler(file, event, sink);

    try {
      handler.discardBeforeTransfer(client);

      Assert.assertFalse(file.exists());
      Assert.assertFalse(sink.hasPendingHandlers());
      Mockito.verify(event).clearReferenceCount(PipeTransferTsFileHandler.class.getName());
      Mockito.verify(client).setShouldReturnSelf(true);
      Mockito.verify(client).returnSelf(anyLong(), any());
    } finally {
      if (file.exists()) {
        Assert.assertTrue(file.delete());
      }
    }
  }

  @Test
  public void testNullClientDeletesBatchFile() throws Exception {
    final File file = Files.createTempFile("pipe-transfer-null-client", ".tsfile").toFile();
    final EnrichedEvent event = Mockito.mock(EnrichedEvent.class);
    final PipeTransferTsFileHandler handler = createHandler(file, event);

    handler.transfer(null, null);

    Assert.assertFalse(file.exists());
  }

  @Test
  public void testCloseKeepsSourceTsFile() throws Exception {
    final File file = Files.createTempFile("pipe-transfer-source", ".tsfile").toFile();
    final PipeTsFileInsertionEvent event = Mockito.mock(PipeTsFileInsertionEvent.class);
    try {
      createHandler(file, event).close();
      Assert.assertTrue(file.exists());
    } finally {
      if (file.exists()) {
        Assert.assertTrue(file.delete());
      }
    }
  }

  @Test
  public void testModFileDisappearingBeforeOpenDowngradesToTsFileOnly() throws Exception {
    final File tsFile = Files.createTempFile("pipe-transfer-source", ".tsfile").toFile();
    final File modFile =
        new DisappearingFile(
            Files.createTempDirectory("pipe-transfer-missing-mod")
                .resolve("source.tsfile.mods2")
                .toString());
    final PipeTsFileInsertionEvent event = Mockito.mock(PipeTsFileInsertionEvent.class);
    final PipeTransferTsFileHandler handler =
        new PipeTransferTsFileHandler(
            Mockito.mock(IoTDBDataRegionAsyncSink.class),
            Collections.emptyMap(),
            Collections.singletonList(event),
            new AtomicInteger(1),
            new AtomicBoolean(false),
            tsFile,
            modFile,
            true,
            null);

    try {
      final Method openNextFile = PipeTransferTsFileHandler.class.getDeclaredMethod("openNextFile");
      openNextFile.setAccessible(true);
      Assert.assertTrue((Boolean) openNextFile.invoke(handler));

      final Field currentFile = PipeTransferTsFileHandler.class.getDeclaredField("currentFile");
      currentFile.setAccessible(true);
      Assert.assertSame(tsFile, currentFile.get(handler));

      final Field effectiveTransferMod =
          PipeTransferTsFileHandler.class.getDeclaredField("effectiveTransferMod");
      effectiveTransferMod.setAccessible(true);
      Assert.assertFalse(effectiveTransferMod.getBoolean(handler));
    } finally {
      handler.close();
      Assert.assertTrue(tsFile.delete());
      Assert.assertTrue(modFile.getParentFile().delete());
    }
  }

  @Test
  public void testSealFailurePassesNestedReceiverMessageToRetryQueue() throws Exception {
    final File file = Files.createTempFile("pipe-transfer-seal-failure", ".tsfile").toFile();
    try {
      final PipeTsFileInsertionEvent event = Mockito.mock(PipeTsFileInsertionEvent.class);
      final IoTDBDataRegionAsyncSink sink = Mockito.mock(IoTDBDataRegionAsyncSink.class);
      Mockito.when(sink.statusHandler())
          .thenReturn(new PipeReceiverStatusHandler(false, 60, false, 60, false, false));

      final PipeTransferTsFileHandler handler =
          new PipeTransferTsFileHandler(
              sink,
              Collections.emptyMap(),
              Collections.singletonList(event),
              new AtomicInteger(1),
              new AtomicBoolean(false),
              file,
              null,
              false,
              null);
      markSealSignalSent(handler);

      final TSStatus status =
          new TSStatus(TSStatusCode.PIPE_RECEIVER_TEMPORARY_UNAVAILABLE_EXCEPTION.getStatusCode())
              .setMessage("aggregate load failure")
              .setSubStatus(
                  Collections.singletonList(
                      new TSStatus(TSStatusCode.LOAD_FILE_ERROR.getStatusCode())
                          .setMessage("receiver disk is full")));

      Assert.assertFalse(handler.onCompleteInternal(new TPipeTransferResp(status)));

      final ArgumentCaptor<Exception> exceptionCaptor = ArgumentCaptor.forClass(Exception.class);
      Mockito.verify(sink)
          .addFailureEventsToRetryQueue(
              Mockito.eq(Collections.singletonList(event)),
              exceptionCaptor.capture(),
              Mockito.eq(handler));
      Assert.assertEquals("receiver disk is full", exceptionCaptor.getValue().getMessage());
    } finally {
      if (file.exists()) {
        Assert.assertTrue(file.delete());
      }
    }
  }

  @Test
  public void testIgnoredCrcMismatchCompletesSealWithoutRetrying() throws Exception {
    final File file = Files.createTempFile("pipe-transfer-ignored-crc-seal", ".tsfile").toFile();
    final PipeTsFileInsertionEvent event = Mockito.mock(PipeTsFileInsertionEvent.class);
    final IoTDBDataRegionAsyncSink sink = Mockito.mock(IoTDBDataRegionAsyncSink.class);
    final PipeReceiverStatusHandler statusHandler = Mockito.mock(PipeReceiverStatusHandler.class);
    Mockito.when(sink.statusHandler()).thenReturn(statusHandler);
    final PipeTransferTsFileHandler handler =
        new PipeTransferTsFileHandler(
            sink,
            Collections.emptyMap(),
            Collections.singletonList(event),
            new AtomicInteger(1),
            new AtomicBoolean(false),
            file,
            null,
            false,
            null);
    final TSStatus status = crcMismatchStatus();
    try {
      markSealSignalSent(handler);

      Assert.assertTrue(handler.onCompleteInternal(new TPipeTransferResp(status)));

      Mockito.verify(statusHandler).handle(status, status.getMessage(), file.getName());
      Mockito.verify(sink, Mockito.never())
          .addFailureEventsToRetryQueue(
              Mockito.anyList(), Mockito.any(Exception.class), Mockito.any());
    } finally {
      handler.close();
      Files.deleteIfExists(file.toPath());
    }
  }

  @Test
  public void testIgnoredCrcMismatchCompletesPieceWithoutRetrying() throws Exception {
    final File file = Files.createTempFile("pipe-transfer-ignored-crc-piece", ".tsfile").toFile();
    final PipeTsFileInsertionEvent event = Mockito.mock(PipeTsFileInsertionEvent.class);
    final IoTDBDataRegionAsyncSink sink = Mockito.mock(IoTDBDataRegionAsyncSink.class);
    final PipeReceiverStatusHandler statusHandler = Mockito.mock(PipeReceiverStatusHandler.class);
    Mockito.when(sink.statusHandler()).thenReturn(statusHandler);
    final PipeTransferTsFileHandler handler =
        new PipeTransferTsFileHandler(
            sink,
            Collections.emptyMap(),
            Collections.singletonList(event),
            new AtomicInteger(1),
            new AtomicBoolean(false),
            file,
            null,
            false,
            null);
    final TSStatus status = crcMismatchStatus();
    try {
      Assert.assertTrue(handler.onCompleteInternal(new TPipeTransferResp(status)));

      Mockito.verify(statusHandler).handle(status, status.getMessage(), file.getName());
      Mockito.verify(sink, Mockito.never())
          .addFailureEventsToRetryQueue(
              Mockito.anyList(), Mockito.any(Exception.class), Mockito.any());
    } finally {
      handler.close();
      Files.deleteIfExists(file.toPath());
    }
  }

  private static TSStatus crcMismatchStatus() {
    return new TSStatus(TSStatusCode.PIPE_TRANSFER_FILE_ERROR.getStatusCode())
        .setMessage(PipeTransferIntegrityUtils.CRC_MISMATCH_MARKER);
  }

  @Test
  public void testStructuralCorruptionRetriesTsFileWithCrc() throws Exception {
    final File file = Files.createTempFile(null, null).toFile();
    final RecordingRetryHandler handler =
        new RecordingRetryHandler(file, Mockito.mock(PipeTsFileInsertionEvent.class));
    try {
      markSealSignalSent(handler);
      final TSStatus status =
          new TSStatus(TSStatusCode.LOAD_FILE_ERROR.getStatusCode())
              .setMessage(PipeTransferIntegrityUtils.STRUCTURE_CORRUPTION_MARKER);
      Assert.assertFalse(handler.onCompleteInternal(new TPipeTransferResp(status)));
      Assert.assertEquals(1, handler.transferCount);
      Assert.assertTrue(handler.isCrcEnabled());
    } finally {
      handler.close();
      Files.deleteIfExists(file.toPath());
    }
  }

  @Test
  public void testStructuralCorruptionRetryClosesReaderAndRestartsAtBeginning() throws Exception {
    final File file = Files.createTempFile("pipe-transfer-structural-retry", ".tsfile").toFile();
    Files.write(file.toPath(), new byte[] {1, 2, 3});
    final RecordingRetryHandler handler =
        new RecordingRetryHandler(file, Mockito.mock(PipeTsFileInsertionEvent.class));
    final RandomAccessFile staleReader = new RandomAccessFile(file, "r");
    staleReader.seek(file.length());
    try {
      setHandlerField(handler, "reader", staleReader);
      setHandlerField(handler, "transferringTsFile", true);
      setHandlerField(handler, "position", file.length());
      markSealSignalSent(handler);
      final TSStatus status =
          new TSStatus(TSStatusCode.LOAD_FILE_ERROR.getStatusCode())
              .setMessage(PipeTransferIntegrityUtils.STRUCTURE_CORRUPTION_MARKER);

      Assert.assertFalse(handler.onCompleteInternal(new TPipeTransferResp(status)));

      Assert.assertEquals(1, handler.transferCount);
      Assert.assertNull(getHandlerField(handler, "reader"));
      Assert.assertEquals(0L, getHandlerField(handler, "position"));
      Assert.assertFalse((boolean) getHandlerField(handler, "transferringTsFile"));
      Assert.assertSame(file, getHandlerField(handler, "currentFile"));
      Assert.assertThrows(IOException.class, staleReader::getFilePointer);

      final Method openNextFile = PipeTransferTsFileHandler.class.getDeclaredMethod("openNextFile");
      openNextFile.setAccessible(true);
      Assert.assertTrue((Boolean) openNextFile.invoke(handler));
      Assert.assertEquals(
          0L, ((RandomAccessFile) getHandlerField(handler, "reader")).getFilePointer());
    } finally {
      handler.close();
      Files.deleteIfExists(file.toPath());
    }
  }

  private static void markSealSignalSent(final PipeTransferTsFileHandler handler) throws Exception {
    final Field field = PipeTransferTsFileHandler.class.getDeclaredField("isSealSignalSent");
    field.setAccessible(true);
    ((AtomicBoolean) field.get(handler)).set(true);
  }

  private static Object getHandlerField(final PipeTransferTsFileHandler handler, final String name)
      throws Exception {
    final Field field = PipeTransferTsFileHandler.class.getDeclaredField(name);
    field.setAccessible(true);
    return field.get(handler);
  }

  private static void setHandlerField(
      final PipeTransferTsFileHandler handler, final String name, final Object value)
      throws Exception {
    final Field field = PipeTransferTsFileHandler.class.getDeclaredField(name);
    field.setAccessible(true);
    field.set(handler, value);
  }

  private PipeTransferTsFileHandler createHandler(final File file, final EnrichedEvent event)
      throws Exception {
    return createHandler(file, event, Mockito.mock(IoTDBDataRegionAsyncSink.class));
  }

  private PipeTransferTsFileHandler createHandler(
      final File file, final EnrichedEvent event, final IoTDBDataRegionAsyncSink sink)
      throws Exception {
    return new PipeTransferTsFileHandler(
        sink,
        Collections.emptyMap(),
        Collections.singletonList(event),
        new AtomicInteger(1),
        new AtomicBoolean(false),
        file,
        null,
        false,
        null);
  }

  private static final class RecordingRetryHandler extends PipeTransferTsFileHandler {

    private int transferCount;

    private RecordingRetryHandler(final File file, final PipeTsFileInsertionEvent event)
        throws InterruptedException {
      super(
          Mockito.mock(IoTDBDataRegionAsyncSink.class),
          Collections.emptyMap(),
          Collections.singletonList(event),
          new AtomicInteger(1),
          new AtomicBoolean(false),
          file,
          null,
          false,
          null);
    }

    private boolean isCrcEnabled() throws Exception {
      final Field field = PipeTransferTsFileHandler.class.getDeclaredField("crcEnabled");
      field.setAccessible(true);
      return field.getBoolean(this);
    }

    @Override
    public void transfer(
        final IoTDBDataNodeAsyncClientManager clientManager,
        final AsyncPipeDataTransferServiceClient client) {
      transferCount++;
    }
  }

  private static final class DisappearingFile extends File {

    private final AtomicInteger existenceCheckCount = new AtomicInteger();

    private DisappearingFile(final String pathname) {
      super(pathname);
    }

    @Override
    public boolean exists() {
      return existenceCheckCount.incrementAndGet() <= 2;
    }
  }
}
