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
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.event.EnrichedEvent;
import org.apache.iotdb.commons.pipe.resource.log.PipeLogger;
import org.apache.iotdb.commons.pipe.sink.limiter.PipeEndPointRateLimiter;
import org.apache.iotdb.commons.pipe.sink.limiter.TsFileSendRateLimiter;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferIntegrityUtils;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.response.PipeTransferFilePieceResp;
import org.apache.iotdb.commons.utils.RetryUtils;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.metric.overview.PipeResourceMetrics;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryBlockCategory;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeTsFileMemoryBlock;
import org.apache.iotdb.db.pipe.sink.client.IoTDBDataNodeAsyncClientManager;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFilePieceReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFilePieceWithModReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFileSealWithModReq;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.IoTDBDataRegionAsyncSink;
import org.apache.iotdb.pipe.api.exception.PipeConnectionException;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.UrlUtils;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.apache.thrift.TException;
import org.apache.tsfile.external.commons.io.FileUtils;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

public class PipeTransferTsFileHandler extends PipeTransferTrackableHandler {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeTransferTsFileHandler.class);
  private static final String CLIENT_POOL_BORROW_TIMEOUT_DEDUPLICATION_KEY =
      "pipe-client-pool-borrow-timeout";
  private static final int DROPPED_PIPE_READ_LENGTH = -2;

  // Used to rate limit the transfer
  private final Map<Pair<String, Long>, Double> pipeName2WeightMap;

  // The original events to be transferred, can be multiple events if
  // the file is batched with other events
  private final List<EnrichedEvent> events;
  private final AtomicInteger eventsReferenceCount;
  private final AtomicBoolean eventsHadBeenAddedToRetryQueue;

  private final File tsFile;
  private final File modFile;
  private File currentFile;

  private final boolean transferMod;
  // A mod file can be cleaned up after the event is created. Keep the requested mode immutable,
  // but downgrade the requests sent by this handler when the sidecar is no longer available.
  private boolean effectiveTransferMod;

  private final String dataBaseName;
  private String conversionTaskId;
  private final int outputIndex;

  private final int readFileBufferSize;
  private PipeTsFileMemoryBlock memoryBlock;
  private byte[] readBuffer;
  private long position;
  private boolean transferringModFile;
  private boolean transferringTsFile;
  private boolean crcEnabled;
  private boolean crcRetryAttempted;

  private RandomAccessFile reader;

  private final AtomicBoolean isSealSignalSent;

  private IoTDBDataNodeAsyncClientManager clientManager;

  @Override
  protected boolean arePipeGenerationsAlive() {
    for (final Pair<String, Long> pipe : pipeName2WeightMap.keySet()) {
      if (!PipeEndPointRateLimiter.isPipeAlive(pipe.getLeft(), pipe.getRight())) {
        return false;
      }
    }
    return true;
  }

  public PipeTransferTsFileHandler(
      final IoTDBDataRegionAsyncSink connector,
      final Map<Pair<String, Long>, Double> pipeName2WeightMap,
      final List<EnrichedEvent> events,
      final AtomicInteger eventsReferenceCount,
      final AtomicBoolean eventsHadBeenAddedToRetryQueue,
      final File tsFile,
      final File modFile,
      final boolean transferMod,
      final String dataBaseName)
      throws InterruptedException {
    this(
        connector,
        pipeName2WeightMap,
        events,
        eventsReferenceCount,
        eventsHadBeenAddedToRetryQueue,
        tsFile,
        modFile,
        transferMod,
        dataBaseName,
        0);
  }

  public PipeTransferTsFileHandler(
      final IoTDBDataRegionAsyncSink connector,
      final Map<Pair<String, Long>, Double> pipeName2WeightMap,
      final List<EnrichedEvent> events,
      final AtomicInteger eventsReferenceCount,
      final AtomicBoolean eventsHadBeenAddedToRetryQueue,
      final File tsFile,
      final File modFile,
      final boolean transferMod,
      final String dataBaseName,
      final int outputIndex)
      throws InterruptedException {
    super(connector);

    this.pipeName2WeightMap = pipeName2WeightMap;

    this.events = events;
    this.eventsReferenceCount = eventsReferenceCount;
    this.eventsHadBeenAddedToRetryQueue = eventsHadBeenAddedToRetryQueue;

    this.tsFile = tsFile;
    this.modFile = modFile;
    this.transferMod = transferMod;
    this.effectiveTransferMod = transferMod && modFile != null && modFile.exists();
    this.dataBaseName = dataBaseName;
    this.outputIndex = outputIndex;
    this.transferringModFile = false;
    this.transferringTsFile = false;
    conversionTaskId =
        connector.shouldAsyncLoadTsFileOnTypeMismatch()
            ? PipeTransferTsFileSealWithModReq.generateConversionTaskId(
                connector.getSinkTaskId(), events, dataBaseName, outputIndex, effectiveTransferMod)
            : null;
    currentFile = effectiveTransferMod ? modFile : tsFile;

    // NOTE: Waiting for resource enough for slicing here may cause deadlock!
    // TsFile events are producing and consuming at the same time, and the memory of a TsFile
    // event is not released until the TsFile is sealed. So if the memory is not enough for slicing,
    // the TsFile event will be blocked and waiting for the memory to be released. At the same time,
    // the memory of the TsFile event is not released, so the memory is not enough for slicing. This
    // will cause a deadlock.
    waitForResourceEnough4Slicing((long) ((1 + Math.random()) * 20 * 1000)); // 20 - 40 seconds
    final long maxFileLength =
        effectiveTransferMod && Objects.nonNull(modFile)
            ? Math.max(tsFile.length(), modFile.length())
            : tsFile.length();
    readFileBufferSize =
        (int)
            Math.min(
                (long) PipeConfig.getInstance().getPipeSinkReadFileBufferSize(),
                Math.max(maxFileLength, 1L));
    position = 0;

    isSealSignalSent = new AtomicBoolean(false);
  }

  public File getTsFile() {
    return tsFile;
  }

  public void setClientManager(final IoTDBDataNodeAsyncClientManager clientManager) {
    this.clientManager = clientManager;
  }

  public void transfer(
      final IoTDBDataNodeAsyncClientManager clientManager,
      final AsyncPipeDataTransferServiceClient client)
      throws TException, IOException {
    this.clientManager = clientManager;

    if (client == null) {
      PipeLogger.log(
          ignored ->
              LOGGER.warn(
                  DataNodePipeMessages.CLIENT_HAS_BEEN_RETURNED_TO_THE_POOL,
                  sink.isClosed() ? "CLOSED" : "NOT CLOSED",
                  tsFile),
          DataNodePipeMessages.CLIENT_HAS_BEEN_RETURNED_TO_THE_POOL,
          sink.isClosed() ? "CLOSED" : "NOT CLOSED",
          tsFile);
      onError(
          new PipeConnectionException(DataNodePipeMessages.CLIENT_HAS_BEEN_RETURNED_TO_THE_POOL));
      return;
    }

    bindClient(client);

    // Delay creation of resources to avoid OOM or too many open files
    if (readBuffer == null) {
      memoryBlock =
          PipeDataNodeResourceManager.memory()
              .forceAllocateForTsFileWithRetry(
                  PipeTransferTsFileHandler.class.getSimpleName(),
                  readFileBufferSize,
                  PipeMemoryBlockCategory.SINK,
                  pipeName2WeightMap.size() == 1 && !events.isEmpty()
                      ? events.get(0)
                      : PipeTransferTsFileHandler.class.getSimpleName());
      readBuffer = new byte[readFileBufferSize];
    }

    if (reader == null) {
      openNextFile();
    }

    client.setShouldReturnSelf(false);
    client.setTimeoutDynamically(clientManager.getConnectionTimeout());

    final int readLength = readNextFilePiece(reader, readBuffer);

    if (readLength == DROPPED_PIPE_READ_LENGTH) {
      discardBeforeTransfer(client);
      return;
    }

    if (readLength == -1) {
      reader.close();
      reader = null;
      if (openNextFile()) {
        transfer(clientManager, client);
      } else {
        isSealSignalSent.set(true);

        final TPipeTransferReq uncompressedReq =
            effectiveTransferMod
                ? PipeTransferTsFileSealWithModReq.toTPipeTransferReq(
                        modFile.getName(),
                        modFile.length(),
                        tsFile.getName(),
                        tsFile.length(),
                        dataBaseName,
                        sink.shouldWaitForSchemaBeforeLoad())
                    .setConversionTaskInfo(
                        conversionTaskId, sink.shouldAsyncLoadTsFileOnTypeMismatch())
                : PipeTransferTsFileSealWithModReq.toTPipeTransferReq(
                        tsFile.getName(),
                        tsFile.length(),
                        dataBaseName,
                        sink.shouldWaitForSchemaBeforeLoad())
                    .setConversionTaskInfo(
                        conversionTaskId, sink.shouldAsyncLoadTsFileOnTypeMismatch());
        if (crcEnabled) {
          PipeTransferIntegrityUtils.setCrc32(uncompressedReq);
        }
        final TPipeTransferReq req = sink.compressIfNeeded(uncompressedReq);

        for (final Map.Entry<Pair<String, Long>, Double> entry : pipeName2WeightMap.entrySet()) {
          if (!rateLimitIfPipeAlive(
              entry.getKey(),
              client.getEndPoint(),
              (long) (req.getBody().length * entry.getValue()))) {
            discardBeforeTransfer(client);
            return;
          }
        }

        if (!tryTransfer(client, req)) {
          return;
        }
      }
      return;
    }

    final byte[] payload =
        readLength == readFileBufferSize
            ? readBuffer
            : Arrays.copyOfRange(readBuffer, 0, readLength);
    final TPipeTransferReq uncompressedReq =
        effectiveTransferMod
            ? PipeTransferTsFilePieceWithModReq.toTPipeTransferReq(
                currentFile.getName(), position, payload)
            : PipeTransferTsFilePieceReq.toTPipeTransferReq(
                currentFile.getName(), position, payload);
    if (crcEnabled) {
      PipeTransferIntegrityUtils.setCrc32(uncompressedReq);
    }
    final TPipeTransferReq req = sink.compressIfNeeded(uncompressedReq);

    for (final Map.Entry<Pair<String, Long>, Double> entry : pipeName2WeightMap.entrySet()) {
      if (!rateLimitIfPipeAlive(
          entry.getKey(), client.getEndPoint(), (long) (req.getBody().length * entry.getValue()))) {
        discardBeforeTransfer(client);
        return;
      }
    }

    if (!tryTransfer(client, req)) {
      return;
    }

    position += readLength;
  }

  private boolean rateLimitIfPipeAlive(
      final Pair<String, Long> pipe, final TEndPoint endPoint, final long bytesLength) {
    if (!PipeEndPointRateLimiter.isPipeAlive(pipe.getLeft(), pipe.getRight())) {
      return false;
    }
    sink.rateLimitIfNeeded(pipe.getLeft(), pipe.getRight(), endPoint, bytesLength);
    return PipeEndPointRateLimiter.isPipeAlive(pipe.getLeft(), pipe.getRight());
  }

  protected int readNextFilePiece(final RandomAccessFile reader, final byte[] readBuffer)
      throws IOException {
    final int readLength = reader.read(readBuffer);
    if (readLength != -1 && !mayLimitRateAndRecordIO(readLength, this::arePipeGenerationsAlive)) {
      return DROPPED_PIPE_READ_LENGTH;
    }
    return readLength;
  }

  protected void mayLimitRateAndRecordIO(final long requiredBytes) {
    PipeResourceMetrics.getInstance().recordDiskIO(requiredBytes);
    if (sink.isEnableSendTsFileLimit()) {
      TsFileSendRateLimiter.getInstance().acquire(requiredBytes);
    }
  }

  private boolean mayLimitRateAndRecordIO(
      final long requiredBytes, final BooleanSupplier canContinue) {
    if (!canContinue.getAsBoolean()) {
      return false;
    }
    if (sink.isEnableSendTsFileLimit()) {
      PipeResourceMetrics.getInstance().recordDiskIO(requiredBytes);
      return TsFileSendRateLimiter.getInstance().acquire(requiredBytes, canContinue);
    }
    // When TsFile rate limiting is disabled, this records disk I/O without acquiring permits.
    mayLimitRateAndRecordIO(requiredBytes);
    return canContinue.getAsBoolean();
  }

  @Override
  public synchronized void onComplete(final TPipeTransferResp response) {
    try {
      super.onComplete(response);
    } finally {
      if (sink.isClosed()) {
        releaseReadBufferAndReturnClient();
      }
    }
  }

  @Override
  protected boolean onCompleteInternal(final TPipeTransferResp response) {
    if (isSealSignalSent.get()) {
      try {
        final TSStatus status = response.getStatus();
        if (PipeTransferIntegrityUtils.isStructureCorruption(status)) {
          logReceiverReportedStructureCorruption(status);
          if (!crcRetryAttempted) {
            crcRetryAttempted = true;
            crcEnabled = true;
            if (reader != null) {
              reader.close();
              reader = null;
            }
            transferringModFile = false;
            transferringTsFile = false;
            position = 0;
            isSealSignalSent.set(false);
            currentFile = effectiveTransferMod ? modFile : tsFile;
            transfer(clientManager, client);
            return false;
          }
        }
        if (PipeTransferIntegrityUtils.isCrcMismatch(status.getMessage())) {
          logCrcMismatch(status);
          sink.statusHandler().handle(status, status.getMessage(), tsFile.getName());
          return finishTransfer(false);
        }
        // Only handle the failed statuses to avoid string format performance overhead
        if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
            && status.getCode() != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
          sink.statusHandler()
              .handle(
                  status,
                  String.format(
                      DataNodePipeMessages.MESSAGE_SEAL_FILE_ARG_ERROR_RESULT_STATUS_ARG_FE3B82AC,
                      tsFile,
                      response.getStatus()),
                  tsFile.getName());
        }
      } catch (final Exception e) {
        onError(e);
        return false;
      }

      return finishTransfer(true);
    }

    // If the isSealSignalSent is false, then the response must be a PipeTransferFilePieceResp
    try {
      final PipeTransferFilePieceResp resp =
          PipeTransferFilePieceResp.fromTPipeTransferResp(response);

      // This case only happens when the connection is broken, and the connector is reconnected
      // to the receiver, then the receiver will redirect the file position to the last position
      final long code = resp.getStatus().getCode();

      if (code == TSStatusCode.PIPE_TRANSFER_FILE_OFFSET_RESET.getStatusCode()) {
        position = resp.getEndWritingOffset();
        reader.seek(position);
        LOGGER.info(DataNodePipeMessages.REDIRECT_FILE_POSITION_TO, position);
      } else {
        final TSStatus status = response.getStatus();
        if (PipeTransferIntegrityUtils.isCrcMismatch(status.getMessage())) {
          logCrcMismatch(status);
          sink.statusHandler().handle(status, status.getMessage(), tsFile.getName());
          return finishTransfer(false);
        }
        // Only handle the failed statuses to avoid string format performance overhead
        if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
            && status.getCode() != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
          sink.statusHandler().handle(status, response.getStatus().getMessage(), tsFile.getName());
        }
      }

      transfer(clientManager, client);
    } catch (final Exception e) {
      onError(e);
      return false;
    }

    return false; // due to seal transfer not yet completed
  }

  private void logReceiverReportedStructureCorruption(final TSStatus status) {
    LOGGER.warn(
        DataNodePipeMessages
            .LOG_RECEIVER_REPORTED_STRUCTURAL_CORRUPTION_IN_TSFILE_ARG_SENDER_SHA_256_ARG_RECEIVER_STATUS_ARG_026A14BB,
        tsFile,
        calculateSha256ForDiagnostic(),
        status);
  }

  private String calculateSha256ForDiagnostic() {
    return LOGGER.isDebugEnabled()
        ? PipeTransferIntegrityUtils.calculateSha256OrUnavailable(
            tsFile, DataNodePipeMessages.MESSAGE_UNKNOWN_AD921D60)
        : DataNodePipeMessages.MESSAGE_UNKNOWN_AD921D60;
  }

  private boolean finishTransfer(final boolean transferSucceeded) {
    try {
      closeReaderAndDeleteBatchFile(transferSucceeded);
    } finally {
      try {
        final int referenceCount = eventsReferenceCount.decrementAndGet();
        if (referenceCount <= 0) {
          sink.clearFileNotFoundRetryTimes(events);
          events.forEach(
              event ->
                  event.decreaseReferenceCount(PipeTransferTsFileHandler.class.getName(), true));
        }

        if (transferSucceeded) {
          if (events.size() <= 1 || LOGGER.isDebugEnabled()) {
            LOGGER.info(
                DataNodePipeMessages.SUCCESSFULLY_TRANSFERRED_FILE_COMMITTER_KEY_COMMIT_ID,
                tsFile,
                events.stream().map(EnrichedEvent::getCommitterKey).collect(Collectors.toList()),
                events.stream().map(EnrichedEvent::getCommitIds).collect(Collectors.toList()),
                referenceCount);
          } else {
            LOGGER.info(
                DataNodePipeMessages
                    .SUCCESSFULLY_TRANSFERRED_FILE_BATCHED_TABLEINSERTIONEVENTS_REFERENCE_COUNT,
                tsFile,
                referenceCount);
          }
        }
      } finally {
        releaseReadBufferAndReturnClient();
      }
    }
    return true;
  }

  private void logCrcMismatch(final TSStatus status) {
    LOGGER.error(
        DataNodePipeMessages
            .LOG_CRC_MISMATCH_WHILE_TRANSFERRING_TSFILE_ARG_SENDER_SHA_256_ARG_NETWORK_TRANSMISSION_CORRUPTED_THE_PAYLOAD_ARG_DE6B6FAD,
        tsFile,
        calculateSha256ForDiagnostic(),
        status);
  }

  @Override
  public synchronized void onError(final Exception exception) {
    try {
      super.onError(exception);
    } finally {
      releaseReadBufferAndReturnClient();
    }
  }

  @Override
  protected void onErrorInternal(final Exception exception) {
    try {
      if (client == null && isClientPoolBorrowTimeout(exception)) {
        final String endPoint = getClientPoolBorrowEndPoint(exception);
        PipeLogger.logWithDeduplicationKey(
            LOGGER::info,
            CLIENT_POOL_BORROW_TIMEOUT_DEDUPLICATION_KEY + ":" + endPoint,
            DataNodePipeMessages
                .LOG_TSFILEINSERTIONEVENT_ARG_COULD_NOT_BORROW_A_CLIENT_ARG_THE_TARGET_ENDPOINT_ARG_HAD_NO_IDLE_CLIENT_USUALLY_BECAUSE_ITS_CLIENT_LIMIT_WAS_REACHED_AND_ALL_CLIENTS_WERE_BORROWED_IN_FLIGHT_PIPE_RPC_COUNTS_BY_TYPE_ACROSS_THE_SHARED_POOL_ARE_ARG_CLIENTS_MAY_STAY_BORROWED_BETWEEN_REQUESTS_WHILE_A_TSFILE_IS_PROCESSED_SO_ACTIVE_COUNTS_CAN_BE_LOWER_THAN_BORROWED_CLIENT_COUNTS_LARGE_HISTORICAL_TSFILES_CAN_PROLONG_CLIENT_USE_THIS_TEMPORARY_SHORTAGE_DOES_NOT_INDICATE_SYNCHRONIZATION_FAILURE_THE_EVENT_WILL_BE_RETRIED_6977850E,
            tsFile,
            exception.getMessage(),
            endPoint,
            Objects.isNull(clientManager)
                ? "-"
                : clientManager.getInFlightPipeTransferRequestsByType());
      } else if (events.size() <= 1 || LOGGER.isDebugEnabled()) {
        PipeLogger.log(
            LOGGER::warn,
            exception,
            DataNodePipeMessages.FAILED_TO_TRANSFER_TSFILEINSERTIONEVENT_COMMITTER_KEY_COMMIT_ID,
            tsFile,
            events.stream().map(EnrichedEvent::getCommitterKey).collect(Collectors.toList()),
            events.stream().map(EnrichedEvent::getCommitIds).collect(Collectors.toList()));
      } else {
        PipeLogger.log(
            LOGGER::warn,
            exception,
            DataNodePipeMessages.FAILED_TO_TRANSFER_TSFILEINSERTIONEVENT_BATCHED_TABLE_EVENTS,
            tsFile);
      }
    } catch (final Exception e) {
      LOGGER.warn(DataNodePipeMessages.FAILED_TO_LOG_ERROR_WHEN_FAILED_TO, e);
    }

    try {
      if (Objects.nonNull(clientManager)) {
        clientManager.adjustTimeoutIfNecessary(exception);
      }
    } catch (final Exception e) {
      LOGGER.warn(DataNodePipeMessages.FAILED_TO_ADJUST_TIMEOUT_WHEN_FAILED_TO, e);
    }

    try {
      closeReaderAndDeleteBatchFile(false);
    } finally {
      try {
        releaseReadBufferAndReturnClient();
      } finally {
        if (eventsHadBeenAddedToRetryQueue.compareAndSet(false, true)) {
          sink.addFailureEventsToRetryQueue(events, exception, this);
        }
      }
    }
  }

  public static boolean isClientPoolBorrowTimeout(final Exception exception) {
    for (Throwable cause = exception; cause != null; cause = cause.getCause()) {
      if (cause instanceof ClientManagerException
          && cause.getCause() instanceof NoSuchElementException
          && cause.getCause().getMessage() != null
          && cause.getCause().getMessage().contains("Timeout waiting for idle object")) {
        return true;
      }
    }
    return false;
  }

  private static String getClientPoolBorrowEndPoint(final Exception exception) {
    return exception instanceof IoTDBDataNodeAsyncClientManager.ClientPoolBorrowException
        ? UrlUtils.convertTEndPointIpv4AndIpv6Url(
            ((IoTDBDataNodeAsyncClientManager.ClientPoolBorrowException) exception).getEndPoint())
        : "-";
  }

  private void returnClientIfNecessary() {
    if (client == null) {
      return;
    }

    if (sink.isClosed()) {
      closeClient();
      return;
    }

    client.setShouldReturnSelf(true);
    client.returnSelf(
        clientBorrowId,
        (e) -> {
          if (e instanceof IllegalStateException) {
            PipeLogger.log(
                ignored ->
                    LOGGER.info(DataNodePipeMessages.ILLEGAL_STATE_WHEN_RETURN_THE_CLIENT_TO),
                DataNodePipeMessages.ILLEGAL_STATE_WHEN_RETURN_THE_CLIENT_TO);
            return true;
          }
          return false;
        });
    client = null;
  }

  @Override
  protected void doTransfer(
      final AsyncPipeDataTransferServiceClient client, final TPipeTransferReq req)
      throws TException {
    if (client == null) {
      PipeLogger.log(
          ignored ->
              LOGGER.warn(
                  DataNodePipeMessages.CLIENT_HAS_BEEN_RETURNED_TO_THE_POOL,
                  sink.isClosed() ? "CLOSED" : "NOT CLOSED",
                  tsFile),
          DataNodePipeMessages.CLIENT_HAS_BEEN_RETURNED_TO_THE_POOL,
          sink.isClosed() ? "CLOSED" : "NOT CLOSED",
          tsFile);
      return;
    }

    transferWithOptionalRequestSlicing(client, req);
  }

  @Override
  public void clearEventsReferenceCount() {
    events.forEach(event -> event.clearReferenceCount(PipeTransferTsFileHandler.class.getName()));
  }

  private boolean advanceToNextFile() {
    if (transferMod && !transferringModFile) {
      transferringModFile = true;
      if (modFile != null && modFile.exists()) {
        effectiveTransferMod = true;
        conversionTaskId = generateConversionTaskId();
        currentFile = modFile;
        position = 0;
        return true;
      }

      // The mod file is an optional sidecar. It may have been cleaned up after the event was
      // created, so transfer the TsFile without modifications instead of creating a WithMod
      // request that the receiver can never finish.
      effectiveTransferMod = false;
      conversionTaskId = generateConversionTaskId();
      if (modFile != null) {
        LOGGER.warn(
            DataNodePipeMessages
                .LOG_TSFILE_ARG_MODIFICATION_FILE_ARG_IS_MISSING_TRANSFER_THE_TSFILE_WITHOUT_MODIFICATIONS_8588D1E9,
            tsFile,
            modFile);
      }
    }
    if (!transferringTsFile) {
      transferringTsFile = true;
      currentFile = tsFile;
      position = 0;
      return true;
    }
    return false;
  }

  private boolean openNextFile() throws IOException {
    while (advanceToNextFile()) {
      try {
        reader = new RandomAccessFile(currentFile, "r");
        return true;
      } catch (final FileNotFoundException e) {
        if (currentFile == modFile && effectiveTransferMod) {
          // Re-check after advanceToNextFile(). The sidecar can disappear in this small window.
          effectiveTransferMod = false;
          conversionTaskId = generateConversionTaskId();
          LOGGER.warn(
              DataNodePipeMessages
                  .LOG_TSFILE_ARG_MODIFICATION_FILE_ARG_IS_MISSING_TRANSFER_THE_TSFILE_WITHOUT_MODIFICATIONS_8588D1E9,
              tsFile,
              modFile);
          continue;
        }
        throw e;
      }
    }
    return false;
  }

  private String generateConversionTaskId() {
    return sink.shouldAsyncLoadTsFileOnTypeMismatch()
        ? PipeTransferTsFileSealWithModReq.generateConversionTaskId(
            sink.getSinkTaskId(), events, dataBaseName, outputIndex, effectiveTransferMod)
        : null;
  }

  @Override
  public synchronized void close() {
    try {
      closeReaderAndDeleteBatchFile(false);
    } finally {
      try {
        super.close();
      } finally {
        releaseReadBufferMemoryBlock();
      }
    }
  }

  private void closeReaderAndDeleteBatchFile(final boolean transferSucceeded) {
    final String errorMessage =
        transferSucceeded
            ? DataNodePipeMessages.FAILED_TO_CLOSE_FILE_READER_OR_DELETE_1
            : DataNodePipeMessages.FAILED_TO_CLOSE_FILE_READER_OR_DELETE;

    final RandomAccessFile readerToClose = reader;
    if (readerToClose != null) {
      try {
        RetryUtils.retryOnException(
            () -> {
              readerToClose.close();
              return null;
            });
        if (reader == readerToClose) {
          reader = null;
        }
      } catch (final IOException e) {
        LOGGER.warn(errorMessage, e);
      }
    }

    // Reader cleanup and generated-file cleanup are intentionally independent. A failed close
    // must not leave a tablet-batch TsFile behind.
    if (currentFile.exists()
        && events.stream().anyMatch(event -> !(event instanceof PipeTsFileInsertionEvent))) {
      try {
        RetryUtils.retryOnException(
            () -> {
              FileUtils.delete(currentFile);
              return null;
            });
      } catch (final IOException e) {
        LOGGER.warn(errorMessage, e);
      }
    }
  }

  private void releaseReadBufferAndReturnClient() {
    try {
      releaseReadBufferMemoryBlock();
    } finally {
      returnClientIfNecessary();
    }
  }

  private void releaseReadBufferMemoryBlock() {
    final PipeTsFileMemoryBlock block = memoryBlock;
    memoryBlock = null;
    readBuffer = null;
    if (block != null) {
      block.close();
    }
  }

  /**
   * @param timeoutMs CAN NOT BE UNLIMITED, otherwise it may cause deadlock.
   */
  private void waitForResourceEnough4Slicing(final long timeoutMs) throws InterruptedException {
    if (!PipeConfig.getInstance().isPipeSinkReadFileBufferMemoryControlEnabled()) {
      return;
    }

    final PipeMemoryManager memoryManager = PipeDataNodeResourceManager.memory();
    if (memoryManager.isEnough4TsFileSlicing()) {
      return;
    }

    final long startTime = System.currentTimeMillis();
    long lastRecordTime = startTime;

    final long memoryCheckIntervalMs =
        PipeConfig.getInstance().getPipeCheckMemoryEnoughIntervalMs();
    while (!memoryManager.isEnough4TsFileSlicing()) {
      Thread.sleep(memoryCheckIntervalMs);

      final long currentTime = System.currentTimeMillis();
      final double elapsedRecordTimeSeconds = (currentTime - lastRecordTime) / 1000.0;
      final double waitTimeSeconds = (currentTime - startTime) / 1000.0;
      if (elapsedRecordTimeSeconds > 10.0) {
        LOGGER.info(
            DataNodePipeMessages.WAIT_FOR_RESOURCE_ENOUGH_FOR_SLICING_TSFILE,
            tsFile,
            waitTimeSeconds);
        lastRecordTime = currentTime;
      } else if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(
            DataNodePipeMessages.WAIT_FOR_RESOURCE_ENOUGH_FOR_SLICING_TSFILE,
            tsFile,
            waitTimeSeconds);
      }

      if (waitTimeSeconds * 1000 > timeoutMs) {
        // should contain 'TimeoutException' in exception message
        throw new PipeException(
            String.format(
                DataNodePipeMessages.PIPE_EXCEPTION_TIMEOUTEXCEPTION_WAITED_S_SECONDS_8B31A3A5,
                waitTimeSeconds));
      }
    }

    final long currentTime = System.currentTimeMillis();
    final double waitTimeSeconds = (currentTime - startTime) / 1000.0;
    LOGGER.info(
        DataNodePipeMessages.WAIT_FOR_RESOURCE_ENOUGH_FOR_SLICING_TSFILE, tsFile, waitTimeSeconds);
  }
}
