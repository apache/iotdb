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
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeTsFileMemoryBlock;
import org.apache.iotdb.db.pipe.sink.client.IoTDBDataNodeAsyncClientManager;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFilePieceReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFilePieceWithModReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFileSealReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFileSealWithModReq;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.IoTDBDataRegionAsyncSink;
import org.apache.iotdb.pipe.api.exception.PipeConnectionException;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.apache.commons.io.FileUtils;
import org.apache.thrift.TException;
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
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

public class PipeTransferTsFileHandler extends PipeTransferTrackableHandler {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeTransferTsFileHandler.class);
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
    conversionTaskId = generateConversionTaskId();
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

  public void transfer(
      final IoTDBDataNodeAsyncClientManager clientManager,
      final AsyncPipeDataTransferServiceClient client)
      throws TException, IOException {
    this.clientManager = clientManager;

    if (client == null) {
      PipeLogger.log(
          LOGGER::warn,
          "Client has been returned to the pool. Current handler status is %s. Will not transfer %s.",
          sink.isClosed() ? "CLOSED" : "NOT CLOSED",
          tsFile);
      onError(new PipeConnectionException("Client has been returned to the pool."));
      return;
    }

    bindClient(client);

    // Delay creation of resources to avoid OOM or too many open files
    if (readBuffer == null) {
      memoryBlock =
          PipeDataNodeResourceManager.memory().forceAllocateForTsFileWithRetry(readFileBufferSize);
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

        final TPipeTransferReq uncompressedReq;
        if (effectiveTransferMod) {
          uncompressedReq =
              PipeTransferTsFileSealWithModReq.toTPipeTransferReq(
                      modFile.getName(),
                      modFile.length(),
                      tsFile.getName(),
                      tsFile.length(),
                      dataBaseName,
                      sink.shouldWaitForSchemaBeforeLoad())
                  .setConversionTaskInfo(
                      conversionTaskId, sink.shouldAsyncLoadTsFileOnTypeMismatch());
        } else if (conversionTaskId != null
            || dataBaseName != null
            || sink.shouldWaitForSchemaBeforeLoad()) {
          uncompressedReq =
              PipeTransferTsFileSealWithModReq.toTPipeTransferReq(
                      tsFile.getName(),
                      tsFile.length(),
                      dataBaseName,
                      sink.shouldWaitForSchemaBeforeLoad())
                  .setConversionTaskInfo(
                      conversionTaskId, sink.shouldAsyncLoadTsFileOnTypeMismatch());
        } else {
          uncompressedReq =
              PipeTransferTsFileSealReq.toTPipeTransferReq(tsFile.getName(), tsFile.length());
        }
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
                      "Seal file %s error, result status %s.", tsFile, response.getStatus()),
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
        LOGGER.info("Redirect file position to {}.", position);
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
                "Successfully transferred file {} (committer key={}, commit id={}, reference count={}).",
                tsFile,
                events.stream().map(EnrichedEvent::getCommitterKey).collect(Collectors.toList()),
                events.stream().map(EnrichedEvent::getCommitIds).collect(Collectors.toList()),
                referenceCount);
          } else {
            LOGGER.info(
                "Successfully transferred file {} (batched TableInsertionEvents, reference count={}).",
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
      if (events.size() <= 1 || LOGGER.isDebugEnabled()) {
        PipeLogger.log(
            LOGGER::warn,
            exception,
            "Failed to transfer TsFileInsertionEvent %s (committer key %s, commit id %s).",
            tsFile,
            events.stream().map(EnrichedEvent::getCommitterKey).collect(Collectors.toList()),
            events.stream().map(EnrichedEvent::getCommitIds).collect(Collectors.toList()));
      } else {
        PipeLogger.log(
            LOGGER::warn,
            exception,
            "Failed to transfer TsFileInsertionEvent %s (batched TableInsertionEvents).",
            tsFile);
      }
    } catch (final Exception e) {
      LOGGER.warn("Failed to log error when failed to transfer file.", e);
    }

    try {
      if (Objects.nonNull(clientManager)) {
        clientManager.adjustTimeoutIfNecessary(exception);
      }
    } catch (final Exception e) {
      LOGGER.warn("Failed to adjust timeout when failed to transfer file.", e);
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
                LOGGER::info,
                "Illegal state when return the client to object pool, maybe the pool is already cleared. Will ignore.");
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
          LOGGER::warn,
          "Client has been returned to the pool. Current handler status is %s. Will not transfer %s.",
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
            "TsFile {}: modification file {} is missing, transfer the TsFile without modifications.",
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
              "TsFile {}: modification file {} is missing, transfer the TsFile without modifications.",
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
            ? "Failed to close file reader or delete tsFile after successful transfer."
            : "Failed to close file reader or delete tsFile.";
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
            "Wait for resource enough for slicing tsfile {} for {} seconds.",
            tsFile,
            waitTimeSeconds);
        lastRecordTime = currentTime;
      } else if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(
            "Wait for resource enough for slicing tsfile {} for {} seconds.",
            tsFile,
            waitTimeSeconds);
      }

      if (waitTimeSeconds * 1000 > timeoutMs) {
        // should contain 'TimeoutException' in exception message
        throw new PipeException(
            String.format("TimeoutException: Waited %s seconds", waitTimeSeconds));
      }
    }

    final long currentTime = System.currentTimeMillis();
    final double waitTimeSeconds = (currentTime - startTime) / 1000.0;
    LOGGER.info(
        "Wait for resource enough for slicing tsfile {} for {} seconds.", tsFile, waitTimeSeconds);
  }
}
