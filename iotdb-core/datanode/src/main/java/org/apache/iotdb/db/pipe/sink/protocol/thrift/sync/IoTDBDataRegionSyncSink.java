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

package org.apache.iotdb.db.pipe.sink.protocol.thrift.sync;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.pipe.agent.task.progress.CommitterKey;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.event.EnrichedEvent;
import org.apache.iotdb.commons.pipe.sink.client.IoTDBSyncClient;
import org.apache.iotdb.commons.pipe.sink.limiter.PipeEndPointRateLimiter;
import org.apache.iotdb.commons.pipe.sink.limiter.TsFileSendRateLimiter;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferIntegrityUtils;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferFilePieceReq;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.response.PipeTransferFilePieceResp;
import org.apache.iotdb.commons.utils.RetryUtils;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.event.common.deletion.PipeDeleteDataNodeEvent;
import org.apache.iotdb.db.pipe.event.common.heartbeat.PipeHeartbeatEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeInsertNodeTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.terminate.PipeTerminateEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.metric.overview.PipeResourceMetrics;
import org.apache.iotdb.db.pipe.metric.sink.PipeDataRegionSinkMetrics;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryBlockCategory;
import org.apache.iotdb.db.pipe.resource.memory.PipeTsFileMemoryBlock;
import org.apache.iotdb.db.pipe.sink.client.IoTDBDataNodeSyncClientManager;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.batch.PipeTabletEventBatch;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.batch.PipeTabletEventPlainBatch;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.batch.PipeTabletEventTsFileBatch;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.batch.PipeTransferBatchReqBuilder;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferPlanNodeReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletInsertNodeReqV2;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletRawReqV2;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFilePieceReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFilePieceWithModReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFileSealWithModReq;
import org.apache.iotdb.db.pipe.sink.util.cacher.LeaderCacheUtils;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertNode;
import org.apache.iotdb.metrics.type.Histogram;
import org.apache.iotdb.pipe.api.annotation.TableModel;
import org.apache.iotdb.pipe.api.annotation.TreeModel;
import org.apache.iotdb.pipe.api.customizer.configuration.PipeConnectorRuntimeConfiguration;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;
import org.apache.iotdb.pipe.api.event.dml.insertion.TsFileInsertionEvent;
import org.apache.iotdb.pipe.api.exception.PipeConnectionException;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.apache.tsfile.exception.write.WriteProcessException;
import org.apache.tsfile.external.commons.io.FileUtils;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.NoSuchFileException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.BooleanSupplier;

import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_ENABLE_SEND_TSFILE_LIMIT;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_ENABLE_SEND_TSFILE_LIMIT_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_ENABLE_SEND_TSFILE_LIMIT;

@TreeModel
@TableModel
public class IoTDBDataRegionSyncSink extends IoTDBDataNodeSyncSink {

  private static final Logger LOGGER = LoggerFactory.getLogger(IoTDBDataRegionSyncSink.class);
  private static final long IGNORED_TRANSFER_POSITION = -1L;

  private PipeTransferBatchReqBuilder tabletBatchBuilder;
  private boolean enableSendTsFileLimit;

  @Override
  public void customize(
      final PipeParameters parameters, final PipeConnectorRuntimeConfiguration configuration)
      throws Exception {
    super.customize(parameters, configuration);

    // tablet batch mode configuration
    if (isTabletBatchModeEnabled) {
      tabletBatchBuilder =
          new PipeTransferBatchReqBuilder(parameters, clientManager::getLeaderEndPoint);
    }

    enableSendTsFileLimit =
        parameters.getBooleanOrDefault(
            Arrays.asList(SINK_ENABLE_SEND_TSFILE_LIMIT, CONNECTOR_ENABLE_SEND_TSFILE_LIMIT),
            CONNECTOR_ENABLE_SEND_TSFILE_LIMIT_DEFAULT_VALUE);
  }

  @Override
  protected PipeTransferFilePieceReq getTransferSingleFilePieceReq(
      final String fileName, final long position, final byte[] payLoad) throws IOException {
    return PipeTransferTsFilePieceReq.toTPipeTransferReq(fileName, position, payLoad);
  }

  @Override
  protected PipeTransferFilePieceReq getTransferMultiFilePieceReq(
      final String fileName, final long position, final byte[] payLoad) throws IOException {
    return PipeTransferTsFilePieceWithModReq.toTPipeTransferReq(fileName, position, payLoad);
  }

  @Override
  protected void mayLimitRateAndRecordIO(final long requiredBytes) {
    mayLimitRateAndRecordIO(requiredBytes, () -> true);
  }

  private boolean mayLimitRateAndRecordIO(
      final long requiredBytes, final BooleanSupplier canContinue) {
    PipeResourceMetrics.getInstance().recordDiskIO(requiredBytes);
    if (enableSendTsFileLimit) {
      return TsFileSendRateLimiter.getInstance().acquire(requiredBytes, canContinue);
    }
    return canContinue.getAsBoolean();
  }

  @Override
  public void transfer(final TabletInsertionEvent tabletInsertionEvent) throws Exception {
    // PipeProcessor can change the type of TabletInsertionEvent
    if (!(tabletInsertionEvent instanceof PipeInsertNodeTabletInsertionEvent)
        && !(tabletInsertionEvent instanceof PipeRawTabletInsertionEvent)) {
      LOGGER.warn(
          DataNodePipeMessages
              .IOTDBTHRIFTSYNCCONNECTOR_ONLY_SUPPORT_PIPEINSERTNODETABLETINSERTIONEVENT_AND_PIP,
          tabletInsertionEvent);
      return;
    }

    try {
      if (isTabletBatchModeEnabled) {
        try {
          tabletBatchBuilder.onEvent(tabletInsertionEvent);
        } catch (final PipeRuntimeOutOfMemoryCriticalException memoryException) {
          try {
            doTransferWrapper();
          } catch (final Exception transferException) {
            transferException.addSuppressed(memoryException);
            throw transferException;
          }
          tabletBatchBuilder.onEvent(tabletInsertionEvent);
        }
        doTransferWrapper();
      } else {
        if (tabletInsertionEvent instanceof PipeInsertNodeTabletInsertionEvent) {
          doTransferWrapper((PipeInsertNodeTabletInsertionEvent) tabletInsertionEvent);
        } else {
          doTransferWrapper((PipeRawTabletInsertionEvent) tabletInsertionEvent);
        }
      }
    } catch (final Exception e) {
      throw new PipeConnectionException(
          String.format(
              DataNodePipeMessages
                  .PIPE_EXCEPTION_FAILED_TO_TRANSFER_TABLET_INSERTION_EVENT_S_BECAUSE_S_9710318F,
              ((EnrichedEvent) tabletInsertionEvent).coreReportMessage(),
              e.getMessage()),
          e);
    }
  }

  @Override
  public void transfer(final TsFileInsertionEvent tsFileInsertionEvent) throws Exception {
    // PipeProcessor can change the type of tsFileInsertionEvent
    if (!(tsFileInsertionEvent instanceof PipeTsFileInsertionEvent)) {
      LOGGER.warn(
          DataNodePipeMessages
              .IOTDBTHRIFTSYNCCONNECTOR_ONLY_SUPPORT_PIPETSFILEINSERTIONEVENT_IGNORE,
          tsFileInsertionEvent);
      return;
    }

    try {
      // In order to commit in order
      if (isTabletBatchModeEnabled && !tabletBatchBuilder.isEmpty()) {
        doTransferWrapper();
      }

      doTransferWrapper((PipeTsFileInsertionEvent) tsFileInsertionEvent);
    } catch (final Exception e) {
      throw new PipeConnectionException(
          String.format(
              DataNodePipeMessages
                  .PIPE_EXCEPTION_FAILED_TO_TRANSFER_TSFILE_INSERTION_EVENT_S_BECAUSE_S_21AD3263,
              ((PipeTsFileInsertionEvent) tsFileInsertionEvent).coreReportMessage(),
              e.getMessage()),
          e);
    }
  }

  @Override
  public void transfer(final Event event) throws Exception {
    if (event instanceof PipeDeleteDataNodeEvent) {
      doTransferWrapper((PipeDeleteDataNodeEvent) event);
      return;
    }

    // in order to commit in order
    if (isTabletBatchModeEnabled && !tabletBatchBuilder.isEmpty()) {
      doTransferWrapper();
    }

    if (!(event instanceof PipeHeartbeatEvent || event instanceof PipeTerminateEvent)) {
      LOGGER.warn(
          DataNodePipeMessages.IOTDBTHRIFTSYNCCONNECTOR_DOES_NOT_SUPPORT_TRANSFERRING_GENERIC_EVENT,
          event);
    }
  }

  private void doTransferWrapper(final PipeDeleteDataNodeEvent pipeDeleteDataNodeEvent)
      throws PipeException {
    // We increase the reference count for this event to determine if the event may be released.
    if (!pipeDeleteDataNodeEvent.increaseReferenceCount(IoTDBDataRegionSyncSink.class.getName())) {
      return;
    }
    try {
      doTransfer(pipeDeleteDataNodeEvent);
    } finally {
      pipeDeleteDataNodeEvent.decreaseReferenceCount(
          IoTDBDataRegionSyncSink.class.getName(), false);
    }
  }

  private void doTransfer(final PipeDeleteDataNodeEvent pipeDeleteDataNodeEvent)
      throws PipeException {
    final Pair<IoTDBSyncClient, Boolean> clientAndStatus = clientManager.getClient();

    final TPipeTransferResp resp;
    try {
      final TPipeTransferReq req =
          compressIfNeeded(
              PipeTransferPlanNodeReq.toTPipeTransferReq(
                  pipeDeleteDataNodeEvent.getDeleteDataNode()));
      if (!rateLimitIfNeededAndCheckPipeAlive(
          pipeDeleteDataNodeEvent.getPipeName(),
          pipeDeleteDataNodeEvent.getCreationTime(),
          clientAndStatus.getLeft().getEndPoint(),
          req.getBody().length)) {
        return;
      }
      resp = clientAndStatus.getLeft().pipeTransfer(req);
    } catch (final Exception e) {
      clientAndStatus.setRight(false);
      throw new PipeConnectionException(
          String.format(
              DataNodePipeMessages
                  .PIPE_EXCEPTION_NETWORK_ERROR_WHEN_TRANSFER_DELETION_S_BECAUSE_S_3B250B4B,
              pipeDeleteDataNodeEvent.getDeleteDataNode().getType(),
              e.getMessage()),
          e);
    }

    final TSStatus status = resp.getStatus();
    // Only handle the failed statuses to avoid string format performance overhead
    if (resp.getStatus().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
        && resp.getStatus().getCode() != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
      receiverStatusHandler.handle(
          status,
          String.format(
              DataNodePipeMessages.MESSAGE_TRANSFER_DELETION_ARG_ERROR_RESULT_STATUS_ARG_EA5C7560,
              pipeDeleteDataNodeEvent.getDeleteDataNode().getType(),
              status),
          pipeDeleteDataNodeEvent.getDeleteDataNode().toString(),
          true);
    }

    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(
          DataNodePipeMessages.SUCCESSFULLY_TRANSFERRED_DELETION_EVENT, pipeDeleteDataNodeEvent);
    }
  }

  private void doTransferWrapper() throws IOException, WriteProcessException {
    for (final Pair<TEndPoint, PipeTabletEventBatch> nonEmptyAndShouldEmitBatch :
        tabletBatchBuilder.getAllNonEmptyAndShouldEmitBatches()) {
      doTransferWrapper(nonEmptyAndShouldEmitBatch);
    }
  }

  private void doTransferWrapper(final Pair<TEndPoint, PipeTabletEventBatch> endPointAndBatch)
      throws IOException, WriteProcessException {
    final PipeTabletEventBatch batch = endPointAndBatch.getRight();
    if (batch instanceof PipeTabletEventPlainBatch) {
      doTransfer(endPointAndBatch.getLeft(), (PipeTabletEventPlainBatch) batch);
    } else if (batch instanceof PipeTabletEventTsFileBatch) {
      doTransfer((PipeTabletEventTsFileBatch) batch);
    } else {
      LOGGER.warn(DataNodePipeMessages.UNSUPPORTED_BATCH_TYPE, batch.getClass());
    }
    batch.decreaseEventsReferenceCount(IoTDBDataRegionSyncSink.class.getName(), true);
    batch.onSuccess();
  }

  private void doTransfer(
      final TEndPoint endPoint, final PipeTabletEventPlainBatch batchToTransfer) {
    final Pair<IoTDBSyncClient, Boolean> clientAndStatus = clientManager.getClient(endPoint);

    final TPipeTransferResp resp;
    try {
      final TPipeTransferReq uncompressedReq = batchToTransfer.toTPipeTransferReq();
      final long uncompressedSize = uncompressedReq.getBody().length;

      final TPipeTransferReq req = compressIfNeeded(uncompressedReq);
      final long compressedSize = req.getBody().length;

      final double compressionRatio = (double) compressedSize / uncompressedSize;

      for (final Map.Entry<Pair<String, Long>, Long> entry :
          batchToTransfer.getPipe2BytesAccumulated().entrySet()) {
        if (!rateLimitIfNeededAndCheckPipeAlive(
            entry.getKey().getLeft(),
            entry.getKey().getRight(),
            clientAndStatus.getLeft().getEndPoint(),
            (long) (entry.getValue() * compressionRatio))) {
          return;
        }
      }

      resp = clientAndStatus.getLeft().pipeTransfer(req);
    } catch (final Exception e) {
      clientAndStatus.setRight(false);
      throw new PipeConnectionException(
          String.format(
              DataNodePipeMessages
                  .PIPE_EXCEPTION_NETWORK_ERROR_WHEN_TRANSFER_TABLET_BATCH_BECAUSE_S_6BEC52E7,
              e.getMessage()),
          e);
    }

    final TSStatus status = resp.getStatus();
    // Only handle the failed statuses to avoid string format performance overhead
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
        && status.getCode() != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
      receiverStatusHandler.handle(
          resp.getStatus(),
          String.format(
              DataNodePipeMessages
                  .MESSAGE_TRANSFER_PIPETRANSFERTABLETBATCHREQ_ERROR_RESULT_STATUS_ARG_5F084FBA,
              resp.status),
          batchToTransfer.deepCopyEvents().toString());
    }

    for (final Pair<String, TEndPoint> redirectPair :
        LeaderCacheUtils.parseRecommendedRedirections(status)) {
      clientManager.updateLeaderCache(redirectPair.getLeft(), redirectPair.getRight());
    }
  }

  private void doTransfer(final PipeTabletEventTsFileBatch batchToTransfer)
      throws IOException, WriteProcessException {
    final List<Pair<String, File>> dbTsFilePairs = batchToTransfer.sealTsFiles();
    final Map<Pair<String, Long>, Double> pipe2WeightMap = batchToTransfer.deepCopyPipe2WeightMap();
    final List<EnrichedEvent> events = batchToTransfer.deepCopyEvents();

    try {
      for (int outputIndex = 0; outputIndex < dbTsFilePairs.size(); outputIndex++) {
        final Pair<String, File> dbTsFile = dbTsFilePairs.get(outputIndex);
        doTransfer(pipe2WeightMap, dbTsFile.right, null, dbTsFile.left, events, outputIndex);
      }
    } finally {
      for (final Pair<String, File> dbTsFile : dbTsFilePairs) {
        try {
          RetryUtils.retryOnException(
              () -> {
                FileUtils.delete(dbTsFile.right);
                return null;
              });
        } catch (final NoSuchFileException e) {
          LOGGER.info(DataNodePipeMessages.THE_FILE_IS_NOT_FOUND_MAY_ALREADY, dbTsFile);
        } catch (final Exception e) {
          LOGGER.warn(DataNodePipeMessages.FAILED_TO_DELETE_BATCH_FILE_THIS_FILE, dbTsFile);
        }
      }
    }
  }

  private void doTransferWrapper(
      final PipeInsertNodeTabletInsertionEvent pipeInsertNodeTabletInsertionEvent)
      throws PipeException {
    // We increase the reference count for this event to determine if the event may be released.
    if (!pipeInsertNodeTabletInsertionEvent.increaseReferenceCount(
        IoTDBDataRegionSyncSink.class.getName())) {
      return;
    }
    try {
      doTransfer(pipeInsertNodeTabletInsertionEvent);
    } finally {
      pipeInsertNodeTabletInsertionEvent.decreaseReferenceCount(
          IoTDBDataRegionSyncSink.class.getName(), false);
    }
  }

  private void doTransfer(
      final PipeInsertNodeTabletInsertionEvent pipeInsertNodeTabletInsertionEvent)
      throws PipeException {
    final TPipeTransferResp resp;

    Pair<IoTDBSyncClient, Boolean> clientAndStatus = null;
    try {
      // getDeviceId() may return null for InsertRowsNode, will be equal to getClient(null)
      clientAndStatus = clientManager.getClient(pipeInsertNodeTabletInsertionEvent.getDeviceId());

      final InsertNode insertNode = pipeInsertNodeTabletInsertionEvent.getInsertNode();
      final TPipeTransferReq req =
          compressIfNeeded(
              PipeTransferTabletInsertNodeReqV2.toTPipeTransferReq(
                  insertNode,
                  pipeInsertNodeTabletInsertionEvent.isTableModelEvent()
                      ? pipeInsertNodeTabletInsertionEvent.getTableModelDatabaseName()
                      : pipeInsertNodeTabletInsertionEvent.getTreeModelDatabaseName()));
      if (!rateLimitIfNeededAndCheckPipeAlive(
          pipeInsertNodeTabletInsertionEvent.getPipeName(),
          pipeInsertNodeTabletInsertionEvent.getCreationTime(),
          clientAndStatus.getLeft().getEndPoint(),
          req.getBody().length)) {
        return;
      }
      resp = clientAndStatus.getLeft().pipeTransfer(req);
    } catch (final Exception e) {
      if (clientAndStatus != null) {
        clientAndStatus.setRight(false);
      }
      throw new PipeConnectionException(
          String.format(
              DataNodePipeMessages
                  .PIPE_EXCEPTION_NETWORK_ERROR_WHEN_TRANSFER_INSERT_NODE_TABLET_INSERTION_D993C7AB,
              e.getMessage()),
          e);
    }

    final TSStatus status = resp.getStatus();
    // Only handle the failed statuses to avoid string format performance overhead
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
        && status.getCode() != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
      receiverStatusHandler.handle(
          status,
          String.format(
              DataNodePipeMessages
                  .MESSAGE_TRANSFER_PIPEINSERTNODETABLETINSERTIONEVENT_ARG_ERROR_RESULT_STATUS_ARG_91AFC115,
              pipeInsertNodeTabletInsertionEvent.coreReportMessage(),
              status),
          pipeInsertNodeTabletInsertionEvent.toString());
    }
    if (status.isSetRedirectNode()) {
      clientManager.updateLeaderCache(
          // pipeInsertNodeTabletInsertionEvent.getDeviceId() is null for InsertRowsNode
          pipeInsertNodeTabletInsertionEvent.getDeviceId(), status.getRedirectNode());
    }
    for (final Pair<String, TEndPoint> redirectPair :
        LeaderCacheUtils.parseRecommendedRedirections(status)) {
      clientManager.updateLeaderCache(redirectPair.getLeft(), redirectPair.getRight());
    }
  }

  private void doTransferWrapper(final PipeRawTabletInsertionEvent pipeRawTabletInsertionEvent)
      throws PipeException {
    // We increase the reference count for this event to determine if the event may be released.
    if (!pipeRawTabletInsertionEvent.increaseReferenceCount(
        IoTDBDataRegionSyncSink.class.getName())) {
      return;
    }
    try {
      doTransfer(pipeRawTabletInsertionEvent);
    } finally {
      pipeRawTabletInsertionEvent.decreaseReferenceCount(
          IoTDBDataRegionSyncSink.class.getName(), false);
    }
  }

  private void doTransfer(final PipeRawTabletInsertionEvent pipeRawTabletInsertionEvent)
      throws PipeException {
    final Pair<IoTDBSyncClient, Boolean> clientAndStatus =
        clientManager.getClient(pipeRawTabletInsertionEvent.getDeviceId());
    final TPipeTransferResp resp;

    try {
      final TPipeTransferReq req =
          compressIfNeeded(
              PipeTransferTabletRawReqV2.toTPipeTransferReq(
                  pipeRawTabletInsertionEvent.convertToTablet(),
                  pipeRawTabletInsertionEvent.isAligned(),
                  pipeRawTabletInsertionEvent.isTableModelEvent()
                      ? pipeRawTabletInsertionEvent.getTableModelDatabaseName()
                      : pipeRawTabletInsertionEvent.getTreeModelDatabaseName()));
      if (!rateLimitIfNeededAndCheckPipeAlive(
          pipeRawTabletInsertionEvent.getPipeName(),
          pipeRawTabletInsertionEvent.getCreationTime(),
          clientAndStatus.getLeft().getEndPoint(),
          req.getBody().length)) {
        return;
      }
      resp = clientAndStatus.getLeft().pipeTransfer(req);
    } catch (final Exception e) {
      clientAndStatus.setRight(false);
      throw new PipeConnectionException(
          String.format(
              DataNodePipeMessages
                  .PIPE_EXCEPTION_NETWORK_ERROR_WHEN_TRANSFER_RAW_TABLET_INSERTION_EVENT_BECAUSE_D8ACEC3C,
              e.getMessage()),
          e);
    }

    final TSStatus status = resp.getStatus();
    // Only handle the failed statuses to avoid string format performance overhead
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
        && status.getCode() != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
      receiverStatusHandler.handle(
          status,
          String.format(
              DataNodePipeMessages
                  .MESSAGE_TRANSFER_PIPERAWTABLETINSERTIONEVENT_ARG_ERROR_RESULT_STATUS_ARG_6B130B80,
              pipeRawTabletInsertionEvent.coreReportMessage(),
              status),
          pipeRawTabletInsertionEvent.toString());
    }
    if (status.isSetRedirectNode()) {
      clientManager.updateLeaderCache(
          pipeRawTabletInsertionEvent.getDeviceId(), status.getRedirectNode());
    }
  }

  private void doTransferWrapper(final PipeTsFileInsertionEvent pipeTsFileInsertionEvent)
      throws PipeException, IOException {
    // We increase the reference count for this event to determine if the event may be released.
    if (!pipeTsFileInsertionEvent.increaseReferenceCount(IoTDBDataRegionSyncSink.class.getName())) {
      return;
    }
    try {
      doTransfer(
          Collections.singletonMap(
              new Pair<>(
                  pipeTsFileInsertionEvent.getPipeName(),
                  pipeTsFileInsertionEvent.getCreationTime()),
              1.0),
          pipeTsFileInsertionEvent.getTsFile(),
          pipeTsFileInsertionEvent.isWithMod() ? pipeTsFileInsertionEvent.getModFile() : null,
          pipeTsFileInsertionEvent.isTableModelEvent()
              ? pipeTsFileInsertionEvent.getTableModelDatabaseName()
              : pipeTsFileInsertionEvent.getTreeModelDatabaseName(),
          Collections.singletonList(pipeTsFileInsertionEvent),
          0);
    } finally {
      pipeTsFileInsertionEvent.decreaseReferenceCount(
          IoTDBDataRegionSyncSink.class.getName(), false);
    }
  }

  private void doTransfer(
      final Map<Pair<String, Long>, Double> pipeName2WeightMap,
      final File tsFile,
      final File modFile,
      final String dataBaseName,
      final Iterable<? extends EnrichedEvent> events,
      final int outputIndex)
      throws PipeException, IOException {

    final Pair<IoTDBSyncClient, Boolean> clientAndStatus = clientManager.getClient();
    final String conversionTaskId =
        shouldAsyncLoadTsFileOnTypeMismatch
            ? PipeTransferTsFileSealWithModReq.generateConversionTaskId(
                sinkTaskId,
                events,
                dataBaseName,
                outputIndex,
                Objects.nonNull(modFile) && clientManager.supportModsIfIsDataNodeReceiver())
            : null;

    final boolean transferMod =
        Objects.nonNull(modFile) && clientManager.supportModsIfIsDataNodeReceiver();
    final EnrichedEvent memoryAssigner =
        pipeName2WeightMap.size() == 1 && events.iterator().hasNext()
            ? events.iterator().next()
            : null;
    TPipeTransferResp resp = null;
    for (int attempt = 0; attempt < 2; attempt++) {
      final boolean crcEnabled = attempt > 0;
      if (transferMod
          && !transferFilePieces(
              pipeName2WeightMap, modFile, clientAndStatus, true, crcEnabled, memoryAssigner)) {
        return;
      }
      if (!transferFilePieces(
          pipeName2WeightMap, tsFile, clientAndStatus, transferMod, crcEnabled, memoryAssigner)) {
        return;
      }
      resp =
          transferTsFileSeal(
              pipeName2WeightMap,
              clientAndStatus,
              tsFile,
              modFile,
              transferMod,
              dataBaseName,
              conversionTaskId,
              crcEnabled);
      if (resp == null) {
        return;
      }
      if (attempt == 0 && PipeTransferIntegrityUtils.isStructureCorruption(resp.getStatus())) {
        continue;
      }
      break;
    }

    final TSStatus status = resp.getStatus();
    if (handleCrcMismatch(tsFile, status)) {
      return;
    }
    if (PipeTransferIntegrityUtils.isStructureCorruption(status)) {
      logReceiverReportedStructureCorruption(tsFile, status);
    }
    // Only handle the failed statuses to avoid string format performance overhead
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
        && status.getCode() != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
      receiverStatusHandler.handle(
          resp.getStatus(),
          String.format(
              DataNodePipeMessages.MESSAGE_SEAL_FILE_ARG_ERROR_RESULT_STATUS_ARG_FE3B82AC,
              tsFile,
              resp.getStatus()),
          tsFile.getName());
    }

    LOGGER.info(DataNodePipeMessages.SUCCESSFULLY_TRANSFERRED_FILE, tsFile);
  }

  private boolean handleCrcMismatch(final File file, final TSStatus status) {
    if (!PipeTransferIntegrityUtils.isCrcMismatch(status.getMessage())) {
      return false;
    }
    logCrcMismatch(file, status);
    receiverStatusHandler.handle(status, status.getMessage(), file.getName());
    return true;
  }

  private TPipeTransferResp transferTsFileSeal(
      final Map<Pair<String, Long>, Double> pipeName2WeightMap,
      final Pair<IoTDBSyncClient, Boolean> clientAndStatus,
      final File tsFile,
      final File modFile,
      final boolean transferMod,
      final String dataBaseName,
      final String conversionTaskId,
      final boolean crcEnabled)
      throws PipeException {
    try {
      final TPipeTransferReq uncompressedReq =
          transferMod
              ? PipeTransferTsFileSealWithModReq.toTPipeTransferReq(
                      modFile.getName(),
                      modFile.length(),
                      tsFile.getName(),
                      tsFile.length(),
                      dataBaseName,
                      shouldWaitForSchemaBeforeLoad)
                  .setConversionTaskInfo(conversionTaskId, shouldAsyncLoadTsFileOnTypeMismatch)
              : PipeTransferTsFileSealWithModReq.toTPipeTransferReq(
                      tsFile.getName(),
                      tsFile.length(),
                      dataBaseName,
                      shouldWaitForSchemaBeforeLoad)
                  .setConversionTaskInfo(conversionTaskId, shouldAsyncLoadTsFileOnTypeMismatch);
      if (crcEnabled) {
        PipeTransferIntegrityUtils.setCrc32(uncompressedReq);
      }
      final TPipeTransferReq req = compressIfNeeded(uncompressedReq);
      if (!rateLimitAndCheckPipeGenerations(
          pipeName2WeightMap, clientAndStatus.getLeft().getEndPoint(), req.getBody().length)) {
        return null;
      }
      return clientAndStatus.getLeft().pipeTransfer(req);
    } catch (final Exception e) {
      clientAndStatus.setRight(false);
      clientManager.adjustTimeoutIfNecessary(e);
      throw new PipeConnectionException(
          String.format(
              DataNodePipeMessages.PIPE_EXCEPTION_NETWORK_ERROR_WHEN_SEAL_FILE_S_BECAUSE_S_DC87F263,
              tsFile,
              e.getMessage()),
          e);
    }
  }

  private void logReceiverReportedStructureCorruption(final File tsFile, final TSStatus status) {
    final String sha256 =
        LOGGER.isDebugEnabled()
            ? PipeTransferIntegrityUtils.calculateSha256OrUnavailable(
                tsFile, DataNodePipeMessages.MESSAGE_UNKNOWN_AD921D60)
            : DataNodePipeMessages.MESSAGE_UNKNOWN_AD921D60;
    LOGGER.warn(
        DataNodePipeMessages
            .LOG_RECEIVER_REPORTED_STRUCTURAL_CORRUPTION_IN_TSFILE_ARG_SENDER_SHA_256_ARG_RECEIVER_STATUS_ARG_026A14BB,
        tsFile,
        sha256,
        status);
  }

  private void logCrcMismatch(final File tsFile, final TSStatus status) {
    final String sha256 =
        LOGGER.isDebugEnabled()
            ? PipeTransferIntegrityUtils.calculateSha256OrUnavailable(
                tsFile, DataNodePipeMessages.MESSAGE_UNKNOWN_AD921D60)
            : DataNodePipeMessages.MESSAGE_UNKNOWN_AD921D60;
    LOGGER.error(
        DataNodePipeMessages
            .LOG_CRC_MISMATCH_WHILE_TRANSFERRING_TSFILE_ARG_SENDER_SHA_256_ARG_NETWORK_TRANSMISSION_CORRUPTED_THE_PAYLOAD_ARG_DE6B6FAD,
        tsFile,
        sha256,
        status);
  }

  @Override
  protected boolean transferFilePieces(
      final Map<Pair<String, Long>, Double> pipe2WeightMap,
      final File file,
      final Pair<IoTDBSyncClient, Boolean> clientAndStatus,
      final boolean isMultiFile)
      throws PipeException, IOException {
    return transferFilePieces(pipe2WeightMap, file, clientAndStatus, isMultiFile, false, null);
  }

  private boolean transferFilePieces(
      final Map<Pair<String, Long>, Double> pipe2WeightMap,
      final File file,
      final Pair<IoTDBSyncClient, Boolean> clientAndStatus,
      final boolean isMultiFile,
      final boolean crcEnabled,
      final EnrichedEvent memoryAssigner)
      throws PipeException, IOException {
    final int readFileBufferSize = getReadFileBufferSize(file);
    try (final PipeTsFileMemoryBlock ignored =
            PipeDataNodeResourceManager.memory()
                .forceAllocateForTsFileWithRetry(
                    IoTDBDataRegionSyncSink.class.getSimpleName(),
                    readFileBufferSize,
                    PipeMemoryBlockCategory.SINK,
                    memoryAssigner == null
                        ? IoTDBDataRegionSyncSink.class.getSimpleName()
                        : memoryAssigner);
        final RandomAccessFile reader = new RandomAccessFile(file, "r")) {
      final byte[] readBuffer = new byte[readFileBufferSize];
      long position = 0;
      while (true) {
        final int readLength = reader.read(readBuffer);
        if (readLength == -1) {
          break;
        }
        if (!mayLimitRateAndRecordIO(readLength, () -> arePipeGenerationsAlive(pipe2WeightMap))) {
          return false;
        }
        if (!arePipeGenerationsAlive(pipe2WeightMap)) {
          return false;
        }
        position =
            transferFilePiece(
                pipe2WeightMap,
                file,
                clientAndStatus,
                isMultiFile,
                crcEnabled,
                readBuffer,
                position,
                readLength,
                reader);
        if (position == IGNORED_TRANSFER_POSITION) {
          return false;
        }
      }
    }
    return true;
  }

  private long transferFilePiece(
      final Map<Pair<String, Long>, Double> pipe2WeightMap,
      final File file,
      final Pair<IoTDBSyncClient, Boolean> clientAndStatus,
      final boolean isMultiFile,
      final boolean crcEnabled,
      final byte[] readBuffer,
      final long position,
      final int readLength,
      final RandomAccessFile reader)
      throws PipeException, IOException {
    final byte[] payLoad = buildFilePiecePayload(readBuffer, readLength);
    final PipeTransferFilePieceResp resp =
        doTransferFilePiece(
            pipe2WeightMap, file, clientAndStatus, isMultiFile, crcEnabled, payLoad, position);
    if (resp == null) {
      return IGNORED_TRANSFER_POSITION;
    }
    return handleTransferFilePieceResp(file, clientAndStatus, reader, position + readLength, resp);
  }

  private byte[] buildFilePiecePayload(final byte[] readBuffer, final int readLength) {
    return readLength == readBuffer.length
        ? readBuffer
        : Arrays.copyOfRange(readBuffer, 0, readLength);
  }

  private PipeTransferFilePieceResp doTransferFilePiece(
      final Map<Pair<String, Long>, Double> pipe2WeightMap,
      final File file,
      final Pair<IoTDBSyncClient, Boolean> clientAndStatus,
      final boolean isMultiFile,
      final boolean crcEnabled,
      final byte[] payLoad,
      final long position)
      throws PipeException, IOException {
    try {
      final TPipeTransferReq uncompressedReq =
          isMultiFile
              ? getTransferMultiFilePieceReq(file.getName(), position, payLoad)
              : getTransferSingleFilePieceReq(file.getName(), position, payLoad);
      if (crcEnabled) {
        PipeTransferIntegrityUtils.setCrc32(uncompressedReq);
      }
      final TPipeTransferReq req = compressIfNeeded(uncompressedReq);
      if (!rateLimitAndCheckPipeGenerations(
          pipe2WeightMap, clientAndStatus.getLeft().getEndPoint(), req.getBody().length)) {
        return null;
      }
      return PipeTransferFilePieceResp.fromTPipeTransferResp(
          clientAndStatus.getLeft().pipeTransfer(req));
    } catch (final Exception e) {
      clientAndStatus.setRight(false);
      throw new PipeConnectionException(
          String.format(
              DataNodePipeMessages
                  .PIPE_EXCEPTION_NETWORK_ERROR_WHEN_TRANSFER_FILE_S_BECAUSE_S_3C673B7A,
              file,
              e.getMessage()),
          e);
    }
  }

  private boolean rateLimitAndCheckPipeGenerations(
      final Map<Pair<String, Long>, Double> pipeName2WeightMap,
      final TEndPoint endPoint,
      final long bytesLength) {
    for (final Map.Entry<Pair<String, Long>, Double> entry : pipeName2WeightMap.entrySet()) {
      if (!rateLimitIfNeededAndCheckPipeAlive(
          entry.getKey().getLeft(),
          entry.getKey().getRight(),
          endPoint,
          (long) (bytesLength * entry.getValue()))) {
        return false;
      }
    }
    return true;
  }

  private boolean arePipeGenerationsAlive(final Map<Pair<String, Long>, ?> pipeName2InfoMap) {
    for (final Pair<String, Long> pipeNameAndCreationTime : pipeName2InfoMap.keySet()) {
      if (!PipeEndPointRateLimiter.isPipeAlive(
          pipeNameAndCreationTime.getLeft(), pipeNameAndCreationTime.getRight())) {
        return false;
      }
    }
    return true;
  }

  private long handleTransferFilePieceResp(
      final File file,
      final Pair<IoTDBSyncClient, Boolean> clientAndStatus,
      final RandomAccessFile reader,
      final long nextPosition,
      final PipeTransferFilePieceResp resp)
      throws PipeException, IOException {
    final TSStatus status = resp.getStatus();
    if (handleCrcMismatch(file, status)) {
      return IGNORED_TRANSFER_POSITION;
    }
    if (status.getCode() == TSStatusCode.PIPE_TRANSFER_FILE_OFFSET_RESET.getStatusCode()) {
      reader.seek(resp.getEndWritingOffset());
      LOGGER.info(DataNodePipeMessages.REDIRECT_FILE_POSITION_TO, resp.getEndWritingOffset());
      return resp.getEndWritingOffset();
    }

    if (status.getCode() == TSStatusCode.PIPE_CONFIG_RECEIVER_HANDSHAKE_NEEDED.getStatusCode()) {
      getClientManager().sendHandshakeReq(clientAndStatus);
    }

    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
        && status.getCode() != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
      receiverStatusHandler.handle(
          resp.getStatus(),
          String.format(
              DataNodePipeMessages.MESSAGE_TRANSFER_FILE_ARG_ERROR_RESULT_STATUS_ARG_E565D9FD,
              file,
              resp.getStatus()),
          file.getName());
    }
    return nextPosition;
  }

  private int getReadFileBufferSize(final File file) {
    return (int)
        Math.min(
            PipeConfig.getInstance().getPipeSinkReadFileBufferSize(), Math.max(file.length(), 1L));
  }

  @Override
  public TPipeTransferReq compressIfNeeded(final TPipeTransferReq req) throws IOException {
    if (Objects.nonNull(sinkTaskId)) {
      // Do not cache the timer, the metric service replaces it when it restarts
      compressionTimer = PipeDataRegionSinkMetrics.getInstance().getCompressionTimer(sinkTaskId);
    }
    return super.compressIfNeeded(req);
  }

  @Override
  public synchronized void discardEventsOfPipe(
      final String pipeNameToDrop, final long creationTimeToDrop, final int regionId) {
    super.discardEventsOfPipe(pipeNameToDrop, creationTimeToDrop, regionId);
    discardEventsOfPipe(new CommitterKey(pipeNameToDrop, creationTimeToDrop, regionId, -1));
  }

  @Override
  public synchronized void discardEventsOfPipe(final CommitterKey committerKey) {
    if (Objects.nonNull(tabletBatchBuilder)) {
      tabletBatchBuilder.discardEventsOfPipe(committerKey);
    }
  }

  public int getBatchSize() {
    return Objects.nonNull(tabletBatchBuilder) ? tabletBatchBuilder.size() : 0;
  }

  @Override
  public void close() {
    if (tabletBatchBuilder != null) {
      tabletBatchBuilder.close();
    }

    super.close();
  }

  public IoTDBDataNodeSyncClientManager getClientManager() {
    return clientManager;
  }

  @Override
  public void setTabletBatchSizeHistogram(Histogram tabletBatchSizeHistogram) {
    if (tabletBatchBuilder != null) {
      tabletBatchBuilder.setTabletBatchSizeHistogram(tabletBatchSizeHistogram);
    }
  }

  @Override
  public void setTsFileBatchSizeHistogram(Histogram tsFileBatchSizeHistogram) {
    if (tabletBatchBuilder != null) {
      tabletBatchBuilder.setTsFileBatchSizeHistogram(tsFileBatchSizeHistogram);
    }
  }

  @Override
  public void setTabletBatchTimeIntervalHistogram(Histogram tabletBatchTimeIntervalHistogram) {
    if (tabletBatchBuilder != null) {
      tabletBatchBuilder.setTabletBatchTimeIntervalHistogram(tabletBatchTimeIntervalHistogram);
    }
  }

  @Override
  public void setTsFileBatchTimeIntervalHistogram(Histogram tsFileBatchTimeIntervalHistogram) {
    if (tabletBatchBuilder != null) {
      tabletBatchBuilder.setTsFileBatchTimeIntervalHistogram(tsFileBatchTimeIntervalHistogram);
    }
  }

  @Override
  public void setBatchEventSizeHistogram(Histogram eventSizeHistogram) {
    if (tabletBatchBuilder != null) {
      tabletBatchBuilder.setEventSizeHistogram(eventSizeHistogram);
    }
  }
}
