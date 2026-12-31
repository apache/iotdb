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

package org.apache.iotdb.db.pipe.receiver.protocol.thrift;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.i18n.UtilMessages;
import org.apache.iotdb.commons.log.LoggerPeriodicalLogReducer;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.datastructure.pattern.IoTDBPipePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.IoTDBPipePatternOperations;
import org.apache.iotdb.commons.pipe.datastructure.pattern.PipePattern;
import org.apache.iotdb.commons.pipe.receiver.IoTDBFileReceiver;
import org.apache.iotdb.commons.pipe.receiver.PipeReceiverStatusHandler;
import org.apache.iotdb.commons.pipe.resource.log.PipeLogger;
import org.apache.iotdb.commons.pipe.sink.payload.airgap.AirGapPseudoTPipeTransferRequest;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferIntegrityUtils;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferSliceReqHandler;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeRequestType;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferCompressedReq;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferFileSealReqV1;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferFileSealReqV2;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferSliceReq;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.DiskSpaceInsufficientException;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.event.common.schema.PipeSchemaRegionSnapshotEvent;
import org.apache.iotdb.db.pipe.metric.receiver.PipeDataNodeReceiverMetrics;
import org.apache.iotdb.db.pipe.receiver.visitor.PipePlanToStatementVisitor;
import org.apache.iotdb.db.pipe.receiver.visitor.PipeStatementDataTypeConvertExecutionVisitor;
import org.apache.iotdb.db.pipe.receiver.visitor.PipeStatementExceptionVisitor;
import org.apache.iotdb.db.pipe.receiver.visitor.PipeStatementPatternParseVisitor;
import org.apache.iotdb.db.pipe.receiver.visitor.PipeStatementTSStatusVisitor;
import org.apache.iotdb.db.pipe.receiver.visitor.PipeStatementToBatchVisitor;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryBlock;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferDataNodeHandshakeV2Req;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferPlanNodeReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferSchemaSnapshotPieceReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferSchemaSnapshotSealReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletBatchReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletBinaryReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletInsertNodeReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletRawReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFilePieceReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFilePieceWithModReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFileSealReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFileSealWithModReq;
import org.apache.iotdb.db.protocol.basic.BasicOpenSessionResp;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.queryengine.common.header.ColumnHeaderConstant;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.analyze.ClusterPartitionFetcher;
import org.apache.iotdb.db.queryengine.plan.analyze.schema.ClusterSchemaFetcher;
import org.apache.iotdb.db.queryengine.plan.execution.config.ConfigTaskResult;
import org.apache.iotdb.db.queryengine.plan.execution.config.executor.ClusterConfigTaskExecutor;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.DatabaseSchemaTask;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metedata.write.view.AlterLogicalViewNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertNode;
import org.apache.iotdb.db.queryengine.plan.statement.Statement;
import org.apache.iotdb.db.queryengine.plan.statement.StatementType;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertBaseStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertMultiTabletsStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowsStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertTabletStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.LoadTsFileStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.DatabaseSchemaStatement;
import org.apache.iotdb.db.queryengine.plan.statement.pipe.PipeEnrichedStatement;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.load.active.ActiveLoadPathHelper;
import org.apache.iotdb.db.storageengine.load.active.ActiveLoadUtil;
import org.apache.iotdb.db.storageengine.load.converter.PipeTsFileConversionTaskManager;
import org.apache.iotdb.db.storageengine.rescon.disk.FolderManager;
import org.apache.iotdb.db.storageengine.rescon.disk.strategy.DirectoryStrategyType;
import org.apache.iotdb.db.tools.schema.SRStatementGenerator;
import org.apache.iotdb.db.tools.schema.SchemaRegionSnapshotParser;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import com.google.common.util.concurrent.ListenableFuture;
import org.apache.commons.io.FileUtils;
import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.iotdb.commons.utils.ErrorHandlingCommonUtils.getRootCause;

public class IoTDBDataNodeReceiver extends IoTDBFileReceiver {

  private static final Logger LOGGER = LoggerFactory.getLogger(IoTDBDataNodeReceiver.class);

  private static final IoTDBConfig IOTDB_CONFIG = IoTDBDescriptor.getInstance().getConfig();
  private static final String[] RECEIVER_FILE_BASE_DIRS = IOTDB_CONFIG.getPipeReceiverFileDirs();
  private static FolderManager folderManager = null;

  public static final PipePlanToStatementVisitor PLAN_TO_STATEMENT_VISITOR =
      new PipePlanToStatementVisitor();
  public static final PipeStatementTSStatusVisitor STATEMENT_STATUS_VISITOR =
      new PipeStatementTSStatusVisitor();
  public static final PipeStatementExceptionVisitor STATEMENT_EXCEPTION_VISITOR =
      new PipeStatementExceptionVisitor();
  private static final PipeStatementPatternParseVisitor STATEMENT_PATTERN_PARSE_VISITOR =
      new PipeStatementPatternParseVisitor();
  private final PipeStatementDataTypeConvertExecutionVisitor
      statementDataTypeConvertExecutionVisitor =
          new PipeStatementDataTypeConvertExecutionVisitor(this::executeStatement);
  private final PipeStatementToBatchVisitor batchVisitor = new PipeStatementToBatchVisitor();

  // Used for data transfer: confignode (cluster A) -> datanode (cluster B) -> confignode (cluster
  // B).
  // If connection from confignode (cluster A) to datanode (cluster B) is lost, the receiver in
  // confignode (cluster B) needs to handle the thread exit using configReceiverId generated by
  // datanode (cluster B).
  private static final AtomicLong CONFIG_RECEIVER_ID_GENERATOR = new AtomicLong(0);
  protected final AtomicReference<String> configReceiverId = new AtomicReference<>();

  private final PipeTransferSliceReqHandler sliceReqHandler = new PipeTransferSliceReqHandler();

  private static final SessionManager SESSION_MANAGER = SessionManager.getInstance();

  // Bound recursive re-entry through compressed requests and slice reassembly.
  static final int MAX_NESTED_REQUEST_DEPTH = 16;

  private boolean configNodePipeHandshakeSucceeded;

  private PipeMemoryBlock allocatedMemoryBlock;
  private final Set<String> autoCreatedTreeDatabases = ConcurrentHashMap.newKeySet();
  private final Set<String> conflictedTreeDatabases = ConcurrentHashMap.newKeySet();

  private enum TreeDatabaseCreationResult {
    SKIPPED,
    CREATED_OR_EXISTED,
    CONFLICTED
  }

  private final List<PipeMemoryBlock> allocatedSliceMemoryBlocks = new ArrayList<>();

  static {
    try {
      folderManager =
          new FolderManager(
              Arrays.asList(RECEIVER_FILE_BASE_DIRS),
              DirectoryStrategyType.SEQUENCE_STRATEGY,
              false);
    } catch (final DiskSpaceInsufficientException e) {
      LOGGER.error(
          "Fail to create pipe receiver file folders allocation strategy because all disks of folders are full.",
          e);
    }
  }

  @Override
  public synchronized TPipeTransferResp receive(final TPipeTransferReq req) {
    return receive(req, 0, 0);
  }

  private TPipeTransferResp receive(
      final TPipeTransferReq req, final int nestedRequestDepth, final int nestedCompressionDepth) {
    try {
      final long startTime = System.nanoTime();
      final short rawRequestType = req.getType();
      if (PipeRequestType.isValidatedRequestType(rawRequestType)) {
        final PipeRequestType requestType = PipeRequestType.valueOf(rawRequestType);
        final boolean isAirGapRequest = req instanceof AirGapPseudoTPipeTransferRequest;
        if (requestType != PipeRequestType.TRANSFER_SLICE
            && !(isStrictUnidirectionalRequest(req)
                && requestType == PipeRequestType.TRANSFER_COMPRESSED)) {
          clearSliceReqHandler();
        }
        final TPipeTransferResp authResp =
            checkPipeTransferAuthenticated(requestType, isAirGapRequest);
        if (Objects.nonNull(authResp)) {
          return authResp;
        }
        if (requestType == PipeRequestType.TRANSFER_COMPRESSED
            && isAirGapRequest
            && !hasPipeHandshakeCredential
            && !configNodePipeHandshakeSucceeded
            && !isLoggedInSession(SESSION_MANAGER.getCurrSession())) {
          final int maxDecompressedLengthInBytes =
              PipeConfig.getInstance()
                  .getPipeAirGapReceiverPreAuthCompressedMaxDecompressedLengthInBytes();
          if (PipeTransferCompressedReq.getMaxDecompressedLengthInBytes(req)
              > maxDecompressedLengthInBytes) {
            return new TPipeTransferResp(
                RpcUtils.getStatus(
                    TSStatusCode.PIPE_TYPE_ERROR,
                    String.format(
                        DataNodePipeMessages
                            .MESSAGE_UNAUTHENTICATED_COMPRESSED_PIPE_TRANSFER_REQUEST_EXCEEDS_THE_CONFIGURED_LIMIT_OF_ARG_BYTES_B79A943F,
                        maxDecompressedLengthInBytes)));
          }
        }
        if (PipeDataNodeAgent.isRatisConsensus() && isDataInsertionRequest(requestType)) {
          return pipeDataInsertionDisabledResponse();
        }
        if (req.isSetCrc32()) {
          final long actualCrc32 = PipeTransferIntegrityUtils.calculateCrc32(req);
          if (actualCrc32 != req.getCrc32()) {
            if (requestType == PipeRequestType.TRANSFER_SLICE) {
              clearSliceReqHandler();
            }
            return new TPipeTransferResp(
                RpcUtils.getStatus(
                    TSStatusCode.PIPE_TRANSFER_FILE_ERROR,
                    String.format(
                        DataNodePipeMessages
                            .MESSAGE_PIPE_TRANSFER_CRC_MISMATCH_CRC_MISMATCH_EXPECTED_ARG_BUT_RECEIVED_ARG_AD3D3CBD,
                        req.getCrc32(),
                        actualCrc32)));
          }
        }
        switch (requestType) {
          case HANDSHAKE_DATANODE_V1:
            {
              try {
                return new TPipeTransferResp(getUnsupportedHandshakeV1Status());
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordHandshakeDatanodeV1Timer(System.nanoTime() - startTime);
              }
            }
          case HANDSHAKE_DATANODE_V2:
            {
              try {
                if (PipeConfig.getInstance().isPipeEnableMemoryCheck()
                    && PipeDataNodeResourceManager.memory().getFreeMemorySizeInBytes()
                        < PipeConfig.getInstance().getPipeMinimumReceiverMemory()) {
                  return new TPipeTransferResp(
                      RpcUtils.getStatus(
                          TSStatusCode.PIPE_HANDSHAKE_ERROR.getStatusCode(),
                          "The receiver memory is not enough to handle the handshake request from datanode."));
                }
                return handleTransferHandshakeV2(
                    PipeTransferDataNodeHandshakeV2Req.fromTPipeTransferReq(req));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordHandshakeDatanodeV2Timer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TABLET_INSERT_NODE:
            {
              try {
                return handleTransferTabletInsertNode(
                    PipeTransferTabletInsertNodeReq.fromTPipeTransferReq(req));

              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTabletInsertNodeTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TABLET_RAW:
            {
              try {
                return handleTransferTabletRaw(PipeTransferTabletRawReq.fromTPipeTransferReq(req));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTabletRawTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TABLET_BINARY:
            {
              try {
                return handleTransferTabletBinary(
                    PipeTransferTabletBinaryReq.fromTPipeTransferReq(req));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTabletBinaryTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TABLET_BATCH:
            {
              try {
                return handleTransferTabletBatch(
                    PipeTransferTabletBatchReq.fromTPipeTransferReq(req));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTabletBatchTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TS_FILE_PIECE:
            {
              try {
                return handleTransferFilePiece(
                    PipeTransferTsFilePieceReq.fromTPipeTransferReq(req),
                    req instanceof AirGapPseudoTPipeTransferRequest,
                    true);
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTsFilePieceTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TS_FILE_SEAL:
            {
              try {
                return handleTransferFileSealV1(
                    PipeTransferTsFileSealReq.fromTPipeTransferReq(req));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTsFileSealTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TS_FILE_PIECE_WITH_MOD:
            {
              try {
                return handleTransferFilePiece(
                    PipeTransferTsFilePieceWithModReq.fromTPipeTransferReq(req),
                    req instanceof AirGapPseudoTPipeTransferRequest,
                    false);

              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTsFilePieceWithModTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TS_FILE_SEAL_WITH_MOD:
            {
              try {
                return handleTransferFileSealV2(
                    PipeTransferTsFileSealWithModReq.fromTPipeTransferReq(req));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTsFileSealWithModTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_SCHEMA_PLAN:
            {
              try {
                return handleTransferSchemaPlan(PipeTransferPlanNodeReq.fromTPipeTransferReq(req));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferSchemaPlanTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_SCHEMA_SNAPSHOT_PIECE:
            {
              try {
                return handleTransferFilePiece(
                    PipeTransferSchemaSnapshotPieceReq.fromTPipeTransferReq(req),
                    req instanceof AirGapPseudoTPipeTransferRequest,
                    false);

              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferSchemaSnapshotPieceTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_SCHEMA_SNAPSHOT_SEAL:
            {
              try {
                return handleTransferFileSealV2(
                    PipeTransferSchemaSnapshotSealReq.fromTPipeTransferReq(req));

              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferSchemaSnapshotSealTimer(System.nanoTime() - startTime);
              }
            }
          case HANDSHAKE_CONFIGNODE_V1:
          case HANDSHAKE_CONFIGNODE_V2:
          case TRANSFER_CONFIG_PLAN:
          case TRANSFER_CONFIG_SNAPSHOT_PIECE:
          case TRANSFER_CONFIG_SNAPSHOT_SEAL:
            {
              try {
                final boolean isConfigNodeHandshake =
                    requestType == PipeRequestType.HANDSHAKE_CONFIGNODE_V1
                        || requestType == PipeRequestType.HANDSHAKE_CONFIGNODE_V2;
                if (isConfigNodeHandshake) {
                  configNodePipeHandshakeSucceeded = false;
                }
                // Config requests will first be received by the DataNode receiver,
                // then transferred to ConfigNode receiver to execute.
                final TPipeTransferResp response = handleTransferConfigPlan(req);
                if (isConfigNodeHandshake
                    && response.getStatus().getCode()
                        == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
                  configNodePipeHandshakeSucceeded = true;
                }
                return response;
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferConfigPlanTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_SLICE:
            {
              try {
                if (nestedRequestDepth >= MAX_NESTED_REQUEST_DEPTH) {
                  return nestedRequestDepthExceededResponse();
                }
                final PipeTransferSliceReq sliceReq =
                    PipeTransferSliceReq.fromTPipeTransferReq(req);
                if (PipeTransferCompressedReq.isNestedCompressedRequest(
                    sliceReq.getOriginReqType(), nestedCompressionDepth)) {
                  return new TPipeTransferResp(
                      RpcUtils.getStatus(
                          TSStatusCode.PIPE_TYPE_ERROR,
                          UtilMessages
                              .MESSAGE_NESTED_COMPRESSED_PIPE_TRANSFER_REQUESTS_ARE_NOT_SUPPORTED_2DCE1889));
                }
                return handleTransferSlice(
                    sliceReq,
                    isStrictUnidirectionalRequest(req),
                    nestedRequestDepth,
                    nestedCompressionDepth);
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferSliceTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_COMPRESSED:
            {
              long requestedMemorySizeInBytes = 0;
              try {
                if (PipeTransferCompressedReq.isNestedCompressedRequest(
                    rawRequestType, nestedCompressionDepth)) {
                  return new TPipeTransferResp(
                      RpcUtils.getStatus(
                          TSStatusCode.PIPE_TYPE_ERROR,
                          UtilMessages
                              .MESSAGE_NESTED_COMPRESSED_PIPE_TRANSFER_REQUESTS_ARE_NOT_SUPPORTED_2DCE1889));
                }
                requestedMemorySizeInBytes =
                    PipeTransferCompressedReq.getMaxAdditionalDecompressedLengthInBytes(req);
                try (final PipeMemoryBlock ignored =
                    tryAllocateReceiverMemory(requestedMemorySizeInBytes)) {
                  final TPipeTransferReq decompressedReq =
                      PipeTransferCompressedReq.fromTPipeTransferReq(req);
                  return receiveNestedRequest(
                      decompressedReq,
                      isStrictUnidirectionalRequest(req),
                      nestedRequestDepth + 1,
                      nestedCompressionDepth + 1);
                }
              } catch (final PipeRuntimeOutOfMemoryCriticalException e) {
                return new TPipeTransferResp(
                    getReceiverTemporaryUnavailableStatus(
                        "decompressing pipe transfer request", requestedMemorySizeInBytes, e));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferCompressedTimer(System.nanoTime() - startTime);
              }
            }
          default:
            break;
        }
      }

      // Unknown request type, which means the request can not be handled by this receiver,
      // maybe the version of the receiver is not compatible with the sender
      final TSStatus status =
          RpcUtils.getStatus(
              TSStatusCode.PIPE_TYPE_ERROR,
              String.format("Unknown PipeRequestType %s.", rawRequestType));
      LOGGER.warn(
          "Receiver id = {}: Unknown PipeRequestType, response status = {}.",
          receiverId.get(),
          status);
      return new TPipeTransferResp(status);
    } catch (final Exception e) {
      final String error =
          String.format("Exception %s encountered while handling request %s.", e.getMessage(), req);
      PipeLogger.log(LOGGER::warn, e, "Receiver id = %s: %s", receiverId.get(), error);
      return new TPipeTransferResp(RpcUtils.getStatus(TSStatusCode.PIPE_ERROR, error));
    }
  }

  private TPipeTransferResp handleTransferTabletInsertNode(
      final PipeTransferTabletInsertNodeReq req) {
    final InsertBaseStatement statement = req.constructStatement();
    return new TPipeTransferResp(
        statement.isEmpty()
            ? RpcUtils.SUCCESS_STATUS
            : executeStatementAndAddRedirectInfo(statement));
  }

  private static TPipeTransferResp pipeDataInsertionDisabledResponse() {
    return new TPipeTransferResp(
        RpcUtils.getStatus(
            TSStatusCode.UNSUPPORTED_OPERATION,
            DataNodePipeMessages
                .MESSAGE_PIPE_DATA_INSERTION_IS_DISABLED_WHEN_DATA_REGION_CONSENSUS_PROTOCOL_IS_RATIS_7D669ECC));
  }

  private static boolean isDataInsertionRequest(final PipeRequestType requestType) {
    return switch (requestType) {
      case TRANSFER_TABLET_INSERT_NODE,
              TRANSFER_TABLET_RAW,
              TRANSFER_TABLET_BINARY,
              TRANSFER_TABLET_BATCH,
              TRANSFER_TS_FILE_PIECE,
              TRANSFER_TS_FILE_SEAL,
              TRANSFER_TS_FILE_PIECE_WITH_MOD,
              TRANSFER_TS_FILE_SEAL_WITH_MOD ->
          true;
      case HANDSHAKE_CONFIGNODE_V1,
              HANDSHAKE_DATANODE_V1,
              HANDSHAKE_CONFIGNODE_V2,
              HANDSHAKE_DATANODE_V2,
              TRANSFER_SCHEMA_PLAN,
              TRANSFER_SCHEMA_SNAPSHOT_PIECE,
              TRANSFER_SCHEMA_SNAPSHOT_SEAL,
              TRANSFER_CONFIG_PLAN,
              TRANSFER_CONFIG_SNAPSHOT_PIECE,
              TRANSFER_CONFIG_SNAPSHOT_SEAL,
              TRANSFER_COMPRESSED,
              TRANSFER_SLICE ->
          false;
    };
  }

  private TPipeTransferResp handleTransferTabletBinary(final PipeTransferTabletBinaryReq req) {
    final InsertBaseStatement statement = req.constructStatement();
    return new TPipeTransferResp(
        statement.isEmpty()
            ? RpcUtils.SUCCESS_STATUS
            : executeStatementAndAddRedirectInfo(statement));
  }

  private TPipeTransferResp handleTransferTabletRaw(final PipeTransferTabletRawReq req) {
    final InsertTabletStatement statement = req.constructStatement();
    return new TPipeTransferResp(
        statement.isEmpty()
            ? RpcUtils.SUCCESS_STATUS
            : executeStatementAndClassifyExceptions(statement));
  }

  private TPipeTransferResp handleTransferTabletBatch(final PipeTransferTabletBatchReq req) {
    final Pair<InsertRowsStatement, InsertMultiTabletsStatement> statementPair =
        req.constructStatements();
    return new TPipeTransferResp(
        PipeReceiverStatusHandler.getPriorStatus(
            Stream.of(
                    statementPair.getLeft().isEmpty()
                        ? RpcUtils.SUCCESS_STATUS
                        : executeBatchStatementAndAddRedirectInfo(statementPair.getLeft()),
                    statementPair.getRight().isEmpty()
                        ? RpcUtils.SUCCESS_STATUS
                        : executeBatchStatementAndAddRedirectInfo(statementPair.getRight()))
                .collect(Collectors.toList())));
  }

  @Override
  protected String getClusterId() {
    return IoTDBDescriptor.getInstance().getConfig().getClusterId();
  }

  private TPipeTransferResp checkPipeTransferAuthenticated(
      final PipeRequestType requestType, final boolean isAirGapRequest) {
    if (!requiresAuthentication(requestType)
        || (isAirGapRequest && requestType == PipeRequestType.TRANSFER_COMPRESSED)
        || (requestType == PipeRequestType.TRANSFER_COMPRESSED
            && configNodePipeHandshakeSucceeded)) {
      return null;
    }

    final IClientSession clientSession = SESSION_MANAGER.getCurrSession();
    if (hasPipeHandshakeCredential || (clientSession != null && clientSession.isLogin())) {
      if (!hasPipeHandshakeCredential && clientSession != null) {
        username = clientSession.getUsername();
      }
      return null;
    }

    return new TPipeTransferResp(getNotLoggedInStatus());
  }

  private static boolean isLoggedInSession(final IClientSession clientSession) {
    return Objects.nonNull(clientSession) && clientSession.isLogin();
  }

  private static boolean requiresAuthentication(final PipeRequestType requestType) {
    switch (requestType) {
      case TRANSFER_TABLET_INSERT_NODE:
      case TRANSFER_TABLET_RAW:
      case TRANSFER_TABLET_BINARY:
      case TRANSFER_TABLET_BATCH:
      case TRANSFER_TS_FILE_PIECE:
      case TRANSFER_TS_FILE_SEAL:
      case TRANSFER_TS_FILE_PIECE_WITH_MOD:
      case TRANSFER_TS_FILE_SEAL_WITH_MOD:
      case TRANSFER_SCHEMA_PLAN:
      case TRANSFER_SCHEMA_SNAPSHOT_PIECE:
      case TRANSFER_SCHEMA_SNAPSHOT_SEAL:
      case TRANSFER_COMPRESSED:
        return true;
      default:
        return false;
    }
  }

  @Override
  protected boolean shouldLogin() {
    // The idle time is updated per request
    final IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
    return clientSession == null || !clientSession.isLogin() || super.shouldLogin();
  }

  @Override
  protected String getReceiverFileBaseDir() throws DiskSpaceInsufficientException {
    // Get next receiver file base dir by folder manager
    return Objects.isNull(folderManager) ? null : folderManager.getNextFolder();
  }

  @Override
  protected String getSenderHost() {
    final IClientSession session = SESSION_MANAGER.getCurrSession();
    return session != null ? session.getClientAddress() : "unknown";
  }

  @Override
  protected String getSenderPort() {
    final IClientSession session = SESSION_MANAGER.getCurrSession();
    return session != null ? String.valueOf(session.getClientPort()) : "unknown";
  }

  @Override
  protected TSStatus loadFileV1(final PipeTransferFileSealReqV1 req, final String fileAbsolutePath)
      throws IOException {
    return shouldLoadTsFileAsynchronously(isUsingAsyncLoadTsFileStrategy.get())
        ? loadTsFileAsync(null, Collections.singletonList(fileAbsolutePath), false, null)
        : loadTsFileSync(null, fileAbsolutePath, false);
  }

  @Override
  protected TSStatus loadFileV2(
      final PipeTransferFileSealReqV2 req, final List<String> fileAbsolutePaths)
      throws IOException, IllegalPathException {
    if (!(req instanceof PipeTransferTsFileSealWithModReq)) {
      return loadSchemaSnapShot(req.getParameters(), fileAbsolutePaths);
    }

    final PipeTransferTsFileSealWithModReq tsFileSealReq = (PipeTransferTsFileSealWithModReq) req;
    final String dataBaseName = tsFileSealReq.getDatabaseNameByTsFileName();
    final boolean shouldWaitForSchemaBeforeLoad = tsFileSealReq.shouldWaitForSchemaBeforeLoad();
    final String taskId = tsFileSealReq.getConversionTaskId();
    final boolean asyncLoadOnTypeMismatch = tsFileSealReq.shouldAsyncLoadOnTypeMismatch();
    final TSStatus duplicateStatus =
        PipeTsFileConversionTaskManager.registerAndGetDuplicateStatus(
            taskId, asyncLoadOnTypeMismatch);
    if (duplicateStatus != null) {
      return duplicateStatus;
    }
    PipeTsFileConversionTaskManager.enter(taskId);
    try {
      final TSStatus status;
      if (shouldLoadTsFileAsynchronously(isUsingAsyncLoadTsFileStrategy.get())) {
        status =
            loadTsFileAsync(dataBaseName, fileAbsolutePaths, shouldWaitForSchemaBeforeLoad, taskId);
      } else {
        PipeTsFileConversionTaskManager.markRunning(taskId);
        status =
            loadTsFileSync(
                dataBaseName,
                fileAbsolutePaths.get(req.getFileNames().size() - 1),
                shouldWaitForSchemaBeforeLoad);
      }

      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        if (!shouldLoadTsFileAsynchronously(isUsingAsyncLoadTsFileStrategy.get())) {
          PipeTsFileConversionTaskManager.markSuccess(taskId);
        }
        return status;
      }

      if (shouldTakeOverToAsyncLoad(
          status,
          shouldLoadTsFileAsynchronously(isUsingAsyncLoadTsFileStrategy.get()),
          shouldConvertDataTypeOnTypeMismatch,
          asyncLoadOnTypeMismatch,
          PipeTsFileConversionTaskManager.isTypeMismatchDetected(taskId))) {
        PipeTsFileConversionTaskManager.clearCurrentContext();
        PipeTsFileConversionTaskManager.prepareForActiveLoad(taskId);
        try {
          final TSStatus takeoverStatus =
              loadTsFileAsync(
                  dataBaseName, fileAbsolutePaths, shouldWaitForSchemaBeforeLoad, taskId);
          if (takeoverStatus.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            return takeoverStatus;
          }
        } catch (final Exception ignored) {
          // The sender retries the same stable task id after a failed durable handoff.
        }
        PipeTsFileConversionTaskManager.markRetryable(taskId, status);
        return status;
      }

      PipeTsFileConversionTaskManager.markRetryable(taskId, status);
      return status;
    } catch (final Exception e) {
      final TSStatus status =
          new TSStatus(TSStatusCode.LOAD_FILE_ERROR.getStatusCode()).setMessage(e.getMessage());
      PipeTsFileConversionTaskManager.markRetryable(taskId, status);
      throw e;
    } finally {
      PipeTsFileConversionTaskManager.leave();
    }
  }

  static boolean shouldTakeOverToAsyncLoad(
      final TSStatus status,
      final boolean usingAsyncLoadStrategy,
      final boolean shouldConvertOnTypeMismatch,
      final boolean asyncLoadOnTypeMismatch,
      final boolean typeMismatchDetected) {
    return !usingAsyncLoadStrategy
        && shouldConvertOnTypeMismatch
        && asyncLoadOnTypeMismatch
        && (status == null || !PipeTransferIntegrityUtils.isStructureCorruption(status))
        && !isLoadTemporarilyUnavailable(status)
        && typeMismatchDetected;
  }

  static boolean shouldLoadTsFileAsynchronously(final boolean usingAsyncLoadStrategy) {
    return usingAsyncLoadStrategy;
  }

  private static boolean isLoadTemporarilyUnavailable(final TSStatus status) {
    return status != null
        && (status.getCode() == TSStatusCode.LOAD_TEMPORARY_UNAVAILABLE_EXCEPTION.getStatusCode()
            || status.getCode()
                == TSStatusCode.PIPE_RECEIVER_TEMPORARY_UNAVAILABLE_EXCEPTION.getStatusCode());
  }

  private TSStatus loadTsFileAsync(
      final String dataBaseName,
      final List<String> absolutePaths,
      final boolean shouldWaitForSchemaBeforeLoad,
      final String conversionTaskId)
      throws IOException {
    final Map<String, String> loadAttributes =
        buildLoadTsFileAttributesForAsync(
            dataBaseName,
            shouldConvertDataTypeOnTypeMismatch,
            validateTsFile.get(),
            shouldMarkAsPipeRequest.get(),
            shouldWaitForSchemaBeforeLoad,
            conversionTaskId);

    try {
      if (!ActiveLoadUtil.loadFilesToActiveDir(loadAttributes, absolutePaths, true)) {
        throw new PipeException("Load active listening pipe dir is not set.");
      }
    } catch (final DiskSpaceInsufficientException e) {
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
    PipeTsFileConversionTaskManager.markReceiverOwned(conversionTaskId);
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  @Override
  protected boolean shouldDeleteSealedFilesOnFailure(
      final PipeTransferFileSealReqV2 req, final TSStatus loadStatus) {
    if (!(req instanceof PipeTransferTsFileSealWithModReq)) {
      return true;
    }
    final String taskId = ((PipeTransferTsFileSealWithModReq) req).getConversionTaskId();
    final PipeTsFileConversionTaskManager.Task task = PipeTsFileConversionTaskManager.get(taskId);
    return task == null
        || task.isReceiverOwned()
        || (task.getState() != PipeTsFileConversionTaskManager.State.PENDING
            && task.getState() != PipeTsFileConversionTaskManager.State.RUNNING
            && task.getState() != PipeTsFileConversionTaskManager.State.PAUSED);
  }

  @Override
  protected boolean onFileStructureLoadFailure(
      final List<String> fileAbsolutePaths, final TSStatus status) {
    return archiveStructureCorruptedFiles(fileAbsolutePaths, status);
  }

  private boolean archiveStructureCorruptedFiles(
      final List<String> fileAbsolutePaths, final TSStatus status) {
    final File failDirectory = new File(IOTDB_CONFIG.getLoadActiveListeningFailDir());
    for (final String filePath : fileAbsolutePaths) {
      if (filePath == null || !filePath.endsWith(TsFileConstant.TSFILE_SUFFIX)) {
        continue;
      }
      final File tsFile = new File(filePath);
      if (!tsFile.isFile()) {
        continue;
      }

      File stagingDirectory = null;
      final File targetDirectory = new File(failDirectory, "pipe-structure-" + UUID.randomUUID());
      try {
        Files.createDirectories(failDirectory.toPath());
        stagingDirectory =
            Files.createTempDirectory(failDirectory.toPath(), ".pipe-structure-staging-").toFile();
        final List<File> files =
            List.of(
                tsFile,
                new File(filePath + TsFileResource.RESOURCE_SUFFIX),
                new File(filePath + ModificationFile.FILE_SUFFIX));
        for (final File file : files) {
          if (file.isFile()) {
            Files.copy(
                file.toPath(),
                stagingDirectory.toPath().resolve(file.getName()),
                StandardCopyOption.COPY_ATTRIBUTES);
          }
        }
        Files.writeString(
            stagingDirectory.toPath().resolve(tsFile.getName() + ".load-failure"),
            status.getMessage(),
            StandardCharsets.UTF_8);
        final boolean sizeEnforcementSucceeded =
            StorageEngine.getInstance()
                .publishActiveLoadFailureDirectoryGroup(
                    stagingDirectory, failDirectory, targetDirectory);
        stagingDirectory = null;
        if (!sizeEnforcementSucceeded) {
          LOGGER.warn(
              DataNodePipeMessages
                  .LOG_FAILED_TO_ENFORCE_MAXIMUM_SIZE_FOR_ACTIVE_LOAD_FAILURE_DIRECTORY_ARG_D2F9631D,
              failDirectory);
          return false;
        }
      } catch (final IOException e) {
        if (stagingDirectory != null && stagingDirectory.exists()) {
          try {
            FileUtils.deleteDirectory(stagingDirectory);
          } catch (final IOException cleanupException) {
            e.addSuppressed(cleanupException);
          }
        }
        LOGGER.warn(
            DataNodePipeMessages
                .LOG_FAILED_TO_ARCHIVE_STRUCTURALLY_CORRUPTED_TSFILE_ARG_IN_ARG_CD62E23A,
            tsFile,
            failDirectory,
            e);
        return false;
      }
    }
    return true;
  }

  static Map<String, String> buildLoadTsFileAttributesForAsync(
      final String dataBaseName,
      final boolean shouldConvertDataTypeOnTypeMismatch,
      final boolean validateTsFile,
      final boolean shouldMarkAsPipeRequest) {
    return buildLoadTsFileAttributesForAsync(
        dataBaseName,
        shouldConvertDataTypeOnTypeMismatch,
        validateTsFile,
        shouldMarkAsPipeRequest,
        false,
        null);
  }

  static Map<String, String> buildLoadTsFileAttributesForAsync(
      final String dataBaseName,
      final boolean shouldConvertDataTypeOnTypeMismatch,
      final boolean validateTsFile,
      final boolean shouldMarkAsPipeRequest,
      final boolean shouldWaitForSchemaBeforeLoad) {
    return buildLoadTsFileAttributesForAsync(
        dataBaseName,
        shouldConvertDataTypeOnTypeMismatch,
        validateTsFile,
        shouldMarkAsPipeRequest,
        shouldWaitForSchemaBeforeLoad,
        null);
  }

  static Map<String, String> buildLoadTsFileAttributesForAsync(
      final String dataBaseName,
      final boolean shouldConvertDataTypeOnTypeMismatch,
      final boolean validateTsFile,
      final boolean shouldMarkAsPipeRequest,
      final boolean shouldWaitForSchemaBeforeLoad,
      final String conversionTaskId) {
    return ActiveLoadPathHelper.buildAttributes(
        dataBaseName,
        LoadTsFileStatement.getDatabaseLevelByTreeDatabase(dataBaseName),
        shouldConvertDataTypeOnTypeMismatch,
        validateTsFile || shouldConvertDataTypeOnTypeMismatch || shouldWaitForSchemaBeforeLoad,
        !shouldWaitForSchemaBeforeLoad,
        null,
        shouldMarkAsPipeRequest,
        AuthorityChecker.SUPER_USER,
        conversionTaskId);
  }

  private TSStatus loadTsFileSync(
      final String dataBaseName,
      final String fileAbsolutePath,
      final boolean shouldWaitForSchemaBeforeLoad)
      throws FileNotFoundException {
    return executeStatementAndClassifyExceptions(
        buildLoadTsFileStatementForSync(
            dataBaseName,
            fileAbsolutePath,
            validateTsFile.get(),
            shouldConvertDataTypeOnTypeMismatch,
            shouldWaitForSchemaBeforeLoad));
  }

  static LoadTsFileStatement buildLoadTsFileStatementForSync(
      final String dataBaseName,
      final String fileAbsolutePath,
      final boolean validateTsFile,
      final boolean shouldConvertDataTypeOnTypeMismatch)
      throws FileNotFoundException {
    return buildLoadTsFileStatementForSync(
        dataBaseName, fileAbsolutePath, validateTsFile, shouldConvertDataTypeOnTypeMismatch, false);
  }

  static LoadTsFileStatement buildLoadTsFileStatementForSync(
      final String dataBaseName,
      final String fileAbsolutePath,
      final boolean validateTsFile,
      final boolean shouldConvertDataTypeOnTypeMismatch,
      final boolean shouldWaitForSchemaBeforeLoad)
      throws FileNotFoundException {
    final LoadTsFileStatement statement = LoadTsFileStatement.createUnchecked(fileAbsolutePath);
    statement.setDeleteAfterLoad(true);
    statement.setConvertOnTypeMismatch(shouldConvertDataTypeOnTypeMismatch);
    statement.setVerifySchema(
        validateTsFile || shouldConvertDataTypeOnTypeMismatch || shouldWaitForSchemaBeforeLoad);
    statement.setAutoCreateSchema(!shouldWaitForSchemaBeforeLoad);
    statement.setAutoCreateDatabase(
        IoTDBDescriptor.getInstance().getConfig().isAutoCreateSchemaEnabled());
    statement.setDatabase(dataBaseName);
    statement.updateDatabaseLevelByTreeDatabase();
    return statement;
  }

  private TSStatus loadSchemaSnapShot(
      final Map<String, String> parameters, final List<String> fileAbsolutePaths)
      throws IllegalPathException, IOException {
    final String databaseName = parameters.get(ColumnHeaderConstant.DATABASE);
    final PartialPath databasePath = new PartialPath(databaseName);
    final String pathPattern = parameters.get(ColumnHeaderConstant.PATH_PATTERN);
    final PipePattern pipePattern =
        PipePattern.parsePatternFromString(pathPattern, IoTDBPipePattern::new);

    if (!shouldLoadTreeSchemaSnapshotDatabase(pipePattern, databaseName)) {
      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    }
    final TSStatus createDatabaseStatus = createSchemaSnapshotDatabaseIfNecessary(databasePath);
    if (createDatabaseStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return createDatabaseStatus;
    }

    final SRStatementGenerator generator =
        SchemaRegionSnapshotParser.translate2Statements(
            Paths.get(fileAbsolutePaths.get(0)),
            fileAbsolutePaths.size() > 1 ? Paths.get(fileAbsolutePaths.get(1)) : null,
            databasePath);
    final Set<StatementType> executionTypes =
        PipeSchemaRegionSnapshotEvent.getStatementTypeSet(
            parameters.get(ColumnHeaderConstant.TYPE));

    // Clear to avoid previous exceptions
    batchVisitor.clear();
    final List<TSStatus> results = new ArrayList<>();
    while (generator.hasNext()) {
      final Statement originalStatement = generator.next();
      if (!executionTypes.contains(originalStatement.getType())) {
        continue;
      }

      // The statements do not contain AlterLogicalViewStatements
      // Here we apply the statements as many as possible
      // Even if there are failed statements
      STATEMENT_PATTERN_PARSE_VISITOR
          .process(originalStatement, (IoTDBPipePatternOperations) pipePattern)
          .flatMap(parsedStatement -> batchVisitor.process(parsedStatement, null))
          .ifPresent(statement -> results.add(executeStatementAndClassifyExceptions(statement)));
    }
    batchVisitor.getRemainBatches().stream()
        .filter(Optional::isPresent)
        .forEach(statement -> results.add(executeStatementAndClassifyExceptions(statement.get())));
    return PipeReceiverStatusHandler.getPriorStatus(results);
  }

  static boolean shouldLoadTreeSchemaSnapshotDatabase(
      final String pathPattern,
      final boolean isTreeModelDataAllowedToBeCaptured,
      final String databaseName) {
    return isTreeModelDataAllowedToBeCaptured
        && shouldLoadTreeSchemaSnapshotDatabase(
            PipePattern.parsePatternFromString(pathPattern, IoTDBPipePattern::new), databaseName);
  }

  private static boolean shouldLoadTreeSchemaSnapshotDatabase(
      final PipePattern pipePattern, final String databaseName) {
    return pipePattern.mayOverlapWithDb(databaseName);
  }

  private TSStatus createSchemaSnapshotDatabaseIfNecessary(final PartialPath databasePath) {
    final DatabaseSchemaStatement statement =
        new DatabaseSchemaStatement(DatabaseSchemaStatement.DatabaseSchemaStatementType.CREATE);
    statement.setDatabasePath(databasePath);

    final TSStatus status = executeStatementAndClassifyExceptions(statement);
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return status;
    }

    if (status.getCode() == TSStatusCode.DATABASE_ALREADY_EXISTS.getStatusCode()) {
      return Objects.equals(
              status.getMessage(),
              databasePath.getFullPath() + " has already been created as database")
          ? RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS)
          : new TSStatus(TSStatusCode.PIPE_RECEIVER_USER_CONFLICT_EXCEPTION.getStatusCode())
              .setMessage(status.getMessage());
    }

    if (status.getCode() == TSStatusCode.DATABASE_CONFLICT.getStatusCode()) {
      return new TSStatus(TSStatusCode.PIPE_RECEIVER_USER_CONFLICT_EXCEPTION.getStatusCode())
          .setMessage(status.getMessage());
    }

    return status;
  }

  private TPipeTransferResp handleTransferSchemaPlan(final PipeTransferPlanNodeReq req) {
    if (PipeDataNodeAgent.isRatisConsensus() && req.getPlanNode() instanceof InsertNode) {
      return pipeDataInsertionDisabledResponse();
    }
    // We may be able to skip the alter logical view's exception parsing because
    // the "AlterLogicalViewNode" is itself idempotent
    if (req.getPlanNode() instanceof AlterLogicalViewNode) {
      final TSStatus status =
          ((AlterLogicalViewNode) req.getPlanNode()).checkPermissionBeforeProcess(username);
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        PipeLogger.log(
            LOGGER::warn,
            "Receiver id = %s: Failed to check authority for statement %s, username = %s, response = %s.",
            receiverId.get(),
            StatementType.ALTER_LOGICAL_VIEW.name(),
            username,
            status);
        return new TPipeTransferResp(status);
      }
      return new TPipeTransferResp(
          ClusterConfigTaskExecutor.getInstance()
              .alterLogicalViewByPipe(
                  (AlterLogicalViewNode) req.getPlanNode(), shouldMarkAsPipeRequest.get()));
    }
    return new TPipeTransferResp(
        executeStatementAndClassifyExceptions(
            PLAN_TO_STATEMENT_VISITOR.process(req.getPlanNode(), null)));
  }

  private TPipeTransferResp handleTransferConfigPlan(final TPipeTransferReq req) {
    return ClusterConfigTaskExecutor.getInstance()
        .handleTransferConfigPlan(getConfigReceiverId(), req);
  }

  /** Used to identify the sender client */
  private String getConfigReceiverId() {
    if (Objects.isNull(configReceiverId.get())) {
      configReceiverId.set(
          IoTDBDescriptor.getInstance().getConfig().getDataNodeId()
              + "_"
              + PipeDataNodeAgent.runtime().getRebootTimes()
              + "_"
              + CONFIG_RECEIVER_ID_GENERATOR.incrementAndGet());
    }
    return configReceiverId.get();
  }

  private boolean isStrictUnidirectionalRequest(final TPipeTransferReq req) {
    return req instanceof AirGapPseudoTPipeTransferRequest
        && ((AirGapPseudoTPipeTransferRequest) req).isStrictUnidirectional();
  }

  private TPipeTransferResp receiveNestedRequest(
      final TPipeTransferReq req,
      final boolean strictUnidirectional,
      final int nestedRequestDepth,
      final int nestedCompressionDepth) {
    if (!strictUnidirectional) {
      return receive(req, nestedRequestDepth, nestedCompressionDepth);
    }
    final AirGapPseudoTPipeTransferRequest airGapRequest =
        new AirGapPseudoTPipeTransferRequest().setStrictUnidirectional(true);
    airGapRequest.setVersion(req.version);
    airGapRequest.setType(req.type);
    airGapRequest.setBody(req.body);
    if (req.isSetCrc32()) {
      airGapRequest.setCrc32(req.getCrc32());
    }
    return receive(airGapRequest, nestedRequestDepth, nestedCompressionDepth);
  }

  private TPipeTransferResp handleTransferSlice(
      final PipeTransferSliceReq pipeTransferSliceReq,
      final boolean strictUnidirectional,
      final int nestedRequestDepth,
      final int nestedCompressionDepth) {
    final long sliceBodySizeInBytes = getSliceBodySizeInBytes(pipeTransferSliceReq);
    long requestedMemorySizeInBytes = sliceBodySizeInBytes;
    String memoryAction = "buffering sliced pipe transfer request";
    PipeMemoryBlock sliceMemoryBlock = null;
    try {
      sliceMemoryBlock = tryAllocateReceiverMemory(sliceBodySizeInBytes);

      final boolean isInorder = sliceReqHandler.receiveSlice(pipeTransferSliceReq);
      if (!isInorder) {
        closeMemoryBlock(sliceMemoryBlock);
        clearSliceReqHandler();
        return new TPipeTransferResp(
            RpcUtils.getStatus(
                TSStatusCode.PIPE_TRANSFER_SLICE_OUT_OF_ORDER,
                "Slice request is out of order, please check the request sequence."));
      }

      allocatedSliceMemoryBlocks.add(sliceMemoryBlock);
      sliceMemoryBlock = null;

      if (pipeTransferSliceReq.getSliceIndex() + 1 < pipeTransferSliceReq.getSliceCount()) {
        return new TPipeTransferResp(
            RpcUtils.getStatus(
                TSStatusCode.SUCCESS_STATUS,
                "Slice received, waiting for more slices to complete the request."));
      }

      memoryAction = "assembling sliced pipe transfer request";
      requestedMemorySizeInBytes = pipeTransferSliceReq.getOriginBodySize();
      try (final PipeMemoryBlock ignored = tryAllocateReceiverMemory(requestedMemorySizeInBytes)) {
        final Optional<TPipeTransferReq> req = sliceReqHandler.makeReqIfComplete();
        if (!req.isPresent()) {
          return new TPipeTransferResp(
              RpcUtils.getStatus(
                  TSStatusCode.SUCCESS_STATUS,
                  "Slice received, waiting for more slices to complete the request."));
        }
        clearSliceReqHandler();
        return receiveNestedRequest(
            req.get(), strictUnidirectional, nestedRequestDepth + 1, nestedCompressionDepth);
      }
    } catch (final PipeRuntimeOutOfMemoryCriticalException e) {
      closeMemoryBlock(sliceMemoryBlock);
      clearSliceReqHandler();
      return new TPipeTransferResp(
          getReceiverTemporaryUnavailableStatus(memoryAction, requestedMemorySizeInBytes, e));
    } catch (final RuntimeException e) {
      closeMemoryBlock(sliceMemoryBlock);
      clearSliceReqHandler();
      throw e;
    }
  }

  private static TPipeTransferResp nestedRequestDepthExceededResponse() {
    return new TPipeTransferResp(
        RpcUtils.getStatus(
            TSStatusCode.PIPE_TYPE_ERROR,
            UtilMessages.MESSAGE_NESTED_PIPE_TRANSFER_REQUESTS_ARE_NOT_SUPPORTED_BD9FE947));
  }

  private long getSliceBodySizeInBytes(final PipeTransferSliceReq pipeTransferSliceReq) {
    return pipeTransferSliceReq.getSliceBody() == null
        ? 0
        : pipeTransferSliceReq.getSliceBody().length;
  }

  private void clearSliceReqHandler() {
    sliceReqHandler.clear();
    allocatedSliceMemoryBlocks.forEach(this::closeMemoryBlock);
    allocatedSliceMemoryBlocks.clear();
  }

  private void closeMemoryBlock(final PipeMemoryBlock memoryBlock) {
    if (Objects.nonNull(memoryBlock)) {
      memoryBlock.close();
    }
  }

  private PipeMemoryBlock tryAllocateReceiverMemory(final long requestedMemorySizeInBytes)
      throws PipeRuntimeOutOfMemoryCriticalException {
    return PipeDataNodeResourceManager.memory()
        .forceAllocate(Math.max(requestedMemorySizeInBytes, 0));
  }

  @Override
  protected TSStatus getReceiverTemporaryUnavailableStatus(
      final String action,
      final long requestedMemorySizeInBytes,
      final PipeRuntimeOutOfMemoryCriticalException e) {
    return new TSStatus(TSStatusCode.PIPE_RECEIVER_TEMPORARY_UNAVAILABLE_EXCEPTION.getStatusCode())
        .setMessage(
            String.format(
                "Temporarily out of memory when %s. Requested memory: %d bytes, used memory: %d "
                    + "bytes, free memory: %d bytes, total non-floating memory: %d bytes",
                action,
                requestedMemorySizeInBytes,
                PipeDataNodeResourceManager.memory().getUsedMemorySizeInBytes(),
                PipeDataNodeResourceManager.memory().getFreeMemorySizeInBytes(),
                PipeDataNodeResourceManager.memory().getTotalNonFloatingMemorySizeInBytes()));
  }

  /**
   * For {@link InsertRowsStatement} and {@link InsertMultiTabletsStatement}, the returned {@link
   * TSStatus} will use sub-status to record the endpoint for redirection. Each sub-status records
   * the redirection endpoint for one device path, and the order is the same as the order of the
   * device paths in the statement. However, this order is not guaranteed to be the same as in the
   * request. So for each sub-status which needs to redirect, we record the device path using the
   * message field.
   */
  private TSStatus executeBatchStatementAndAddRedirectInfo(final InsertBaseStatement statement) {
    return addRedirectInfo(statement, executeStatementAndClassifyExceptions(statement, 5));
  }

  private TSStatus executeStatementAndAddRedirectInfo(final InsertBaseStatement statement) {
    return addRedirectInfo(statement, executeStatementAndClassifyExceptions(statement));
  }

  private TSStatus addRedirectInfo(final InsertBaseStatement statement, final TSStatus result) {

    if (result.getCode() == TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()
        && result.getSubStatusSize() > 0) {
      final List<PartialPath> devicePaths;
      if (statement instanceof InsertRowsStatement) {
        devicePaths = ((InsertRowsStatement) statement).getDevicePaths();
      } else if (statement instanceof InsertMultiTabletsStatement) {
        devicePaths = ((InsertMultiTabletsStatement) statement).getDevicePaths();
      } else {
        LOGGER.warn(
            "Receiver id = {}: Unsupported statement type {} for redirection.",
            receiverId.get(),
            statement);
        return result;
      }

      if (devicePaths.size() == result.getSubStatusSize()) {
        for (int i = 0; i < devicePaths.size(); ++i) {
          if (result.getSubStatus().get(i).isSetRedirectNode()) {
            result.getSubStatus().get(i).setMessage(devicePaths.get(i).getFullPath());
          }
        }
      } else {
        LOGGER.warn(
            "Receiver id = {}: The number of device paths is not equal to sub-status in statement {}: {}.",
            receiverId.get(),
            statement,
            result);
      }
    }

    return result;
  }

  private TSStatus executeStatementAndClassifyExceptions(final Statement statement) {
    return executeStatementAndClassifyExceptions(statement, 1);
  }

  private TSStatus executeStatementAndClassifyExceptions(
      final Statement statement, final int tryCount) {
    long estimatedMemory = 0L;
    try {
      if (statement instanceof InsertBaseStatement) {
        estimatedMemory = ((InsertBaseStatement) statement).ramBytesUsed();
        for (int i = 0; i < tryCount; ++i) {
          try {
            allocatedMemoryBlock =
                PipeDataNodeResourceManager.memory()
                    .forceAllocate(
                        (long)
                            (estimatedMemory
                                * PipeConfig.getInstance()
                                    .getPipeReceiverActualToEstimatedMemoryRatio()));
            break;
          } catch (final PipeRuntimeOutOfMemoryCriticalException e) {
            if (i == tryCount - 1) {
              final String message =
                  String.format(
                      "Temporarily out of memory when executing statement %s, Requested memory: %s, "
                          + "used memory: %s, free memory: %s, total non-floating memory: %s",
                      statement,
                      estimatedMemory
                          * PipeConfig.getInstance().getPipeReceiverActualToEstimatedMemoryRatio(),
                      PipeDataNodeResourceManager.memory().getUsedMemorySizeInBytes(),
                      PipeDataNodeResourceManager.memory().getFreeMemorySizeInBytes(),
                      PipeDataNodeResourceManager.memory().getTotalNonFloatingMemorySizeInBytes());
              if (LOGGER.isDebugEnabled()) {
                LOGGER.debug("Receiver id = {}: {}", receiverId.get(), message, e);
              }
              return new TSStatus(
                      TSStatusCode.PIPE_RECEIVER_TEMPORARY_UNAVAILABLE_EXCEPTION.getStatusCode())
                  .setMessage(message);
            } else {
              Thread.sleep(100L * (i + 1));
            }
          }
        }
      }

      final TSStatus result = executeStatementWithRetryOnDataTypeMismatch(statement);
      if (result.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
          || result.getCode() == TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
        return result;
      } else {
        PipeLogger.log(
            LOGGER::warn,
            "Receiver id = %s: Failure status encountered while executing statement %s: %s",
            receiverId.get(),
            statement.getPipeLoggingString(),
            result);
        return STATEMENT_STATUS_VISITOR.process(statement, result);
      }
    } catch (final Exception e) {
      logStatementExceptionIfNecessary(statement, e);
      return STATEMENT_EXCEPTION_VISITOR.process(statement, e);
    } finally {
      if (Objects.nonNull(allocatedMemoryBlock)) {
        allocatedMemoryBlock.close();
        allocatedMemoryBlock = null;
      }
    }
  }

  private void logStatementExceptionIfNecessary(final Statement statement, final Exception e) {
    if (shouldLogStatementException(statement, e)) {
      PipeLogger.log(
          LOGGER::warn,
          e,
          "Receiver id = %s: Exception encountered while executing statement %s: ",
          receiverId.get(),
          Objects.isNull(statement) ? null : statement.getPipeLoggingString());
    }
  }

  static boolean shouldLogStatementException(final Statement statement, final Exception e) {
    final Throwable rootCause = getRootCause(e);
    final StackTraceElement[] rootCauseStackTrace = rootCause.getStackTrace();
    final StackTraceElement rootCauseLocation =
        rootCauseStackTrace.length > 0 ? rootCauseStackTrace[0] : null;

    // Reduce exceptions raised from the same code location regardless of receiver, statement
    // content, or dynamic exception message. Different statement types and failure locations are
    // still logged independently.
    return LoggerPeriodicalLogReducer.shouldLog(
        IoTDBDataNodeReceiver.class.getName()
            + '|'
            + (Objects.isNull(statement)
                ? Statement.class.getName()
                : statement.getClass().getName())
            + '|'
            + rootCause.getClass().getName()
            + '|'
            + rootCauseLocation);
  }

  private TSStatus executeStatementWithRetryOnDataTypeMismatch(final Statement statement) {
    if (statement == null) {
      return RpcUtils.getStatus(
          TSStatusCode.PIPE_TRANSFER_EXECUTE_STATEMENT_ERROR, "Execute null statement.");
    }

    // Execute insert statements through the conversion wrapper first to avoid writing a partial
    // row/tablet before the type mismatch is converted.
    if (shouldConvertDataTypeOnTypeMismatch && statement instanceof InsertBaseStatement) {
      final Optional<TSStatus> convertedStatus =
          statement.accept(
              statementDataTypeConvertExecutionVisitor,
              new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
      if (convertedStatus.isPresent()) {
        return convertedStatus.get();
      }
    }

    final TSStatus status = executeStatement(statement);

    // Try to convert data type if the status code is not success. Insert statements normally return
    // above after the first converted execution. The retry path is kept for load and fallback
    // cases.
    return shouldConvertDataTypeOnTypeMismatch
            && ((statement instanceof InsertBaseStatement
                    && ((InsertBaseStatement) statement).hasFailedMeasurements())
                || (status.getCode() != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()
                    && status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()))
        ? statement.accept(statementDataTypeConvertExecutionVisitor, status).orElse(status)
        : status;
  }

  private TSStatus executeStatement(final Statement statement) {
    // Permission check
    final TSStatus loginStatus = loginIfNecessary();
    if (loginStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return loginStatus;
    }

    final IClientSession clientSession = SESSION_MANAGER.getCurrSession();

    final TSStatus status = AuthorityChecker.checkAuthority(statement, clientSession);
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      PipeLogger.log(
          LOGGER::warn,
          "Receiver id = %s: Failed to check authority for statement %s, username = %s, response = %s.",
          receiverId.get(),
          statement.getType().name(),
          username,
          status);
      return RpcUtils.getStatus(status.getCode(), status.getMessage());
    }

    if (autoCreateTreeDatabaseIfNecessary(getTreeDatabaseName(statement))
        == TreeDatabaseCreationResult.CONFLICTED) {
      clearTreeDatabaseName(statement);
    }

    return Coordinator.getInstance()
        .executeForTreeModel(
            shouldMarkAsPipeRequest.get() ? new PipeEnrichedStatement(statement) : statement,
            SessionManager.getInstance().requestQueryId(),
            SESSION_MANAGER.getSessionInfo(clientSession),
            "",
            ClusterPartitionFetcher.getInstance(),
            ClusterSchemaFetcher.getInstance(),
            IoTDBDescriptor.getInstance().getConfig().getQueryTimeoutThreshold(),
            false,
            statement.isDebug())
        .status;
  }

  private TreeDatabaseCreationResult autoCreateTreeDatabaseIfNecessary(final String database) {
    if (database == null
        || LoadTsFileStatement.getDatabaseLevelByTreeDatabase(database) == null
        || !IoTDBDescriptor.getInstance().getConfig().isAutoCreateSchemaEnabled()) {
      return TreeDatabaseCreationResult.SKIPPED;
    }
    if (autoCreatedTreeDatabases.contains(database)) {
      return TreeDatabaseCreationResult.CREATED_OR_EXISTED;
    }
    if (conflictedTreeDatabases.contains(database)) {
      return TreeDatabaseCreationResult.CONFLICTED;
    }

    try {
      final DatabaseSchemaStatement statement =
          new DatabaseSchemaStatement(DatabaseSchemaStatement.DatabaseSchemaStatementType.CREATE);
      statement.setDatabasePath(new PartialPath(database));
      statement.setEnablePrintExceptionLog(false);

      final TSStatus permissionStatus = statement.checkPermissionBeforeProcess(username);
      if (permissionStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        throw new PipeException(permissionStatus.getMessage());
      }

      final DatabaseSchemaTask task = new DatabaseSchemaTask(statement);
      final ListenableFuture<ConfigTaskResult> future =
          task.execute(ClusterConfigTaskExecutor.getInstance());
      final ConfigTaskResult result = future.get();
      final int statusCode = result.getStatusCode().getStatusCode();
      if (statusCode == TSStatusCode.SUCCESS_STATUS.getStatusCode()
          || statusCode == TSStatusCode.DATABASE_ALREADY_EXISTS.getStatusCode()) {
        autoCreatedTreeDatabases.add(database);
        return TreeDatabaseCreationResult.CREATED_OR_EXISTED;
      }
      if (statusCode == TSStatusCode.DATABASE_CONFLICT.getStatusCode()) {
        conflictedTreeDatabases.add(database);
        return TreeDatabaseCreationResult.CONFLICTED;
      }
      throw new PipeException(
          String.format(
              "Auto create tree database failed: %s, status: %s",
              database, result.getStatus() == null ? result.getStatusCode() : result.getStatus()));
    } catch (final IllegalPathException e) {
      throw new PipeException(String.format("Illegal tree database %s.", database), e);
    } catch (final ExecutionException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      final Throwable rootCause = getRootCause(e);
      final int errorCode;
      if (rootCause instanceof IoTDBException) {
        errorCode = ((IoTDBException) rootCause).getErrorCode();
      } else if (rootCause instanceof IoTDBRuntimeException) {
        errorCode = ((IoTDBRuntimeException) rootCause).getErrorCode();
      } else {
        errorCode = TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode();
      }
      if (errorCode == TSStatusCode.DATABASE_ALREADY_EXISTS.getStatusCode()) {
        autoCreatedTreeDatabases.add(database);
        return TreeDatabaseCreationResult.CREATED_OR_EXISTED;
      }
      if (errorCode == TSStatusCode.DATABASE_CONFLICT.getStatusCode()) {
        conflictedTreeDatabases.add(database);
        return TreeDatabaseCreationResult.CONFLICTED;
      }
      throw new PipeException("Auto create tree database failed because " + e.getMessage(), e);
    }
  }

  private String getTreeDatabaseName(final Statement statement) {
    if (statement instanceof LoadTsFileStatement) {
      return ((LoadTsFileStatement) statement).getDatabase();
    }
    return null;
  }

  static void clearTreeDatabaseName(final Statement statement) {
    if (statement instanceof LoadTsFileStatement) {
      final LoadTsFileStatement loadTsFileStatement = (LoadTsFileStatement) statement;
      loadTsFileStatement.setDatabase(null);
      loadTsFileStatement.setDatabaseLevel(
          IoTDBDescriptor.getInstance().getConfig().getDefaultDatabaseLevel());
    }
  }

  @Override
  protected TSStatus login() {
    final IClientSession session = SESSION_MANAGER.getCurrSession();

    if (!hasPipeHandshakeCredential) {
      return session != null && session.isLogin()
          ? RpcUtils.SUCCESS_STATUS
          : getNotLoggedInStatus();
    }

    if (session != null && !session.isLogin()) {
      final BasicOpenSessionResp openSessionResp =
          SESSION_MANAGER.login(
              session,
              username,
              password,
              ZoneId.systemDefault().toString(),
              SessionManager.CURRENT_RPC_VERSION,
              IoTDBConstant.ClientVersion.V_1_0);
      return RpcUtils.getStatus(openSessionResp.getCode(), openSessionResp.message);
    }

    return AuthorityChecker.checkUser(username, password);
  }

  @Override
  public synchronized void handleExit() {
    configNodePipeHandshakeSucceeded = false;
    clearSliceReqHandler();
    if (Objects.nonNull(configReceiverId.get())) {
      try {
        ClusterConfigTaskExecutor.getInstance().handlePipeConfigClientExit(configReceiverId.get());
      } catch (final Exception e) {
        LOGGER.warn("Failed to handle config client (id = {}) exit", configReceiverId.get(), e);
      }
    }

    super.handleExit();
  }

  @Override
  protected void closeSession() {
    final IClientSession session = SESSION_MANAGER.getCurrSession();
    if (session != null) {
      SESSION_MANAGER.closeSession(session, Coordinator.getInstance()::cleanupQueryExecution);
    }
    SESSION_MANAGER.removeCurrSession();
  }
}
