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
import org.apache.iotdb.commons.audit.IAuditEntity;
import org.apache.iotdb.commons.audit.UserEntity;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.disk.FolderManager;
import org.apache.iotdb.commons.disk.strategy.DirectoryStrategyType;
import org.apache.iotdb.commons.exception.DiskSpaceInsufficientException;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.commons.log.LoggerPeriodicalLogReducer;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.datastructure.pattern.IoTDBTreePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.IoTDBTreePatternOperations;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TablePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TreePattern;
import org.apache.iotdb.commons.pipe.receiver.IoTDBFileReceiver;
import org.apache.iotdb.commons.pipe.receiver.PipeReceiverStatusHandler;
import org.apache.iotdb.commons.pipe.receiver.runtime.PipeReceiverRuntimeRegistry;
import org.apache.iotdb.commons.pipe.resource.log.PipeLogger;
import org.apache.iotdb.commons.pipe.sink.payload.airgap.AirGapOneByteResponse;
import org.apache.iotdb.commons.pipe.sink.payload.airgap.AirGapPseudoTPipeTransferRequest;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferHandshakeConstant;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferIntegrityUtils;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferSliceReqHandler;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeRequestType;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferCompressedReq;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferFileSealReqV1;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferFileSealReqV2;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferPipeReceiverRuntimeInfoCleanupReq;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferSliceReq;
import org.apache.iotdb.commons.schema.column.ColumnHeaderConstant;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.confignode.rpc.thrift.TDatabaseSchema;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.event.common.schema.PipeSchemaRegionSnapshotEvent;
import org.apache.iotdb.db.pipe.metric.receiver.PipeDataNodeReceiverMetrics;
import org.apache.iotdb.db.pipe.receiver.visitor.PipePlanToStatementVisitor;
import org.apache.iotdb.db.pipe.receiver.visitor.PipeStatementExceptionVisitor;
import org.apache.iotdb.db.pipe.receiver.visitor.PipeStatementTSStatusVisitor;
import org.apache.iotdb.db.pipe.receiver.visitor.PipeStatementTablePatternParseVisitor;
import org.apache.iotdb.db.pipe.receiver.visitor.PipeStatementTreePatternParseVisitor;
import org.apache.iotdb.db.pipe.receiver.visitor.PipeTableStatementDataTypeConvertExecutionVisitor;
import org.apache.iotdb.db.pipe.receiver.visitor.PipeTreeStatementDataTypeConvertExecutionVisitor;
import org.apache.iotdb.db.pipe.receiver.visitor.PipeTreeStatementToBatchVisitor;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryBlock;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryBlockCategory;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferDataNodeHandshakeV1Req;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferDataNodeHandshakeV2Req;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferPlanNodeReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferSchemaSnapshotPieceReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferSchemaSnapshotSealReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletBatchReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletBatchReqV2;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletBinaryReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletBinaryReqV2;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletInsertNodeReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletInsertNodeReqV2;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletRawReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletRawReqV2;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFilePieceReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFilePieceWithModReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFileSealReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFileSealWithModReq;
import org.apache.iotdb.db.protocol.basic.BasicOpenSessionResp;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.analyze.ClusterPartitionFetcher;
import org.apache.iotdb.db.queryengine.plan.analyze.schema.ClusterSchemaFetcher;
import org.apache.iotdb.db.queryengine.plan.execution.config.ConfigTaskResult;
import org.apache.iotdb.db.queryengine.plan.execution.config.executor.ClusterConfigTaskExecutor;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.DatabaseSchemaTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.CreateDBTask;
import org.apache.iotdb.db.queryengine.plan.planner.LocalExecutionPlanner;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.view.AlterLogicalViewNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertNode;
import org.apache.iotdb.db.queryengine.plan.relational.security.TreeAccessCheckContext;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.PipeEnriched;
import org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser;
import org.apache.iotdb.db.queryengine.plan.statement.Statement;
import org.apache.iotdb.db.queryengine.plan.statement.StatementType;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertBaseStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertMultiTabletsStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowsOfOneDeviceStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowsStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertTabletStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.LoadTsFileStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.DatabaseSchemaStatement;
import org.apache.iotdb.db.queryengine.plan.statement.pipe.PipeEnrichedStatement;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.load.active.ActiveLoadPathHelper;
import org.apache.iotdb.db.storageengine.load.converter.PipeTsFileConversionTaskManager;
import org.apache.iotdb.db.storageengine.load.util.LoadUtil;
import org.apache.iotdb.db.tools.schema.SRStatementGenerator;
import org.apache.iotdb.db.tools.schema.SchemaRegionSnapshotParser;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.external.commons.io.FileUtils;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.iotdb.commons.utils.ErrorHandlingCommonUtils.getRootCause;
import static org.apache.iotdb.db.exception.metadata.DatabaseNotSetException.DATABASE_NOT_SET;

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
  private static final PipeStatementTreePatternParseVisitor STATEMENT_TREE_PATTERN_PARSE_VISITOR =
      new PipeStatementTreePatternParseVisitor();
  private static final PipeStatementTablePatternParseVisitor STATEMENT_TABLE_PATTERN_PARSE_VISITOR =
      new PipeStatementTablePatternParseVisitor();
  private final PipeTableStatementDataTypeConvertExecutionVisitor
      tableStatementDataTypeConvertExecutionVisitor =
          new PipeTableStatementDataTypeConvertExecutionVisitor(
              this::executeStatementForTableModel);
  private final PipeTreeStatementDataTypeConvertExecutionVisitor
      treeStatementDataTypeConvertExecutionVisitor =
          new PipeTreeStatementDataTypeConvertExecutionVisitor(
              statement -> executeStatementForTreeModel(statement, getTreeDatabaseName(statement)));
  public final PipeTreeStatementToBatchVisitor batchVisitor = new PipeTreeStatementToBatchVisitor();

  // Used for data transfer: confignode (cluster A) -> datanode (cluster B) -> confignode (cluster
  // B).
  // If connection from confignode (cluster A) to datanode (cluster B) is lost, the receiver in
  // confignode (cluster B) needs to handle the thread exit using configReceiverId generated by
  // datanode (cluster B).
  private static final AtomicLong CONFIG_RECEIVER_ID_GENERATOR = new AtomicLong(0);
  protected final AtomicReference<String> configReceiverId = new AtomicReference<>();
  private final AtomicReference<String> configPipeReceiverRuntimeSessionKey =
      new AtomicReference<>();

  private static final long UDP_SLICE_REASSEMBLY_METADATA_ESTIMATE_BYTES = 96;

  private final PipeTransferSliceReqHandler sliceReqHandler = new PipeTransferSliceReqHandler();

  private TPipeTransferReq lastSuccessfulUnidirectionalHandshake;
  private TPipeTransferResp lastSuccessfulUnidirectionalHandshakeResp;

  private final SqlParser tableSqlParser = new SqlParser();

  private static final SessionManager SESSION_MANAGER = SessionManager.getInstance();

  private static final PipeConfig PIPE_CONFIG = PipeConfig.getInstance();

  // Bound recursive re-entry through compressed requests and slice reassembly.
  static final int MAX_NESTED_REQUEST_DEPTH = 16;

  private PipeMemoryBlock allocatedMemoryBlock;
  private final List<PipeMemoryBlock> allocatedSliceMemoryBlocks = new ArrayList<>();
  private final Map<Long, List<PipeMemoryBlock>> allocatedUdpSliceMemoryBlocks = new HashMap<>();
  private final Set<String> autoCreatedTreeDatabases = ConcurrentHashMap.newKeySet();
  private final Set<String> conflictedTreeDatabases = ConcurrentHashMap.newKeySet();

  private enum TreeDatabaseCreationResult {
    SKIPPED,
    CREATED_OR_EXISTED,
    CONFLICTED
  }

  static {
    try {
      folderManager =
          new FolderManager(
              Arrays.asList(RECEIVER_FILE_BASE_DIRS),
              DirectoryStrategyType.SEQUENCE_STRATEGY,
              false);
    } catch (final DiskSpaceInsufficientException e) {
      LOGGER.error(DataNodePipeMessages.FAIL_TO_CREATE_PIPE_RECEIVER_FILE_FOLDERS, e);
    }
  }

  @Override
  public synchronized TPipeTransferResp receive(final TPipeTransferReq req) {
    return receive(req, 0, 0);
  }

  private TPipeTransferResp receive(
      final TPipeTransferReq req, final int nestedRequestDepth, final int nestedCompressionDepth) {
    final boolean isUnidirectionalHandshake =
        req instanceof AirGapPseudoTPipeTransferRequest
            && ((AirGapPseudoTPipeTransferRequest) req).isStrictUnidirectional()
            && req.getType() == PipeRequestType.HANDSHAKE_DATANODE_V2.getType();
    // Snapshot before decoding, which consumes the request body. Repeated no-ACK handshakes
    // refresh a live session without discarding its partially received file or request slices.
    final TPipeTransferReq handshake = isUnidirectionalHandshake ? req.deepCopy() : null;
    if (isUnidirectionalHandshake
        && hasPipeHandshakeCredential
        && handshake.equals(lastSuccessfulUnidirectionalHandshake)) {
      final TSStatus status = login();
      if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return lastSuccessfulUnidirectionalHandshakeResp.deepCopy();
      }
      hasPipeHandshakeCredential = false;
      lastSuccessfulUnidirectionalHandshake = null;
      lastSuccessfulUnidirectionalHandshakeResp = null;
      return new TPipeTransferResp(status);
    }
    if (req.getType() == PipeRequestType.HANDSHAKE_DATANODE_V1.getType()
        || req.getType() == PipeRequestType.HANDSHAKE_DATANODE_V2.getType()) {
      lastSuccessfulUnidirectionalHandshake = null;
      lastSuccessfulUnidirectionalHandshakeResp = null;
    }
    final TPipeTransferResp resp = receiveInternal(req, nestedRequestDepth, nestedCompressionDepth);
    if (isUnidirectionalHandshake
        && resp.getStatus().getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      lastSuccessfulUnidirectionalHandshake = handshake;
      lastSuccessfulUnidirectionalHandshakeResp = resp.deepCopy();
    }
    return resp;
  }

  private TPipeTransferResp receiveInternal(
      final TPipeTransferReq req, final int nestedRequestDepth, final int nestedCompressionDepth) {
    try {
      final long startTime = System.nanoTime();
      final boolean udp = isUdpRequest(req);
      if (udp) {
        sliceReqHandler.expireUdpRequests(
            startTime,
            TimeUnit.MILLISECONDS.toNanos(
                Math.max(1, PipeConfig.getInstance().getPipeSinkTransferTimeoutMs())),
            this::clearUdpSliceMemoryBlocks);
      }
      if (req.isSetCrc32()) {
        final long actualCrc32 = PipeTransferIntegrityUtils.calculateCrc32(req);
        if (actualCrc32 != req.getCrc32()) {
          if (req.getType() == PipeRequestType.TRANSFER_SLICE.getType()) {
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
      final short rawRequestType = req.getType();
      if (PipeRequestType.isValidatedRequestType(rawRequestType)) {
        final PipeRequestType requestType = PipeRequestType.valueOf(rawRequestType);
        final boolean isAirGapRequest = req instanceof AirGapPseudoTPipeTransferRequest;
        if (requestType != PipeRequestType.TRANSFER_SLICE
            && !udp
            && !(isStrictUnidirectionalRequest(req)
                && requestType == PipeRequestType.TRANSFER_COMPRESSED)) {
          clearSliceReqHandler();
        }
        final TPipeTransferResp authResp =
            checkPipeTransferAuthenticated(requestType, isAirGapRequest);
        if (Objects.nonNull(authResp)) {
          return authResp;
        }
        // This property is an additional limit for unauthenticated AirGap traffic before a
        // handshake. Every compressed request is also checked against the general receiver
        // decompressed-size limit in PipeTransferCompressedReq before decoding.
        if (requestType == PipeRequestType.TRANSFER_COMPRESSED
            && isAirGapRequest
            && !hasPipeHandshakeCredential
            && !hasConfigNodePipeHandshakeCredential()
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
        switch (requestType) {
          case HANDSHAKE_DATANODE_V1:
            {
              try {
                return recordDataNodeHandshakeIfSuccess(
                    handleTransferHandshakeV1(
                        PipeTransferDataNodeHandshakeV1Req.fromTPipeTransferReq(req)),
                    req);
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
                          DataNodePipeMessages
                              .MESSAGE_THE_RECEIVER_MEMORY_IS_NOT_ENOUGH_TO_HANDLE_THE_HANDSHAKE_REQUEST_FROM_DATANODE_0A182782));
                }
                return recordDataNodeHandshakeIfSuccess(
                    handleTransferHandshakeV2(
                        PipeTransferDataNodeHandshakeV2Req.fromTPipeTransferReq(req)),
                    req);
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordHandshakeDatanodeV2Timer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TABLET_INSERT_NODE:
            {
              try {
                return recordDataNodeTransferIfSuccess(
                    handleTransferTabletInsertNode(
                        PipeTransferTabletInsertNodeReq.fromTPipeTransferReq(req)));

              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTabletInsertNodeTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TABLET_INSERT_NODE_V2:
            {
              try {
                return recordDataNodeTransferIfSuccess(
                    handleTransferTabletInsertNode(
                        PipeTransferTabletInsertNodeReqV2.fromTPipeTransferReq(req)));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTabletInsertNodeV2Timer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TABLET_RAW:
            {
              try {
                return recordDataNodeTransferIfSuccess(
                    handleTransferTabletRaw(PipeTransferTabletRawReq.fromTPipeTransferReq(req)));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTabletRawTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TABLET_RAW_V2:
            {
              try {
                return recordDataNodeTransferIfSuccess(
                    handleTransferTabletRaw(PipeTransferTabletRawReqV2.fromTPipeTransferReq(req)));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTabletRawV2Timer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TABLET_BINARY:
            {
              try {
                return recordDataNodeTransferIfSuccess(
                    handleTransferTabletBinary(
                        PipeTransferTabletBinaryReq.fromTPipeTransferReq(req)));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTabletBinaryTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TABLET_BINARY_V2:
            {
              try {
                return recordDataNodeTransferIfSuccess(
                    handleTransferTabletBinary(
                        PipeTransferTabletBinaryReqV2.fromTPipeTransferReq(req)));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTabletBinaryV2Timer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TABLET_BATCH:
            {
              try {
                return recordDataNodeTransferIfSuccess(
                    handleTransferTabletBatch(
                        PipeTransferTabletBatchReq.fromTPipeTransferReq(req)));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTabletBatchTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TABLET_BATCH_V2:
            {
              try {
                return recordDataNodeTransferIfSuccess(
                    handleTransferTabletBatchV2(
                        PipeTransferTabletBatchReqV2.fromTPipeTransferReq(req)));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTabletBatchV2Timer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TS_FILE_PIECE:
            {
              try {
                return recordDataNodeTransferIfSuccess(
                    handleTransferFilePiece(
                        PipeTransferTsFilePieceReq.fromTPipeTransferReq(req),
                        req instanceof AirGapPseudoTPipeTransferRequest,
                        true));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTsFilePieceTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TS_FILE_SEAL:
            {
              try {
                return recordDataNodeTransferIfSuccess(
                    handleTransferFileSealV1(PipeTransferTsFileSealReq.fromTPipeTransferReq(req)));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTsFileSealTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TS_FILE_PIECE_WITH_MOD:
            {
              try {
                return recordDataNodeTransferIfSuccess(
                    handleTransferFilePiece(
                        PipeTransferTsFilePieceWithModReq.fromTPipeTransferReq(req),
                        req instanceof AirGapPseudoTPipeTransferRequest,
                        false));

              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTsFilePieceWithModTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_TS_FILE_SEAL_WITH_MOD:
            {
              try {
                return recordDataNodeTransferIfSuccess(
                    handleTransferFileSealV2(
                        PipeTransferTsFileSealWithModReq.fromTPipeTransferReq(req)));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferTsFileSealWithModTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_PLAN_NODE:
            {
              try {
                return recordDataNodeTransferIfSuccess(
                    handleTransferSchemaPlan(PipeTransferPlanNodeReq.fromTPipeTransferReq(req)));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferSchemaPlanTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_SCHEMA_SNAPSHOT_PIECE:
            {
              try {
                return recordDataNodeTransferIfSuccess(
                    handleTransferFilePiece(
                        PipeTransferSchemaSnapshotPieceReq.fromTPipeTransferReq(req),
                        req instanceof AirGapPseudoTPipeTransferRequest,
                        false));

              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferSchemaSnapshotPieceTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_SCHEMA_SNAPSHOT_SEAL:
            {
              try {
                return recordDataNodeTransferIfSuccess(
                    handleTransferFileSealV2(
                        PipeTransferSchemaSnapshotSealReq.fromTPipeTransferReq(req)));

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
                if (requestType == PipeRequestType.HANDSHAKE_CONFIGNODE_V1
                    || requestType == PipeRequestType.HANDSHAKE_CONFIGNODE_V2) {
                  clearConfigNodePipeHandshakeCredential();
                }
                // Config requests will first be received by the DataNode receiver,
                // then transferred to ConfigNode receiver to execute.
                final Pair<TPipeTransferResp, Integer> respWithReceiverNodeId =
                    handleTransferConfigPlan(req);
                recordConfigNodeReceiverRuntimeIfSuccess(respWithReceiverNodeId, req);
                return respWithReceiverNodeId.left;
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
                    PipeTransferSliceReq.fromTPipeTransferReq(req, udp);
                if (PipeTransferCompressedReq.isNestedCompressedRequest(
                    sliceReq.getOriginReqType(), nestedCompressionDepth)) {
                  return new TPipeTransferResp(
                      RpcUtils.getStatus(
                          TSStatusCode.PIPE_TYPE_ERROR,
                          PipeMessages
                              .MESSAGE_NESTED_COMPRESSED_PIPE_TRANSFER_REQUESTS_ARE_NOT_SUPPORTED_2DCE1889));
                }
                return handleTransferSlice(
                    sliceReq,
                    isStrictUnidirectionalRequest(req),
                    udp,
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
                          PipeMessages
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
                      udp,
                      nestedRequestDepth + 1,
                      nestedCompressionDepth + 1);
                }
              } catch (final PipeRuntimeOutOfMemoryCriticalException e) {
                return new TPipeTransferResp(
                    getReceiverTemporaryUnavailableStatus(
                        DataNodePipeMessages.MESSAGE_DECOMPRESSING_PIPE_TRANSFER_REQUEST_F09C8FD2,
                        requestedMemorySizeInBytes,
                        e));
              } finally {
                PipeDataNodeReceiverMetrics.getInstance()
                    .recordTransferCompressedTimer(System.nanoTime() - startTime);
              }
            }
          case TRANSFER_PIPE_RECEIVER_RUNTIME_INFO_CLEANUP:
            {
              final PipeTransferPipeReceiverRuntimeInfoCleanupReq cleanupReq =
                  PipeTransferPipeReceiverRuntimeInfoCleanupReq.fromTPipeTransferReq(req);
              PipeReceiverRuntimeRegistry.getInstance()
                  .removePipeFromAllSessions(
                      cleanupReq.getPipeName(), cleanupReq.getPipeCreationTime());
              return new TPipeTransferResp(RpcUtils.SUCCESS_STATUS);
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
              String.format(DataNodePipeMessages.UNKNOWN_PIPEREQUESTTYPE, rawRequestType));
      LOGGER.warn(
          DataNodePipeMessages.RECEIVER_ID_UNKNOWN_PIPEREQUESTTYPE_RESPONSE_STATUS,
          receiverId.get(),
          status);
      return new TPipeTransferResp(status);
    } catch (final Exception e) {
      final String error =
          String.format(
              DataNodePipeMessages.EXCEPTION_ENCOUNTERED_WHILE_HANDLING_REQUEST,
              e.getMessage(),
              req);
      PipeLogger.log(LOGGER::warn, e, DataNodePipeMessages.RECEIVER_ID, receiverId.get(), error);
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
            PipeMessages
                .MESSAGE_PIPE_DATA_INSERTION_IS_DISABLED_WHEN_DATA_REGION_CONSENSUS_PROTOCOL_IS_RATIS_7D669ECC));
  }

  private static boolean isDataInsertionRequest(final PipeRequestType requestType) {
    return switch (requestType) {
      case TRANSFER_TABLET_INSERT_NODE,
          TRANSFER_TABLET_INSERT_NODE_V2,
          TRANSFER_TABLET_RAW,
          TRANSFER_TABLET_RAW_V2,
          TRANSFER_TABLET_BINARY,
          TRANSFER_TABLET_BINARY_V2,
          TRANSFER_TABLET_BATCH,
          TRANSFER_TABLET_BATCH_V2,
          TRANSFER_TS_FILE_PIECE,
          TRANSFER_TS_FILE_SEAL,
          TRANSFER_TS_FILE_PIECE_WITH_MOD,
          TRANSFER_TS_FILE_SEAL_WITH_MOD ->
          true;
      case HANDSHAKE_CONFIGNODE_V1,
          HANDSHAKE_DATANODE_V1,
          HANDSHAKE_CONFIGNODE_V2,
          HANDSHAKE_DATANODE_V2,
          TRANSFER_PLAN_NODE,
          TRANSFER_SCHEMA_SNAPSHOT_PIECE,
          TRANSFER_SCHEMA_SNAPSHOT_SEAL,
          TRANSFER_CONFIG_PLAN,
          TRANSFER_CONFIG_SNAPSHOT_PIECE,
          TRANSFER_CONFIG_SNAPSHOT_SEAL,
          TRANSFER_COMPRESSED,
          TRANSFER_SLICE,
          TRANSFER_PIPE_RECEIVER_RUNTIME_INFO_CLEANUP ->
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

  private TPipeTransferResp handleTransferTabletBatchV2(final PipeTransferTabletBatchReqV2 req) {
    final List<InsertBaseStatement> statementSet = req.constructStatements();
    return new TPipeTransferResp(
        PipeReceiverStatusHandler.getPriorStatus(
            (statementSet.isEmpty()
                    ? Stream.of(RpcUtils.SUCCESS_STATUS)
                    : statementSet.stream().map(this::executeBatchStatementAndAddRedirectInfo))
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
            && hasConfigNodePipeHandshakeCredential())) {
      return null;
    }

    final IClientSession clientSession = SESSION_MANAGER.getCurrSession();
    if (hasPipeHandshakeCredential || (clientSession != null && clientSession.isLogin())) {
      if (!hasPipeHandshakeCredential && clientSession != null) {
        username = clientSession.getUsername();
        userEntity = AuthorityChecker.createIAuditEntity(username, clientSession);
      }
      return null;
    }

    return new TPipeTransferResp(getNotLoggedInStatus());
  }

  /**
   * Returns the name of the user that has been authenticated for the current transfer, either by
   * the handshake or by the login of the underlying session, or {@code null} if no user can be
   * determined. Callers must not substitute a privileged default for the missing user.
   */
  private String getAuthenticatedUser() {
    // A name that was not produced by a completed handshake is not an authenticated identity, no
    // matter whether it was left over by a failed handshake or by a default value.
    if (hasPipeHandshakeCredential && username != null && !username.isEmpty()) {
      return username;
    }

    final IClientSession clientSession = SESSION_MANAGER.getCurrSession();
    if (!isLoggedInSession(clientSession)) {
      return null;
    }
    final String sessionUsername = clientSession.getUsername();
    return sessionUsername == null || sessionUsername.isEmpty() ? null : sessionUsername;
  }

  /**
   * Returns whether the given session can authorize the statements of the current transfer.
   *
   * <p>The session of a pipe connection is not necessarily logged in. A connection that has not
   * completed a handshake owns a session whose user id still defaults to the id of the super user,
   * so the presence of a session alone must never be treated as an authenticated identity.
   */
  private static boolean isLoggedInSession(final IClientSession clientSession) {
    return Objects.nonNull(clientSession) && clientSession.isLogin();
  }

  private static boolean requiresAuthentication(final PipeRequestType requestType) {
    switch (requestType) {
      case TRANSFER_TABLET_INSERT_NODE:
      case TRANSFER_TABLET_INSERT_NODE_V2:
      case TRANSFER_TABLET_RAW:
      case TRANSFER_TABLET_RAW_V2:
      case TRANSFER_TABLET_BINARY:
      case TRANSFER_TABLET_BINARY_V2:
      case TRANSFER_TABLET_BATCH:
      case TRANSFER_TABLET_BATCH_V2:
      case TRANSFER_TS_FILE_PIECE:
      case TRANSFER_TS_FILE_SEAL:
      case TRANSFER_TS_FILE_PIECE_WITH_MOD:
      case TRANSFER_TS_FILE_SEAL_WITH_MOD:
      case TRANSFER_PLAN_NODE:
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
  protected void markFileBaseDirStateAbnormal(String dir) {
    folderManager.updateFolderState(dir, FolderManager.FolderState.ABNORMAL);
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
    final String databaseName = tsFileSealReq.getDatabaseNameByTsFileName();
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
            loadTsFileAsync(databaseName, fileAbsolutePaths, shouldWaitForSchemaBeforeLoad, taskId);
      } else {
        PipeTsFileConversionTaskManager.markRunning(taskId);
        status =
            loadTsFileSync(
                databaseName,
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
                  databaseName, fileAbsolutePaths, shouldWaitForSchemaBeforeLoad, taskId);
          if (takeoverStatus.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            return takeoverStatus;
          }
        } catch (final Exception ignored) {
          // Retry only the durable handoff on the next seal of the same logical task.
        }
        PipeTsFileConversionTaskManager.markRetryable(taskId, status);
        return status;
      }

      // Before active-load ownership, pipe loads have always been retried by the sender after any
      // load failure (for example, while the receiver's schema or permissions are being
      // established). Keep that behavior with the task manager: a duplicate seal claims the same
      // task again instead of receiving a terminal copy of the first transient error.
      // markRetryable deliberately has no effect after active load owns the task; its worker then
      // decides whether a failure is retryable or terminal.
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
    // The active load runs on another thread, so capture the identity here. Without a resolvable
    // identity, fall back to the default user unless the receiver requires authentication.
    String authenticatedUser = getAuthenticatedUser();
    if (IoTDBDescriptor.getInstance().getConfig().isPipeReceiverRequireUserIdentity()) {
      final IClientSession clientSession = SESSION_MANAGER.getCurrSession();
      if (Objects.isNull(authenticatedUser)
          || Objects.isNull(clientSession)
          || !clientSession.isLogin()
          || !authenticatedUser.equals(clientSession.getUsername())) {
        return getNotLoggedInStatus();
      }
    } else if (Objects.isNull(authenticatedUser)) {
      authenticatedUser = AuthorityChecker.SUPER_USER;
    }

    final Map<String, String> loadAttributes =
        buildLoadTsFileAttributesForAsync(
            dataBaseName,
            shouldConvertDataTypeOnTypeMismatch,
            validateTsFile.get(),
            shouldMarkAsPipeRequest.get(),
            shouldWaitForSchemaBeforeLoad,
            conversionTaskId,
            authenticatedUser);

    try {
      if (!LoadUtil.loadFilesToActiveDir(loadAttributes, absolutePaths, true)) {
        throw new PipeException(DataNodePipeMessages.LOAD_ACTIVE_LISTENING_PIPE_DIR_IS_NOT);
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
    // Keep a retryable, receiver-local task's input in the staging directory. This is required for
    // both memory-pressure pauses and a failed durable handoff; a subsequent seal with the same
    // stable task id can then observe the task or re-attempt the handoff without losing its input.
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
                new File(LoadUtil.getTsFileResourcePath(filePath)),
                new File(LoadUtil.getTsFileModsV1Path(filePath)),
                new File(LoadUtil.getTsFileModsV2Path(filePath)));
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
      final boolean shouldMarkAsPipeRequest,
      final boolean shouldWaitForSchemaBeforeLoad,
      final String conversionTaskId,
      final String userName) {
    return ActiveLoadPathHelper.buildAttributes(
        dataBaseName,
        LoadTsFileStatement.getDatabaseLevelByTreeDatabase(dataBaseName),
        shouldConvertDataTypeOnTypeMismatch,
        validateTsFile || shouldConvertDataTypeOnTypeMismatch || shouldWaitForSchemaBeforeLoad,
        !shouldWaitForSchemaBeforeLoad,
        null,
        shouldMarkAsPipeRequest,
        // The user executing the asynchronous load. It must always be the authenticated sender: a
        // privileged default here would let any authenticated account load data as that user.
        userName,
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
    final LoadTsFileStatement statement = LoadTsFileStatement.createForPipe(fileAbsolutePath);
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
    final PartialPath databasePath = PartialPath.getQualifiedDatabasePartialPath(databaseName);
    final boolean isTreeModelDataAllowedToBeCaptured =
        PipeTransferFileSealReqV2.isTreeModelDataAllowedToBeCaptured(parameters);
    final TreePattern treePattern =
        parseTreePattern(
            parameters.get(ColumnHeaderConstant.PATH_PATTERN), isTreeModelDataAllowedToBeCaptured);

    if (!PathUtils.isTableModelDatabase(databaseName)) {
      if (!shouldLoadTreeSchemaSnapshotDatabase(treePattern, databaseName)) {
        return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
      }
      final TSStatus createDatabaseStatus = createSchemaSnapshotDatabaseIfNecessary(databasePath);
      if (createDatabaseStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return createDatabaseStatus;
      }
    }

    final SRStatementGenerator generator =
        SchemaRegionSnapshotParser.translate2Statements(
            Paths.get(fileAbsolutePaths.get(0)),
            fileAbsolutePaths.size() > 1 && Objects.nonNull(fileAbsolutePaths.get(1))
                ? Paths.get(fileAbsolutePaths.get(1))
                : null,
            fileAbsolutePaths.size() > 2 && Objects.nonNull(fileAbsolutePaths.get(2))
                ? Paths.get(fileAbsolutePaths.get(2))
                : null,
            databasePath);
    final Set<StatementType> executionTypes =
        PipeSchemaRegionSnapshotEvent.getStatementTypeSet(
            parameters.get(ColumnHeaderConstant.TYPE));
    final TablePattern tablePattern =
        new TablePattern(
            PipeTransferFileSealReqV2.isTableModelDataAllowedToBeCaptured(parameters),
            parameters.get(PipeTransferFileSealReqV2.DATABASE_PATTERN),
            parameters.get(ColumnHeaderConstant.TABLE_NAME));

    // Clear to avoid previous exceptions
    batchVisitor.clear();
    final List<TSStatus> results = new ArrayList<>();
    while (generator.hasNext()) {
      final Object treeOrTableStatement = generator.next();
      if (treeOrTableStatement instanceof Statement) {
        final Statement originalStatement = (Statement) treeOrTableStatement;
        if (!executionTypes.contains(originalStatement.getType())) {
          continue;
        }

        // The statements do not contain AlterLogicalViewStatements
        // Here we apply the statements as many as possible
        // Even if there are failed statements
        STATEMENT_TREE_PATTERN_PARSE_VISITOR
            .process(originalStatement, (IoTDBTreePatternOperations) treePattern)
            .flatMap(parsedStatement -> batchVisitor.process(parsedStatement, null))
            .ifPresent(statement -> results.add(executeStatementAndClassifyExceptions(statement)));
      } else if (treeOrTableStatement
          instanceof org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement) {
        final org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement
            originalStatement =
                (org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement)
                    treeOrTableStatement;

        if (!executionTypes.contains(StatementType.AUTO_CREATE_DEVICE_MNODE)) {
          continue;
        }

        STATEMENT_TABLE_PATTERN_PARSE_VISITOR
            .process(originalStatement, tablePattern)
            .ifPresent(
                statement ->
                    results.add(
                        executeStatementForTableModelWithPermissionCheck(
                            statement, databasePath.getNodes()[1])));
      }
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
    return shouldLoadTreeSchemaSnapshotDatabase(
        parseTreePattern(pathPattern, isTreeModelDataAllowedToBeCaptured), databaseName);
  }

  private static TreePattern parseTreePattern(
      final String pathPattern, final boolean isTreeModelDataAllowedToBeCaptured) {
    return TreePattern.parsePatternFromString(
        pathPattern,
        isTreeModelDataAllowedToBeCaptured,
        p -> new IoTDBTreePattern(isTreeModelDataAllowedToBeCaptured, p));
  }

  private static boolean shouldLoadTreeSchemaSnapshotDatabase(
      final TreePattern treePattern, final String databaseName) {
    return treePattern.isTreeModelDataAllowedToBeCaptured()
        && treePattern.mayOverlapWithDb(databaseName);
  }

  private TSStatus createSchemaSnapshotDatabaseIfNecessary(final PartialPath databasePath) {
    final DatabaseSchemaStatement statement =
        new DatabaseSchemaStatement(DatabaseSchemaStatement.DatabaseSchemaStatementType.CREATE);
    statement.setDatabasePath(databasePath);
    statement.setEnablePrintExceptionLog(false);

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
      AlterLogicalViewNode node = (AlterLogicalViewNode) req.getPlanNode();
      IAuditEntity entity = AuthorityChecker.createIAuditEntity(username, null);
      TSStatus status =
          AuthorityChecker.getAccessControl()
              .checkCanAlterView(entity, node.getSourcePaths(), node.getTargetPaths());
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        PipeLogger.log(
            LOGGER::warn,
            DataNodePipeMessages.RECEIVER_ID_FAILED_TO_CHECK_AUTHORITY_FOR_STATEMENT,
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
    final Object statement = PLAN_TO_STATEMENT_VISITOR.process(req.getPlanNode(), null);
    return statement instanceof Statement
        ? new TPipeTransferResp(executeStatementAndClassifyExceptions((Statement) statement))
        : new TPipeTransferResp(
            executeStatementForTableModelWithPermissionCheck(
                (org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement) statement,
                null));
  }

  private Pair<TPipeTransferResp, Integer> handleTransferConfigPlan(final TPipeTransferReq req) {
    return ClusterConfigTaskExecutor.getInstance()
        .handleTransferConfigPlanAndGetReceiverNodeId(getConfigReceiverId(), req);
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
    return req instanceof AirGapPseudoTPipeTransferRequest airGapRequest
        && airGapRequest.isStrictUnidirectional();
  }

  private boolean isUdpRequest(final TPipeTransferReq req) {
    return req instanceof AirGapPseudoTPipeTransferRequest airGapRequest && airGapRequest.isUdp();
  }

  TPipeTransferResp receiveNestedRequest(
      final TPipeTransferReq req,
      final boolean strictUnidirectional,
      final boolean udp,
      final int nestedRequestDepth,
      final int nestedCompressionDepth) {
    if (!strictUnidirectional && !udp) {
      return receive(req, nestedRequestDepth, nestedCompressionDepth);
    }
    final AirGapPseudoTPipeTransferRequest airGapRequest =
        new AirGapPseudoTPipeTransferRequest()
            .setStrictUnidirectional(strictUnidirectional)
            .setUdp(udp);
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
      final boolean udp,
      final int nestedRequestDepth,
      final int nestedCompressionDepth) {
    final long sliceBodySizeInBytes = getSliceBodySizeInBytes(pipeTransferSliceReq);
    final long sliceMemorySizeInBytes =
        sliceBodySizeInBytes + (udp ? UDP_SLICE_REASSEMBLY_METADATA_ESTIMATE_BYTES : 0);
    final long udpOrderId = pipeTransferSliceReq.getUdpOrderId();
    long requestedMemorySizeInBytes = sliceMemorySizeInBytes;
    String memoryAction =
        DataNodePipeMessages.MESSAGE_BUFFERING_SLICED_PIPE_TRANSFER_REQUEST_5BB9367A;
    PipeMemoryBlock sliceMemoryBlock = null;
    try {
      if (udp) {
        final TPipeTransferResp response =
            handleUdpSlice(pipeTransferSliceReq, udpOrderId, sliceMemorySizeInBytes);
        if (response != null) {
          return response;
        }
      } else {
        sliceMemoryBlock = tryAllocateReceiverMemory(sliceMemorySizeInBytes);
        if (!sliceReqHandler.receiveSlice(pipeTransferSliceReq)) {
          closeMemoryBlock(sliceMemoryBlock);
          sliceMemoryBlock = null;
          clearSliceReqHandler();
          return sliceOutOfOrder();
        }
        allocatedSliceMemoryBlocks.add(sliceMemoryBlock);
        sliceMemoryBlock = null;
      }

      if (!isSliceComplete(udp, udpOrderId)) {
        return handleIncompleteSlice(pipeTransferSliceReq, strictUnidirectional, udp, udpOrderId);
      }

      memoryAction = DataNodePipeMessages.MESSAGE_ASSEMBLING_SLICED_PIPE_TRANSFER_REQUEST_EA6180BA;
      requestedMemorySizeInBytes = pipeTransferSliceReq.getOriginBodySize();
      return assembleSlice(
          pipeTransferSliceReq,
          strictUnidirectional,
          udp,
          udpOrderId,
          requestedMemorySizeInBytes,
          nestedRequestDepth,
          nestedCompressionDepth);
    } catch (final PipeRuntimeOutOfMemoryCriticalException e) {
      closeMemoryBlock(sliceMemoryBlock);
      clearSliceStateAfterOutOfMemory(udp);
      return new TPipeTransferResp(
          getReceiverTemporaryUnavailableStatus(memoryAction, requestedMemorySizeInBytes, e));
    } catch (final RuntimeException e) {
      closeMemoryBlock(sliceMemoryBlock);
      clearSliceStateAfterException(udp, udpOrderId);
      throw e;
    }
  }

  private TPipeTransferResp handleUdpSlice(
      final PipeTransferSliceReq pipeTransferSliceReq,
      final long udpOrderId,
      final long sliceMemorySizeInBytes) {
    final PipeTransferSliceReqHandler.SliceReceiveResult result =
        sliceReqHandler.receiveSliceWithReordering(
            pipeTransferSliceReq,
            () -> reserveUdpSliceMemory(udpOrderId, sliceMemorySizeInBytes),
            this::clearUdpSliceMemoryBlocks);
    if (result == PipeTransferSliceReqHandler.SliceReceiveResult.INVALID) {
      clearUdpSliceMemoryBlocks(udpOrderId);
      return sliceOutOfOrder();
    }
    if (result == PipeTransferSliceReqHandler.SliceReceiveResult.DROPPED) {
      return sliceOutOfOrder();
    }
    if (result == PipeTransferSliceReqHandler.SliceReceiveResult.STALE) {
      return new TPipeTransferResp(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS));
    }
    return null;
  }

  private boolean isSliceComplete(final boolean udp, final long udpOrderId) {
    return udp ? sliceReqHandler.isComplete(udpOrderId) : sliceReqHandler.isComplete();
  }

  private TPipeTransferResp handleIncompleteSlice(
      final PipeTransferSliceReq pipeTransferSliceReq,
      final boolean strictUnidirectional,
      final boolean udp,
      final long udpOrderId) {
    if (udp
        && !strictUnidirectional
        && pipeTransferSliceReq.getSliceIndex() + 1 == pipeTransferSliceReq.getSliceCount()) {
      sliceReqHandler.completeUdpRequest(udpOrderId, false);
      clearUdpSliceMemoryBlocks(udpOrderId);
      return sliceOutOfOrder();
    }
    return waitingForSlices();
  }

  private TPipeTransferResp assembleSlice(
      final PipeTransferSliceReq pipeTransferSliceReq,
      final boolean strictUnidirectional,
      final boolean udp,
      final long udpOrderId,
      final long requestedMemorySizeInBytes,
      final int nestedRequestDepth,
      final int nestedCompressionDepth) {
    try (final PipeMemoryBlock ignored = tryAllocateReceiverMemory(requestedMemorySizeInBytes)) {
      final Optional<TPipeTransferReq> req =
          udp ? sliceReqHandler.makeReqIfComplete(udpOrderId) : sliceReqHandler.makeReqIfComplete();
      if (!req.isPresent()) {
        return waitingForSlices();
      }
      if (!udp) {
        clearSliceReqHandler();
      }
      final TPipeTransferResp response =
          receiveNestedRequest(
              req.get(), strictUnidirectional, udp, nestedRequestDepth + 1, nestedCompressionDepth);
      if (udp
          && response.getStatus().getCode()
              != TSStatusCode.PIPE_RECEIVER_TEMPORARY_UNAVAILABLE_EXCEPTION.getStatusCode()) {
        sliceReqHandler.completeUdpRequest(
            udpOrderId, AirGapOneByteResponse.isSuccessStatus(response.getStatus().getCode()));
        clearUdpSliceMemoryBlocks(udpOrderId);
      }
      return response;
    }
  }

  private void clearSliceStateAfterOutOfMemory(final boolean udp) {
    if (!udp) {
      clearSliceReqHandler();
    }
  }

  private void clearSliceStateAfterException(final boolean udp, final long udpOrderId) {
    if (udp) {
      sliceReqHandler.completeUdpRequest(udpOrderId, false);
      clearUdpSliceMemoryBlocks(udpOrderId);
    } else {
      clearSliceReqHandler();
    }
  }

  private TPipeTransferResp sliceOutOfOrder() {
    return new TPipeTransferResp(
        RpcUtils.getStatus(
            TSStatusCode.PIPE_TRANSFER_SLICE_OUT_OF_ORDER,
            DataNodePipeMessages
                .MESSAGE_SLICE_REQUEST_IS_OUT_OF_ORDER_PLEASE_CHECK_THE_REQUEST_SEQUENCE_32958FCC));
  }

  private TPipeTransferResp waitingForSlices() {
    return new TPipeTransferResp(
        RpcUtils.getStatus(
            TSStatusCode.SUCCESS_STATUS,
            DataNodePipeMessages
                .MESSAGE_SLICE_RECEIVED_WAITING_FOR_MORE_SLICES_TO_COMPLETE_THE_REQUEST_EDB0B3EA));
  }

  private void reserveUdpSliceMemory(final long orderId, final long sizeInBytes) {
    final PipeMemoryBlock memoryBlock = tryAllocateReceiverMemory(sizeInBytes);
    allocatedUdpSliceMemoryBlocks
        .computeIfAbsent(orderId, key -> new ArrayList<>())
        .add(memoryBlock);
  }

  private static TPipeTransferResp nestedRequestDepthExceededResponse() {
    return new TPipeTransferResp(
        RpcUtils.getStatus(
            TSStatusCode.PIPE_TYPE_ERROR,
            PipeMessages.MESSAGE_NESTED_PIPE_TRANSFER_REQUESTS_ARE_NOT_SUPPORTED_BD9FE947));
  }

  private long getSliceBodySizeInBytes(final PipeTransferSliceReq pipeTransferSliceReq) {
    return pipeTransferSliceReq.getSliceBody() == null
        ? 0
        : pipeTransferSliceReq.getSliceBody().length;
  }

  private void clearSliceReqHandler() {
    sliceReqHandler.clearCurrentRequest();
    clearSliceMemoryBlocks();
  }

  private void clearSliceMemoryBlocks() {
    allocatedSliceMemoryBlocks.forEach(this::closeMemoryBlock);
    allocatedSliceMemoryBlocks.clear();
  }

  private void clearUdpSliceMemoryBlocks(final long orderId) {
    final List<PipeMemoryBlock> memoryBlocks = allocatedUdpSliceMemoryBlocks.remove(orderId);
    if (memoryBlocks != null) {
      memoryBlocks.forEach(this::closeMemoryBlock);
    }
  }

  private void closeMemoryBlock(final PipeMemoryBlock memoryBlock) {
    if (Objects.nonNull(memoryBlock)) {
      memoryBlock.close();
    }
  }

  private PipeMemoryBlock tryAllocateReceiverMemory(final long requestedMemorySizeInBytes)
      throws PipeRuntimeOutOfMemoryCriticalException {
    return PipeDataNodeResourceManager.memory()
        .forceAllocate(
            IoTDBDataNodeReceiver.class.getSimpleName() + "#request",
            Math.max(requestedMemorySizeInBytes, 0),
            PipeMemoryBlockCategory.RECEIVER,
            IoTDBDataNodeReceiver.class.getSimpleName());
  }

  @Override
  protected TSStatus getReceiverTemporaryUnavailableStatus(
      final String action,
      final long requestedMemorySizeInBytes,
      final PipeRuntimeOutOfMemoryCriticalException e) {
    return new TSStatus(TSStatusCode.PIPE_RECEIVER_TEMPORARY_UNAVAILABLE_EXCEPTION.getStatusCode())
        .setMessage(
            String.format(
                DataNodePipeMessages.RECEIVER_TEMPORARILY_OUT_OF_MEMORY_FORMAT,
                action,
                requestedMemorySizeInBytes,
                PipeDataNodeResourceManager.memory().getUsedMemorySizeInBytes(),
                PipeDataNodeResourceManager.memory().getFreeMemorySizeInBytes(),
                PipeDataNodeResourceManager.memory().getTotalNonFloatingMemorySizeInBytes()));
  }

  private TPipeTransferResp recordDataNodeHandshakeIfSuccess(
      final TPipeTransferResp resp, final TPipeTransferReq req) {
    if (isSuccess(resp)) {
      recordPipeReceiverHandshake(
          PipeReceiverRuntimeRegistry.NODE_TYPE_DATA_NODE,
          IOTDB_CONFIG.getDataNodeId(),
          getProtocol(req));
    }
    return resp;
  }

  private TPipeTransferResp recordDataNodeTransferIfSuccess(final TPipeTransferResp resp) {
    if (isSuccess(resp)) {
      recordPipeReceiverTransfer();
    }
    return resp;
  }

  private void recordConfigNodeReceiverRuntimeIfSuccess(
      final Pair<TPipeTransferResp, Integer> respWithReceiverNodeId, final TPipeTransferReq req) {
    final TPipeTransferResp resp = respWithReceiverNodeId.left;
    if (!PipeRequestType.isValidatedRequestType(req.getType()) || !isSuccess(resp)) {
      return;
    }

    final PipeRequestType requestType = PipeRequestType.valueOf(req.getType());
    if (requestType == PipeRequestType.HANDSHAKE_CONFIGNODE_V1
        || requestType == PipeRequestType.HANDSHAKE_CONFIGNODE_V2) {
      recordConfigNodeHandshake(req, requestType, respWithReceiverNodeId.right);
    } else {
      PipeReceiverRuntimeRegistry.getInstance()
          .markTransfer(configPipeReceiverRuntimeSessionKey.get(), System.currentTimeMillis());
    }
  }

  private void recordConfigNodeHandshake(
      final TPipeTransferReq req, final PipeRequestType requestType, final int receiverNodeId) {
    final String protocol = getProtocol(req);
    final String sessionKey =
        String.format(
            "%s-%s-%s-%s",
            PipeReceiverRuntimeRegistry.NODE_TYPE_CONFIG_NODE,
            receiverNodeId,
            protocol,
            getConfigReceiverId());
    final String oldSessionKey = configPipeReceiverRuntimeSessionKey.getAndSet(sessionKey);
    if (!Objects.equals(oldSessionKey, sessionKey)) {
      PipeReceiverRuntimeRegistry.getInstance().deregister(oldSessionKey);
    }

    final Map<String, String> params =
        requestType == PipeRequestType.HANDSHAKE_CONFIGNODE_V2
            ? parseHandshakeV2Params(req)
            : Collections.emptyMap();
    PipeReceiverRuntimeRegistry.getInstance()
        .registerOrUpdateSession(
            sessionKey,
            PipeReceiverRuntimeRegistry.NODE_TYPE_CONFIG_NODE,
            receiverNodeId,
            protocol,
            getSenderHost(),
            parseSenderPort(getSenderPort()),
            params.getOrDefault(PipeTransferHandshakeConstant.HANDSHAKE_KEY_USERNAME, username),
            params.getOrDefault(
                PipeTransferHandshakeConstant.HANDSHAKE_KEY_CLUSTER_ID,
                PipeReceiverRuntimeRegistry.UNKNOWN),
            params.get(PipeTransferHandshakeConstant.HANDSHAKE_KEY_PIPE_NAME),
            parsePipeCreationTime(
                params.get(PipeTransferHandshakeConstant.HANDSHAKE_KEY_PIPE_CREATION_TIME)),
            System.currentTimeMillis());
  }

  private boolean hasConfigNodePipeHandshakeCredential() {
    return configPipeReceiverRuntimeSessionKey.get() != null;
  }

  private void clearConfigNodePipeHandshakeCredential() {
    PipeReceiverRuntimeRegistry.getInstance()
        .deregister(configPipeReceiverRuntimeSessionKey.getAndSet(null));
  }

  private static Map<String, String> parseHandshakeV2Params(final TPipeTransferReq req) {
    if (req.getBody() == null) {
      return Collections.emptyMap();
    }
    final Map<String, String> params = new HashMap<>();
    final ByteBuffer body = req.body.duplicate();
    body.rewind();
    final int size = ReadWriteIOUtils.readInt(body);
    for (int i = 0; i < size; ++i) {
      params.put(ReadWriteIOUtils.readString(body), ReadWriteIOUtils.readString(body));
    }
    return params;
  }

  private static String getProtocol(final TPipeTransferReq req) {
    return req instanceof AirGapPseudoTPipeTransferRequest
        ? PipeReceiverRuntimeRegistry.PROTOCOL_AIR_GAP
        : PipeReceiverRuntimeRegistry.PROTOCOL_THRIFT;
  }

  private static int parseSenderPort(final String senderPort) {
    try {
      return Integer.parseInt(senderPort);
    } catch (final Exception e) {
      return -1;
    }
  }

  private static long parsePipeCreationTime(final String pipeCreationTime) {
    if (pipeCreationTime == null) {
      return Long.MIN_VALUE;
    }
    try {
      return Long.parseLong(pipeCreationTime);
    } catch (final NumberFormatException e) {
      return Long.MIN_VALUE;
    }
  }

  /**
   * For tree-model {@link InsertRowsStatement} and {@link InsertMultiTabletsStatement}, the
   * returned {@link TSStatus} uses sub-statuses to record redirection endpoints. Their order is the
   * same as the device paths in the statement, but not necessarily the request, so attach the
   * device path to each redirected sub-status.
   */
  private TSStatus executeBatchStatementAndAddRedirectInfo(final InsertBaseStatement statement) {
    return addRedirectInfoForBatch(
        statement, executeStatementAndClassifyExceptions(statement, 5), receiverId.get());
  }

  private TSStatus executeStatementAndAddRedirectInfo(final InsertBaseStatement statement) {
    return addRedirectInfoForBatch(
        statement, executeStatementAndClassifyExceptions(statement), receiverId.get());
  }

  static TSStatus addRedirectInfoForBatch(
      final InsertBaseStatement statement, final TSStatus result, final long receiverId) {
    if (result.getCode() == TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()
        && result.getSubStatusSize() > 0) {
      // A table-model batch may contain rows for multiple devices. The pipe sink currently routes
      // the entire event by its device ID, so caching a row's endpoint for the whole tablet/table
      // could misroute later writes. Keep the successful write status without cache hints.
      if (statement.isWriteToTable()) {
        return result;
      }

      final List<PartialPath> devicePaths;
      if (statement instanceof InsertRowsStatement) {
        devicePaths = ((InsertRowsStatement) statement).getDevicePaths();
      } else if (statement instanceof InsertMultiTabletsStatement) {
        devicePaths = ((InsertMultiTabletsStatement) statement).getDevicePaths();
      } else {
        LOGGER.warn(
            DataNodePipeMessages.RECEIVER_ID_UNSUPPORTED_STATEMENT_TYPE_FOR_REDIRECTION,
            receiverId,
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
            DataNodePipeMessages.RECEIVER_ID_THE_NUMBER_OF_DEVICE_PATHS,
            receiverId,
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
    final double pipeReceiverActualToEstimatedMemoryRatio =
        PIPE_CONFIG.getPipeReceiverActualToEstimatedMemoryRatio();
    try {
      if (statement instanceof InsertBaseStatement) {
        estimatedMemory = ((InsertBaseStatement) statement).ramBytesUsed();
        for (int i = 0; i < tryCount; ++i) {
          try {
            allocatedMemoryBlock =
                PipeDataNodeResourceManager.memory()
                    .forceAllocate(
                        IoTDBDataNodeReceiver.class.getSimpleName() + "#statement",
                        (long) (estimatedMemory * pipeReceiverActualToEstimatedMemoryRatio),
                        PipeMemoryBlockCategory.RECEIVER,
                        IoTDBDataNodeReceiver.class.getSimpleName());
            break;
          } catch (final PipeRuntimeOutOfMemoryCriticalException e) {
            if (i == tryCount - 1) {
              final String message =
                  String.format(
                      DataNodePipeMessages
                          .MESSAGE_TEMPORARILY_OUT_OF_MEMORY_WHEN_EXECUTING_STATEMENT_ARG_REQUESTED_MEMORY_ARG_USED_MEMORY_ARG_FREE_MEMORY_ARG_TOTAL_NON_FLOATING_MEMORY_ARG_2B46F2A6,
                      statement,
                      estimatedMemory * pipeReceiverActualToEstimatedMemoryRatio,
                      PipeDataNodeResourceManager.memory().getUsedMemorySizeInBytes(),
                      PipeDataNodeResourceManager.memory().getFreeMemorySizeInBytes(),
                      PipeDataNodeResourceManager.memory().getTotalNonFloatingMemorySizeInBytes());
              if (LOGGER.isDebugEnabled()) {
                LOGGER.debug(DataNodePipeMessages.RECEIVER_ID, receiverId.get(), message, e);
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

      final TSStatus result =
          executeStatementWithPermissionCheckAndRetryOnDataTypeMismatch(statement);
      final int code = result.getCode();
      if (code == TSStatusCode.SUCCESS_STATUS.getStatusCode()
          || code == TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
        return result;
      } else {
        if (code != TSStatusCode.OUT_OF_TTL.getStatusCode()) {
          PipeLogger.log(
              LOGGER::warn,
              DataNodePipeMessages.RECEIVER_ID_FAILURE_STATUS_WHILE_EXECUTING_STATEMENT,
              receiverId.get(),
              statement.getPipeLoggingString(),
              result);
        }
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
          DataNodePipeMessages.RECEIVER_ID_EXCEPTION_WHILE_EXECUTING_STATEMENT,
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

  private TSStatus executeStatementWithPermissionCheckAndRetryOnDataTypeMismatch(
      final Statement statement) {
    if (statement == null) {
      return RpcUtils.getStatus(
          TSStatusCode.PIPE_TRANSFER_EXECUTE_STATEMENT_ERROR,
          DataNodePipeMessages.MESSAGE_EXECUTE_NULL_STATEMENT_2FC4F8E2);
    }

    // Judge which model the statement belongs to
    final boolean isTableModelStatement;
    final String databaseName;
    if (statement instanceof LoadTsFileStatement) {
      // Pipe receiver always constructs a tree-model LoadTsFileStatement. Its database field is
      // only an explicit database hint for table data or pipe-generated tree-model loads, so it
      // must not be used to route execution into the table-model pipeline.
      isTableModelStatement = false;
      databaseName = ((LoadTsFileStatement) statement).getDatabase();
    } else if (statement instanceof InsertBaseStatement
        && ((InsertBaseStatement) statement).isWriteToTable()) {
      isTableModelStatement = true;
      databaseName =
          ((InsertBaseStatement) statement).getDatabaseName().isPresent()
              ? ((InsertBaseStatement) statement).getDatabaseName().get()
              : null;
    } else if (statement instanceof InsertBaseStatement) {
      isTableModelStatement = false;
      databaseName = getTreeDatabaseName(statement);
    } else {
      isTableModelStatement = false;
      databaseName = null;
    }

    // Permission check
    final TSStatus loginStatus = loginIfNecessary();
    if (loginStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return loginStatus;
    }

    final IClientSession clientSession = SESSION_MANAGER.getCurrSession();
    if (!isLoggedInSession(clientSession)) {
      // Without a logged in session the statement can not be authorized, so fail closed.
      return getNotLoggedInStatus();
    }
    // For table model, the authority check is done in inner execution. No need to check here
    if (!isTableModelStatement) {
      final TSStatus permissionCheckStatus =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (permissionCheckStatus.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        PipeLogger.log(
            LOGGER::warn,
            DataNodePipeMessages.RECEIVER_ID_FAILED_TO_CHECK_AUTHORITY_FOR_STATEMENT,
            receiverId.get(),
            statement.getType().name(),
            username,
            permissionCheckStatus);
        return RpcUtils.getStatus(
            permissionCheckStatus.getCode(), permissionCheckStatus.getMessage());
      }
    }

    // Execute insert statements through the conversion wrapper first to avoid writing a partial
    // row/tablet before the type mismatch is converted.
    if (shouldConvertDataTypeOnTypeMismatch && statement instanceof InsertBaseStatement) {
      final Optional<TSStatus> convertedStatus =
          executeInsertStatementWithDataTypeConversion(
              statement, isTableModelStatement, databaseName);
      if (convertedStatus.isPresent()) {
        return convertedStatus.get();
      }
    }

    // Real execution of the statement
    final TSStatus status =
        isTableModelStatement
            ? executeStatementForTableModel(statement, databaseName)
            : executeStatementForTreeModel(statement, getTreeDatabaseName(statement));

    // Try to convert data type if the status code is not success. Insert statements normally return
    // above after the first converted execution. The retry path is kept for load and fallback
    // cases.
    if (!shouldConvertDataTypeOnTypeMismatch
        || !((statement instanceof InsertBaseStatement
                && ((InsertBaseStatement) statement).hasFailedMeasurements())
            || (status.getCode() != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()
                && status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()))) {
      return status;
    }

    if (statement instanceof LoadTsFileStatement
        && shouldUseTableModelVisitorForLoadStatement((LoadTsFileStatement) statement)) {
      return statement
          .accept(tableStatementDataTypeConvertExecutionVisitor, new Pair<>(status, databaseName))
          .orElse(status);
    }

    return isTableModelStatement
        ? statement
            .accept(tableStatementDataTypeConvertExecutionVisitor, new Pair<>(status, databaseName))
            .orElse(status)
        : statement.accept(treeStatementDataTypeConvertExecutionVisitor, status).orElse(status);
  }

  private Optional<TSStatus> executeInsertStatementWithDataTypeConversion(
      final Statement statement, final boolean isTableModelStatement, final String databaseName) {
    return isTableModelStatement
        ? statement.accept(
            tableStatementDataTypeConvertExecutionVisitor,
            new Pair<>(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()), databaseName))
        : statement.accept(
            treeStatementDataTypeConvertExecutionVisitor,
            new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
  }

  private boolean shouldUseTableModelVisitorForLoadStatement(
      final LoadTsFileStatement loadTsFileStatement) {
    final List<Boolean> isTableModel = loadTsFileStatement.getIsTableModel();
    return Objects.nonNull(isTableModel)
        && !isTableModel.isEmpty()
        && isTableModel.stream().allMatch(Boolean.TRUE::equals);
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
      return RpcUtils.getStatus(openSessionResp.getCode(), openSessionResp.getMessage());
    }

    return AuthorityChecker.checkUser(username, password);
  }

  @Override
  protected String getLoggedInSessionUsername() {
    final IClientSession clientSession = SESSION_MANAGER.getCurrSession();
    return Objects.nonNull(clientSession) && clientSession.isLogin()
        ? clientSession.getUsername()
        : null;
  }

  @Override
  protected IAuditEntity createAuditEntity(final String username, final String cliHostname) {
    // The role of the transfer is the one whose credentials were just verified. Its id is resolved
    // from the local user manager and never taken from the handshake: the id supplied by the sender
    // is not verified, and some table model authorization paths treat the super user id as a grant
    // of every privilege.
    final IClientSession clientSession = SESSION_MANAGER.getCurrSession();
    // Only the address of the connection is taken from the session. The identity comes from the
    // handshake and its id is resolved locally, because both the hostname and the id of the
    // handshake are supplied by the sender.
    final String clientAddress =
        Objects.nonNull(clientSession) ? clientSession.getClientAddress() : null;
    return new UserEntity(
        Objects.isNull(username) ? -1L : AuthorityChecker.getUserId(username).orElse(-1L),
        username,
        Objects.nonNull(clientAddress) && !clientAddress.isEmpty() ? clientAddress : cliHostname);
  }

  private TSStatus executeStatementForTableModel(
      final Statement statement, final String databaseName) {
    // The transfer runs on the thread of its connection, so the session here is the one that the
    // handshake logged in. A statement can only be authorized by a logged in session: a session of
    // a connection without a completed handshake still carries the id of the super user, so it must
    // not be treated as authenticated, and statements can not be authorized without any session.
    final IClientSession clientSession = SESSION_MANAGER.getCurrSession();
    if (!isLoggedInSession(clientSession)) {
      return getNotLoggedInStatus();
    }
    try {
      autoCreateDatabaseIfNecessary(databaseName);

      return Coordinator.getInstance()
          .executeForTableModel(
              shouldMarkAsPipeRequest.get() ? new PipeEnrichedStatement(statement) : statement,
              tableSqlParser,
              clientSession,
              SESSION_MANAGER.requestQueryId(),
              SESSION_MANAGER.getSessionInfoOfPipeReceiver(clientSession, databaseName),
              "",
              LocalExecutionPlanner.getInstance().metadata,
              IoTDBDescriptor.getInstance().getConfig().getQueryTimeoutThreshold())
          .status;
    } catch (final Exception e) {
      final Throwable rootCause = getRootCause(e);
      if (rootCause.getMessage() != null
          && rootCause
              .getMessage()
              .toLowerCase(Locale.ENGLISH)
              .contains(DATABASE_NOT_SET.toLowerCase(Locale.ENGLISH))) {
        autoCreateDatabaseIfNecessary(databaseName);

        // Retry after creating the database
        return Coordinator.getInstance()
            .executeForTableModel(
                shouldMarkAsPipeRequest.get() ? new PipeEnrichedStatement(statement) : statement,
                tableSqlParser,
                clientSession,
                SESSION_MANAGER.requestQueryId(),
                SESSION_MANAGER.getSessionInfoOfPipeReceiver(clientSession, databaseName),
                "",
                LocalExecutionPlanner.getInstance().metadata,
                IoTDBDescriptor.getInstance().getConfig().getQueryTimeoutThreshold())
            .status;
      }

      // If the exception is not caused by database not set, throw it directly
      throw e;
    }
  }

  private void autoCreateDatabaseIfNecessary(final String database) {
    if (DataNodeTableCache.getInstance().isDatabaseExist(database)
        || !IoTDBDescriptor.getInstance().getConfig().isAutoCreateSchemaEnabled()) {
      return;
    }

    AuthorityChecker.getAccessControl().checkCanCreateDatabase(username, database, userEntity);
    final TDatabaseSchema schema = new TDatabaseSchema(new TDatabaseSchema(database));
    schema.setIsTableModel(true);

    final CreateDBTask task = new CreateDBTask(schema, true);
    try {
      final ListenableFuture<ConfigTaskResult> future =
          task.execute(ClusterConfigTaskExecutor.getInstance());
      final ConfigTaskResult result = future.get();
      final int statusCode = result.getStatusCode().getStatusCode();
      if (statusCode != TSStatusCode.SUCCESS_STATUS.getStatusCode()
          && statusCode != TSStatusCode.DATABASE_ALREADY_EXISTS.getStatusCode()) {
        throw new PipeException(
            String.format(
                DataNodePipeMessages
                    .PIPE_EXCEPTION_AUTO_CREATE_DATABASE_FAILED_S_STATUS_CODE_S_D8EB60FA,
                database,
                result.getStatusCode()));
      }
    } catch (final ExecutionException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new PipeException(
          DataNodePipeMessages.AUTO_CREATE_DATABASE_FAILED_BECAUSE + e.getMessage());
    }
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
      final TSStatus status =
          AuthorityChecker.getAccessControl()
              .checkCanCreateDatabaseForTree(getUserEntity(), new PartialPath(database));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        throw new PipeException(status.getMessage());
      }

      final DatabaseSchemaStatement statement =
          new DatabaseSchemaStatement(DatabaseSchemaStatement.DatabaseSchemaStatementType.CREATE);
      statement.setDatabasePath(new PartialPath(database));
      statement.setEnablePrintExceptionLog(false);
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
              DataNodePipeMessages
                  .EXCEPTION_AUTO_CREATE_TREE_DATABASE_FAILED_ARG_STATUS_CODE_ARG_C6175C27,
              database,
              result.getStatusCode()));
    } catch (final IllegalPathException e) {
      throw new PipeException(
          String.format(
              DataNodePipeMessages.EXCEPTION_ILLEGAL_TREE_DATABASE_ARG_C805A990, database),
          e);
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
      throw new PipeException(
          DataNodePipeMessages.AUTO_CREATE_DATABASE_FAILED_BECAUSE + e.getMessage());
    }
  }

  private TSStatus executeStatementForTreeModel(
      final Statement statement, final String databaseName) {
    final IClientSession clientSession = SESSION_MANAGER.getCurrSession();
    if (!isLoggedInSession(clientSession)) {
      // Without a logged in session the statement can not be authorized, so fail closed.
      return getNotLoggedInStatus();
    }

    if (autoCreateTreeDatabaseIfNecessary(databaseName) == TreeDatabaseCreationResult.CONFLICTED) {
      // Continue execution, but let partition analysis infer the receiver-side database.
      clearTreeDatabaseName(statement);
    }

    return Coordinator.getInstance()
        .executeForTreeModel(
            shouldMarkAsPipeRequest.get() ? new PipeEnrichedStatement(statement) : statement,
            SESSION_MANAGER.requestQueryId(),
            SESSION_MANAGER.getSessionInfo(clientSession),
            "",
            ClusterPartitionFetcher.getInstance(),
            ClusterSchemaFetcher.getInstance(),
            IoTDBDescriptor.getInstance().getConfig().getQueryTimeoutThreshold(),
            false,
            statement.isDebug())
        .status;
  }

  private IAuditEntity getUserEntity() {
    return userEntity != null
        ? userEntity
        : AuthorityChecker.createIAuditEntity(username, SESSION_MANAGER.getCurrSession());
  }

  private String getTreeDatabaseName(final Statement statement) {
    if (statement instanceof LoadTsFileStatement) {
      return ((LoadTsFileStatement) statement).getDatabase();
    }
    if (statement instanceof InsertBaseStatement) {
      return ((InsertBaseStatement) statement).getDatabaseName().orElse(null);
    }
    return null;
  }

  static void clearTreeDatabaseName(final Statement statement) {
    if (statement instanceof LoadTsFileStatement) {
      final LoadTsFileStatement loadTsFileStatement = (LoadTsFileStatement) statement;
      loadTsFileStatement.setDatabase(null);
      loadTsFileStatement.setDatabaseLevel(
          IoTDBDescriptor.getInstance().getConfig().getDefaultDatabaseLevel());
    } else if (statement instanceof InsertBaseStatement) {
      clearTreeInsertDatabaseName((InsertBaseStatement) statement);
    }
  }

  private static void clearTreeInsertDatabaseName(final InsertBaseStatement statement) {
    statement.setDatabaseName(null);
    if (statement instanceof InsertRowsStatement) {
      for (final InsertBaseStatement childStatement :
          ((InsertRowsStatement) statement).getInsertRowStatementList()) {
        childStatement.setDatabaseName(null);
      }
    } else if (statement instanceof InsertRowsOfOneDeviceStatement) {
      for (final InsertBaseStatement childStatement :
          ((InsertRowsOfOneDeviceStatement) statement).getInsertRowStatementList()) {
        childStatement.setDatabaseName(null);
      }
    } else if (statement instanceof InsertMultiTabletsStatement) {
      for (final InsertBaseStatement childStatement :
          ((InsertMultiTabletsStatement) statement).getInsertTabletStatementList()) {
        childStatement.setDatabaseName(null);
      }
    }
  }

  private TSStatus executeStatementForTableModelWithPermissionCheck(
      final org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement statement,
      final String databaseName) {
    try {
      final TSStatus status = loginIfNecessary();
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      final IClientSession clientSession = SESSION_MANAGER.getCurrSession();
      if (!isLoggedInSession(clientSession)) {
        // Without a logged in session the statement can not be authorized, so fail closed.
        return getNotLoggedInStatus();
      }

      final TSStatus result =
          Coordinator.getInstance()
              .executeForTableModel(
                  shouldMarkAsPipeRequest.get() ? new PipeEnriched(statement) : statement,
                  tableSqlParser,
                  clientSession,
                  SESSION_MANAGER.requestQueryId(),
                  SESSION_MANAGER.getSessionInfoOfPipeReceiver(clientSession, databaseName),
                  "",
                  LocalExecutionPlanner.getInstance().metadata,
                  IoTDBDescriptor.getInstance().getConfig().getQueryTimeoutThreshold(),
                  false,
                  statement.isDebug())
              .status;

      // Delete data & Update device attribute is itself idempotent
      // No strong need to handle the failure result
      if (!(result.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
          || result.getCode() == TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode())) {
        PipeLogger.log(
            LOGGER::warn,
            DataNodePipeMessages.RECEIVER_ID_FAILURE_STATUS_WHILE_EXECUTING_STATEMENT,
            receiverId.get(),
            statement,
            result);
      }
      return result;
    } catch (final Exception e) {
      PipeLogger.log(
          LOGGER::warn,
          e,
          DataNodePipeMessages.RECEIVER_ID_EXCEPTION_WHILE_EXECUTING_STATEMENT,
          receiverId.get(),
          statement);
      return new TSStatus(TSStatusCode.PIPE_TRANSFER_EXECUTE_STATEMENT_ERROR.getStatusCode())
          .setMessage(e.getMessage());
    }
  }

  @Override
  public synchronized void handleExit() {
    lastSuccessfulUnidirectionalHandshake = null;
    lastSuccessfulUnidirectionalHandshakeResp = null;
    clearConfigNodePipeHandshakeCredential();
    clearSliceReqHandler();
    sliceReqHandler.clear();
    allocatedUdpSliceMemoryBlocks
        .values()
        .forEach(memoryBlocks -> memoryBlocks.forEach(this::closeMemoryBlock));
    allocatedUdpSliceMemoryBlocks.clear();
    if (Objects.nonNull(configReceiverId.get())) {
      try {
        ClusterConfigTaskExecutor.getInstance().handlePipeConfigClientExit(configReceiverId.get());
      } catch (final Exception e) {
        LOGGER.warn(
            DataNodePipeMessages.FAILED_TO_HANDLE_CONFIG_CLIENT_ID_EXIT, configReceiverId.get(), e);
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
