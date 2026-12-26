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

package org.apache.iotdb.db.protocol.thrift.impl;

import org.apache.iotdb.calc.exception.QueryProcessException;
import org.apache.iotdb.common.rpc.thrift.TAggregationType;
import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.common.rpc.thrift.TShowConfigurationResp;
import org.apache.iotdb.common.rpc.thrift.TShowConfigurationTemplateResp;
import org.apache.iotdb.commons.audit.AuditEventType;
import org.apache.iotdb.commons.audit.AuditLogFields;
import org.apache.iotdb.commons.audit.AuditLogOperation;
import org.apache.iotdb.commons.audit.UserEntity;
import org.apache.iotdb.commons.auth.entity.PrivilegeType;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.ConfigurationFileUtils;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.commons.partition.DataPartition;
import org.apache.iotdb.commons.partition.DataPartitionQueryParam;
import org.apache.iotdb.commons.path.AlignedFullPath;
import org.apache.iotdb.commons.path.IFullPath;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.NonAlignedFullPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.path.PathPatternTree;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.common.SqlDialect;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.parameter.InputLocation;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Identifier;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Literal;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NullLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Query;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.parser.ParsingException;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.db.audit.DNAuditLogger;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.protocol.basic.BasicOpenSessionResp;
import org.apache.iotdb.db.protocol.client.ConfigNodeClient;
import org.apache.iotdb.db.protocol.client.ConfigNodeClientManager;
import org.apache.iotdb.db.protocol.client.ConfigNodeInfo;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.protocol.thrift.OperationType;
import org.apache.iotdb.db.queryengine.common.DataNodeEndPoints;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeader;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeaderFactory;
import org.apache.iotdb.db.queryengine.execution.aggregation.AccumulatorFactory;
import org.apache.iotdb.db.queryengine.execution.aggregation.TreeAggregator;
import org.apache.iotdb.db.queryengine.execution.driver.DriverContext;
import org.apache.iotdb.db.queryengine.execution.fragment.FakedFragmentInstanceContext;
import org.apache.iotdb.db.queryengine.execution.operator.OperatorContext;
import org.apache.iotdb.db.queryengine.execution.operator.process.last.LastQueryUtil;
import org.apache.iotdb.db.queryengine.execution.operator.source.AbstractSeriesAggregationScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.AlignedSeriesAggregationScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.SeriesAggregationScanOperator;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.analyze.ClusterPartitionFetcher;
import org.apache.iotdb.db.queryengine.plan.analyze.IPartitionFetcher;
import org.apache.iotdb.db.queryengine.plan.analyze.QueryType;
import org.apache.iotdb.db.queryengine.plan.analyze.schema.ClusterSchemaFetcher;
import org.apache.iotdb.db.queryengine.plan.analyze.schema.ISchemaFetcher;
import org.apache.iotdb.db.queryengine.plan.execution.ExecutionResult;
import org.apache.iotdb.db.queryengine.plan.execution.IQueryExecution;
import org.apache.iotdb.db.queryengine.plan.execution.MaterializedResultExecution;
import org.apache.iotdb.db.queryengine.plan.execution.config.session.PreparedStatementHelper;
import org.apache.iotdb.db.queryengine.plan.parser.ASTVisitor;
import org.apache.iotdb.db.queryengine.plan.parser.StatementGenerator;
import org.apache.iotdb.db.queryengine.plan.planner.LocalExecutionPlanner;
import org.apache.iotdb.db.queryengine.plan.planner.plan.parameter.AggregationStep;
import org.apache.iotdb.db.queryengine.plan.planner.plan.parameter.GroupByTimeParameter;
import org.apache.iotdb.db.queryengine.plan.planner.plan.parameter.SeriesScanOptions;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.Metadata;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceLastCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableId;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TreeDeviceSchemaCacheManager;
import org.apache.iotdb.db.queryengine.plan.relational.security.TreeAccessCheckContext;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ParameterExtractor;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.Execute;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.SetSqlDialect;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.Use;
import org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser;
import org.apache.iotdb.db.queryengine.plan.statement.Statement;
import org.apache.iotdb.db.queryengine.plan.statement.StatementType;
import org.apache.iotdb.db.queryengine.plan.statement.component.Ordering;
import org.apache.iotdb.db.queryengine.plan.statement.crud.DeleteDataStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertBaseStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertMultiTabletsStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowsOfOneDeviceStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowsStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertTabletStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.QueryStatement;
import org.apache.iotdb.db.queryengine.plan.statement.internal.InternalCreateMultiTimeSeriesStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.CreateAlignedTimeSeriesStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.CreateMultiTimeSeriesStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.CreateTimeSeriesStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.DatabaseSchemaStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.DeleteDatabaseStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.DeleteTimeSeriesStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.template.BatchActivateTemplateStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.template.CreateSchemaTemplateStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.template.DropSchemaTemplateStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.template.SetSchemaTemplateStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.template.UnsetSchemaTemplateStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.view.CreateTableViewStatement;
import org.apache.iotdb.db.queryengine.plan.statement.sys.SetSqlDialectStatement;
import org.apache.iotdb.db.schemaengine.SchemaEngine;
import org.apache.iotdb.db.schemaengine.schemaregion.ISchemaRegion;
import org.apache.iotdb.db.schemaengine.template.TemplateQueryType;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.read.QueryDataSource;
import org.apache.iotdb.db.storageengine.rescon.quotas.DataNodeThrottleQuotaManager;
import org.apache.iotdb.db.storageengine.rescon.quotas.OperationQuota;
import org.apache.iotdb.db.subscription.agent.SubscriptionAgent;
import org.apache.iotdb.db.utils.CommonUtils;
import org.apache.iotdb.db.utils.QueryDataSetUtils;
import org.apache.iotdb.db.utils.SchemaUtils;
import org.apache.iotdb.db.utils.SetThreadName;
import org.apache.iotdb.db.utils.TypeServices;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.stmt.PreparedParameterSerde;
import org.apache.iotdb.rpc.stmt.PreparedParameterSerde.DeserializedParam;
import org.apache.iotdb.rpc.subscription.payload.response.PipeSubscribeResponseType;
import org.apache.iotdb.rpc.subscription.payload.response.PipeSubscribeResponseVersion;
import org.apache.iotdb.service.rpc.thrift.ServerProperties;
import org.apache.iotdb.service.rpc.thrift.TCreateTimeseriesUsingSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TPipeSubscribeReq;
import org.apache.iotdb.service.rpc.thrift.TPipeSubscribeResp;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;
import org.apache.iotdb.service.rpc.thrift.TSAggregationQueryReq;
import org.apache.iotdb.service.rpc.thrift.TSAppendSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSBackupConfigurationResp;
import org.apache.iotdb.service.rpc.thrift.TSCancelOperationReq;
import org.apache.iotdb.service.rpc.thrift.TSCloseOperationReq;
import org.apache.iotdb.service.rpc.thrift.TSCloseSessionReq;
import org.apache.iotdb.service.rpc.thrift.TSConnectionInfoResp;
import org.apache.iotdb.service.rpc.thrift.TSCreateAlignedTimeseriesReq;
import org.apache.iotdb.service.rpc.thrift.TSCreateMultiTimeseriesReq;
import org.apache.iotdb.service.rpc.thrift.TSCreateSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSCreateTimeseriesReq;
import org.apache.iotdb.service.rpc.thrift.TSDeallocatePreparedReq;
import org.apache.iotdb.service.rpc.thrift.TSDeleteDataReq;
import org.apache.iotdb.service.rpc.thrift.TSDropSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSExecuteBatchStatementReq;
import org.apache.iotdb.service.rpc.thrift.TSExecutePreparedReq;
import org.apache.iotdb.service.rpc.thrift.TSExecuteStatementReq;
import org.apache.iotdb.service.rpc.thrift.TSExecuteStatementResp;
import org.apache.iotdb.service.rpc.thrift.TSFastLastDataQueryForOneDeviceReq;
import org.apache.iotdb.service.rpc.thrift.TSFastLastDataQueryForOnePrefixPathReq;
import org.apache.iotdb.service.rpc.thrift.TSFetchMetadataReq;
import org.apache.iotdb.service.rpc.thrift.TSFetchMetadataResp;
import org.apache.iotdb.service.rpc.thrift.TSFetchResultsReq;
import org.apache.iotdb.service.rpc.thrift.TSFetchResultsResp;
import org.apache.iotdb.service.rpc.thrift.TSGetTimeZoneResp;
import org.apache.iotdb.service.rpc.thrift.TSInsertRecordReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertRecordsOfOneDeviceReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertRecordsReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertStringRecordReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertStringRecordsOfOneDeviceReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertStringRecordsReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertTabletReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertTabletsReq;
import org.apache.iotdb.service.rpc.thrift.TSLastDataQueryReq;
import org.apache.iotdb.service.rpc.thrift.TSOpenSessionReq;
import org.apache.iotdb.service.rpc.thrift.TSOpenSessionResp;
import org.apache.iotdb.service.rpc.thrift.TSPrepareReq;
import org.apache.iotdb.service.rpc.thrift.TSPrepareResp;
import org.apache.iotdb.service.rpc.thrift.TSProtocolVersion;
import org.apache.iotdb.service.rpc.thrift.TSPruneSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSQueryDataSet;
import org.apache.iotdb.service.rpc.thrift.TSQueryTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSQueryTemplateResp;
import org.apache.iotdb.service.rpc.thrift.TSRawDataQueryReq;
import org.apache.iotdb.service.rpc.thrift.TSSetSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSSetTimeZoneReq;
import org.apache.iotdb.service.rpc.thrift.TSTestInsertReq;
import org.apache.iotdb.service.rpc.thrift.TSTestInsertResp;
import org.apache.iotdb.service.rpc.thrift.TSUnsetSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSyncIdentityInfo;
import org.apache.iotdb.service.rpc.thrift.TSyncTransportMetaInfo;
import org.apache.iotdb.service.rpc.thrift.TestInsertStage;

import io.airlift.units.Duration;
import org.apache.thrift.TException;
import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.IDeviceID.Factory;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.read.common.block.column.TsBlockSerde;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.read.filter.factory.TimeFilterApi;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.TimeDuration;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.apache.iotdb.commons.partition.DataPartition.NOT_ASSIGNED;
import static org.apache.iotdb.db.queryengine.common.DataNodeEndPoints.isSameNode;
import static org.apache.iotdb.db.queryengine.execution.operator.AggregationUtil.initTimeRangeIterator;
import static org.apache.iotdb.db.queryengine.plan.Coordinator.recordQueries;
import static org.apache.iotdb.db.queryengine.plan.execution.config.TableConfigTaskVisitor.DATABASE_NOT_SPECIFIED;
import static org.apache.iotdb.db.utils.CommonUtils.getContentOfRequest;
import static org.apache.iotdb.db.utils.CommonUtils.getContentOfTSFastLastDataQueryForOneDeviceReq;
import static org.apache.iotdb.db.utils.ErrorHandlingUtils.onIoTDBException;
import static org.apache.iotdb.db.utils.ErrorHandlingUtils.onQueryException;
import static org.apache.iotdb.db.utils.QueryDataSetUtils.convertTsBlockByFetchSize;
import static org.apache.iotdb.rpc.RpcUtils.TIME_PRECISION;
import static org.apache.iotdb.rpc.TSStatusCode.QUERY_WAS_KILLED;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkState;

public class ClientRPCServiceImpl implements IClientRPCServiceWithHandler {

  private static final Logger LOGGER = LoggerFactory.getLogger(ClientRPCServiceImpl.class);

  private static final DNAuditLogger AUDIT_LOGGER = DNAuditLogger.getInstance();

  private static final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();

  private static final CommonConfig COMMON_CONFIG = CommonDescriptor.getInstance().getConfig();

  private static final Logger SAMPLED_QUERIES_LOGGER =
      LoggerFactory.getLogger(IoTDBConstant.SAMPLED_QUERIES_LOGGER_NAME);

  private static final Coordinator COORDINATOR = Coordinator.getInstance();

  private static final SessionManager SESSION_MANAGER = SessionManager.getInstance();

  public static final String ERROR_CODE = DataNodeMiscMessages.ERROR_CODE;
  private static final String USE_ENCRYPTED_PASSWORD_KEY = "use_encrypted_password";
  private static final String ENABLE_AUTO_CREATE_SCHEMA_KEY = "enable_auto_create_schema";
  private static final String ENABLE_RESULT_CHUNKING_KEY = "enable_result_chunking";

  private static final TSProtocolVersion CURRENT_RPC_VERSION =
      TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3;

  private final IPartitionFetcher partitionFetcher;

  private final ISchemaFetcher schemaFetcher;

  private final Metadata metadata;

  private final SqlParser relationSqlParser;

  private final TsBlockSerde serde = new TsBlockSerde();

  private final TreeDeviceSchemaCacheManager DATA_NODE_SCHEMA_CACHE =
      TreeDeviceSchemaCacheManager.getInstance();

  public static final Duration DEFAULT_TIME_SLICE = new Duration(60_000, TimeUnit.MILLISECONDS);

  private static final int DEFAULT_MAX_TSBLOCK_SIZE_IN_BYTES =
      TSFileDescriptor.getInstance().getConfig().getMaxTsBlockSizeInBytes();

  private static final String NO_QUERY_EXECUTION_ERR_MSG =
      DataNodeMiscMessages
          .EXCEPTION_QUERY_IS_NOT_FOUND_IT_MAY_BE_KILLED_BY_OTHERS_TIMEOUT_OR_SOME_OTHER_RUNTIME_ERRORS_YOU_CAN_SEE_MORE_DETAILS_IN_SERVER_LOG_90BD085E;

  @FunctionalInterface
  public interface SelectResult {

    boolean apply(
        TSExecuteStatementResp resp,
        IQueryExecution queryExecution,
        int fetchSize,
        int maxPayloadSize)
        throws IoTDBException, IOException;
  }

  private static final SelectResult SELECT_RESULT =
      (resp, queryExecution, fetchSize, maxPayloadSize) ->
          fillQueryResult(resp, fetchResultChunk(queryExecution, fetchSize, 0, maxPayloadSize));

  private static final SelectResult OLD_SELECT_RESULT =
      (resp, queryExecution, fetchSize, maxPayloadSize) -> {
        Pair<TSQueryDataSet, Boolean> pair = convertTsBlockByFetchSize(queryExecution, fetchSize);
        resp.setQueryDataSet(pair.left);
        return pair.right;
      };

  /**
   * Fetches one response-worth of query results. Fragmentation is disabled when {@code
   * maxPayloadSize} is not positive, i.e. the client cannot assemble fragments.
   */
  private static QueryDataSetUtils.ResultChunk fetchResultChunk(
      IQueryExecution queryExecution, int fetchSize, int requestOffset, int maxPayloadSize)
      throws IoTDBException {
    if (maxPayloadSize > 0) {
      return QueryDataSetUtils.convertQueryResultByFetchSize(
          queryExecution, fetchSize, requestOffset, maxPayloadSize);
    }
    Pair<List<ByteBuffer>, Boolean> pair =
        QueryDataSetUtils.convertQueryResultByFetchSize(queryExecution, fetchSize);
    return QueryDataSetUtils.ResultChunk.complete(pair.left, pair.right);
  }

  private static boolean fillQueryResult(
      TSExecuteStatementResp resp, QueryDataSetUtils.ResultChunk chunk) {
    resp.setQueryResult(chunk.getQueryResult());
    if (chunk.hasNextOffset()) {
      resp.setOffset(chunk.getNextOffset());
      if (chunk.hasTotalLength()) {
        resp.setTotalLength(chunk.getTotalLength());
      }
    }
    return chunk.isFinished();
  }

  private static boolean fillQueryResult(
      TSFetchResultsResp resp, QueryDataSetUtils.ResultChunk chunk) {
    resp.setQueryResult(chunk.getQueryResult());
    if (chunk.hasNextOffset()) {
      resp.setOffset(chunk.getNextOffset());
      if (chunk.hasTotalLength()) {
        resp.setTotalLength(chunk.getTotalLength());
      }
    }
    return chunk.isFinished();
  }

  /**
   * The last element being a fragment means the block just starts, so it is charged by {@code
   * totalLength}: its tails sent by the following responses are not charged again.
   */
  private static long chargedResultBytes(TSExecuteStatementResp resp) {
    List<ByteBuffer> blocks = resp.getQueryResult();
    if (blocks == null) {
      return 0L;
    }
    long size = 0L;
    for (int i = 0, last = blocks.size() - 1; i <= last; i++) {
      if (resp.isSetOffset() && i == last) {
        size += resp.isSetTotalLength() ? resp.getTotalLength() : 0L;
      } else {
        size += blocks.get(i).remaining();
      }
    }
    return size;
  }

  /**
   * Returns the maximum payload size of one response carrying query results, or 0 if the session's
   * client cannot assemble fragmented results. The payload bound is shared with the MPP data
   * exchange RPC response, see mpp_data_exchange_max_payload_size_in_bytes.
   */
  private static int getMaxResultPayloadSize(IClientSession clientSession) {
    return clientSession.isEnableResultChunking()
        ? config.getMppDataExchangeMaxPayloadSizeInBytes()
        : 0;
  }

  private static boolean canFitInOneResponse(ByteBuffer cachedResult, int maxPayloadSize) {
    return cachedResult == null
        || maxPayloadSize <= 0
        || cachedResult.remaining() <= maxPayloadSize;
  }

  /**
   * Transfers an oversized materialized result in fragments; the registered execution lets {@code
   * fetchResultsV2} continue from the pending fragment.
   *
   * @param maxPayloadSize the bound read once by the caller, so that the decision to fragment and
   *     the transfer use the same hot-reloadable value
   */
  private TSExecuteStatementResp respondWithFragmentedResult(
      long queryId,
      ByteBuffer cachedResult,
      int fetchSize,
      long timeout,
      int maxPayloadSize,
      String sql,
      IClientSession clientSession)
      throws IoTDBException, IOException {
    MaterializedResultExecution execution =
        new MaterializedResultExecution(
            COORDINATOR.createQueryId(),
            cachedResult,
            DatasetHeaderFactory.getLastQueryHeader(),
            StatementType.FAST_LAST_QUERY.name(),
            sql,
            timeout,
            clientSession.getUsername(),
            clientSession.getClientAddress());
    COORDINATOR.registerQueryExecution(queryId, execution);
    try {
      TSExecuteStatementResp resp =
          createResponse(DatasetHeaderFactory.getLastQueryHeader(), queryId);
      resp.setStatus(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS, ""));
      boolean finished = SELECT_RESULT.apply(resp, execution, fetchSize, maxPayloadSize);
      // the cached result exceeds the payload bound, so the first response is always a fragment
      checkState(
          !finished,
          DataNodeMiscMessages
              .EXCEPTION_THE_FIRST_RESPONSE_OF_A_FRAGMENTED_FAST_LAST_RESULT_MUST_NOT_BE_COMPLETE_DEF121D5);
      resp.setMoreData(true);
      return resp;
    } catch (Throwable t) {
      COORDINATOR.cleanupQueryExecution(queryId);
      throw t;
    }
  }

  public ClientRPCServiceImpl() {
    partitionFetcher = ClusterPartitionFetcher.getInstance();
    schemaFetcher = ClusterSchemaFetcher.getInstance();
    metadata = LocalExecutionPlanner.getInstance().metadata;
    relationSqlParser = new SqlParser();
  }

  private TSExecuteStatementResp executeStatementInternal(
      NativeStatementRequest request, SelectResult setResult) {
    IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
    if (!SESSION_MANAGER.checkLogin(clientSession)) {
      return RpcUtils.getTSExecuteStatementResp(getNotLoggedInStatus());
    }

    boolean finished = false;
    Long statementId = request.getStatementId();
    long queryId = Long.MIN_VALUE;
    String statement = request.getSql();

    // quota
    OperationQuota quota = null;

    long startTime = System.nanoTime();
    StatementType statementType = null;
    Throwable t = null;
    boolean useDatabase = false;
    final boolean isDatabaseSetBefore = Objects.nonNull(clientSession.getDatabaseName());
    boolean setSqlDialect = false;
    try {
      // create and cache dataset
      ExecutionResult result;
      if (clientSession.getSqlDialect() == SqlDialect.TREE) {
        Statement s = request.getTreeStatement(clientSession.getZoneId());
        if (s instanceof SetSqlDialectStatement) {
          setSqlDialect = true;
        }

        if (s == null) {
          return RpcUtils.getTSExecuteStatementResp(
              RpcUtils.getStatus(
                  TSStatusCode.SQL_PARSE_ERROR,
                  DataNodeMiscMessages.EXCEPTION_THIS_OPERATION_TYPE_IS_NOT_SUPPORTED_DD44BACE));
        }

        if (s instanceof CreateTableViewStatement) {
          result =
              COORDINATOR.executeForTableModel(
                  ((CreateTableViewStatement) s).getCreateTableView(),
                  new SqlParser(),
                  SESSION_MANAGER.getCurrSessionAndUpdateIdleTime(),
                  SESSION_MANAGER.requestQueryId(),
                  SESSION_MANAGER.getSessionInfo(SESSION_MANAGER.getCurrSession()),
                  statement,
                  LocalExecutionPlanner.getInstance().metadata,
                  config.getQueryTimeoutThreshold(),
                  false,
                  s.isDebug());
        } else {
          // permission check
          TSStatus status =
              AuthorityChecker.checkAuthority(
                  s,
                  new TreeAccessCheckContext(
                          clientSession.getUserId(),
                          clientSession.getUsername(),
                          clientSession.getClientAddress())
                      .setSqlString(statement));
          if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            return RpcUtils.getTSExecuteStatementResp(status);
          }

          quota =
              DataNodeThrottleQuotaManager.getInstance()
                  .checkQuota(SESSION_MANAGER.getCurrSession().getUsername(), s);
          statementType = s.getType();

          queryId = SESSION_MANAGER.requestQueryId(clientSession, statementId);

          // Split statement if needed to limit resource consumption during statement analysis
          if (s.shouldSplit()) {
            result =
                executeBatchStatement(
                    s,
                    queryId,
                    SESSION_MANAGER.getSessionInfo(clientSession),
                    statement,
                    partitionFetcher,
                    schemaFetcher,
                    config.getQueryTimeoutThreshold(),
                    true);
          } else {
            result =
                COORDINATOR.executeForTreeModel(
                    s,
                    queryId,
                    SESSION_MANAGER.getSessionInfo(clientSession),
                    statement,
                    partitionFetcher,
                    schemaFetcher,
                    request.getTimeout(),
                    true,
                    s.isDebug());
          }
        }
      } else {
        org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement s =
            request.getTableStatement(relationSqlParser, clientSession.getZoneId(), clientSession);

        if (s instanceof Use) {
          useDatabase = true;
        }

        if (s instanceof SetSqlDialect) {
          setSqlDialect = true;
        }

        if (s == null) {
          return RpcUtils.getTSExecuteStatementResp(
              RpcUtils.getStatus(
                  TSStatusCode.SQL_PARSE_ERROR,
                  DataNodeMiscMessages.EXCEPTION_THIS_OPERATION_TYPE_IS_NOT_SUPPORTED_DD44BACE));
        }

        queryId = SESSION_MANAGER.requestQueryId(clientSession, statementId);

        // Split statement if needed to limit resource consumption during statement analysis
        if (s.shouldSplit()) {
          result =
              executeBatchTableStatement(
                  s,
                  relationSqlParser,
                  clientSession,
                  queryId,
                  SESSION_MANAGER.getSessionInfo(clientSession),
                  statement,
                  metadata,
                  config.getQueryTimeoutThreshold(),
                  true);
        } else {
          result =
              COORDINATOR.executeForTableModel(
                  s,
                  relationSqlParser,
                  clientSession,
                  queryId,
                  SESSION_MANAGER.getSessionInfo(clientSession),
                  statement,
                  metadata,
                  request.getTimeout(),
                  true,
                  s.isDebug());
        }
      }

      if (result.status.code != TSStatusCode.SUCCESS_STATUS.getStatusCode()
          && result.status.code != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
        finished = true;
        final TSExecuteStatementResp resp = RpcUtils.getTSExecuteStatementResp(result.status);
        if (isDatabaseSetBefore && Objects.isNull(clientSession.getDatabaseName())) {
          // Previously unused
          resp.setOperationType("dropDB");
        }
        return resp;
      }

      IQueryExecution queryExecution = COORDINATOR.getQueryExecution(queryId);

      try (SetThreadName threadName = new SetThreadName(result.queryId.getId())) {
        TSExecuteStatementResp resp;
        if (queryExecution != null && queryExecution.isQuery()) {
          statementType = statementType == null ? StatementType.QUERY : statementType;
          resp = createResponse(queryExecution.getDatasetHeader(), queryId);
          resp.setStatus(result.status);
          finished =
              setResult.apply(
                  resp,
                  queryExecution,
                  request.getFetchSize(),
                  getMaxResultPayloadSize(clientSession));
          resp.setMoreData(!finished);
          if (quota != null) {
            quota.addReadResult(chargedResultBytes(resp));
          }
          // Should return SUCCESS_MESSAGE for insert into query
          if (queryExecution.getQueryType() == QueryType.READ_WRITE) {
            resp.setColumns(null);
          }
        } else {
          finished = true;
          resp = RpcUtils.getTSExecuteStatementResp(result.status);
          // set for use XX
          if (useDatabase) {
            resp.setDatabase(clientSession.getDatabaseName());
          }
          if (isDatabaseSetBefore && Objects.isNull(clientSession.getDatabaseName())) {
            // Previously unused
            resp.setOperationType("dropDB");
          }

          if (setSqlDialect) {
            resp.setTableModel(
                SESSION_MANAGER.getCurrSessionAndUpdateIdleTime().getSqlDialect()
                    == SqlDialect.TABLE);
          }
        }
        return resp;
      }
    } catch (ParsingException e) {
      finished = true;
      t = e;
      return RpcUtils.getTSExecuteStatementResp(
          RpcUtils.getStatus(TSStatusCode.SQL_PARSE_ERROR, e.getMessage()));
    } catch (Exception e) {
      finished = true;
      t = e;
      final TSExecuteStatementResp resp =
          RpcUtils.getTSExecuteStatementResp(
              onQueryException(e, "\"" + statement + "\". " + OperationType.EXECUTE_STATEMENT));
      if (isDatabaseSetBefore && Objects.isNull(clientSession.getDatabaseName())) {
        // Previously unused
        resp.setOperationType("dropDB");
      }
      return resp;
    } catch (Error error) {
      finished = true;
      t = error;
      throw error;
    } finally {
      long currentOperationCost = System.nanoTime() - startTime;
      COORDINATOR.recordExecutionTime(queryId, currentOperationCost);

      // record each operation time cost
      if (statementType != null) {
        CommonUtils.addStatementExecutionLatency(
            OperationType.EXECUTE_QUERY_STATEMENT, statementType.name(), currentOperationCost);
      }

      if (finished) {
        // record total time cost for one query
        long executionTime = COORDINATOR.getTotalExecutionTime(queryId);
        CommonUtils.addQueryLatency(
            statementType, executionTime > 0 ? executionTime : currentOperationCost);
        clearUp(clientSession, statementId, queryId, request, t);
      }
      SESSION_MANAGER.updateIdleTime();
      if (quota != null) {
        quota.close();
      }
    }
  }

  public static void clearUp(
      IClientSession clientSession,
      Long statementId,
      Long queryId,
      Supplier<String> contentSupplier,
      Throwable t) {
    COORDINATOR.cleanupQueryExecution(queryId, contentSupplier, t);
    clientSession.removeQueryId(statementId, queryId);
  }

  private static void clearUp(
      IClientSession clientSession,
      Long statementId,
      Long queryId,
      org.apache.thrift.TBase<?, ?> req,
      Throwable t) {
    COORDINATOR.cleanupQueryExecution(queryId, req, t);
    clientSession.removeQueryId(statementId, queryId);
  }

  /** Runs a query to its end and discards its result. */
  private static void consumeResult(IQueryExecution queryExecution) throws IoTDBException {
    if (queryExecution == null) {
      // only queries are registered, any other statement has already been executed
      return;
    }
    while (queryExecution.hasNextResult()) {
      if (!queryExecution.getBatchResult().isPresent()) {
        break;
      }
    }
  }

  /** Adapter that wraps TSExecuteStatementReq to implement NativeStatementRequest. */
  private static class TSExecuteStatementReqAdapter implements NativeStatementRequest {
    private final TSExecuteStatementReq req;

    TSExecuteStatementReqAdapter(TSExecuteStatementReq req) {
      this.req = req;
    }

    @Override
    public Long getStatementId() {
      return req.getStatementId();
    }

    @Override
    public long getTimeout() {
      return req.getTimeout();
    }

    @Override
    public int getFetchSize() {
      return req.getFetchSize();
    }

    @Override
    public Statement getTreeStatement(ZoneId zoneId) {
      return StatementGenerator.createStatement(req.getStatement(), zoneId);
    }

    @Override
    public org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement getTableStatement(
        SqlParser parser, ZoneId zoneId, IClientSession clientSession) {
      return parser.createStatement(req.getStatement(), zoneId, clientSession);
    }

    @Override
    public String getSql() {
      return req.getStatement();
    }
  }

  /** Adapter that wraps TSExecutePreparedReq to implement NativeStatementRequest. */
  private static class TSExecutePreparedReqAdapter implements NativeStatementRequest {
    private final TSExecutePreparedReq req;

    // Lazily computed fields
    private String fullStatement;
    private Execute executeStatement;

    TSExecutePreparedReqAdapter(TSExecutePreparedReq req) {
      this.req = req;
    }

    @Override
    public Long getStatementId() {
      return req.getStatementId();
    }

    @Override
    public long getTimeout() {
      return req.getTimeout();
    }

    @Override
    public int getFetchSize() {
      return req.getFetchSize();
    }

    @Override
    public Statement getTreeStatement(ZoneId zoneId) {
      throw new UnsupportedOperationException(
          DataNodeMiscMessages.PREPARED_STMT_NOT_SUPPORTED_FOR_TREE);
    }

    @Override
    public org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement getTableStatement(
        SqlParser parser, ZoneId zoneId, IClientSession clientSession) {
      ensureParsed();
      return executeStatement;
    }

    @Override
    public String getSql() {
      ensureParsed();
      return fullStatement;
    }

    /** Lazily parse parameters and build the Execute statement. */
    private void ensureParsed() {
      if (fullStatement != null) {
        return;
      }

      String statementName = req.getStatementName();

      // Deserialize parameters and build Execute statement
      List<DeserializedParam> rawParams =
          PreparedParameterSerde.deserialize(ByteBuffer.wrap(req.getParameters()));
      List<Literal> parameters = new ArrayList<>(rawParams.size());
      List<String> paramStrings = new ArrayList<>(rawParams.size());
      for (DeserializedParam param : rawParams) {
        Pair<Literal, String> literalAndString = convertToLiteralWithString(param);
        parameters.add(literalAndString.left);
        paramStrings.add(literalAndString.right);
      }

      executeStatement = new Execute(new Identifier(statementName), parameters);
      fullStatement =
          paramStrings.isEmpty()
              ? "EXECUTE " + statementName
              : "EXECUTE " + statementName + " USING " + String.join(", ", paramStrings);
    }

    private static Pair<Literal, String> convertToLiteralWithString(DeserializedParam param) {
      if (param.isNull()) {
        return new Pair<>(new NullLiteral(), "NULL");
      }

      return TypeServices.ValueConversion.PREPARED_PARAMETER_LITERAL_SERVICE
          .call(Type.fromTsDataType(param.type))
          .apply(param.value);
    }
  }

  private TSExecuteStatementResp executeRawDataQueryInternal(
      TSRawDataQueryReq req, SelectResult setResult) {
    boolean finished = false;
    Long statementId = req.getStatementId();
    long queryId = Long.MIN_VALUE;
    IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
    OperationQuota quota = null;
    if (!SESSION_MANAGER.checkLogin(clientSession)) {
      return RpcUtils.getTSExecuteStatementResp(getNotLoggedInStatus());
    }
    long startTime = System.nanoTime();
    Throwable t = null;
    try {
      Statement s = StatementGenerator.createStatement(req);

      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              s,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return RpcUtils.getTSExecuteStatementResp(status);
      }

      quota =
          DataNodeThrottleQuotaManager.getInstance()
              .checkQuota(SESSION_MANAGER.getCurrSession().getUsername(), s);

      queryId = SESSION_MANAGER.requestQueryId(clientSession, req.statementId);
      // create and cache dataset
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              s,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher,
              req.getTimeout(),
              true,
              s.isDebug());

      if (result.status.code != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        finished = true;
        throw new RuntimeException(ERROR_CODE + result.status);
      }

      IQueryExecution queryExecution = COORDINATOR.getQueryExecution(queryId);

      try (SetThreadName threadName = new SetThreadName(result.queryId.getId())) {
        TSExecuteStatementResp resp;
        if (queryExecution.isQuery()) {
          resp = createResponse(queryExecution.getDatasetHeader(), queryId);
          resp.setStatus(result.status);
          finished =
              setResult.apply(
                  resp, queryExecution, req.fetchSize, getMaxResultPayloadSize(clientSession));
          resp.setMoreData(!finished);
          quota.addReadResult(chargedResultBytes(resp));
        } else {
          resp = RpcUtils.getTSExecuteStatementResp(result.status);
        }
        return resp;
      }
    } catch (Exception e) {
      finished = true;
      t = e;
      return RpcUtils.getTSExecuteStatementResp(
          onQueryException(e, "\"" + req + "\". " + OperationType.EXECUTE_RAW_DATA_QUERY));
    } catch (Error error) {
      finished = true;
      t = error;
      throw error;
    } finally {
      long currentOperationCost = System.nanoTime() - startTime;
      COORDINATOR.recordExecutionTime(queryId, currentOperationCost);

      // record each operation time cost
      CommonUtils.addStatementExecutionLatency(
          OperationType.EXECUTE_RAW_DATA_QUERY, StatementType.QUERY.name(), currentOperationCost);

      if (finished) {
        // record total time cost for one query
        long executionTime = COORDINATOR.getTotalExecutionTime(queryId);
        CommonUtils.addQueryLatency(
            StatementType.QUERY, executionTime > 0 ? executionTime : currentOperationCost);
        clearUp(clientSession, statementId, queryId, req, t);
      }

      SESSION_MANAGER.updateIdleTime();
      if (quota != null) {
        quota.close();
      }
    }
  }

  private TSExecuteStatementResp executeLastDataQueryInternal(
      TSLastDataQueryReq req, SelectResult setResult) {
    boolean finished = false;
    Long statementId = req.getStatementId();
    long queryId = Long.MIN_VALUE;
    IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
    OperationQuota quota = null;
    if (!SESSION_MANAGER.checkLogin(clientSession)) {
      return RpcUtils.getTSExecuteStatementResp(getNotLoggedInStatus());
    }
    long startTime = System.nanoTime();
    Throwable t = null;
    try {
      Statement s = StatementGenerator.createStatement(req);
      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              s,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return RpcUtils.getTSExecuteStatementResp(status);
      }

      quota =
          DataNodeThrottleQuotaManager.getInstance()
              .checkQuota(SESSION_MANAGER.getCurrSession().getUsername(), s);

      queryId = SESSION_MANAGER.requestQueryId(clientSession, req.statementId);
      // create and cache dataset
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              s,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher,
              req.getTimeout(),
              true,
              s.isDebug());

      if (result.status.code != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        finished = true;
        throw new RuntimeException(ERROR_CODE + result.status);
      }

      IQueryExecution queryExecution = COORDINATOR.getQueryExecution(queryId);

      try (SetThreadName threadName = new SetThreadName(result.queryId.getId())) {
        TSExecuteStatementResp resp;
        if (queryExecution.isQuery()) {
          resp = createResponse(queryExecution.getDatasetHeader(), queryId);
          resp.setStatus(result.status);
          finished =
              setResult.apply(
                  resp, queryExecution, req.fetchSize, getMaxResultPayloadSize(clientSession));
          resp.setMoreData(!finished);
          quota.addReadResult(chargedResultBytes(resp));
        } else {
          resp = RpcUtils.getTSExecuteStatementResp(result.status);
        }
        return resp;
      }

    } catch (Exception e) {
      finished = true;
      t = e;
      return RpcUtils.getTSExecuteStatementResp(
          onQueryException(e, "\"" + req + "\". " + OperationType.EXECUTE_LAST_DATA_QUERY));
    } catch (Error error) {
      finished = true;
      t = error;
      throw error;
    } finally {

      long currentOperationCost = System.nanoTime() - startTime;
      COORDINATOR.recordExecutionTime(queryId, currentOperationCost);

      // record each operation time cost
      CommonUtils.addStatementExecutionLatency(
          OperationType.EXECUTE_LAST_DATA_QUERY, StatementType.QUERY.name(), currentOperationCost);

      if (finished) {
        // record total time cost for one query
        long executionTime = COORDINATOR.getTotalExecutionTime(queryId);
        CommonUtils.addQueryLatency(
            StatementType.QUERY, executionTime > 0 ? executionTime : currentOperationCost);
        clearUp(clientSession, statementId, queryId, req, t);
      }

      SESSION_MANAGER.updateIdleTime();
      if (quota != null) {
        quota.close();
      }
    }
  }

  private TSExecuteStatementResp executeAggregationQueryInternal(
      TSAggregationQueryReq req, SelectResult setResult) {
    boolean finished = false;
    Long statementId = req.getStatementId();
    long queryId = Long.MIN_VALUE;
    IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
    OperationQuota quota = null;
    if (!SESSION_MANAGER.checkLogin(clientSession)) {
      return RpcUtils.getTSExecuteStatementResp(getNotLoggedInStatus());
    }
    long startTime = System.nanoTime();
    Throwable t = null;
    try {
      Statement s = StatementGenerator.createStatement(req);
      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              s,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return RpcUtils.getTSExecuteStatementResp(status);
      }

      quota =
          DataNodeThrottleQuotaManager.getInstance()
              .checkQuota(SESSION_MANAGER.getCurrSession().getUsername(), s);

      queryId = SESSION_MANAGER.requestQueryId(clientSession, req.statementId);
      // create and cache dataset
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              s,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher,
              req.getTimeout(),
              true,
              s.isDebug());

      if (result.status.code != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        finished = true;
        throw new RuntimeException(ERROR_CODE + result.status);
      }

      IQueryExecution queryExecution = COORDINATOR.getQueryExecution(queryId);

      try (SetThreadName threadName = new SetThreadName(result.queryId.getId())) {
        TSExecuteStatementResp resp;
        if (queryExecution.isQuery()) {
          resp = createResponse(queryExecution.getDatasetHeader(), queryId);
          resp.setStatus(result.status);
          finished =
              setResult.apply(
                  resp, queryExecution, req.fetchSize, getMaxResultPayloadSize(clientSession));
          resp.setMoreData(!finished);
          quota.addReadResult(chargedResultBytes(resp));
        } else {
          resp = RpcUtils.getTSExecuteStatementResp(result.status);
        }
        return resp;
      }

    } catch (Exception e) {
      finished = true;
      t = e;
      return RpcUtils.getTSExecuteStatementResp(
          onQueryException(e, "\"" + req + "\". " + OperationType.EXECUTE_LAST_DATA_QUERY));
    } catch (Error error) {
      finished = true;
      t = error;
      throw error;
    } finally {

      long currentOperationCost = System.nanoTime() - startTime;
      COORDINATOR.recordExecutionTime(queryId, currentOperationCost);

      // record each operation time cost
      CommonUtils.addStatementExecutionLatency(
          OperationType.EXECUTE_AGG_QUERY, StatementType.QUERY.name(), currentOperationCost);

      if (finished) {
        // record total time cost for one query
        long executionTime = COORDINATOR.getTotalExecutionTime(queryId);
        CommonUtils.addQueryLatency(
            StatementType.QUERY, executionTime > 0 ? executionTime : currentOperationCost);
        clearUp(clientSession, statementId, queryId, req, t);
      }

      SESSION_MANAGER.updateIdleTime();
      if (quota != null) {
        quota.close();
      }
    }
  }

  private final List<InputLocation[]> inputLocationList =
      Collections.singletonList(new InputLocation[] {new InputLocation(0, 0)});

  @SuppressWarnings("java:S2095") // close() do nothing
  private List<TsBlock> executeGroupByQueryInternal(
      SessionInfo sessionInfo,
      IDeviceID deviceID,
      String measurement,
      TSDataType dataType,
      boolean isAligned,
      long startTime,
      long endTime,
      long interval,
      TAggregationType aggregationType,
      List<DataRegion> dataRegionList)
      throws IllegalPathException {

    int dataRegionSize = dataRegionList.size();
    if (dataRegionSize != 1) {
      throw new IllegalArgumentException(
          String.format(
              DataNodeMiscMessages
                  .MISC_EXCEPTION_DATAREGIONLIST_SIZE_SHOULD_ONLY_BE_1_NOW_CURRENT_SIZE_IS_282E453C,
              dataRegionSize));
    }

    Filter timeFilter = TimeFilterApi.between(startTime, endTime - 1);

    FakedFragmentInstanceContext fragmentInstanceContext =
        new FakedFragmentInstanceContext(timeFilter, dataRegionList.get(0));

    DriverContext driverContext = new DriverContext(fragmentInstanceContext, 0);
    PlanNodeId planNodeId = new PlanNodeId("1");
    OperatorContext operatorContext =
        new OperatorContext(1, planNodeId, "SeriesAggregationScanOperator", driverContext);
    operatorContext.setMaxRunTime(DEFAULT_TIME_SLICE);

    SeriesScanOptions.Builder scanOptionsBuilder = new SeriesScanOptions.Builder();
    scanOptionsBuilder.withAllSensors(Collections.singleton(measurement));
    scanOptionsBuilder.withGlobalTimeFilter(timeFilter);

    String aggregationName = SchemaUtils.getBuiltinAggregationName(aggregationType);
    TreeAggregator aggregator =
        new TreeAggregator(
            AccumulatorFactory.createAccumulator(
                aggregationName,
                aggregationType,
                Collections.singletonList(dataType),
                null,
                null,
                true,
                true),
            AggregationStep.SINGLE,
            inputLocationList);

    GroupByTimeParameter groupByTimeParameter =
        new GroupByTimeParameter(
            startTime, endTime, new TimeDuration(0, interval), new TimeDuration(0, interval), true);

    IMeasurementSchema measurementSchema = new MeasurementSchema(measurement, dataType);
    AbstractSeriesAggregationScanOperator operator;
    boolean canUseStatistics =
        (!TSDataType.BLOB.equals(dataType) && !TSDataType.OBJECT.equals(dataType))
            || (!TAggregationType.LAST_VALUE.equals(aggregationType)
                && !TAggregationType.FIRST_VALUE.equals(aggregationType));
    IFullPath path;
    if (isAligned) {
      path =
          new AlignedFullPath(
              deviceID,
              Collections.singletonList(measurement),
              Collections.singletonList(measurementSchema));
      operator =
          new AlignedSeriesAggregationScanOperator(
              planNodeId,
              (AlignedFullPath) path,
              Ordering.ASC,
              scanOptionsBuilder.build(),
              operatorContext,
              Collections.singletonList(aggregator),
              initTimeRangeIterator(groupByTimeParameter, true, true, sessionInfo.getZoneId()),
              groupByTimeParameter,
              DEFAULT_MAX_TSBLOCK_SIZE_IN_BYTES,
              canUseStatistics);
    } else {
      path = new NonAlignedFullPath(deviceID, measurementSchema);
      //      String[] splits = device.split("\\.");
      //      String[] fullPaths = new String[splits.length + 1];
      //      System.arraycopy(splits, 0, fullPaths, 0, splits.length);
      //      fullPaths[splits.length] = measurement;
      //      path = new MeasurementPath(fullPaths, measurementSchema);
      operator =
          new SeriesAggregationScanOperator(
              planNodeId,
              path,
              Ordering.ASC,
              scanOptionsBuilder.build(),
              operatorContext,
              Collections.singletonList(aggregator),
              initTimeRangeIterator(groupByTimeParameter, true, true, sessionInfo.getZoneId()),
              groupByTimeParameter,
              DEFAULT_MAX_TSBLOCK_SIZE_IN_BYTES,
              canUseStatistics);
    }

    try {
      List<TsBlock> result = new ArrayList<>();
      QueryDataSource dataSource = fragmentInstanceContext.getSharedQueryDataSource(path);
      operator.initQueryDataSource(dataSource);

      while (operator.hasNext()) {
        result.add(operator.next());
      }

      return result;
    } catch (Exception e) {
      throw new RuntimeException(e);
    } finally {
      fragmentInstanceContext.releaseSharedQueryDataSource();
    }
  }

  @Override
  public TSExecuteStatementResp executeQueryStatementV2(TSExecuteStatementReq req) {
    return executeStatementV2(req);
  }

  @Override
  public TSExecuteStatementResp executeUpdateStatementV2(TSExecuteStatementReq req) {
    return executeStatementV2(req);
  }

  @Override
  public TSExecuteStatementResp executeStatementV2(TSExecuteStatementReq req) {
    return executeStatementInternal(new TSExecuteStatementReqAdapter(req), SELECT_RESULT);
  }

  @Override
  public TSExecuteStatementResp executeRawDataQueryV2(TSRawDataQueryReq req) {
    return executeRawDataQueryInternal(req, SELECT_RESULT);
  }

  @Override
  public TSExecuteStatementResp executeLastDataQueryV2(TSLastDataQueryReq req) {
    return executeLastDataQueryInternal(req, SELECT_RESULT);
  }

  @Override
  public TSExecuteStatementResp executeFastLastDataQueryForOnePrefixPath(
      final TSFastLastDataQueryForOnePrefixPathReq req) {
    long startTime = System.nanoTime();
    final IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
    if (!SESSION_MANAGER.checkLogin(clientSession)) {
      return RpcUtils.getTSExecuteStatementResp(getNotLoggedInStatus());
    }

    try {
      final long queryId = SESSION_MANAGER.requestQueryId(clientSession, req.statementId);
      // 1.1 Map<Device, String[] measurements> ISchemaFetcher.getAllSensors(prefix) ~= 50ms

      final PartialPath prefixPath = new PartialPath(req.getPrefixes().toArray(new String[0]));
      if (prefixPath.hasWildcard()) {
        RpcUtils.getTSExecuteStatementResp(
            new TSStatus(TSStatusCode.SEMANTIC_ERROR.getStatusCode())
                .setMessage(
                    DataNodeMiscMessages
                        .MESSAGE_EXECUTEFASTLASTDATAQUERYFORONEPREFIXPATH_DOS_NOT_SUPPORT_WILDCARDS_8E8F44F5));
      }

      final Map<TableId, Map<IDeviceID, Map<String, Pair<TSDataType, TimeValuePair>>>> resultMap =
          new HashMap<>();
      int sensorNum = 0;

      // 1.2 Check permission, the cost is rather low because the req only contains one prefix path
      final QueryStatement s = StatementGenerator.createStatement(convert(req));
      final TSStatus status =
          AuthorityChecker.checkAuthority(
              s,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return RpcUtils.getTSExecuteStatementResp(status);
      }

      final String prefixString = prefixPath.toString();
      for (final ISchemaRegion region : SchemaEngine.getInstance().getAllSchemaRegions()) {
        if (!prefixString.startsWith(region.getDatabaseFullPath())
            && !region.getDatabaseFullPath().startsWith(prefixString)) {
          continue;
        }
        sensorNum += region.fillLastQueryMap(prefixPath, resultMap, s.getAuthorityScope());
      }

      // 2.DATA_NODE_SCHEMA_CACHE.getLastCache()
      if (!TableDeviceSchemaCache.getInstance().getLastCache(resultMap)) {
        // 2.1 any sensor miss cache, construct last query sql, then return
        return executeLastDataQueryInternal(convert(req), SELECT_RESULT);
      }

      // 2.2 all sensors hit cache, return response ~= 20ms
      final TsBlockBuilder builder = LastQueryUtil.createTsBlockBuilder(sensorNum);

      for (final Map.Entry<TableId, Map<IDeviceID, Map<String, Pair<TSDataType, TimeValuePair>>>>
          result : resultMap.entrySet()) {
        for (final Map.Entry<IDeviceID, Map<String, Pair<TSDataType, TimeValuePair>>>
            device2MeasurementLastEntry : result.getValue().entrySet()) {
          final String deviceWithSeparator =
              device2MeasurementLastEntry.getKey().toString() + TsFileConstant.PATH_SEPARATOR;
          for (final Map.Entry<String, Pair<TSDataType, TimeValuePair>> measurementLastEntry :
              device2MeasurementLastEntry.getValue().entrySet()) {
            final TimeValuePair tvPair = measurementLastEntry.getValue().getRight();
            if (tvPair != TableDeviceLastCache.PLACEHOLDER_EMPTY_COLUMN) {
              LastQueryUtil.appendLastValueRespectBlob(
                  builder,
                  tvPair.getTimestamp(),
                  deviceWithSeparator + measurementLastEntry.getKey(),
                  tvPair.getValue(),
                  measurementLastEntry.getValue().getLeft().name());
            }
          }
        }
      }

      ByteBuffer cachedResult = builder.isEmpty() ? null : serde.serialize(builder.build());
      int maxPayloadSize = getMaxResultPayloadSize(clientSession);
      if (!canFitInOneResponse(cachedResult, maxPayloadSize)) {
        return respondWithFragmentedResult(
            queryId,
            cachedResult,
            req.isSetFetchSize() ? req.getFetchSize() : -1,
            req.isSetTimeout() ? req.getTimeout() : config.getQueryTimeoutThreshold(),
            maxPayloadSize,
            String.format("SELECT LAST %s.**", String.join(".", req.getPrefixes())),
            clientSession);
      }

      final TSExecuteStatementResp resp =
          createResponse(DatasetHeaderFactory.getLastQueryHeader(), queryId);
      resp.setStatus(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS, ""));
      resp.setQueryResult(
          cachedResult == null ? Collections.emptyList() : Collections.singletonList(cachedResult));

      resp.setMoreData(false);

      long endTime = System.nanoTime();
      long costTime = endTime - startTime;

      CommonUtils.addStatementExecutionLatency(
          OperationType.EXECUTE_QUERY_STATEMENT, StatementType.FAST_LAST_QUERY.name(), costTime);
      CommonUtils.addQueryLatency(StatementType.FAST_LAST_QUERY, costTime);

      String statement = String.format("thrift fastLastQuery %s", prefixPath);
      COORDINATOR.recordCurrentQueries(
          null,
          startTime / 1_000_000,
          endTime / 1_000_000,
          costTime,
          () -> statement,
          clientSession.getUsername(),
          clientSession.getClientAddress());
      recordQueries(() -> costTime, () -> statement, null, false);
      return resp;
    } catch (final Exception e) {
      return RpcUtils.getTSExecuteStatementResp(
          onQueryException(e, "\"" + req + "\". " + OperationType.EXECUTE_LAST_DATA_QUERY));
    }
  }

  private TSLastDataQueryReq convert(final TSFastLastDataQueryForOnePrefixPathReq req) {
    TSLastDataQueryReq tsLastDataQueryReq =
        new TSLastDataQueryReq(
            req.sessionId,
            Collections.singletonList(String.join(".", req.getPrefixes()) + ".**"),
            Long.MIN_VALUE,
            req.statementId);
    tsLastDataQueryReq.setFetchSize(req.fetchSize);
    tsLastDataQueryReq.setEnableRedirectQuery(req.enableRedirectQuery);
    tsLastDataQueryReq.setLegalPathNodes(true);
    tsLastDataQueryReq.setTimeout(req.timeout);
    return tsLastDataQueryReq;
  }

  @Override
  public TSExecuteStatementResp executeFastLastDataQueryForOneDeviceV2(
      TSFastLastDataQueryForOneDeviceReq req) {
    boolean finished = false;
    Long statementId = req.getStatementId();
    long queryId = Long.MIN_VALUE;
    IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
    OperationQuota quota = null;
    if (!SESSION_MANAGER.checkLogin(clientSession)) {
      return RpcUtils.getTSExecuteStatementResp(getNotLoggedInStatus());
    }
    long startTime = System.nanoTime();
    Throwable t = null;
    try {
      // Place the permission check first
      final QueryStatement s = StatementGenerator.createStatement(convert(req));
      // permission check
      final TSStatus status =
          AuthorityChecker.checkAuthority(
              s,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return RpcUtils.getTSExecuteStatementResp(status);
      }

      String db;
      String device;
      PartialPath devicePath;

      queryId = SESSION_MANAGER.requestQueryId(clientSession, req.statementId);

      if (req.isLegalPathNodes()) {
        db = req.db;
        device = req.deviceId;
        devicePath = new PartialPath(device.split("\\."));
      } else {
        db = new PartialPath(req.db).getFullPath();
        devicePath = new PartialPath(req.deviceId);
        device = devicePath.getFullPath();
      }

      IDeviceID deviceID = Factory.DEFAULT_FACTORY.create(device);

      DataPartitionQueryParam queryParam =
          new DataPartitionQueryParam(deviceID, Collections.emptyList(), true, true);
      DataPartition dataPartition =
          partitionFetcher.getDataPartitionWithUnclosedTimeRange(
              Collections.singletonMap(db, Collections.singletonList(queryParam)));
      List<TRegionReplicaSet> regionReplicaSets =
          dataPartition.getDataRegionReplicaSetWithTimeFilter(deviceID, null);

      // no valid DataRegion
      if (regionReplicaSets.isEmpty()
          || regionReplicaSets.size() == 1 && NOT_ASSIGNED == regionReplicaSets.get(0)) {
        final TSExecuteStatementResp resp =
            createResponse(DatasetHeaderFactory.getLastQueryHeader(), queryId);
        resp.setStatus(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS, ""));
        resp.setQueryResult(Collections.emptyList());
        finished = true;
        resp.setMoreData(false);
        sampleForCacheHitFastLastDataQueryForOneDevice(req);
        return resp;
      }

      final TEndPoint lastRegionLeader =
          regionReplicaSets
              .get(regionReplicaSets.size() - 1)
              .dataNodeLocations
              .get(0)
              .mPPDataExchangeEndPoint;

      // the device's dataRegion's leader of the latest time partition is on current node, may can
      // read directly from cache
      if (isSameNode(lastRegionLeader)) {
        // the device's all dataRegions' leader are on current node, can use null entry in cache
        final boolean canUseNullEntry =
            regionReplicaSets.stream()
                .limit(regionReplicaSets.size() - 1L)
                .allMatch(
                    regionReplicaSet ->
                        isSameNode(
                            regionReplicaSet.dataNodeLocations.get(0).mPPDataExchangeEndPoint));
        final int sensorNum = req.sensors.size();
        final TsBlockBuilder builder = LastQueryUtil.createTsBlockBuilder(sensorNum);
        boolean allCached = true;

        PathPatternTree queryTree = new PathPatternTree();
        for (final String sensor : req.sensors) {
          final MeasurementPath fullPath;
          if (req.isLegalPathNodes()) {
            fullPath = devicePath.concatAsMeasurementPath(sensor);
          } else {
            fullPath = devicePath.concatAsMeasurementPath((new PartialPath(sensor)).getFullPath());
          }
          queryTree.appendPathPattern(fullPath);
        }
        queryTree.constructTree();
        queryTree = s.getAuthorityScope().intersectWithFullPathPrefixTree(queryTree);

        if (!queryTree.isEmpty()) {
          for (final MeasurementPath fullPath : queryTree.getAllPathPatterns(true)) {
            final TimeValuePair timeValuePair = DATA_NODE_SCHEMA_CACHE.getLastCache(fullPath);
            if (timeValuePair == null) {
              allCached = false;
              break;
            } else if (timeValuePair == TableDeviceLastCache.PLACEHOLDER_EMPTY_COLUMN
                || timeValuePair.getValue() == null) {
              // there is no data for this sensor
              if (!canUseNullEntry) {
                allCached = false;
                break;
              }
            } else {
              // we don't consider TTL
              LastQueryUtil.appendLastValueRespectBlob(
                  builder,
                  timeValuePair.getTimestamp(),
                  new Binary(fullPath.getFullPath(), TSFileConfig.STRING_CHARSET),
                  timeValuePair.getValue(),
                  timeValuePair.getValue().getDataType().name());
            }
          }
        }
        // cache hit
        if (allCached) {
          ByteBuffer cachedResult = builder.isEmpty() ? null : serde.serialize(builder.build());
          int maxPayloadSize = getMaxResultPayloadSize(clientSession);
          if (!canFitInOneResponse(cachedResult, maxPayloadSize)) {
            return respondWithFragmentedResult(
                queryId,
                cachedResult,
                req.isSetFetchSize() ? req.getFetchSize() : -1,
                req.isSetTimeout() ? req.getTimeout() : config.getQueryTimeoutThreshold(),
                maxPayloadSize,
                String.format("SELECT LAST %s", String.join(", ", convert(req).getPaths())),
                clientSession);
          }
          TSExecuteStatementResp resp =
              createResponse(DatasetHeaderFactory.getLastQueryHeader(), queryId);
          resp.setStatus(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS, ""));
          resp.setQueryResult(
              cachedResult == null
                  ? Collections.emptyList()
                  : Collections.singletonList(cachedResult));
          finished = true;
          resp.setMoreData(false);
          sampleForCacheHitFastLastDataQueryForOneDevice(req);
          return resp;
        }
      }

      quota =
          DataNodeThrottleQuotaManager.getInstance()
              .checkQuota(SESSION_MANAGER.getCurrSession().getUsername(), s);

      // create and cache dataset
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              s,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher,
              req.getTimeout(),
              true,
              s.isDebug());

      if (result.status.code != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        finished = true;
        throw new RuntimeException(DataNodeMiscMessages.ERROR_CODE + result.status);
      }

      IQueryExecution queryExecution = COORDINATOR.getQueryExecution(queryId);

      try (SetThreadName threadName = new SetThreadName(result.queryId.getId())) {
        TSExecuteStatementResp resp;
        if (queryExecution.isQuery()) {
          resp = createResponse(queryExecution.getDatasetHeader(), queryId);
          TSStatus tsstatus = new TSStatus(TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode());
          tsstatus.setRedirectNode(
              DataNodeEndPoints.getRedirectEndPoint(
                  regionReplicaSets.get(regionReplicaSets.size() - 1).dataNodeLocations.get(0),
                  clientSession.isInternalRpcSession()));
          resp.setStatus(tsstatus);
          finished =
              SELECT_RESULT.apply(
                  resp, queryExecution, req.fetchSize, getMaxResultPayloadSize(clientSession));
          resp.setMoreData(!finished);
          quota.addReadResult(chargedResultBytes(resp));
        } else {
          resp = RpcUtils.getTSExecuteStatementResp(result.status);
        }
        return resp;
      }

    } catch (Exception e) {
      finished = true;
      t = e;
      return RpcUtils.getTSExecuteStatementResp(
          onQueryException(e, "\"" + req + "\". " + OperationType.EXECUTE_LAST_DATA_QUERY));
    } catch (Error error) {
      finished = true;
      t = error;
      throw error;
    } finally {

      long currentOperationCost = System.nanoTime() - startTime;
      COORDINATOR.recordExecutionTime(queryId, currentOperationCost);

      // record each operation time cost
      CommonUtils.addStatementExecutionLatency(
          OperationType.EXECUTE_LAST_DATA_QUERY, StatementType.QUERY.name(), currentOperationCost);

      if (finished) {
        // record total time cost for one query
        long executionTime = COORDINATOR.getTotalExecutionTime(queryId);
        CommonUtils.addQueryLatency(
            StatementType.QUERY, executionTime > 0 ? executionTime : currentOperationCost);
        clearUp(clientSession, statementId, queryId, req, t);
      }
      SESSION_MANAGER.updateIdleTime();
      if (quota != null) {
        quota.close();
      }
    }
  }

  private TSLastDataQueryReq convert(TSFastLastDataQueryForOneDeviceReq req) {
    List<String> paths = new ArrayList<>(req.sensors.size());
    for (String sensor : req.sensors) {
      paths.add(req.deviceId + "." + sensor);
    }
    TSLastDataQueryReq tsLastDataQueryReq =
        new TSLastDataQueryReq(req.sessionId, paths, Long.MIN_VALUE, req.statementId);
    tsLastDataQueryReq.setFetchSize(req.fetchSize);
    tsLastDataQueryReq.setEnableRedirectQuery(req.enableRedirectQuery);
    tsLastDataQueryReq.setLegalPathNodes(req.legalPathNodes);
    tsLastDataQueryReq.setTimeout(req.timeout);
    return tsLastDataQueryReq;
  }

  private static void sampleForCacheHitFastLastDataQueryForOneDevice(
      TSFastLastDataQueryForOneDeviceReq req) {
    // only sample successful query
    if (COMMON_CONFIG.isEnableQuerySampling()) { // sampling is enabled
      String queryRequest = getContentOfTSFastLastDataQueryForOneDeviceReq(req);
      if (COMMON_CONFIG.isQuerySamplingHasRateLimit()) {
        if (COMMON_CONFIG.getQuerySamplingRateLimiter().tryAcquire(queryRequest.length())) {
          SAMPLED_QUERIES_LOGGER.info(queryRequest);
        }
      } else {
        // no limit, always sampled
        SAMPLED_QUERIES_LOGGER.info(queryRequest);
      }
    }
  }

  @Override
  public TSExecuteStatementResp executeAggregationQueryV2(TSAggregationQueryReq req) {
    return executeAggregationQueryInternal(req, SELECT_RESULT);
  }

  @Override
  public TSFetchResultsResp fetchResultsV2(TSFetchResultsReq req) {
    long startTime = System.nanoTime();
    boolean finished = false;
    String statementType = null;
    Throwable t = null;
    IQueryExecution queryExecution = null;
    boolean queryOwnedBySession = false;
    IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
    Long statementId = req.isSetStatementId() ? req.getStatementId() : null;
    try {
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        finished = true;
        return RpcUtils.getTSFetchResultsResp(getNotLoggedInStatus());
      }

      queryExecution = COORDINATOR.getQueryExecution(req.queryId);
      if (queryExecution == null) {
        TSStatus noQueryExecutionStatus = new TSStatus(QUERY_WAS_KILLED.getStatusCode());
        noQueryExecutionStatus.setMessage(NO_QUERY_EXECUTION_ERR_MSG);
        return RpcUtils.getTSFetchResultsResp(noQueryExecutionStatus);
      }

      if (!clientSession.containsQueryId(statementId, req.queryId)) {
        // The query is still running, but it was submitted by another session: do not stream its
        // result and do not release it, so that the query which owns it is left untouched.
        return RpcUtils.getTSFetchResultsResp(
            RpcUtils.getStatus(
                TSStatusCode.NO_PERMISSION,
                DataNodeMiscMessages.MESSAGE_QUERY_DOES_NOT_BELONG_TO_CURRENT_SESSION_A1198237));
      }
      queryOwnedBySession = true;

      TSFetchResultsResp resp = RpcUtils.getTSFetchResultsResp(TSStatusCode.SUCCESS_STATUS);

      queryExecution.updateCurrentRpcStartTime(startTime);
      statementType = queryExecution.getStatementType();

      try (SetThreadName queryName = new SetThreadName(queryExecution.getQueryId())) {
        // decide by the session capability, so a continuation without offset fails the offset
        // check instead of silently dropping the tail of a pending fragment
        QueryDataSetUtils.ResultChunk chunk =
            fetchResultChunk(
                queryExecution,
                req.fetchSize,
                req.isSetOffset() ? req.getOffset() : 0,
                getMaxResultPayloadSize(clientSession));
        finished = fillQueryResult(resp, chunk);
        resp.setHasResultSet(!chunk.getQueryResult().isEmpty());
        resp.setIsAlign(true);
        resp.setMoreData(!finished);
        return resp;
      }
    } catch (Exception e) {
      finished = true;
      t = e;
      return RpcUtils.getTSFetchResultsResp(
          onQueryException(e, getContentOfRequest(req, queryExecution)));
    } catch (Error error) {
      finished = true;
      t = error;
      throw error;
    } finally {

      if (queryOwnedBySession) {
        long currentOperationCost = System.nanoTime() - startTime;
        COORDINATOR.recordExecutionTime(req.queryId, currentOperationCost);

        // record each operation time cost
        CommonUtils.addStatementExecutionLatency(
            OperationType.FETCH_RESULTS, statementType, currentOperationCost);

        if (finished) {
          // record total time cost for one query
          long executionTime = COORDINATOR.getTotalExecutionTime(req.queryId);
          CommonUtils.addQueryLatency(
              StatementType.QUERY, executionTime > 0 ? executionTime : currentOperationCost);
          clearUp(clientSession, statementId, req.queryId, req, t);
        }
      }

      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSOpenSessionResp openSession(TSOpenSessionReq req) throws TException {
    IoTDBConstant.ClientVersion clientVersion = parseClientVersion(req);
    SqlDialect sqlDialect;
    try {
      sqlDialect = parseSqlDialect(req);
    } catch (IllegalArgumentException e) {
      TSStatus tsStatus = RpcUtils.getStatus(TSStatusCode.UNSUPPORTED_SQL_DIALECT, e.getMessage());
      TSOpenSessionResp resp = new TSOpenSessionResp(tsStatus, CURRENT_RPC_VERSION);
      return resp.setSessionId(-1);
    }
    Optional<String> database = parseDatabase(req);
    IClientSession clientSession = SESSION_MANAGER.getCurrSession();
    BasicOpenSessionResp openSessionResp = login(clientSession, req, clientVersion, sqlDialect);
    TSStatus tsStatus = RpcUtils.getStatus(openSessionResp.getCode(), openSessionResp.getMessage());

    if (tsStatus.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      if (database.isPresent()) {
        clientSession.setDatabaseName(database.get().toLowerCase(Locale.ENGLISH));
      }
      clientSession.setEnableAutoCreateSchema(parseEnableAutoCreateSchema(req));
      clientSession.setEnableResultChunking(parseEnableResultChunking(req));
    }
    TSOpenSessionResp resp = new TSOpenSessionResp(tsStatus, CURRENT_RPC_VERSION);
    Map<String, String> configuration = new HashMap<>();
    configuration.put(
        TIME_PRECISION, CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    configuration.put(SessionConfig.SUPPORTS_DATABASE_SCOPED_TABLET, Boolean.TRUE.toString());
    return resp.setSessionId(openSessionResp.getSessionId()).setConfiguration(configuration);
  }

  private BasicOpenSessionResp login(
      IClientSession session,
      TSOpenSessionReq req,
      IoTDBConstant.ClientVersion clientVersion,
      SqlDialect sqlDialect) {
    if (useInternalSessionLogin()) {
      return SESSION_MANAGER.loginInternal(
          session, req.username, req.zoneId, req.client_protocol, clientVersion, sqlDialect);
    }
    return SESSION_MANAGER.login(
        session,
        req.username,
        req.password,
        req.zoneId,
        req.client_protocol,
        clientVersion,
        sqlDialect,
        parseUseEncryptedPassword(req));
  }

  protected boolean useInternalSessionLogin() {
    return false;
  }

  private IoTDBConstant.ClientVersion parseClientVersion(TSOpenSessionReq req) {
    Map<String, String> configuration = req.configuration;
    if (configuration != null && configuration.containsKey("version")) {
      return IoTDBConstant.ClientVersion.valueOf(configuration.get("version"));
    }
    return IoTDBConstant.ClientVersion.V_0_12;
  }

  private SqlDialect parseSqlDialect(TSOpenSessionReq req) {
    Map<String, String> configuration = req.configuration;
    if (configuration != null && configuration.containsKey("sql_dialect")) {
      String sqlDialect = configuration.get("sql_dialect");
      if ("tree".equalsIgnoreCase(sqlDialect)) {
        return SqlDialect.TREE;
      } else if ("table".equalsIgnoreCase(sqlDialect)) {
        return SqlDialect.TABLE;
      } else {
        throw new IllegalArgumentException(DataNodeMiscMessages.UNKNOWN_SQL_DIALECT + sqlDialect);
      }
    } else {
      return SqlDialect.TREE;
    }
  }

  private Optional<String> parseDatabase(TSOpenSessionReq req) {
    Map<String, String> configuration = req.configuration;
    return configuration == null ? Optional.empty() : Optional.ofNullable(configuration.get("db"));
  }

  private boolean parseUseEncryptedPassword(TSOpenSessionReq req) {
    Map<String, String> configuration = req.configuration;
    return configuration != null
        && Boolean.parseBoolean(configuration.get(USE_ENCRYPTED_PASSWORD_KEY));
  }

  private boolean parseEnableAutoCreateSchema(TSOpenSessionReq req) {
    Map<String, String> configuration = req.configuration;
    return configuration == null
        || !configuration.containsKey(ENABLE_AUTO_CREATE_SCHEMA_KEY)
        || Boolean.parseBoolean(configuration.get(ENABLE_AUTO_CREATE_SCHEMA_KEY));
  }

  private boolean parseEnableResultChunking(TSOpenSessionReq req) {
    Map<String, String> configuration = req.configuration;
    return configuration != null
        && Boolean.parseBoolean(configuration.get(ENABLE_RESULT_CHUNKING_KEY));
  }

  @Override
  public TSStatus closeSession(TSCloseSessionReq req) {
    return new TSStatus(
        !SESSION_MANAGER.closeSession(
                SESSION_MANAGER.getCurrSession(), COORDINATOR::cleanupQueryExecution)
            ? RpcUtils.getStatus(TSStatusCode.NOT_LOGIN)
            : RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS));
  }

  @Override
  public TSStatus cancelOperation(TSCancelOperationReq req) {
    // TODO implement
    return RpcUtils.getStatus(
        TSStatusCode.QUERY_NOT_ALLOWED,
        DataNodeMiscMessages.EXCEPTION_CANCELLATION_IS_NOT_IMPLEMENTED_91FA6607);
  }

  @Override
  public TSStatus closeOperation(TSCloseOperationReq req) {
    IClientSession clientSession = SESSION_MANAGER.getCurrSession();
    if (req.isSetQueryId()
        && req.isSetStatementId()
        && clientSession != null
        && clientSession.isLogin()
        && !clientSession.containsQueryId(req.getStatementId(), req.queryId)) {
      // The queryId indexes the process-wide map of running queries, so only the session that
      // submitted the query may release it.
      if (COORDINATOR.getQueryExecution(req.queryId) != null) {
        return RpcUtils.getStatus(
            TSStatusCode.NO_PERMISSION,
            DataNodeMiscMessages.MESSAGE_QUERY_DOES_NOT_BELONG_TO_CURRENT_SESSION_A1198237);
      }
      // A queryId that is no longer running keeps the previous behaviour: releasing it stays a
      // no-op. It must not fall through to the global cleanup below: query ids are allocated
      // before their execution is published, so the session that owns this queryId can register
      // it between the lookup above and the cleanup.
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    }
    return SESSION_MANAGER.closeOperation(
        clientSession,
        req.queryId,
        req.statementId,
        req.isSetStatementId(),
        req.isSetQueryId(),
        req.isSetPreparedStatementName() ? req.getPreparedStatementName() : null,
        COORDINATOR::cleanupQueryExecution);
  }

  // ========================= PreparedStatement RPC Methods =========================

  @Override
  public TSPrepareResp prepareStatement(TSPrepareReq req) {
    IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
    if (!SESSION_MANAGER.checkLogin(clientSession)) {
      return new TSPrepareResp(getNotLoggedInStatus());
    }

    try {
      String sql = req.getSql();
      String statementName = req.getStatementName();

      Query statement =
          relationSqlParser.createQueryStatement(
              sql,
              clientSession.getZoneId(),
              clientSession,
              DataNodeQueryMessages.EXCEPTION_PREPARE_ONLY_SUPPORTS_QUERY_STATEMENTS_ED0809F1);

      int parameterCount = ParameterExtractor.getParameterCount(statement);

      PreparedStatementHelper.register(clientSession, statementName, statement);

      TSPrepareResp resp = new TSPrepareResp(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS));
      resp.setParameterCount(parameterCount);
      return resp;
    } catch (Exception e) {
      return new TSPrepareResp(
          onQueryException(
              e, OperationType.PREPARE_STATEMENT.getName(), TSStatusCode.INTERNAL_SERVER_ERROR));
    }
  }

  @Override
  public TSExecuteStatementResp executePreparedStatement(TSExecutePreparedReq req) {
    // Use V2 format (queryResult) to match IoTDBTablePreparedStatement client
    return executeStatementInternal(new TSExecutePreparedReqAdapter(req), SELECT_RESULT);
  }

  @Override
  public TSStatus deallocatePreparedStatement(TSDeallocatePreparedReq req) {
    IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
    if (!SESSION_MANAGER.checkLogin(clientSession)) {
      return getNotLoggedInStatus();
    }

    try {
      PreparedStatementHelper.unregister(clientSession, req.getStatementName());
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (Exception e) {
      return onQueryException(
          e,
          OperationType.DEALLOCATE_PREPARED_STATEMENT.getName(),
          TSStatusCode.INTERNAL_SERVER_ERROR);
    }
  }

  // ========================= End PreparedStatement RPC Methods =========================

  @Override
  public TSGetTimeZoneResp getTimeZone(long sessionId) {
    try {
      ZoneId zoneId = SESSION_MANAGER.getCurrSession().getZoneId();
      return new TSGetTimeZoneResp(
          RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS),
          zoneId != null
              ? zoneId.toString()
              : DataNodeMiscMessages.EXCEPTION_UNKNOWN_TIME_ZONE_D224D82D);
    } catch (Exception e) {
      return new TSGetTimeZoneResp(
          onQueryException(
              e, OperationType.GET_TIME_ZONE.getName(), TSStatusCode.GENERATE_TIME_ZONE_ERROR),
          DataNodeMiscMessages.EXCEPTION_UNKNOWN_TIME_ZONE_D224D82D);
    }
  }

  @Override
  public TSStatus setTimeZone(TSSetTimeZoneReq req) {
    try {
      SESSION_MANAGER.getCurrSession().setZoneId(ZoneId.of(req.timeZone));
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.SET_TIME_ZONE.getName(), TSStatusCode.SET_TIME_ZONE_ERROR);
    }
  }

  @Override
  public ServerProperties getProperties() {
    ServerProperties properties = new ServerProperties();
    properties.setVersion(IoTDBConstant.VERSION);
    properties.setLogo(IoTDBConstant.LOGO);
    properties.setBuildInfo(IoTDBConstant.BUILD_INFO);
    LOGGER.info(DataNodeMiscMessages.IOTDB_SERVER_VERSION, IoTDBConstant.VERSION_WITH_BUILD);
    properties.setSupportedTimeAggregationOperations(new ArrayList<>());
    properties.getSupportedTimeAggregationOperations().add(IoTDBConstant.MAX_TIME);
    properties.getSupportedTimeAggregationOperations().add(IoTDBConstant.MIN_TIME);
    properties.setTimestampPrecision(
        CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    properties.setMaxConcurrentClientNum(
        IoTDBDescriptor.getInstance().getConfig().getRpcMaxConcurrentClientNum());
    properties.setIsReadOnly(CommonDescriptor.getInstance().getConfig().isReadOnly());
    properties.setThriftMaxFrameSize(
        IoTDBDescriptor.getInstance().getConfig().getThriftMaxFrameSize());
    return properties;
  }

  @Override
  public TSStatus setStorageGroup(long sessionId, String database) {
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      // Step 1: Create SetStorageGroupStatement
      DatabaseSchemaStatement statement = StatementGenerator.createStatement(database);
      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.SET_STORAGE_GROUP, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.SET_STORAGE_GROUP.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    }
  }

  @Override
  public TSStatus createTimeseries(TSCreateTimeseriesReq req) {
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      // measurementAlias is also a nodeName
      req.setMeasurementAlias(PathUtils.checkAndReturnSingleMeasurement(req.getMeasurementAlias()));
      // Step 1: transfer from TSCreateTimeseriesReq to Statement
      CreateTimeSeriesStatement statement = StatementGenerator.createStatement(req);
      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.CREATE_TIMESERIES, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.CREATE_TIMESERIES.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSStatus createAlignedTimeseries(TSCreateAlignedTimeseriesReq req) {
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      // check whether measurement is legal according to syntax convention
      req.setMeasurementAlias(
          PathUtils.checkIsLegalSingleMeasurementsAndUpdate(req.getMeasurementAlias()));

      req.setMeasurements(PathUtils.checkIsLegalSingleMeasurementsAndUpdate(req.getMeasurements()));

      // Step 1: transfer from CreateAlignedTimeSeriesReq to Statement
      CreateAlignedTimeSeriesStatement statement = StatementGenerator.createStatement(req);
      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.CREATE_ALIGNED_TIMESERIES, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e,
          OperationType.CREATE_ALIGNED_TIMESERIES.getName(),
          TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSStatus createMultiTimeseries(TSCreateMultiTimeseriesReq req) {
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      // check whether measurement is legal according to syntax convention
      req.setMeasurementAliasList(
          PathUtils.checkIsLegalSingleMeasurementsAndUpdate(req.getMeasurementAliasList()));

      // Step 1: transfer from CreateMultiTimeSeriesReq to Statement
      CreateMultiTimeSeriesStatement statement = StatementGenerator.createStatement(req);
      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.CREATE_MULTI_TIMESERIES, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.CREATE_MULTI_TIMESERIES.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSStatus createMultiTimeseriesWithAlignment(
      TSCreateMultiTimeseriesReq req, List<Boolean> isAlignedList) {
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      req.setMeasurementAliasList(
          PathUtils.checkIsLegalSingleMeasurementsAndUpdate(req.getMeasurementAliasList()));
      InternalCreateMultiTimeSeriesStatement statement =
          StatementGenerator.createStatement(req, isAlignedList);
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      long queryId = SESSION_MANAGER.requestQueryId();
      return COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher)
          .status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.CREATE_MULTI_TIMESERIES, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.CREATE_MULTI_TIMESERIES.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSStatus deleteTimeseries(long sessionId, List<String> path) {
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      if (path.isEmpty()) {
        return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
      }
      // Step 1: transfer from DeleteStorageGroupsReq to Statement
      DeleteTimeSeriesStatement statement =
          StatementGenerator.createDeleteTimeSeriesStatement(path);

      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.DELETE_TIMESERIES, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.DELETE_TIMESERIES.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSStatus deleteStorageGroups(long sessionId, List<String> storageGroups) {
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      // Step 1: transfer from DeleteStorageGroupsReq to Statement
      DeleteDatabaseStatement statement = StatementGenerator.createStatement(storageGroups);

      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.DELETE_STORAGE_GROUPS, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.DELETE_STORAGE_GROUPS.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSFetchMetadataResp fetchMetadata(TSFetchMetadataReq req) {
    return new TSFetchMetadataResp(
        RpcUtils.getStatus(
            TSStatusCode.UNSUPPORTED_OPERATION,
            DataNodeMiscMessages.EXCEPTION_FETCH_METADATA_IS_NOT_SUPPORTED_20489A74));
  }

  @Override
  public TSExecuteStatementResp executeStatement(TSExecuteStatementReq req) {
    return executeStatementInternal(new TSExecuteStatementReqAdapter(req), OLD_SELECT_RESULT);
  }

  @Override
  public TSStatus executeBatchStatement(TSExecuteBatchStatementReq req) {
    long t1 = System.nanoTime();
    List<TSStatus> results = new ArrayList<>();
    boolean isAllSuccessful = true;
    IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
    if (!SESSION_MANAGER.checkLogin(clientSession)) {
      return getNotLoggedInStatus();
    }

    boolean useDatabase = false;
    final boolean isDatabaseSetBefore = Objects.nonNull(clientSession.getDatabaseName());
    try {
      for (int i = 0; i < req.getStatements().size(); i++) {
        String statement = req.getStatements().get(i);
        long t2 = System.nanoTime();
        String type = null;
        OperationQuota quota = null;
        Long queryId = null;
        Throwable t = null;
        try {
          ExecutionResult result;
          if (clientSession.getSqlDialect() == SqlDialect.TREE) {
            Statement s = StatementGenerator.createStatement(statement, clientSession.getZoneId());
            if (s == null) {
              return RpcUtils.getStatus(
                  TSStatusCode.EXECUTE_STATEMENT_ERROR,
                  DataNodeMiscMessages.EXCEPTION_THIS_OPERATION_TYPE_IS_NOT_SUPPORTED_DD44BACE);
            }

            if (s instanceof CreateTableViewStatement) {
              result =
                  COORDINATOR.executeForTableModel(
                      ((CreateTableViewStatement) s).getCreateTableView(),
                      new SqlParser(),
                      SESSION_MANAGER.getCurrSessionAndUpdateIdleTime(),
                      SESSION_MANAGER.requestQueryId(),
                      SESSION_MANAGER.getSessionInfo(SESSION_MANAGER.getCurrSession()),
                      statement,
                      LocalExecutionPlanner.getInstance().metadata,
                      config.getQueryTimeoutThreshold(),
                      false,
                      s.isDebug());
            } else {
              // permission check
              TSStatus status =
                  AuthorityChecker.checkAuthority(
                      s,
                      new TreeAccessCheckContext(
                              clientSession.getUserId(),
                              clientSession.getUsername(),
                              clientSession.getClientAddress())
                          .setSqlString(statement));
              if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
                return status;
              }

              quota =
                  DataNodeThrottleQuotaManager.getInstance()
                      .checkQuota(SESSION_MANAGER.getCurrSession().getUsername(), s);

              queryId = SESSION_MANAGER.requestQueryId();
              type = s.getType() == null ? null : s.getType().name();
              // create and cache dataset

              // Split statement if needed to limit resource consumption during statement analysis
              if (s.shouldSplit()) {
                result =
                    executeBatchStatement(
                        s,
                        queryId,
                        SESSION_MANAGER.getSessionInfo(clientSession),
                        statement,
                        partitionFetcher,
                        schemaFetcher,
                        config.getQueryTimeoutThreshold(),
                        false);
              } else {
                result =
                    COORDINATOR.executeForTreeModel(
                        s,
                        queryId,
                        SESSION_MANAGER.getSessionInfo(clientSession),
                        statement,
                        partitionFetcher,
                        schemaFetcher,
                        config.getQueryTimeoutThreshold(),
                        false,
                        s.isDebug());
              }
            }
          } else {

            org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement s =
                relationSqlParser.createStatement(
                    statement, clientSession.getZoneId(), clientSession);

            if (s instanceof Use) {
              useDatabase = true;
            }

            if (s == null) {
              return RpcUtils.getStatus(
                  TSStatusCode.SQL_PARSE_ERROR,
                  DataNodeMiscMessages.EXCEPTION_THIS_OPERATION_TYPE_IS_NOT_SUPPORTED_DD44BACE);
            }

            // TODO audit log, quota, StatementType

            queryId = SESSION_MANAGER.requestQueryId();

            // Split statement if needed to limit resource consumption during statement analysis
            if (s.shouldSplit()) {
              result =
                  executeBatchTableStatement(
                      s,
                      relationSqlParser,
                      clientSession,
                      queryId,
                      SESSION_MANAGER.getSessionInfo(clientSession),
                      statement,
                      metadata,
                      config.getQueryTimeoutThreshold(),
                      false);
            } else {
              result =
                  COORDINATOR.executeForTableModel(
                      s,
                      relationSqlParser,
                      clientSession,
                      queryId,
                      SESSION_MANAGER.getSessionInfo(clientSession),
                      statement,
                      metadata,
                      config.getQueryTimeoutThreshold(),
                      false,
                      s.isDebug());
            }
          }

          if (result.status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
              && result.status.getCode() != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
            isAllSuccessful = false;
          } else if (queryId != null) {
            // A batch returns no result set, so nobody fetches the result of a statement that is a
            // query. Without a consumer such a statement is not run to its end, which matters for
            // the ones that write, such as SELECT INTO.
            consumeResult(COORDINATOR.getQueryExecution(queryId));
          }
          results.add(result.status);
        } catch (Exception e) {
          t = e;
          LOGGER.warn(DataNodeMiscMessages.ERROR_EXECUTING_BATCH_STATEMENT, e);
          TSStatus status =
              onQueryException(
                  e, "\"" + statement + "\". " + OperationType.EXECUTE_BATCH_STATEMENT);
          isAllSuccessful = false;
          results.add(status);
        } finally {
          if (queryId != null) {
            // Nobody can fetch or close the query of this statement once the batch has returned.
            COORDINATOR.cleanupQueryExecution(queryId, req, t);
          }
          CommonUtils.addStatementExecutionLatency(
              OperationType.EXECUTE_STATEMENT, type, System.nanoTime() - t2);
          if (quota != null) {
            quota.close();
          }
        }
      }
    } finally {
      CommonUtils.addStatementExecutionLatency(
          OperationType.EXECUTE_BATCH_STATEMENT, StatementType.NULL.name(), System.nanoTime() - t1);
      SESSION_MANAGER.updateIdleTime();
    }

    if (isAllSuccessful) {
      TSStatus res =
          RpcUtils.getStatus(
              TSStatusCode.SUCCESS_STATUS,
              DataNodeMiscMessages.EXCEPTION_EXECUTE_BATCH_STATEMENTS_SUCCESSFULLY_38422BA6);
      if (useDatabase || isDatabaseSetBefore && Objects.isNull(clientSession.getDatabaseName())) {
        final TSStatus useDB =
            RpcUtils.getStatus(TSStatusCode.USE_OR_DROP_DB, clientSession.getDatabaseName());
        res.setSubStatus(Collections.singletonList(useDB));
      }
      return res;
    } else {
      if (useDatabase || isDatabaseSetBefore && Objects.isNull(clientSession.getDatabaseName())) {
        // Keep the JDBC connection's cached database synchronized after a partially failed batch.
        results.add(
            RpcUtils.getStatus(TSStatusCode.USE_OR_DROP_DB, clientSession.getDatabaseName()));
      }
      return RpcUtils.getStatus(results);
    }
  }

  @Override
  public TSExecuteStatementResp executeQueryStatement(TSExecuteStatementReq req) {
    return executeStatement(req);
  }

  @Override
  public TSExecuteStatementResp executeUpdateStatement(TSExecuteStatementReq req) {
    return executeStatement(req);
  }

  @Override
  public TSFetchResultsResp fetchResults(TSFetchResultsReq req) {
    boolean finished = false;
    long startTime = System.nanoTime();
    String statementType = null;
    Throwable t = null;
    IQueryExecution queryExecution = null;
    boolean queryOwnedBySession = false;
    IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
    Long statementId = req.isSetStatementId() ? req.getStatementId() : null;
    try {
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        finished = true;
        return RpcUtils.getTSFetchResultsResp(getNotLoggedInStatus());
      }

      queryExecution = COORDINATOR.getQueryExecution(req.queryId);
      if (queryExecution == null) {
        TSStatus noQueryExecutionStatus = new TSStatus(QUERY_WAS_KILLED.getStatusCode());
        noQueryExecutionStatus.setMessage(NO_QUERY_EXECUTION_ERR_MSG);
        return RpcUtils.getTSFetchResultsResp(noQueryExecutionStatus);
      }

      if (!clientSession.containsQueryId(statementId, req.queryId)) {
        // The query is still running, but it was submitted by another session: do not stream its
        // result and do not release it, so that the query which owns it is left untouched.
        return RpcUtils.getTSFetchResultsResp(
            RpcUtils.getStatus(
                TSStatusCode.NO_PERMISSION,
                DataNodeMiscMessages.MESSAGE_QUERY_DOES_NOT_BELONG_TO_CURRENT_SESSION_A1198237));
      }
      queryOwnedBySession = true;

      queryExecution.updateCurrentRpcStartTime(startTime);
      statementType = queryExecution.getStatementType();

      TSFetchResultsResp resp = RpcUtils.getTSFetchResultsResp(TSStatusCode.SUCCESS_STATUS);
      try (SetThreadName queryName = new SetThreadName(queryExecution.getQueryId())) {
        Pair<TSQueryDataSet, Boolean> pair =
            convertTsBlockByFetchSize(queryExecution, req.fetchSize);
        TSQueryDataSet result = pair.left;
        finished = pair.right;
        boolean hasResultSet = result.bufferForTime().limit() != 0;
        resp.setHasResultSet(hasResultSet);
        resp.setQueryDataSet(result);
        resp.setIsAlign(true);
        resp.setMoreData(!finished);
        return resp;
      }
    } catch (Exception e) {
      finished = true;
      t = e;
      return RpcUtils.getTSFetchResultsResp(
          onQueryException(e, getContentOfRequest(req, queryExecution)));
    } catch (Error error) {
      finished = true;
      t = error;
      throw error;
    } finally {

      if (queryOwnedBySession) {
        long currentOperationCost = System.nanoTime() - startTime;
        COORDINATOR.recordExecutionTime(req.queryId, currentOperationCost);

        // record each operation time cost
        CommonUtils.addStatementExecutionLatency(
            OperationType.FETCH_RESULTS, statementType, currentOperationCost);

        if (finished) {
          // record total time cost for one query
          long executionTime = COORDINATOR.getTotalExecutionTime(req.queryId);
          CommonUtils.addQueryLatency(
              StatementType.QUERY, executionTime > 0 ? executionTime : currentOperationCost);
          clearUp(clientSession, statementId, req.queryId, req, t);
        }
      }

      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSStatus insertRecords(TSInsertRecordsReq req) {
    long t1 = System.nanoTime();
    OperationQuota quota = null;
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      // check whether measurement is legal according to syntax convention
      req.setMeasurementsList(
          PathUtils.checkIsLegalSingleMeasurementListsAndUpdate(req.getMeasurementsList()));

      // Step 1:  transfer from TSInsertRecordsReq to Statement
      InsertRowsStatement statement = StatementGenerator.createStatement(req);
      // return success when this statement is empty because server doesn't need to execute it
      if (statement.isEmpty()) {
        return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
      }

      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      quota =
          DataNodeThrottleQuotaManager.getInstance()
              .checkQuota(SESSION_MANAGER.getCurrSession().getUsername(), statement);

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.INSERT_RECORDS, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.INSERT_RECORDS.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      CommonUtils.addStatementExecutionLatency(
          OperationType.INSERT_RECORDS,
          StatementType.BATCH_INSERT_ROWS.name(),
          System.nanoTime() - t1);
      SESSION_MANAGER.updateIdleTime();
      if (quota != null) {
        quota.close();
      }
    }
  }

  @Override
  public TSStatus insertRecordsOfOneDevice(TSInsertRecordsOfOneDeviceReq req) {
    long t1 = System.nanoTime();
    OperationQuota quota = null;
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      // check whether measurement is legal according to syntax convention
      req.setMeasurementsList(
          PathUtils.checkIsLegalSingleMeasurementListsAndUpdate(req.getMeasurementsList()));

      // Step 1: transfer from TSInsertRecordsOfOneDeviceReq to Statement
      InsertRowsOfOneDeviceStatement statement = StatementGenerator.createStatement(req);
      // return success when this statement is empty because server doesn't need to execute it
      if (statement.isEmpty()) {
        return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
      }

      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      quota =
          DataNodeThrottleQuotaManager.getInstance()
              .checkQuota(SESSION_MANAGER.getCurrSession().getUsername(), statement);

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.INSERT_RECORDS_OF_ONE_DEVICE, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e,
          OperationType.INSERT_RECORDS_OF_ONE_DEVICE.getName(),
          TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      CommonUtils.addStatementExecutionLatency(
          OperationType.INSERT_RECORDS_OF_ONE_DEVICE,
          StatementType.BATCH_INSERT_ONE_DEVICE.name(),
          System.nanoTime() - t1);
      SESSION_MANAGER.updateIdleTime();
      if (quota != null) {
        quota.close();
      }
    }
  }

  @Override
  public TSStatus insertStringRecordsOfOneDevice(TSInsertStringRecordsOfOneDeviceReq req) {
    long t1 = System.nanoTime();
    OperationQuota quota = null;
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      // check whether measurement is legal according to syntax convention
      req.setMeasurementsList(
          PathUtils.checkIsLegalSingleMeasurementListsAndUpdate(req.getMeasurementsList()));

      // Step 1: transfer from TSInsertStringRecordsOfOneDeviceReq to Statement
      InsertRowsOfOneDeviceStatement statement = StatementGenerator.createStatement(req);
      // return success when this statement is empty because server doesn't need to execute it
      if (statement.isEmpty()) {
        return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
      }

      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      quota =
          DataNodeThrottleQuotaManager.getInstance()
              .checkQuota(SESSION_MANAGER.getCurrSession().getUsername(), statement);

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(
          e, OperationType.INSERT_STRING_RECORDS_OF_ONE_DEVICE, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e,
          OperationType.INSERT_STRING_RECORDS_OF_ONE_DEVICE.getName(),
          TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      CommonUtils.addStatementExecutionLatency(
          OperationType.INSERT_STRING_RECORDS_OF_ONE_DEVICE,
          StatementType.BATCH_INSERT_ONE_DEVICE.name(),
          System.nanoTime() - t1);
      SESSION_MANAGER.updateIdleTime();
      if (quota != null) {
        quota.close();
      }
    }
  }

  @Override
  public TSStatus insertRecord(TSInsertRecordReq req) {
    long t1 = System.nanoTime();
    OperationQuota quota = null;
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      // check whether measurement is legal according to syntax convention
      if (!req.isWriteToTable) {
        req.setMeasurements(
            PathUtils.checkIsLegalSingleMeasurementsAndUpdate(req.getMeasurements()));
      }

      InsertRowStatement statement = StatementGenerator.createStatement(req);
      // return success when this statement is empty because server doesn't need to execute it
      if (statement.isEmpty()) {
        return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
      }

      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      quota =
          DataNodeThrottleQuotaManager.getInstance()
              .checkQuota(SESSION_MANAGER.getCurrSession().getUsername(), statement);

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result;
      if (statement.isWriteToTable()) {
        result =
            COORDINATOR.executeForTableModel(
                statement,
                relationSqlParser,
                clientSession,
                queryId,
                SESSION_MANAGER.getSessionInfo(clientSession),
                "",
                metadata,
                config.getConnectionTimeoutInMS());
      } else {
        result =
            COORDINATOR.executeForTreeModel(
                statement,
                queryId,
                SESSION_MANAGER.getSessionInfo(clientSession),
                "",
                partitionFetcher,
                schemaFetcher);
      }
      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.INSERT_RECORD, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.INSERT_RECORD.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      CommonUtils.addStatementExecutionLatency(
          OperationType.INSERT_RECORD, StatementType.INSERT.name(), System.nanoTime() - t1);
      SESSION_MANAGER.updateIdleTime();
      if (quota != null) {
        quota.close();
      }
    }
  }

  @Override
  public TSStatus insertTablets(TSInsertTabletsReq req) {
    long t1 = System.nanoTime();
    OperationQuota quota = null;
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }
      PathUtils.checkIsLegalSingleMeasurementListsAndUpdateInPlace(req.getMeasurementsList());

      InsertMultiTabletsStatement authorizationStatement =
          StatementGenerator.createStatementForAuthorization(req);
      if (!authorizationStatement.isEmpty()) {
        TSStatus status =
            AuthorityChecker.checkAuthority(
                authorizationStatement,
                new TreeAccessCheckContext(
                    clientSession.getUserId(),
                    clientSession.getUsername(),
                    clientSession.getClientAddress()));
        if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
          return status;
        }
      }

      // Step 1: transfer from TSInsertTabletsReq to Statement
      InsertMultiTabletsStatement statement =
          StatementGenerator.createStatement(req, authorizationStatement);
      // return success when this statement is empty because server doesn't need to execute it
      if (statement.isEmpty()) {
        return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
      }

      quota =
          DataNodeThrottleQuotaManager.getInstance()
              .checkQuota(SESSION_MANAGER.getCurrSession().getUsername(), statement);

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.INSERT_TABLETS, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.INSERT_TABLETS.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      CommonUtils.addStatementExecutionLatency(
          OperationType.INSERT_TABLETS,
          StatementType.MULTI_BATCH_INSERT.name(),
          System.nanoTime() - t1);
      SESSION_MANAGER.updateIdleTime();
      if (quota != null) {
        quota.close();
      }
    }
  }

  @Override
  public TSStatus insertTablet(TSInsertTabletReq req) {
    long t1 = System.nanoTime();
    OperationQuota quota = null;
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      // check whether measurement is legal according to syntax convention (only for tree model)
      if (!req.isWriteToTable()) {
        PathUtils.checkIsLegalSingleMeasurementsAndUpdateInPlace(req.getMeasurements());
      }

      boolean shouldCheckAuthorization =
          req.isWriteToTable()
              ? StatementGenerator.shouldCheckTableModelTabletAuthorization(req)
              : StatementGenerator.shouldCheckTabletAuthorization(req);
      InsertTabletStatement statement = StatementGenerator.createStatementForAuthorization(req);

      if (shouldCheckAuthorization) {
        if (req.isWriteToTable()) {
          String databaseName = statement.getDatabaseName().orElse(clientSession.getDatabaseName());
          if (databaseName == null) {
            throw new SemanticException(DATABASE_NOT_SPECIFIED);
          }
          statement.toLowerCaseForDevicePath();
          AuthorityChecker.getAccessControl()
              .checkCanInsertIntoTable(
                  clientSession.getUsername(),
                  new QualifiedObjectName(
                      PathUtils.unQualifyDatabaseName(databaseName), statement.getTableName()),
                  new UserEntity(
                      clientSession.getUserId(),
                      clientSession.getUsername(),
                      clientSession.getClientAddress()));
          statement.setTableModelAuthorizedBeforeDecoding(true);
        } else {
          TSStatus status =
              AuthorityChecker.checkAuthority(
                  statement,
                  new TreeAccessCheckContext(
                      clientSession.getUserId(),
                      clientSession.getUsername(),
                      clientSession.getClientAddress()));
          if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            return status;
          }
        }
      }

      // Step 1: transfer from TSInsertTabletReq to Statement
      statement = StatementGenerator.createStatement(req, statement);
      // return success when this statement is empty because server doesn't need to execute it
      if (statement.isEmpty()) {
        return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
      }

      quota =
          DataNodeThrottleQuotaManager.getInstance()
              .checkQuota(SESSION_MANAGER.getCurrSession().getUsername(), statement);

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result;
      if (statement.isWriteToTable()) {
        result =
            COORDINATOR.executeForTableModel(
                statement,
                relationSqlParser,
                clientSession,
                queryId,
                SESSION_MANAGER.getSessionInfo(clientSession),
                "",
                metadata,
                config.getConnectionTimeoutInMS());
      } else {
        result =
            COORDINATOR.executeForTreeModel(
                statement,
                queryId,
                SESSION_MANAGER.getSessionInfo(clientSession),
                "",
                partitionFetcher,
                schemaFetcher);
      }
      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.INSERT_TABLET, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.INSERT_TABLET.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      CommonUtils.addStatementExecutionLatency(
          OperationType.INSERT_TABLET, StatementType.BATCH_INSERT.name(), System.nanoTime() - t1);
      SESSION_MANAGER.updateIdleTime();
      if (quota != null) {
        quota.close();
      }
    }
  }

  @Override
  public TSStatus insertStringRecords(TSInsertStringRecordsReq req) {
    long t1 = System.nanoTime();
    OperationQuota quota = null;
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      // check whether measurement is legal according to syntax convention
      req.setMeasurementsList(
          PathUtils.checkIsLegalSingleMeasurementListsAndUpdate(req.getMeasurementsList()));

      InsertRowsStatement statement = StatementGenerator.createStatement(req);
      // return success when this statement is empty because server doesn't need to execute it
      if (statement.isEmpty()) {
        return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
      }

      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      quota =
          DataNodeThrottleQuotaManager.getInstance()
              .checkQuota(SESSION_MANAGER.getCurrSession().getUsername(), statement);

      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.INSERT_STRING_RECORDS, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.INSERT_STRING_RECORDS.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      CommonUtils.addStatementExecutionLatency(
          OperationType.INSERT_STRING_RECORDS,
          StatementType.BATCH_INSERT_ROWS.name(),
          System.nanoTime() - t1);
      SESSION_MANAGER.updateIdleTime();
      if (quota != null) {
        quota.close();
      }
    }
  }

  @Override
  public TSStatus testInsertTablet(TSInsertTabletReq req) {
    LOGGER.debug(DataNodeMiscMessages.TEST_INSERT_BATCH_RECEIVE);
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  @Override
  public TSTestInsertResp testInsert(TSTestInsertReq req) {
    try {
      IClientSession session = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(session)) {
        return new TSTestInsertResp(getNotLoggedInStatus(), 0);
      }
      TestInsertStage stage = TestInsertStage.findByValue(req.getStage());
      if (stage == null || !hasExactlyOneInsertPayload(req)) {
        return new TSTestInsertResp(
            RpcUtils.getStatus(
                TSStatusCode.ILLEGAL_PARAMETER,
                DataNodeMiscMessages
                    .MESSAGE_TEST_INSERTION_REQUIRES_A_KNOWN_STAGE_AND_EXACTLY_ONE_INSERTION_PAYLOAD_B0F3D171),
            0);
      }
      if (stage == TestInsertStage.UNTIL_RPC_PROCESSED) {
        return new TSTestInsertResp(
            RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS), req.getStage());
      }
      InsertBaseStatement statement = decodeTestInsert(req);
      if (stage == TestInsertStage.UNTIL_DECODED || statement.isEmpty()) {
        return new TSTestInsertResp(
            RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS), req.getStage());
      }
      if (!statement.isWriteToTable()) {
        TSStatus permission =
            AuthorityChecker.checkAuthority(
                statement,
                new TreeAccessCheckContext(
                    session.getUserId(), session.getUsername(), session.getClientAddress()));
        if (permission.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
          return new TSTestInsertResp(permission, 0);
        }
      }
      TSStatus status =
          COORDINATOR.testInsert(
              statement,
              stage,
              SESSION_MANAGER.requestQueryId(),
              SESSION_MANAGER.getSessionInfo(session),
              relationSqlParser,
              metadata,
              partitionFetcher,
              schemaFetcher);
      return new TSTestInsertResp(
          status,
          status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode() ? req.getStage() : 0);
    } catch (Exception e) {
      return new TSTestInsertResp(
          onQueryException(e, "testInsert", TSStatusCode.EXECUTE_STATEMENT_ERROR), 0);
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  private static boolean hasExactlyOneInsertPayload(TSTestInsertReq req) {
    int payloadCount =
        (req.isSetTablet() ? 1 : 0)
            + (req.isSetTablets() ? 1 : 0)
            + (req.isSetRecord() ? 1 : 0)
            + (req.isSetStringRecord() ? 1 : 0)
            + (req.isSetRecords() ? 1 : 0)
            + (req.isSetRecordsOfOneDevice() ? 1 : 0)
            + (req.isSetStringRecords() ? 1 : 0);
    return payloadCount == 1;
  }

  private static InsertBaseStatement decodeTestInsert(TSTestInsertReq req)
      throws MetadataException, QueryProcessException {
    if (req.isSetTablet()) {
      TSInsertTabletReq tablet = req.getTablet();
      if (!tablet.isWriteToTable()) {
        tablet.setMeasurements(
            PathUtils.checkIsLegalSingleMeasurementsAndUpdate(tablet.getMeasurements()));
      }
      return StatementGenerator.createStatement(tablet);
    }
    if (req.isSetTablets()) {
      TSInsertTabletsReq tablets = req.getTablets();
      tablets.setMeasurementsList(
          PathUtils.checkIsLegalSingleMeasurementListsAndUpdate(tablets.getMeasurementsList()));
      return StatementGenerator.createStatement(tablets);
    }
    if (req.isSetRecord()) {
      TSInsertRecordReq record = req.getRecord();
      if (!record.isIsWriteToTable()) {
        record.setMeasurements(
            PathUtils.checkIsLegalSingleMeasurementsAndUpdate(record.getMeasurements()));
      }
      return StatementGenerator.createStatement(record);
    }
    if (req.isSetStringRecord()) {
      TSInsertStringRecordReq record = req.getStringRecord();
      record.setMeasurements(
          PathUtils.checkIsLegalSingleMeasurementsAndUpdate(record.getMeasurements()));
      return StatementGenerator.createStatement(record);
    }
    if (req.isSetRecords()) {
      TSInsertRecordsReq records = req.getRecords();
      records.setMeasurementsList(
          PathUtils.checkIsLegalSingleMeasurementListsAndUpdate(records.getMeasurementsList()));
      return StatementGenerator.createStatement(records);
    }
    if (req.isSetRecordsOfOneDevice()) {
      TSInsertRecordsOfOneDeviceReq records = req.getRecordsOfOneDevice();
      records.setMeasurementsList(
          PathUtils.checkIsLegalSingleMeasurementListsAndUpdate(records.getMeasurementsList()));
      return StatementGenerator.createStatement(records);
    }
    // The caller has verified that exactly one payload is set.
    TSInsertStringRecordsReq records = req.getStringRecords();
    records.setMeasurementsList(
        PathUtils.checkIsLegalSingleMeasurementListsAndUpdate(records.getMeasurementsList()));
    return StatementGenerator.createStatement(records);
  }

  @Override
  public TSStatus testInsertTablets(TSInsertTabletsReq req) {
    LOGGER.debug(DataNodeMiscMessages.TEST_INSERT_BATCH_RECEIVE);
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  @Override
  public TSStatus testInsertRecord(TSInsertRecordReq req) {
    LOGGER.debug(DataNodeMiscMessages.TEST_INSERT_ROW_RECEIVE);
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  @Override
  public TSStatus testInsertStringRecord(TSInsertStringRecordReq req) {
    LOGGER.debug(DataNodeMiscMessages.TEST_INSERT_STRING_RECORD_RECEIVE);
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  @Override
  public TSStatus testInsertRecords(TSInsertRecordsReq req) {
    LOGGER.debug(DataNodeMiscMessages.TEST_INSERT_ROW_IN_BATCH_RECEIVE);
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  @Override
  public TSStatus testInsertRecordsOfOneDevice(TSInsertRecordsOfOneDeviceReq req) {
    LOGGER.debug(DataNodeMiscMessages.TEST_INSERT_ROWS_IN_BATCH_RECEIVE);
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  @Override
  public TSStatus testInsertStringRecords(TSInsertStringRecordsReq req) {
    LOGGER.debug(DataNodeMiscMessages.TEST_INSERT_STRING_RECORDS_RECEIVE);
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  @Override
  public TSStatus deleteData(TSDeleteDataReq req) {
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      DeleteDataStatement statement = StatementGenerator.createStatement(req);

      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.DELETE_DATA, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.DELETE_DATA.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSExecuteStatementResp executeRawDataQuery(TSRawDataQueryReq req) {
    return executeRawDataQueryInternal(req, OLD_SELECT_RESULT);
  }

  @Override
  public TSExecuteStatementResp executeLastDataQuery(TSLastDataQueryReq req) {
    return executeLastDataQueryInternal(req, OLD_SELECT_RESULT);
  }

  @Override
  public TSExecuteStatementResp executeAggregationQuery(TSAggregationQueryReq req) {
    return executeAggregationQueryInternal(req, OLD_SELECT_RESULT);
  }

  @Override
  public long requestStatementId(long sessionId) {
    return SESSION_MANAGER.requestStatementId(SESSION_MANAGER.getCurrSession());
  }

  @Override
  public TSStatus createSchemaTemplate(TSCreateSchemaTemplateReq req) {
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      req.setName(checkIdentifierAndRemoveBackQuotesIfNecessary(req.getName()));

      // Step 1: transfer from TSCreateSchemaTemplateReq to Statement
      CreateSchemaTemplateStatement statement = StatementGenerator.createStatement(req);

      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.CREATE_SCHEMA_TEMPLATE, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.CREATE_SCHEMA_TEMPLATE.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSStatus appendSchemaTemplate(TSAppendSchemaTemplateReq req) {
    return RpcUtils.getStatus(
        TSStatusCode.UNSUPPORTED_OPERATION,
        DataNodeMiscMessages.EXCEPTION_MODIFY_TEMPLATE_HAS_NOT_BEEN_SUPPORTED_976B19DE);
  }

  @Override
  public TSStatus pruneSchemaTemplate(TSPruneSchemaTemplateReq req) {
    return RpcUtils.getStatus(
        TSStatusCode.UNSUPPORTED_OPERATION,
        DataNodeMiscMessages.EXCEPTION_MODIFY_TEMPLATE_HAS_NOT_BEEN_SUPPORTED_976B19DE);
  }

  @Override
  public TSQueryTemplateResp querySchemaTemplate(TSQueryTemplateReq req) {
    TSQueryTemplateResp resp = new TSQueryTemplateResp();
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        resp.setStatus(getNotLoggedInStatus());
        return resp;
      }

      // "" and * have special meaning in implementation. Currently, we do not deal with them.
      if (!req.getName().equals("") && !req.getName().equals("*")) {
        req.setName(checkIdentifierAndRemoveBackQuotesIfNecessary(req.getName()));
      }

      Statement statement = StatementGenerator.createStatement(req);
      if (statement == null) {
        resp.setStatus(
            RpcUtils.getStatus(
                TSStatusCode.UNSUPPORTED_OPERATION,
                String.format(
                    DataNodeMiscMessages.EXCEPTION_ARG_HAS_NOT_BEEN_SUPPORTED_F90BAF99,
                    Objects.toString(TemplateQueryType.values()[req.getQueryType()].name()))));
        return resp;
      }
      switch (TemplateQueryType.values()[req.getQueryType()]) {
        case SHOW_MEASUREMENTS:
          resp.setQueryType(TemplateQueryType.SHOW_MEASUREMENTS.ordinal());
          break;
        case SHOW_TEMPLATES:
          resp.setQueryType(TemplateQueryType.SHOW_TEMPLATES.ordinal());
          break;
        case SHOW_SET_TEMPLATES:
          resp.setQueryType(TemplateQueryType.SHOW_SET_TEMPLATES.ordinal());
          break;
        case SHOW_USING_TEMPLATES:
          resp.setQueryType(TemplateQueryType.SHOW_USING_TEMPLATES.ordinal());
          break;
        default:
          break;
      }
      return executeTemplateQueryStatement(statement, req, resp);
    } catch (Exception e) {
      resp.setStatus(
          onQueryException(
              e,
              OperationType.EXECUTE_QUERY_STATEMENT.getName(),
              TSStatusCode.EXECUTE_STATEMENT_ERROR));
      return resp;
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TShowConfigurationTemplateResp showConfigurationTemplate() throws TException {
    TShowConfigurationTemplateResp resp = new TShowConfigurationTemplateResp();
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        resp.setStatus(getNotLoggedInStatus());
        return resp;
      }
      resp.setContent(ConfigurationFileUtils.readConfigurationTemplateFile());
      resp.setStatus(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS));
      return resp;
    } catch (Exception e) {
      resp.setStatus(
          onQueryException(
              e,
              OperationType.EXECUTE_QUERY_STATEMENT.getName(),
              TSStatusCode.EXECUTE_STATEMENT_ERROR));
      return resp;
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TShowConfigurationResp showConfiguration(int nodeId) throws TException {
    TShowConfigurationResp resp = new TShowConfigurationResp();
    resp.setContent("");
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        resp.setStatus(getNotLoggedInStatus());
        return resp;
      }
      if (!clientSession.getUsername().equals(AuthorityChecker.SUPER_USER)) {
        resp.setStatus(RpcUtils.getStatus(TSStatusCode.NO_PERMISSION));
        return resp;
      }

      if (IoTDBDescriptor.getInstance().getConfig().getDataNodeId() == nodeId) {
        resp.setContent(
            ConfigurationFileUtils.readConfigFileContent(
                IoTDBDescriptor.getPropsUrl(CommonConfig.SYSTEM_CONFIG_NAME)));
        resp.setStatus(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS));
        return resp;
      }

      try (ConfigNodeClient client =
          ConfigNodeClientManager.getInstance().borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
        return client.showConfiguration(nodeId);
      } catch (ClientManagerException e) {
        throw new TException(e);
      }
    } catch (Exception e) {
      resp.setStatus(
          onQueryException(
              e,
              OperationType.EXECUTE_QUERY_STATEMENT.getName(),
              TSStatusCode.EXECUTE_STATEMENT_ERROR));
      return resp;
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  private TSQueryTemplateResp executeTemplateQueryStatement(
      Statement statement, TSQueryTemplateReq req, TSQueryTemplateResp resp) {
    long startTime = System.nanoTime();
    OperationQuota quota = null;
    Long queryId = null;
    Throwable t = null;
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        resp.setStatus(status);
        return resp;
      }

      quota =
          DataNodeThrottleQuotaManager.getInstance()
              .checkQuota(SESSION_MANAGER.getCurrSession().getUsername(), statement);

      queryId = SESSION_MANAGER.requestQueryId();
      // create and cache dataset
      ExecutionResult executionResult =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              null,
              partitionFetcher,
              schemaFetcher,
              config.getQueryTimeoutThreshold(),
              true,
              statement.isDebug());

      if (executionResult.status.code != TSStatusCode.SUCCESS_STATUS.getStatusCode()
          && executionResult.status.code != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
        resp.setStatus(executionResult.status);
        return resp;
      }

      IQueryExecution queryExecution = COORDINATOR.getQueryExecution(queryId);

      try (SetThreadName threadName = new SetThreadName(executionResult.queryId.getId())) {
        List<String> result = new ArrayList<>();
        while (queryExecution.hasNextResult()) {
          Optional<TsBlock> tsBlock;
          try {
            tsBlock = queryExecution.getBatchResult();
          } catch (IoTDBException e) {
            throw new RuntimeException(DataNodeMiscMessages.FETCH_SCHEMA_FAILED, e);
          }
          if (!tsBlock.isPresent() || tsBlock.get().isEmpty()) {
            break;
          }
          Column column = tsBlock.get().getColumn(0);
          for (int i = 0; i < column.getPositionCount(); i++) {
            result.add(column.getBinary(i).getStringValue(TSFileConfig.STRING_CHARSET));
          }
        }
        resp.setMeasurements(result);
        resp.setStatus(
            RpcUtils.getStatus(
                TSStatusCode.SUCCESS_STATUS,
                DataNodeMiscMessages.EXCEPTION_EXECUTE_SUCCESSFULLY_BF983B59));
        return resp;
      }
    } catch (Exception e) {
      t = e;
      resp.setStatus(
          onQueryException(e, "\"" + statement + "\". " + OperationType.EXECUTE_STATEMENT));
      return null;
    } finally {
      if (queryId != null) {
        // The whole result is part of the response, so nobody can fetch or close the query later.
        COORDINATOR.cleanupQueryExecution(queryId, req, t);
      }
      CommonUtils.addStatementExecutionLatency(
          OperationType.EXECUTE_STATEMENT,
          statement.getType().name(),
          System.nanoTime() - startTime);
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSStatus setSchemaTemplate(TSSetSchemaTemplateReq req) throws TException {
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      req.setTemplateName(checkIdentifierAndRemoveBackQuotesIfNecessary(req.getTemplateName()));

      // Step 1: transfer from TSCreateSchemaTemplateReq to Statement
      SetSchemaTemplateStatement statement = StatementGenerator.createStatement(req);

      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IllegalPathException e) {
      return onIoTDBException(e, OperationType.EXECUTE_STATEMENT, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.EXECUTE_STATEMENT.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSStatus unsetSchemaTemplate(TSUnsetSchemaTemplateReq req) throws TException {
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      req.setTemplateName(checkIdentifierAndRemoveBackQuotesIfNecessary(req.getTemplateName()));

      // Step 1: transfer from TSCreateSchemaTemplateReq to Statement
      UnsetSchemaTemplateStatement statement = StatementGenerator.createStatement(req);

      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IllegalPathException e) {
      return onIoTDBException(e, OperationType.EXECUTE_STATEMENT, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.EXECUTE_STATEMENT.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSStatus dropSchemaTemplate(TSDropSchemaTemplateReq req) throws TException {
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      req.setTemplateName(checkIdentifierAndRemoveBackQuotesIfNecessary(req.getTemplateName()));

      // Step 1: transfer from TSCreateSchemaTemplateReq to Statement
      DropSchemaTemplateStatement statement = StatementGenerator.createStatement(req);

      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.EXECUTE_STATEMENT.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSStatus createTimeseriesUsingSchemaTemplate(TCreateTimeseriesUsingSchemaTemplateReq req)
      throws TException {
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      // Step 1: transfer to Statement
      BatchActivateTemplateStatement statement =
          StatementGenerator.createBatchActivateTemplateStatement(req.getDevicePathList());

      // permission check
      TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      // Step 2: call the coordinator
      long queryId = SESSION_MANAGER.requestQueryId();
      ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.EXECUTE_STATEMENT, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.EXECUTE_STATEMENT.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSStatus handshake(final TSyncIdentityInfo info) throws TException {
    try {
      final TSStatus status = checkLegacyPipeReceiverPermission();
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }
      return PipeDataNodeAgent.receiver()
          .legacy()
          .handshake(
              info,
              SESSION_MANAGER.getCurrSession().getClientAddress(),
              partitionFetcher,
              schemaFetcher);
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSStatus sendPipeData(final ByteBuffer buff) throws TException {
    try {
      final TSStatus status = checkLegacyPipeReceiverPermission();
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }
      return PipeDataNodeAgent.receiver()
          .legacy()
          .transportPipeData(
              buff, SESSION_MANAGER.getSessionInfoOfTreeModel(SESSION_MANAGER.getCurrSession()));
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSStatus sendFile(final TSyncTransportMetaInfo metaInfo, final ByteBuffer buff)
      throws TException {
    try {
      final TSStatus status = checkLegacyPipeReceiverPermission();
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }
      return PipeDataNodeAgent.receiver().legacy().transportFile(metaInfo, buff);
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  private TSStatus checkLegacyPipeReceiverPermission() {
    final IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
    if (!SESSION_MANAGER.checkLogin(clientSession)) {
      return getNotLoggedInStatus();
    }
    return AuthorityChecker.getTSStatus(
        AuthorityChecker.checkSystemPermission(clientSession.getUsername(), PrivilegeType.USE_PIPE),
        PrivilegeType.USE_PIPE);
  }

  @Override
  public TPipeTransferResp pipeTransfer(final TPipeTransferReq req) {
    return PipeDataNodeAgent.receiver().thrift().receive(req);
  }

  @Override
  public TPipeSubscribeResp pipeSubscribe(final TPipeSubscribeReq req) {
    try {
      final IClientSession clientSession = SESSION_MANAGER.getCurrSession();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInPipeSubscribeResp();
      }
      if (!PipeDataNodeAgent.isSubscriptionFeatureEnabled()) {
        return new TPipeSubscribeResp(
            RpcUtils.getStatus(
                TSStatusCode.UNSUPPORTED_OPERATION,
                PipeMessages
                    .MESSAGE_SUBSCRIPTION_IS_DISABLED_WHEN_DATA_REGION_CONSENSUS_PROTOCOL_IS_RATIS_194CE431),
            PipeSubscribeResponseVersion.VERSION_1.getVersion(),
            PipeSubscribeResponseType.ACK.getType());
      }

      return SubscriptionAgent.receiver().handle(req, clientSession.getUsername());
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSBackupConfigurationResp getBackupConfiguration() {
    try {
      final IClientSession clientSession = SESSION_MANAGER.getCurrSession();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return new TSBackupConfigurationResp(getNotLoggedInStatus());
      }

      return new TSBackupConfigurationResp(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS));
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  @Override
  public TSConnectionInfoResp fetchAllConnectionsInfo() {
    try {
      final IClientSession clientSession = SESSION_MANAGER.getCurrSession();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return new TSConnectionInfoResp(Collections.emptyList());
      }

      return SESSION_MANAGER.getAllConnectionInfo();
    } finally {
      SESSION_MANAGER.updateIdleTime();
    }
  }

  private TPipeSubscribeResp getNotLoggedInPipeSubscribeResp() {
    return new TPipeSubscribeResp(
        getNotLoggedInStatus(),
        PipeSubscribeResponseVersion.VERSION_1.getVersion(),
        PipeSubscribeResponseType.ACK.getType());
  }

  @Override
  public TSStatus testConnectionEmptyRPC() throws TException {
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  @Override
  public TSStatus insertStringRecord(final TSInsertStringRecordReq req) {
    final long t1 = System.nanoTime();
    OperationQuota quota = null;
    try {
      final IClientSession clientSession = SESSION_MANAGER.getCurrSessionAndUpdateIdleTime();
      if (!SESSION_MANAGER.checkLogin(clientSession)) {
        return getNotLoggedInStatus();
      }

      // check whether measurement is legal according to syntax convention
      req.setMeasurements(PathUtils.checkIsLegalSingleMeasurementsAndUpdate(req.getMeasurements()));

      final InsertRowStatement statement = StatementGenerator.createStatement(req);

      // Permission check
      final TSStatus status =
          AuthorityChecker.checkAuthority(
              statement,
              new TreeAccessCheckContext(
                  clientSession.getUserId(),
                  clientSession.getUsername(),
                  clientSession.getClientAddress()));
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return status;
      }

      quota =
          DataNodeThrottleQuotaManager.getInstance()
              .checkQuota(SESSION_MANAGER.getCurrSession().getUsername(), statement);

      // Step 2: Call the coordinator
      final long queryId = SESSION_MANAGER.requestQueryId();
      final ExecutionResult result =
          COORDINATOR.executeForTreeModel(
              statement,
              queryId,
              SESSION_MANAGER.getSessionInfo(clientSession),
              "",
              partitionFetcher,
              schemaFetcher);

      return result.status;
    } catch (IoTDBException e) {
      return onIoTDBException(e, OperationType.INSERT_STRING_RECORD, e.getErrorCode());
    } catch (Exception e) {
      return onQueryException(
          e, OperationType.INSERT_STRING_RECORD.getName(), TSStatusCode.EXECUTE_STATEMENT_ERROR);
    } finally {
      CommonUtils.addStatementExecutionLatency(
          OperationType.INSERT_STRING_RECORD, StatementType.INSERT.name(), System.nanoTime() - t1);
      SESSION_MANAGER.updateIdleTime();
      if (quota != null) {
        quota.close();
      }
    }
  }

  private TSExecuteStatementResp createResponse(DatasetHeader header, long queryId) {
    TSExecuteStatementResp resp = RpcUtils.getTSExecuteStatementResp(TSStatusCode.SUCCESS_STATUS);
    resp.setColumnNameIndexMap(header.getColumnNameIndexMap());
    // TODO deal with the sg name here
    resp.setSgColumns(new ArrayList<>());
    resp.setColumns(header.getRespColumns());
    resp.setDataTypeList(header.getRespDataTypeList());
    resp.setAliasColumns(header.getRespAliasColumns());
    resp.setIgnoreTimeStamp(header.isIgnoreTimestamp());
    resp.setColumnIndex2TsBlockColumnIndexList(header.getColumnIndex2TsBlockColumnIndexList());
    resp.setQueryId(queryId);
    if (header.getTimeZoneInSql().isPresent()) {
      resp.setTimeZoneInSql(header.getTimeZoneInSql().get().getId());
    }
    resp.setTableModel(
        SESSION_MANAGER.getCurrSessionAndUpdateIdleTime().getSqlDialect() == SqlDialect.TABLE);
    return resp;
  }

  protected TSStatus getNotLoggedInStatus() {
    return RpcUtils.getStatus(
        TSStatusCode.NOT_LOGIN, DataNodePipeMessages.LOGIN_FAILED_OR_SESSION_TIMED_OUT);
  }

  private String checkIdentifierAndRemoveBackQuotesIfNecessary(String identifier) {
    return identifier == null ? null : ASTVisitor.parseIdentifier(identifier);
  }

  @Override
  public void handleClientExit() {
    IClientSession session = SESSION_MANAGER.getCurrSession();
    if (session != null) {
      TSCloseSessionReq req = new TSCloseSessionReq();
      if (session.getUsername() != null && !session.getUsername().contains("null")) {
        AUDIT_LOGGER.log(
            new AuditLogFields(
                session.getUserId(),
                session.getUsername(),
                session.getClientAddress(),
                AuditEventType.LOGOUT,
                AuditLogOperation.CONTROL,
                true),
            () -> String.format(DataNodeMiscMessages.SESSION_CLOSING, session));
      }
      closeSession(req);
    }
    PipeDataNodeAgent.receiver().thrift().handleClientExit();
    PipeDataNodeAgent.receiver().legacy().handleClientExit();
    if (COMMON_CONFIG.getSubscriptionEnabled()
        && PipeDataNodeAgent.isSubscriptionFeatureEnabled()) {
      SubscriptionAgent.receiver().handleClientExit();
    }
  }

  /**
   * Executes tree-model Statement sub-statements in batch.
   *
   * @param statement the Statement to be executed
   * @param queryId the query ID
   * @param sessionInfo the session information
   * @param statementStr the SQL statement string
   * @param partitionFetcher the partition fetcher
   * @param schemaFetcher the schema fetcher
   * @param timeoutMs the timeout in milliseconds
   * @return the execution result
   */
  private ExecutionResult executeBatchStatement(
      final Statement statement,
      final long queryId,
      final SessionInfo sessionInfo,
      final String statementStr,
      final IPartitionFetcher partitionFetcher,
      final ISchemaFetcher schemaFetcher,
      final long timeoutMs,
      final boolean userQuery) {

    ExecutionResult result = null;
    final List<? extends Statement> subStatements = statement.getSubStatements();
    final int totalSubStatements = subStatements.size();
    boolean debug = statement.isDebug();

    LOGGER.info(DataNodeMiscMessages.START_BATCH_EXECUTING_TREE, totalSubStatements, queryId);

    for (int i = 0; i < totalSubStatements; i++) {
      final Statement subStatement = subStatements.get(i);

      LOGGER.info(
          DataNodeMiscMessages.EXECUTING_SUB_STATEMENT_TREE, i + 1, totalSubStatements, queryId);

      result =
          COORDINATOR.executeForTreeModel(
              subStatement,
              queryId,
              sessionInfo,
              statementStr,
              partitionFetcher,
              schemaFetcher,
              timeoutMs,
              userQuery,
              debug);

      // Exit early if any sub-statement execution fails
      if (result != null
          && result.status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        final int completed = i + 1;
        final int remaining = totalSubStatements - completed;
        final double percentage = (completed * 100.0) / totalSubStatements;
        LOGGER.warn(
            DataNodeMiscMessages.FAILED_EXECUTE_SUB_STATEMENT_TREE,
            i + 1,
            totalSubStatements,
            queryId,
            completed,
            remaining,
            String.format("%.2f", percentage),
            result.status.getMessage());
        break;
      }

      LOGGER.info(
          DataNodeMiscMessages.SUCCESSFULLY_EXECUTED_SUB_STATEMENT_TREE,
          i + 1,
          totalSubStatements,
          queryId);
    }

    if (result == null) {
      throw new IllegalStateException();
    }
    if (result.status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      LOGGER.info(DataNodeMiscMessages.COMPLETED_BATCH_EXECUTING_TREE, totalSubStatements, queryId);
    }

    return result;
  }

  /**
   * Executes table-model Statement sub-statements in batch.
   *
   * @param statement the Statement to be executed
   * @param relationSqlParser the relational SQL parser
   * @param clientSession the client session
   * @param queryId the query ID
   * @param sessionInfo the session information
   * @param statementStr the SQL statement string
   * @param metadata the metadata
   * @param timeoutMs the timeout in milliseconds
   * @return the execution result
   */
  private ExecutionResult executeBatchTableStatement(
      final org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement statement,
      final SqlParser relationSqlParser,
      final IClientSession clientSession,
      final long queryId,
      final SessionInfo sessionInfo,
      final String statementStr,
      final Metadata metadata,
      final long timeoutMs,
      final boolean userQuery) {

    ExecutionResult result = null;
    List<? extends org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement>
        subStatements = statement.getSubStatements();
    int totalSubStatements = subStatements.size();
    LOGGER.info(DataNodeMiscMessages.START_BATCH_EXECUTING_TABLE, totalSubStatements, queryId);

    for (int i = 0; i < totalSubStatements; i++) {
      final org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement subStatement =
          subStatements.get(i);

      LOGGER.info(
          DataNodeMiscMessages.EXECUTING_SUB_STATEMENT_TABLE, i + 1, totalSubStatements, queryId);

      result =
          COORDINATOR.executeForTableModel(
              subStatement,
              relationSqlParser,
              clientSession,
              queryId,
              sessionInfo,
              statementStr,
              metadata,
              timeoutMs,
              userQuery,
              statement.isDebug());

      // Exit early if any sub-statement execution fails
      if (result != null
          && result.status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        final int completed = i + 1;
        final int remaining = totalSubStatements - completed;
        final double percentage = (completed * 100.0) / totalSubStatements;
        LOGGER.warn(
            DataNodeMiscMessages.FAILED_EXECUTE_SUB_STATEMENT_TABLE,
            i + 1,
            totalSubStatements,
            queryId,
            completed,
            remaining,
            String.format("%.2f", percentage),
            result.status.getMessage());
        break;
      }

      LOGGER.info(
          DataNodeMiscMessages.SUCCESSFULLY_EXECUTED_SUB_STATEMENT_TABLE,
          i + 1,
          totalSubStatements,
          queryId);
    }

    if (result == null) {
      throw new IllegalStateException();
    }
    if (result.status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      LOGGER.info(
          DataNodeMiscMessages.COMPLETED_BATCH_EXECUTING_TABLE, totalSubStatements, queryId);
    }

    return result;
  }
}
