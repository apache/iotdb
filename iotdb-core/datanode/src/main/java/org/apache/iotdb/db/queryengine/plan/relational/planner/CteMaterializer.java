/*
 *
 *  * Licensed to the Apache Software Foundation (ASF) under one
 *  * or more contributor license agreements.  See the NOTICE file
 *  * distributed with this work for additional information
 *  * regarding copyright ownership.  The ASF licenses this file
 *  * to you under the Apache License, Version 2.0 (the
 *  * "License"); you may not use this file except in compliance
 *  * with the License.  You may obtain a copy of the License at
 *  *
 *  *     http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  * Unless required by applicable law or agreed to in writing,
 *  * software distributed under the License is distributed on an
 *  * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  * KIND, either express or implied.  See the License for the
 *  * specific language governing permissions and limitations
 *  * under the License.
 *
 */

package org.apache.iotdb.db.queryengine.plan.relational.planner;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.sync.SyncDataNodeInternalServiceClient;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ColumnSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.TableSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Identifier;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Query;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Table;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.With;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.WithQuery;
import org.apache.iotdb.commons.queryengine.utils.cte.CteDataStore;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.db.exception.mpp.FragmentInstanceFetchException;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeader;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.execution.ExecutionResult;
import org.apache.iotdb.db.queryengine.plan.execution.QueryExecution;
import org.apache.iotdb.db.queryengine.plan.planner.LocalExecutionPlanner;
import org.apache.iotdb.db.queryengine.plan.planner.plan.DistributedQueryPlan;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.Analysis;
import org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser;
import org.apache.iotdb.db.queryengine.statistics.FragmentInstanceStatisticsDrawer;
import org.apache.iotdb.db.queryengine.statistics.QueryStatisticsFetcher;
import org.apache.iotdb.db.queryengine.statistics.StatisticLine;
import org.apache.iotdb.mpp.rpc.thrift.TFetchFragmentInstanceStatisticsResp;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.type.TypeFactory;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class CteMaterializer {
  private static final Logger LOGGER = LoggerFactory.getLogger(CteMaterializer.class);

  private static final Coordinator coordinator = Coordinator.getInstance();
  private static final SessionManager sessionManager = SessionManager.getInstance();

  public void materializeCTE(Analysis analysis, MPPQueryContext context) {
    analysis
        .getNamedQueries()
        .forEach(
            (tableRef, query) -> {
              Table table = tableRef.getNode();
              if (query.isMaterialized()) {
                if (!query.isExecuted()) {
                  CteDataStore dataStore =
                      fetchCteQueryResult(context, table, query, analysis.getWith());
                  query.setExecuted(true);
                  if (dataStore == null) {
                    // CTE query execution failed. Use inline instead of materialization
                    // in the outer query
                    query.setCteDataStore(null);
                    return;
                  }
                  query.setCteDataStore(dataStore);
                }
                context.addCteQuery(table, query);
              }
            });
  }

  public CteDataStore fetchCteQueryResult(
      MPPQueryContext context, Table table, Query query, With with) {
    final long queryId = sessionManager.requestQueryId();
    Throwable t = null;
    CteDataStore cteDataStore = null;
    long startTime = System.nanoTime();
    try {
      Query q = query;
      if (with != null) {
        List<Identifier> tables = context.getTables(query);
        List<WithQuery> withQueries =
            with.getQueries().stream()
                .filter(
                    x ->
                        tables.contains(x.getName())
                            && !x.getQuery().isMaterialized()
                            && !x.getQuery().isDone())
                .collect(Collectors.toList());

        if (!withQueries.isEmpty()) {
          With w = new With(with.getLocation().orElse(null), with.isRecursive(), withQueries);
          q =
              new Query(
                  Optional.of(w),
                  query.getQueryBody(),
                  query.getFill(),
                  query.getOrderBy(),
                  query.getOffset(),
                  query.getLimit(),
                  query.getTz());
        }
      }
      final ExecutionResult executionResult =
          coordinator.executeForTableModel(
              q,
              new SqlParser(),
              sessionManager.getCurrSession(),
              queryId,
              sessionManager.getSessionInfoOfTableModel(sessionManager.getCurrSession()),
              String.format(
                  DataNodeQueryMessages.EXCEPTION_MATERIALIZE_QUERY_FOR_CTE_ARG_2D975E4F,
                  table.getName()),
              LocalExecutionPlanner.getInstance().metadata,
              context.getCteQueries(),
              context.getPivotInputStores(),
              context.getExplainType(),
              context.getExplainOutputFormat(),
              context.getTimeOut(),
              false,
              context.isDebug(),
              context.isVerbose());
      if (executionResult.status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        return null;
      }
      // query execution
      QueryExecution execution = (QueryExecution) coordinator.getQueryExecution(queryId);

      // get table schema
      DatasetHeader datasetHeader = coordinator.getQueryExecution(queryId).getDatasetHeader();
      TableSchema tableSchema = getTableSchema(datasetHeader, table.getName().toString());

      cteDataStore =
          new CteDataStore(tableSchema, datasetHeader.getColumnIndex2TsBlockColumnIndexList());
      while (execution.hasNextResult()) {
        final Optional<TsBlock> tsBlock;
        try {
          tsBlock = execution.getBatchResult();
        } catch (final IoTDBException e) {
          LOGGER.warn(DataNodeQueryMessages.FAIL_TO_MATERIALIZE_CTE_BECAUSE, e.getMessage());
          return null;
        }
        if (!tsBlock.isPresent() || tsBlock.get().isEmpty()) {
          continue;
        }
        context.reserveMemoryForFrontEnd(tsBlock.get().getRetainedSizeInBytes());
        if (!cteDataStore.addTsBlock(tsBlock.get())) {
          LOGGER.warn(
              DataNodeQueryMessages
                  .FAIL_TO_MATERIALIZE_CTE_BECAUSE_THE_DATA_SIZE_EXCEEDED_MEMORY_OR_THE_ROW_COUNT_THRESHOLD);
          if (context.isExplainAnalyze()) {
            handleCteExplainAnalyzeResults(
                context,
                queryId,
                table,
                DataNodeQueryMessages
                    .EXCEPTION_FAILED_TO_MATERIALIZE_CTE_THE_MAIN_QUERY_FALLS_BACK_TO_INLINE_MODE_F03A778C);
          }
          context.releaseMemoryReservedForFrontEnd(cteDataStore.ramBytesUsed());
          cteDataStore.clear();
          return null;
        }
      }

      if (context.isExplainAnalyze()) {
        handleCteExplainAnalyzeResults(context, queryId, table, null);
      } else if (context.isExplain()) {
        handleCteExplainResults(context, queryId, table);
      }

      return cteDataStore;
    } catch (final Throwable throwable) {
      if (cteDataStore != null) {
        context.releaseMemoryReservedForFrontEnd(cteDataStore.ramBytesUsed());
        cteDataStore.clear();
      }
      t = throwable;
    } finally {
      long cost = System.nanoTime() - startTime;
      context.addCteMaterializationCost(table, cost);
      coordinator.cleanupQueryExecution(queryId, (org.apache.thrift.TBase<?, ?>) null, t);
    }
    return null;
  }

  static TableSchema getTableSchema(DatasetHeader datasetHeader, String cteName) {
    final List<String> columnNames = datasetHeader.getRespColumns();
    final List<TSDataType> columnDataTypes = datasetHeader.getRespDataTypes();
    if (columnNames.size() != columnDataTypes.size()) {
      throw new IoTDBRuntimeException(
          DataNodeQueryMessages
              .QUERY_EXCEPTION_SIZE_OF_COLUMN_NAMES_AND_COLUMN_DATA_TYPES_DO_NOT_MATCH_9333D273,
          TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());
    }

    List<Integer> columnIndex2TsBlockColumnIndexList =
        datasetHeader.getColumnIndex2TsBlockColumnIndexList();
    if (columnIndex2TsBlockColumnIndexList == null) {
      columnIndex2TsBlockColumnIndexList =
          IntStream.range(0, columnNames.size()).boxed().collect(Collectors.toList());
    }

    // Get original column indices in the TsBlock
    List<Integer> tsBlockColumnIndices =
        adjustColumnIndexMapping(columnIndex2TsBlockColumnIndexList);

    // build column schema list of cte table based on sorted original indices
    final List<ColumnSchema> columnSchemaList =
        tsBlockColumnIndices.stream()
            .map(
                index ->
                    new ColumnSchema(
                        columnNames.get(index),
                        TypeFactory.getType(columnDataTypes.get(index)),
                        false,
                        TsTableColumnCategory.FIELD))
            .collect(Collectors.toList());
    return new TableSchema(cteName, columnSchemaList);
  }

  /**
   * Adjust column index mapping by sorting and preserving original indices. For example, if input
   * is {0, 3, 1, 2}, the output will be {0, 2, 3, 1}. This method doesn't modify the original list.
   *
   * @param originalIndexList original column index list
   * @return adjusted column index list with sorted values preserving original positions
   */
  private static List<Integer> adjustColumnIndexMapping(List<Integer> originalIndexList) {
    if (originalIndexList == null || originalIndexList.isEmpty()) {
      return originalIndexList;
    }

    boolean isSequential = true;
    for (int i = 0; i < originalIndexList.size(); i++) {
      if (originalIndexList.get(i) != i) {
        isSequential = false;
        break;
      }
    }
    if (isSequential) {
      return originalIndexList;
    }

    // Create LinkedHashMap to maintain value-position mapping
    Map<Integer, Integer> valueToPositionMap = new LinkedHashMap<>();
    IntStream.range(0, originalIndexList.size())
        .forEach(i -> valueToPositionMap.put(originalIndexList.get(i), i));

    // Sort by key (value) and collect positions in sorted order
    return valueToPositionMap.entrySet().stream()
        .sorted(Map.Entry.comparingByKey())
        .map(Map.Entry::getValue)
        .collect(Collectors.toList());
  }

  private List<String> getCteExplainAnalyzeLines(
      FragmentInstanceStatisticsDrawer fragmentInstanceStatisticsDrawer,
      List<FragmentInstance> instances,
      boolean verbose)
      throws FragmentInstanceFetchException {
    if (instances == null || instances.isEmpty()) {
      return ImmutableList.of();
    }

    IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> clientManager =
        coordinator.getInternalServiceClientManager();
    Map<FragmentInstanceId, TFetchFragmentInstanceStatisticsResp> allStatistics =
        QueryStatisticsFetcher.fetchAllStatistics(instances, clientManager);
    List<StatisticLine> statisticLines =
        fragmentInstanceStatisticsDrawer.renderFragmentInstances(instances, allStatistics, verbose);
    return statisticLines.stream().map(StatisticLine::getValue).collect(Collectors.toList());
  }

  private void handleCteExplainAnalyzeResults(
      MPPQueryContext context, long queryId, Table table, String warnMessage) {
    QueryExecution execution = (QueryExecution) coordinator.getQueryExecution(queryId);
    DistributedQueryPlan distributedQueryPlan = execution.getDistributedPlan();
    if (distributedQueryPlan == null) {
      context.addCteExplainResult(table, new Pair<>(0, ImmutableList.of()));
      return;
    }

    MPPQueryContext cteContext = execution.getContext();
    FragmentInstanceStatisticsDrawer fragmentInstanceStatisticsDrawer =
        new FragmentInstanceStatisticsDrawer();
    fragmentInstanceStatisticsDrawer.renderPlanStatistics(cteContext);
    fragmentInstanceStatisticsDrawer.renderDispatchCost(cteContext);

    try {
      List<String> lines =
          getCteExplainAnalyzeLines(
              fragmentInstanceStatisticsDrawer,
              distributedQueryPlan.getInstances(),
              context.isVerbose());
      int maxLineLength = fragmentInstanceStatisticsDrawer.getMaxLineLength();
      if (warnMessage != null) {
        lines.add(warnMessage);
        maxLineLength = Math.max(maxLineLength, warnMessage.length());
      }
      context.addCteExplainResult(table, new Pair<>(maxLineLength, lines));
    } catch (FragmentInstanceFetchException e) {
      throw new IoTDBRuntimeException(
          DataNodeQueryMessages
              .QUERY_EXCEPTION_FAILED_TO_FETCH_FRAGMENT_INSTANCE_STATISTICS_45176795,
          TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());
    }
  }

  private void handleCteExplainResults(MPPQueryContext context, long queryId, Table table) {
    QueryExecution execution = (QueryExecution) coordinator.getQueryExecution(queryId);
    DistributedQueryPlan distributedQueryPlan = execution.getDistributedPlan();
    if (distributedQueryPlan == null) {
      context.addCteExplainResult(table, new Pair<>(0, ImmutableList.of()));
      return;
    }

    List<String> lines = distributedQueryPlan.getPlanText();
    context.addCteExplainResult(table, new Pair<>(-1, lines));
  }

  private static class CteMaterializerHolder {
    private static CteMaterializer INSTANCE = new CteMaterializer();

    private CteMaterializerHolder() {
      // Empty constructor
    }
  }

  public static CteMaterializer getInstance() {
    return CteMaterializerHolder.INSTANCE;
  }

  public static void setInstance(CteMaterializer instance) {
    CteMaterializerHolder.INSTANCE = instance;
  }
}
