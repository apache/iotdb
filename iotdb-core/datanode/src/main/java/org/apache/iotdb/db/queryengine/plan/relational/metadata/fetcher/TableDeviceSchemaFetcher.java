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

package org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher;

import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.QueryTimeoutException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.VariantColumnSummary;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.VariantColumnSummaryCollector;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LogicalExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Row;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement;
import org.apache.iotdb.commons.schema.column.ColumnHeader;
import org.apache.iotdb.commons.schema.filter.SchemaFilter;
import org.apache.iotdb.commons.schema.filter.impl.singlechild.TagFilter;
import org.apache.iotdb.commons.schema.filter.impl.values.PreciseFilter;
import org.apache.iotdb.commons.schema.table.TreeViewSchema;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnSchema;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.execution.ExecutionResult;
import org.apache.iotdb.db.queryengine.plan.execution.IQueryExecution;
import org.apache.iotdb.db.queryengine.plan.planner.LocalExecutionPlanner;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.predicate.schema.ConvertSchemaPredicateToFilterVisitor;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.AlignedDeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.DeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.NonAlignedDeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.VariantAlignedDeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.DeviceSchemaRequestCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.IDeviceSchema;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TreeDeviceNormalSchema;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.AbstractDeviceEntryMaterializer;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryDataSet;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryDataSetResult;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryMaterializer;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntrySortedMaterializer;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.AbstractTraverseDevice;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.FetchDevice;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowDevice;
import org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser;
import org.apache.iotdb.db.queryengine.plan.scheduler.AsyncSendPlanNodeHandler;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.db.schemaengine.table.DataNodeTreeViewSchemaUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

public class TableDeviceSchemaFetcher {

  private static final IoTDBConfig CONFIG = IoTDBDescriptor.getInstance().getConfig();

  private final SqlParser relationSqlParser = new SqlParser();

  private final Coordinator coordinator = Coordinator.getInstance();

  private final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();

  private final DeviceSchemaRequestCache requestCache = DeviceSchemaRequestCache.getInstance();

  private final TableDeviceCacheAttributeGuard attributeGuard =
      new TableDeviceCacheAttributeGuard();

  private TableDeviceSchemaFetcher() {
    // do nothing
  }

  private static class TableDeviceSchemaFetcherHolder {
    private static final TableDeviceSchemaFetcher INSTANCE = new TableDeviceSchemaFetcher();
  }

  public static TableDeviceSchemaFetcher getInstance() {
    return TableDeviceSchemaFetcherHolder.INSTANCE;
  }

  public TableDeviceCacheAttributeGuard getAttributeGuard() {
    return attributeGuard;
  }

  Map<IDeviceID, Pair<Map<String, Binary>, Map<String, TSDataType>>>
      fetchMissingDeviceSchemaForDataInsertion(
          final FetchDevice statement, final MPPQueryContext context) {
    DeviceSchemaRequestCache.FetchMissingDeviceSchema schema =
        requestCache.getOrCreatePendingRequest(statement);

    final long queryId = SessionManager.getInstance().requestQueryId();
    schema.waitForQuery(queryId);
    if (schema.getResult() != null) {
      return schema.getResult();
    }
    Throwable t = null;

    final String database = statement.getDatabase();
    final String table = statement.getTableName();
    final TsTable tableInstance = DataNodeTableCache.getInstance().getTable(database, table);

    // For the correctness of attribute remote update
    final Set<Long> queryIdSet = attributeGuard.addFetchQueryId(queryId);
    try {
      final ExecutionResult executionResult =
          coordinator.executeForTableModel(
              statement,
              relationSqlParser,
              SessionManager.getInstance().getCurrSession(),
              queryId,
              context == null
                  ? SessionManager.getInstance()
                      .getSessionInfoOfTableModel(SessionManager.getInstance().getCurrSession())
                  : context.getSession(),
              DataNodeQueryMessages.MESSAGE_FETCH_DEVICE_FOR_INSERT_E0AF591F,
              LocalExecutionPlanner.getInstance().metadata,
              // Never timeout for insert
              Long.MAX_VALUE,
              false,
              false);

      if (executionResult.status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        throw new IoTDBRuntimeException(
            executionResult.status.getMessage(), executionResult.status.getCode());
      }

      IQueryExecution queryExecution = coordinator.getQueryExecution(queryId);

      if (queryExecution != null) {
        final List<ColumnHeader> columnHeaderList =
            queryExecution.getDatasetHeader().getColumnHeaders();
        final int tagLength =
            DataNodeTableCache.getInstance().getTable(database, table).getTagNum();
        final Map<IDeviceID, Pair<Map<String, Binary>, Map<String, TSDataType>>>
            fetchedDeviceSchema = new HashMap<>();

        while (queryExecution.hasNextResult()) {
          final Optional<TsBlock> tsBlock;
          try {
            tsBlock = queryExecution.getBatchResult();
          } catch (final IoTDBException e) {
            t = e;
            throw AsyncSendPlanNodeHandler.needRetry(e)
                ? new IoTDBRuntimeException(
                    e.getCause(), TSStatusCode.SYNC_CONNECTION_ERROR.getStatusCode())
                : new IoTDBRuntimeException(
                    String.format(
                        DataNodeQueryMessages
                            .QUERY_EXCEPTION_FETCH_TABLE_DEVICE_SCHEMA_FAILED_BECAUSE_S_20B7D6C2,
                        e.getMessage()),
                    e.getErrorCode(),
                    e.isUserException());
          }
          if (!tsBlock.isPresent() || tsBlock.get().isEmpty()) {
            break;
          }
          final Column[] columns = tsBlock.get().getValueColumns();
          for (int i = 0; i < tsBlock.get().getPositionCount(); i++) {
            final String[] nodes = new String[tagLength + 1];
            final Map<String, Binary> attributeMap = new HashMap<>();
            final Map<String, TSDataType> variantColumnTypes = new HashMap<>();
            constructNodesArrayAndAttributeMap(
                attributeMap,
                nodes,
                table,
                columnHeaderList,
                columns,
                tableInstance,
                i,
                variantColumnTypes);

            final IDeviceID deviceID = IDeviceID.Factory.DEFAULT_FACTORY.create(nodes);
            updateVariantColumnCache(database, deviceID, tableInstance, variantColumnTypes);
            fetchedDeviceSchema.put(deviceID, new Pair<>(attributeMap, variantColumnTypes));
          }
        }

        schema.setResult(fetchedDeviceSchema);
        fetchedDeviceSchema.forEach(
            (key, value) -> cache.putAttributes(database, key, value.getLeft()));

        return fetchedDeviceSchema;
      } else {
        throw new IoTDBRuntimeException(
            String.format(
                DataNodeQueryMessages.QUERY_EXECUTION_MISSING, executionResult.queryId.getId()),
            TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());
      }

    } catch (final Throwable throwable) {
      t = throwable;
      throw throwable;
    } finally {
      schema.notifyFetchDone();
      requestCache.removeCompletedRequest(statement);
      queryIdSet.remove(queryId);
      attributeGuard.tryUpdateCache();
      coordinator.cleanupQueryExecution(queryId, (org.apache.thrift.TBase<?, ?>) null, t);
    }
  }

  public Map<String, List<DeviceEntry>> fetchDeviceSchemaForDataQuery(
      final String database,
      final String table,
      final List<Expression> expressionList,
      final List<String> attributeColumns,
      final MPPQueryContext queryContext) {
    final Map<String, List<DeviceEntry>> deviceEntryMap = new HashMap<>();
    final TsTable tableInstance = DataNodeTableCache.getInstance().getTable(database, table);
    final DeviceEntryFetchContext fetchContext = new DeviceEntryFetchContext(queryContext, null);
    if (!TreeViewSchema.isTreeViewTable(tableInstance)) {
      deviceEntryMap.put(database, new ArrayList<>());
    }

    final Statement statement =
        prepareDeviceQuery(
            database,
            tableInstance,
            expressionList,
            deviceEntryMap,
            attributeColumns,
            fetchContext);
    if (statement != null) {
      fetchMissingDeviceSchemaForQuery(
          database, tableInstance, attributeColumns, statement, deviceEntryMap, fetchContext);
    }

    // TODO table metadata:  implement deduplicate during schemaRegion execution
    // TODO table metadata:  need further process on input predicates and transform them into
    // disjoint sets
    return fetchContext.mayContainDuplicateDevice()
        ? deviceEntryMap.entrySet().stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey,
                    entry -> new ArrayList<>(new LinkedHashSet<>(entry.getValue()))))
        : deviceEntryMap;
  }

  public DeviceEntryDataSetResult fetchDeviceSchemaForDataQueryAsDataSet(
      final String database,
      final String table,
      final List<Expression> expressionList,
      final List<String> attributeColumns,
      final List<String> variantColumns,
      final MPPQueryContext queryContext,
      final PlanNodeId planNodeId) {
    final TsTable tableInstance = DataNodeTableCache.getInstance().getTable(database, table);
    final DeviceEntryFetchContext fetchContext =
        new DeviceEntryFetchContext(queryContext, planNodeId);
    if (!variantColumns.isEmpty()) {
      fetchContext.setVariantColumnSummaryCollector(
          new VariantColumnSummaryCollector(variantColumns));
    }
    fetchContext.setVariantColumns(
        variantColumns,
        resolveVariantColumnIndices(
            variantColumns,
            tableInstance.getAttributeAndVariantColumnInfo().variantColumnIndexMap,
            columnName ->
                new SemanticException(
                    DataNodeQueryMessages
                        .EXCEPTION_THE_TABLE_SCHEMA_HAS_CHANGED_PLEASE_RETRY_LATER_265CE324)));
    final Map<String, List<DeviceEntry>> deviceEntryMap = new HashMap<>();
    if (!TreeViewSchema.isTreeViewTable(tableInstance)) {
      deviceEntryMap.put(database, new ArrayList<>());
    }
    Throwable failure = null;
    try {
      final Statement statement =
          prepareDeviceQuery(
              database,
              tableInstance,
              expressionList,
              deviceEntryMap,
              attributeColumns,
              fetchContext);
      final AbstractDeviceEntryMaterializer materializer = fetchContext.getMaterializer();
      if (statement != null) {
        fetchMissingDeviceSchemaForQuery(
            database, tableInstance, attributeColumns, statement, deviceEntryMap, fetchContext);
      }
      if (deviceEntryMap.size() > 1) {
        throw new SemanticException(
            DataNodeQueryMessages.TREE_DEVICE_VIEW_WITH_MULTIPLE_DATABASES
                + deviceEntryMap.keySet()
                + DataNodeQueryMessages.IS_UNSUPPORTED_YET);
      }

      DeviceEntryDataSet dataSet;
      dataSet = materializer.finish();

      // The superType fold ran while devices were produced: each produced device carrying variant
      // column types was fed in appendToMaterializer. A column with no contributing device freezes
      // to a null superType, which the VariantTypeRefiner rejects when the column is used as a key
      // or typed function argument.
      final VariantColumnSummaryCollector variantSummaryCollector =
          fetchContext.getVariantColumnSummaryCollector();
      final List<VariantColumnSummary> variantColumnSummaries =
          variantSummaryCollector == null ? List.of() : variantSummaryCollector.finish();

      return new DeviceEntryDataSetResult(
          deviceEntryMap.isEmpty() ? null : deviceEntryMap.keySet().iterator().next(),
          dataSet,
          fetchContext.containsNonAlignedDevice(),
          variantColumnSummaries);
    } catch (IOException e) {
      failure = e;
      throw new UncheckedIOException(e);
    } catch (Exception e) {
      failure = e;
      throw e;
    } finally {
      final AbstractDeviceEntryMaterializer materializer = fetchContext.getMaterializer();
      if (materializer != null) {
        try {
          materializer.close();
        } catch (IOException e) {
          if (failure != null) {
            failure.addSuppressed(e);
          } else {
            throw new UncheckedIOException(e);
          }
        }
      }
    }
  }

  // Collect local hits first. A null statement means that no remote schema read is needed.
  Statement prepareDeviceQuery(
      String database,
      TsTable table,
      List<Expression> predicates,
      Map<String, List<DeviceEntry>> entries,
      List<String> attributes,
      DeviceEntryFetchContext context) {
    if (!TreeViewSchema.isTreeViewTable(table)) {
      SchemaPredicateUtil.ExactTagTuple tags = null;
      for (Expression predicate : predicates) {
        Set<IDeviceID> ids;
        if (predicate instanceof InPredicate in && in.getValue() instanceof Row) {
          ids = SchemaPredicateUtil.getTupleDeviceIds(in, table);
        } else if (predicate instanceof LogicalExpression logical
            && logical.getOperator() == LogicalExpression.Operator.OR) {
          if (tags == null) {
            tags = new SchemaPredicateUtil.ExactTagTuple(table, predicates);
          }
          ids = tags.getDeviceIds(logical);
        } else {
          continue;
        }
        if (!ids.isEmpty()
            && prepareTupleFilter(table, predicates, predicate, attributes, context)) {
          return lookupTupleDevices(
              database, table, ids, entries.get(database), attributes, context);
        }
      }
    }
    ShowDevice statement = new ShowDevice(database, table.getTableName());
    return parseFilter4TraverseDevice(
            table, predicates, statement, entries, attributes, context, false)
        ? statement
        : null;
  }

  private static boolean prepareTupleFilter(
      TsTable table,
      List<Expression> predicates,
      Expression tuple,
      List<String> attributes,
      DeviceEntryFetchContext context) {
    if (predicates.size() == 1) {
      return true;
    }
    List<Expression> remaining = new ArrayList<>(predicates);
    remaining.remove(tuple);
    Expression predicate = SchemaPredicateUtil.compactTagFuzzyPredicate(remaining);
    if (!SchemaPredicateUtil.canFilterDevice(predicate, table, attributes)) {
      return false;
    }
    // Exact OR lookups replace SchemaRegion evaluation of attribute ranges.
    Predicate<AlignedDeviceEntry> filter =
        createCacheFilter(table, predicate, attributes, tuple instanceof LogicalExpression);
    if (filter == null) {
      return false;
    }
    context.setTupleResidualFilter(filter);
    return true;
  }

  // Return null when only SchemaRegion can evaluate the filter.
  private static Predicate<AlignedDeviceEntry> createCacheFilter(
      TsTable table,
      Expression predicate,
      List<String> attributes,
      boolean compareAttributesAsBinary) {
    if (predicate == null) {
      return entry -> true;
    }
    SchemaFilter filter =
        predicate.accept(
            new ConvertSchemaPredicateToFilterVisitor(),
            new ConvertSchemaPredicateToFilterVisitor.Context(table));
    if (filter == null || TreeViewSchema.isTreeViewTable(table)) {
      return null;
    }
    DeviceInCacheFilterVisitor visitor =
        new DeviceInCacheFilterVisitor(attributes, compareAttributesAsBinary);
    return entry -> Boolean.TRUE.equals(visitor.process(filter, entry));
  }

  private FetchDevice lookupTupleDevices(
      String database,
      TsTable table,
      Set<IDeviceID> ids,
      List<DeviceEntry> entries,
      List<String> attributes,
      DeviceEntryFetchContext context) {
    if (context.getPlanNodeId() != null) {
      context.setMaterializer(
          createDataSetMaterializer(context.getQueryContext(), context.getPlanNodeId(), false));
    }
    List<Object[]> missing = new ArrayList<>();
    for (IDeviceID id : ids) {
      if (!tryGetTableDeviceInCache(
          entries,
          database,
          table,
          id,
          context.getTupleResidualFilter(),
          attributes,
          null,
          false,
          context)) {
        // FetchDevice takes the TAG segments without the table name.
        missing.add(Arrays.copyOfRange(id.getSegments(), 1, id.segmentNum()));
      }
    }
    return missing.isEmpty() ? null : new FetchDevice(database, table.getTableName(), missing);
  }

  private AbstractDeviceEntryMaterializer createDataSetMaterializer(
      MPPQueryContext queryContext, PlanNodeId planNodeId, boolean distinct) {
    long batchSize =
        IoTDBDescriptor.getInstance().getMemoryConfig().getTableQueryDeviceEntryBatchSizeInBytes();
    if (distinct) {
      return new DeviceEntrySortedMaterializer(
          queryContext.getQueryId().getId(),
          planNodeId,
          batchSize,
          DeviceEntry::compareDeviceId,
          true,
          true,
          queryContext);
    }
    return new DeviceEntryMaterializer(
        queryContext.getQueryId().getId(), planNodeId, batchSize, true, queryContext);
  }

  // Used by show/count device and update device.
  // Update / Delete device will not access cache
  public boolean parseFilter4TraverseDevice(
      final TsTable tableInstance,
      final List<Expression> expressionList,
      final AbstractTraverseDevice statement,
      final Map<String, List<DeviceEntry>> deviceEntryMap,
      final List<String> attributeColumns,
      final DeviceEntryFetchContext fetchContext,
      final boolean isDirectDeviceQuery) {
    final MPPQueryContext queryContext = fetchContext.getQueryContext();
    final Pair<List<Expression>, List<Expression>> separatedExpression =
        SchemaPredicateUtil.separateTagDeterminedPredicate(
            expressionList, tableInstance, queryContext, isDirectDeviceQuery);
    final List<Expression> tagDeterminedPredicateList = separatedExpression.left; // and-concat
    final List<Expression> tagFuzzyPredicateList = separatedExpression.right; // and-concat

    final Expression compactedTagFuzzyPredicate =
        SchemaPredicateUtil.compactTagFuzzyPredicate(tagFuzzyPredicateList);

    // Each element represents one batch of possible devices
    // expressions inner each element are and-concat representing conditions of different column
    final AtomicBoolean mayContainDuplicateDevice = new AtomicBoolean(false);
    final List<Map<Integer, List<SchemaFilter>>> index2FilterMapList =
        SchemaPredicateUtil.convertTagPredicateToOrConcatList(
            tagDeterminedPredicateList, tableInstance, mayContainDuplicateDevice);
    fetchContext.setMayContainDuplicateDevice(mayContainDuplicateDevice.get());

    if (fetchContext.getPlanNodeId() != null) {
      fetchContext.setMaterializer(
          createDataSetMaterializer(
              queryContext,
              fetchContext.getPlanNodeId(),
              fetchContext.mayContainDuplicateDevice()));
    }

    // If a predicate branch contains comparisons for all tag columns and can use SchemaCache, we
    // store its index.
    final List<Integer> tagSingleMatchIndexList =
        SchemaPredicateUtil.extractTagSingleMatchExpressionCases(
            index2FilterMapList, tableInstance);
    // Store branches that miss the cache in tagSingleMatchPredicateNotInCache
    final List<Integer> tagSingleMatchPredicateNotInCache = new ArrayList<>();

    final boolean isExactDeviceQuery = tagSingleMatchIndexList.size() == index2FilterMapList.size();

    // If the query is exact, then we can specify the fetch paths to determine the related schema
    // regions
    final List<IDeviceID> fetchPaths = isExactDeviceQuery ? new ArrayList<>() : null;

    if (!tagSingleMatchIndexList.isEmpty()) {
      final Predicate<AlignedDeviceEntry> check =
          createCacheFilter(tableInstance, compactedTagFuzzyPredicate, attributeColumns, false);
      for (final int index : tagSingleMatchIndexList) {
        if (!tryGetDeviceInCache(
            deviceEntryMap,
            statement.getDatabase(),
            tableInstance,
            index2FilterMapList.get(index),
            check,
            attributeColumns,
            fetchPaths,
            isDirectDeviceQuery,
            fetchContext)) {
          tagSingleMatchPredicateNotInCache.add(index);
        }
      }
    }

    if (tagSingleMatchIndexList.size() < index2FilterMapList.size()
        || !tagSingleMatchPredicateNotInCache.isEmpty()) {
      final List<List<SchemaFilter>> tagPredicateForFetch =
          new ArrayList<>(
              index2FilterMapList.size()
                  - tagSingleMatchIndexList.size()
                  + tagSingleMatchPredicateNotInCache.size());
      if (!isDirectDeviceQuery) {
        int idx1 = 0;
        int idx2 = 0;
        for (int i = 0; i < index2FilterMapList.size(); i++) {
          if (idx1 >= tagSingleMatchIndexList.size() || i != tagSingleMatchIndexList.get(idx1)) {
            tagPredicateForFetch.add(
                index2FilterMapList.get(i).values().stream()
                    .flatMap(Collection::stream)
                    .collect(Collectors.toList()));
          } else {
            idx1++;
            if (idx2 < tagSingleMatchPredicateNotInCache.size()
                && i == tagSingleMatchPredicateNotInCache.get(idx2)) {
              tagPredicateForFetch.add(
                  index2FilterMapList.get(i).values().stream()
                      .flatMap(Collection::stream)
                      .collect(Collectors.toList()));
              idx2++;
            }
          }
        }
      } else {
        for (Map<Integer, List<SchemaFilter>> integerListMap : index2FilterMapList) {
          tagPredicateForFetch.add(
              integerListMap.values().stream()
                  .flatMap(Collection::stream)
                  .collect(Collectors.toList()));
        }
      }
      statement.setTagDeterminedFilterList(tagPredicateForFetch);
      statement.setTagFuzzyPredicate(compactedTagFuzzyPredicate);
      statement.setPartitionKeyList(fetchPaths);
      // Return only the required attributes for non-schema queries
      // if there is no need to put to cache
      if (!isDirectDeviceQuery && Objects.isNull(fetchPaths)) {
        statement.setAttributeColumns(attributeColumns);
      }
      return true;
    }
    return false;
  }

  // Return whether all of required info of current device is in cache
  @SuppressWarnings("squid:S107")
  private boolean tryGetDeviceInCache(
      final Map<String, List<DeviceEntry>> deviceEntryMap,
      final String database,
      final TsTable tableInstance,
      final Map<Integer, List<SchemaFilter>> tagFilters,
      final Predicate<AlignedDeviceEntry> check,
      final List<String> attributeColumns,
      final List<IDeviceID> fetchPaths,
      final boolean isDirectDeviceQuery,
      final DeviceEntryFetchContext fetchContext) {
    final String[] tagValues = new String[tableInstance.getTagNum()];
    for (final List<SchemaFilter> schemaFilters : tagFilters.values()) {
      final TagFilter tagFilter = (TagFilter) schemaFilters.get(0);
      final SchemaFilter childFilter = tagFilter.getChild();
      tagValues[tagFilter.getIndex()] = ((PreciseFilter) childFilter).getValue();
    }

    return !TreeViewSchema.isTreeViewTable(tableInstance)
        ? tryGetTableDeviceInCache(
            Objects.nonNull(deviceEntryMap) ? deviceEntryMap.get(database) : null,
            database,
            tableInstance,
            convertTagValuesToDeviceID(tableInstance.getTableName(), tagValues),
            check,
            attributeColumns,
            fetchPaths,
            isDirectDeviceQuery,
            fetchContext)
        : tryGetTreeDeviceInCache(
            deviceEntryMap, tableInstance, check, fetchPaths, tagValues, fetchContext);
  }

  private boolean tryGetTableDeviceInCache(
      final List<DeviceEntry> deviceEntryList,
      final String database,
      final TsTable tableInstance,
      final IDeviceID deviceID,
      final Predicate<AlignedDeviceEntry> check,
      final List<String> attributeColumns,
      final List<IDeviceID> fetchPaths,
      final boolean isDirectDeviceQuery,
      final DeviceEntryFetchContext fetchContext) {
    final MPPQueryContext queryContext = fetchContext.getQueryContext();
    final AbstractDeviceEntryMaterializer materializer = fetchContext.getMaterializer();
    final TsTable.AttributeAndVariantInfo attributeAndVariantInfo =
        tableInstance.getAttributeAndVariantColumnInfo();
    final List<Integer> requestedVariantColumnIndices = fetchContext.getVariantColumnIndices();
    final List<Integer> variantColumnIndices;
    if (Objects.isNull(requestedVariantColumnIndices)) {
      // Calling without a VARIANT column restriction (e.g. SHOW DEVICES) needs the full snapshot
      final int varColumnSize = attributeAndVariantInfo.variantColumnIndexMap.size();
      variantColumnIndices = new ArrayList<>(varColumnSize);
      for (int i = 0; i < varColumnSize; i++) {
        variantColumnIndices.add(i);
      }
    } else {
      variantColumnIndices = requestedVariantColumnIndices;
    }
    final Pair<Map<String, Binary>, List<TSDataType>> attributeAndVariantType =
        cache.getAttributeAndVariantType(
            database, deviceID, attributeAndVariantInfo.hasAttributeColumn, variantColumnIndices);
    final Map<String, Binary> attributeMap =
        Objects.isNull(attributeAndVariantType) ? null : attributeAndVariantType.getLeft();
    final List<TSDataType> variantTypes =
        Objects.isNull(attributeAndVariantType) ? null : attributeAndVariantType.getRight();
    // A cached UNKNOWN is not a stable answer: another DataNode may bind the slot later without
    // notifying this cache, so it is also treated as a cache miss and re-fetched from SchemaRegion
    final boolean variantCacheMiss =
        !variantColumnIndices.isEmpty()
            && (Objects.isNull(variantTypes)
                || variantTypes.contains(null)
                || variantTypes.contains(TSDataType.UNKNOWN));

    // 1. AttributeMap == null or variant cache miss means cache miss
    // 2. DeviceEntryList == null means that this is update statement, shall not get from cache and
    // shall reach the SchemaRegion to update
    if (Objects.isNull(attributeMap)
        || variantCacheMiss
        || Objects.isNull(deviceEntryList)
        || Objects.isNull(check)) {
      if (Objects.nonNull(fetchPaths)) {
        fetchPaths.add(deviceID);
      }
      return false;
    }

    final Binary[] attributeValues =
        attributeColumns.stream().map(attributeMap::get).toArray(Binary[]::new);
    final List<String> requestedVariantColumns = fetchContext.getVariantColumns();
    final AlignedDeviceEntry deviceEntry =
        Objects.nonNull(requestedVariantColumnIndices) && !requestedVariantColumnIndices.isEmpty()
            ? new VariantAlignedDeviceEntry(
                deviceID,
                attributeValues,
                Objects.isNull(requestedVariantColumns)
                    ? new String[0]
                    : requestedVariantColumns.toArray(new String[0]),
                variantTypes.toArray(new TSDataType[0]))
            : new AlignedDeviceEntry(deviceID, attributeValues);
    // TODO table metadata: process cases that selected attr columns different from those used for
    // predicate
    if (check.test(deviceEntry)) {
      if (materializer == null) {
        deviceEntryList.add(deviceEntry);
      } else {
        queryContext.reserveMemoryForFrontEnd(deviceEntry.ramBytesUsed());
        appendToMaterializer(fetchContext, deviceEntry);
      }
      // If we partially hit cache in direct device query, we must fetch for all the predicates
      // because now we do not support combining memory source and other sources
      if (isDirectDeviceQuery) {
        fetchPaths.add(deviceID);
      }
    }
    return true;
  }

  private boolean tryGetTreeDeviceInCache(
      final Map<String, List<DeviceEntry>> deviceEntryMap,
      final TsTable tableInstance,
      final Predicate<AlignedDeviceEntry> check,
      final List<IDeviceID> fetchPaths,
      final String[] tagValues,
      final DeviceEntryFetchContext fetchContext) {
    final MPPQueryContext queryContext = fetchContext.getQueryContext();
    final AbstractDeviceEntryMaterializer materializer = fetchContext.getMaterializer();
    final IDeviceID deviceID =
        DataNodeTreeViewSchemaUtils.convertToIDeviceID(tableInstance, tagValues);
    final IDeviceSchema schema = TableDeviceSchemaCache.getInstance().getDeviceSchema(deviceID);
    final String database;
    if (!(schema instanceof TreeDeviceNormalSchema) || Objects.isNull(check)) {
      if (Objects.nonNull(fetchPaths)) {
        fetchPaths.add(deviceID);
      }
      return false;
    }
    database = ((TreeDeviceNormalSchema) schema).getDatabase();
    // Keep the database key even when entries are written directly to the materializer. Tree view
    // queries use this map to return the actual source database to the partition fetcher.
    deviceEntryMap.computeIfAbsent(database, k -> new ArrayList<>());
    final DeviceEntry deviceEntry =
        ((TreeDeviceNormalSchema) schema).isAligned()
            ? new AlignedDeviceEntry(deviceID, new Binary[0])
            : new NonAlignedDeviceEntry(deviceID, new Binary[0]);
    if (materializer == null) {
      deviceEntryMap.computeIfAbsent(database, k -> new ArrayList<>()).add(deviceEntry);
    } else {
      queryContext.reserveMemoryForFrontEnd(deviceEntry.ramBytesUsed());
      appendToMaterializer(fetchContext, deviceEntry);
    }
    if (deviceEntry instanceof NonAlignedDeviceEntry) {
      fetchContext.markContainsNonAlignedDevice();
    }
    return true;
  }

  public static IDeviceID convertTagValuesToDeviceID(
      final String tableName, final String[] tagValues) {
    // Convert to IDeviceID
    final String[] deviceIdNodes = new String[tagValues.length + 1];
    deviceIdNodes[0] = tableName;
    System.arraycopy(tagValues, 0, deviceIdNodes, 1, tagValues.length);
    return IDeviceID.Factory.DEFAULT_FACTORY.create(deviceIdNodes);
  }

  private void fetchMissingDeviceSchemaForQuery(
      final String database,
      final TsTable tableInstance,
      final List<String> attributeColumns,
      final Statement statement,
      final Map<String, List<DeviceEntry>> deviceEntryMap,
      final DeviceEntryFetchContext fetchContext) {
    Throwable t = null;
    final MPPQueryContext mppQueryContext = fetchContext.getQueryContext();

    final long queryId = SessionManager.getInstance().requestQueryId();
    // For the correctness of attribute remote update
    Set<Long> queryIdSet = null;
    final boolean cacheResult =
        statement instanceof FetchDevice
            || (statement instanceof ShowDevice show
                && show.getPartitionKeyList() != null
                && !TreeViewSchema.isTreeViewTable(tableInstance));
    if (cacheResult) {
      queryIdSet = attributeGuard.addFetchQueryId(queryId);
    }

    try {
      long start = System.currentTimeMillis();
      long timeoutDuration =
          mppQueryContext == null
              ? CONFIG.getQueryTimeoutThreshold()
              : (mppQueryContext.getTimeOut() - (start - mppQueryContext.getStartTime()));
      final ExecutionResult executionResult =
          coordinator.executeForTableModel(
              statement,
              relationSqlParser,
              SessionManager.getInstance().getCurrSession(),
              queryId,
              mppQueryContext == null
                  ? SessionManager.getInstance()
                      .getSessionInfo(SessionManager.getInstance().getCurrSession())
                  : mppQueryContext.getSession(),
              String.format(
                  DataNodeQueryMessages.MESSAGE_FETCH_DEVICE_FOR_QUERY_ARG_ARG_160027C4,
                  mppQueryContext == null ? "unknown" : mppQueryContext.getQueryId(),
                  mppQueryContext == null ? "unknown" : mppQueryContext.getSql()),
              LocalExecutionPlanner.getInstance().metadata,
              timeoutDuration,
              false,
              mppQueryContext != null && mppQueryContext.isDebug());

      if (executionResult.status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        throw new IoTDBRuntimeException(
            executionResult.status.getMessage(), executionResult.status.getCode());
      }

      IQueryExecution queryExecution = coordinator.getQueryExecution(queryId);

      if (queryExecution != null) {
        final List<ColumnHeader> columnHeaderList =
            queryExecution.getDatasetHeader().getColumnHeaders();

        while (queryExecution.hasNextResult()) {
          final Optional<TsBlock> tsBlock;
          try {
            tsBlock = queryExecution.getBatchResult();
          } catch (final IoTDBException e) {
            t = e;
            throw new IoTDBRuntimeException(
                String.format(
                    DataNodeQueryMessages
                        .QUERY_EXCEPTION_FETCH_TABLE_DEVICE_SCHEMA_FAILED_BECAUSE_S_20B7D6C2,
                    e.getMessage()),
                e.getErrorCode(),
                e.isUserException());
          }
          if (!tsBlock.isPresent() || tsBlock.get().isEmpty()) {
            break;
          }
          if (!TreeViewSchema.isTreeViewTable(tableInstance)) {
            constructTableResults(
                tsBlock.get(),
                columnHeaderList,
                tableInstance,
                database,
                cacheResult,
                attributeColumns,
                deviceEntryMap.get(database),
                fetchContext);
          } else {
            constructTreeResults(
                tsBlock.get(), columnHeaderList, tableInstance, deviceEntryMap, fetchContext);
          }
        }
      } else {
        if (System.currentTimeMillis() - start > timeoutDuration) {
          throw new QueryTimeoutException(DataNodeQueryMessages.QUERY_TIMEOUT_IN_FETCH_SCHEMA);
        } else {
          throw new IoTDBRuntimeException(
              String.format(
                  DataNodeQueryMessages.QUERY_EXECUTION_MISSING, executionResult.queryId.getId()),
              TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());
        }
      }
    } catch (final Throwable throwable) {
      t = throwable;
      throw throwable;
    } finally {
      if (Objects.nonNull(queryIdSet)) {
        queryIdSet.remove(queryId);
        attributeGuard.tryUpdateCache();
      }
      coordinator.cleanupQueryExecution(queryId, (org.apache.thrift.TBase<?, ?>) null, t);
    }
  }

  private void constructTableResults(
      final TsBlock tsBlock,
      final List<ColumnHeader> columnHeaderList,
      final TsTable tableInstance,
      final String database,
      final boolean cacheResult,
      final List<String> attributeColumns,
      final List<DeviceEntry> deviceEntryList,
      final DeviceEntryFetchContext fetchContext) {
    final MPPQueryContext mppQueryContext = fetchContext.getQueryContext();
    final AbstractDeviceEntryMaterializer materializer = fetchContext.getMaterializer();
    final Column[] columns = tsBlock.getValueColumns();
    for (int i = 0; i < tsBlock.getPositionCount(); i++) {
      final String[] nodes = new String[tableInstance.getTagNum() + 1];
      final Map<String, Binary> attributeMap = new HashMap<>();
      final Map<String, TSDataType> variantColumnTypes = new HashMap<>();
      constructNodesArrayAndAttributeMap(
          attributeMap,
          nodes,
          tableInstance.getTableName(),
          columnHeaderList,
          columns,
          tableInstance,
          i,
          variantColumnTypes);
      final IDeviceID deviceID = IDeviceID.Factory.DEFAULT_FACTORY.create(nodes);
      // FetchDevice reads complete attributes. Cache them even if this query rejects the entry.
      if (cacheResult) {
        cache.putAttributes(database, deviceID, attributeMap);
        updateVariantColumnCache(database, deviceID, tableInstance, variantColumnTypes);
      }
      final AlignedDeviceEntry deviceEntry;
      final List<String> requestedVariantColumns = fetchContext.getVariantColumns();
      final Binary[] attributeValues =
          attributeColumns.stream().map(attributeMap::get).toArray(Binary[]::new);
      if (Objects.nonNull(requestedVariantColumns) && !requestedVariantColumns.isEmpty()) {
        final TSDataType[] responseVariantTypes = new TSDataType[requestedVariantColumns.size()];
        for (int k = 0; k < requestedVariantColumns.size(); k++) {
          final TSDataType type = variantColumnTypes.get(requestedVariantColumns.get(k));
          responseVariantTypes[k] = Objects.isNull(type) ? TSDataType.UNKNOWN : type;
        }
        deviceEntry =
            new VariantAlignedDeviceEntry(
                deviceID,
                attributeValues,
                requestedVariantColumns.toArray(new String[0]),
                responseVariantTypes);
      } else {
        deviceEntry = new AlignedDeviceEntry(deviceID, attributeValues);
      }
      if (!fetchContext.getTupleResidualFilter().test(deviceEntry)) {
        continue;
      }
      mppQueryContext.reserveMemoryForFrontEnd(deviceEntry.ramBytesUsed());
      if (materializer == null) {
        deviceEntryList.add(deviceEntry);
      } else {
        appendToMaterializer(fetchContext, deviceEntry);
      }
    }
  }

  private static void appendToMaterializer(
      final DeviceEntryFetchContext fetchContext, final DeviceEntry deviceEntry) {
    final AbstractDeviceEntryMaterializer materializer = fetchContext.getMaterializer();
    final MPPQueryContext queryContext = fetchContext.getQueryContext();
    try {
      materializer.addSeriesPartitionSlot(deviceEntry.getDeviceID());
      long releasedRamBytes = materializer.appendWithMemoryControl(deviceEntry);
      if (releasedRamBytes > 0) {
        queryContext.releaseMemoryReservedForFrontEnd(releasedRamBytes);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    collectVariantColumnTypes(fetchContext, deviceEntry);
  }

  /**
   * Feeds one produced device into the VARIANT superType fold. Only an entry carrying its
   * per-column variant types ({@link VariantAlignedDeviceEntry}) contributes; any other entry
   * carries no type information, so the running accumulator stays untouched (it freezes to a null
   * superType when no device of the column ever contributes).
   */
  private static void collectVariantColumnTypes(
      final DeviceEntryFetchContext fetchContext, final DeviceEntry deviceEntry) {
    final VariantColumnSummaryCollector collector = fetchContext.getVariantColumnSummaryCollector();
    if (collector == null || !(deviceEntry instanceof VariantAlignedDeviceEntry variantEntry)) {
      return;
    }
    collector.collect(variantEntry.getVariantColumnTypes());
  }

  private void constructTreeResults(
      final TsBlock tsBlock,
      final List<ColumnHeader> columnHeaderList,
      final TsTable tableInstance,
      final Map<String, List<DeviceEntry>> deviceEntryMap,
      final DeviceEntryFetchContext fetchContext) {
    final MPPQueryContext mppQueryContext = fetchContext.getQueryContext();
    final AbstractDeviceEntryMaterializer materializer = fetchContext.getMaterializer();
    final Column[] columns = tsBlock.getValueColumns();
    for (int i = 0; i < tsBlock.getPositionCount(); i++) {
      final String[] nodes = new String[tableInstance.getTagNum()];
      constructNodesArrayAndAttributeMap(
          Collections.emptyMap(), nodes, null, columnHeaderList, columns, tableInstance, i, null);
      final IDeviceID deviceID =
          DataNodeTreeViewSchemaUtils.convertToIDeviceID(tableInstance, nodes);
      final boolean isAligned = columns[columns.length - 2].getBoolean(i);
      final DeviceEntry deviceEntry =
          isAligned
              ? new AlignedDeviceEntry(deviceID, new Binary[0])
              : new NonAlignedDeviceEntry(deviceID, new Binary[0]);
      if (!isAligned) {
        fetchContext.markContainsNonAlignedDevice();
      }
      mppQueryContext.reserveMemoryForFrontEnd(deviceEntry.ramBytesUsed());
      final List<DeviceEntry> deviceEntries =
          deviceEntryMap.computeIfAbsent(
              columns[columns.length - 1].getBinary(i).getStringValue(TSFileConfig.STRING_CHARSET),
              k -> new ArrayList<>());
      if (materializer == null) {
        deviceEntries.add(deviceEntry);
      } else {
        appendToMaterializer(fetchContext, deviceEntry);
      }
    }
  }

  private void constructNodesArrayAndAttributeMap(
      final Map<String, Binary> attributeMap,
      final String[] nodes,
      final String tableName,
      final List<ColumnHeader> columnHeaderList,
      final Column[] columns,
      final TsTable tableInstance,
      final int rowIndex,
      final Map<String, TSDataType> variantColumnTypes) {
    int currentIndex;
    if (Objects.nonNull(tableName)) {
      nodes[0] = tableName;
      currentIndex = 1;
    } else {
      currentIndex = 0;
    }
    for (int j = 0; j < columnHeaderList.size(); j++) {
      final TsTableColumnSchema columnSchema =
          tableInstance.getColumnSchema(columnHeaderList.get(j).getColumnName());
      // means that TsTable tableInstance which previously fetched is outdated, but it's ok that we
      // ignore that newly added column here
      if (columnSchema == null) {
        continue;
      }
      if (columnSchema.getColumnCategory().equals(TsTableColumnCategory.TAG)) {
        if (columns[j].isNull(rowIndex)) {
          nodes[currentIndex] = null;
        } else {
          nodes[currentIndex] =
              columns[j].getBinary(rowIndex).getStringValue(TSFileConfig.STRING_CHARSET);
        }
        currentIndex++;
      } else if (columnSchema.getColumnCategory().equals(TsTableColumnCategory.ATTRIBUTE)) {
        if (!columns[j].isNull(rowIndex)) {
          attributeMap.put(columnSchema.getColumnName(), columns[j].getBinary(rowIndex));
        }
      } else if (Objects.nonNull(variantColumnTypes)
          && TSDataType.VARIANT.equals(columnSchema.getDataType())
          && !columns[j].isNull(rowIndex)) {
        // unknown means that variantColumnStore do not init the specific type for the variant
        // column
        variantColumnTypes.put(
            columnSchema.getColumnName(),
            TSDataType.getTsDataType((byte) columns[j].getInt(rowIndex)));
      }
    }
  }

  // Maps requested VARIANT column names to their indices in TsTable variant column order. The
  // returned list keeps the request order;
  static List<Integer> resolveVariantColumnIndices(
      final List<String> variantColumns,
      final Map<String, Integer> variantColumnIndexMap,
      final Function<String, SemanticException> missingColumnExceptionFactory) {
    if (variantColumns.isEmpty()) {
      return Collections.emptyList();
    }
    final List<Integer> variantColumnIndices = new ArrayList<>(variantColumns.size());
    for (final String columnName : variantColumns) {
      final Integer index = variantColumnIndexMap.get(columnName);
      if (Objects.isNull(index)) {
        throw missingColumnExceptionFactory.apply(columnName);
      }
      variantColumnIndices.add(index);
    }
    return variantColumnIndices;
  }

  // First-RPC (read-only FetchDevice) backfill: variant info is fetched in full and aligned with
  // the fetched TsTable snapshot; the cache itself checks that the latest TsTable still has the
  // same version before writing back
  private void updateVariantColumnCache(
      final String database,
      final IDeviceID deviceID,
      final TsTable tableInstance,
      final Map<String, TSDataType> variantColumnTypes) {
    cache.updateVarColumnType(
        database, deviceID, tableInstance.getInstanceVersion(), variantColumnTypes);
  }
}
