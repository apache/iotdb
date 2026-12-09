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
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LogicalExpression;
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
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.DeviceSchemaRequestCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.IDeviceSchema;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache.AttributeFetch;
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
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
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

  Map<IDeviceID, Map<String, Binary>> fetchMissingDeviceSchemaForDataInsertion(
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
    try (AttributeFetch fetch =
        cache.beginAttributeFetch(database, tableInstance, statement.getPartitionKeyList(), null)) {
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
        final Map<IDeviceID, Map<String, Binary>> fetchedDeviceSchema = new HashMap<>();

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
            constructNodesArrayAndAttributeMap(
                attributeMap, nodes, table, columnHeaderList, columns, tableInstance, i);

            fetchedDeviceSchema.put(IDeviceID.Factory.DEFAULT_FACTORY.create(nodes), attributeMap);
          }
        }

        schema.setResult(fetchedDeviceSchema);
        fetchedDeviceSchema.forEach(fetch::cacheAttributes);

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

    final ShowDevice statement = new ShowDevice(database, table);

    if (parseFilter4TraverseDevice(
        tableInstance,
        expressionList,
        statement,
        deviceEntryMap,
        attributeColumns,
        fetchContext,
        false)) {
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
      final MPPQueryContext queryContext,
      final PlanNodeId planNodeId) {
    final TsTable tableInstance = DataNodeTableCache.getInstance().getTable(database, table);
    final DeviceEntryFetchContext fetchContext =
        new DeviceEntryFetchContext(queryContext, planNodeId);
    final ShowDevice statement = new ShowDevice(database, table);
    final Map<String, List<DeviceEntry>> deviceEntryMap = new HashMap<>();
    if (!TreeViewSchema.isTreeViewTable(tableInstance)) {
      deviceEntryMap.put(database, new ArrayList<>());
    }
    Throwable failure = null;
    try {
      final boolean needRemoteFetch =
          parseFilter4TraverseDevice(
              tableInstance,
              expressionList,
              statement,
              deviceEntryMap,
              attributeColumns,
              fetchContext,
              false);
      final AbstractDeviceEntryMaterializer materializer = fetchContext.getMaterializer();
      if (needRemoteFetch) {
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

      return new DeviceEntryDataSetResult(
          deviceEntryMap.isEmpty() ? null : deviceEntryMap.keySet().iterator().next(),
          dataSet,
          fetchContext.containsNonAlignedDevice());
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
    if (compactedTagFuzzyPredicate instanceof LogicalExpression disjunction
        && !isDirectDeviceQuery
        && !TreeViewSchema.isTreeViewTable(tableInstance)
        && deviceEntryMap != null
        && statement instanceof ShowDevice showDevice) {
      final Map<IDeviceID, Expression> exactDevices =
          SchemaPredicateUtil.getExactDevices(disjunction, index2FilterMapList, tableInstance);
      if (!exactDevices.isEmpty()) {
        return fetchExactDevices(
            tableInstance,
            showDevice,
            exactDevices,
            index2FilterMapList.get(0),
            deviceEntryMap.get(statement.getDatabase()),
            attributeColumns,
            fetchContext);
      }
    }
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
      // Try get from cache
      final ConvertSchemaPredicateToFilterVisitor visitor =
          new ConvertSchemaPredicateToFilterVisitor();
      final ConvertSchemaPredicateToFilterVisitor.Context context =
          new ConvertSchemaPredicateToFilterVisitor.Context(tableInstance);
      final DeviceInCacheFilterVisitor filterVisitor =
          new DeviceInCacheFilterVisitor(attributeColumns);

      final Predicate<AlignedDeviceEntry> check;
      if (Objects.isNull(compactedTagFuzzyPredicate)) {
        check = o -> true;
      } else {
        final SchemaFilter fuzzyFilter = compactedTagFuzzyPredicate.accept(visitor, context);
        // Currently if a fuzzy predicate exists, if it cannot be converted to a schema filter, or
        // this query is about tree device view, we abandon cache and just fetch remote. Later cache
        // will be a memory source and combine filter
        check =
            Objects.nonNull(fuzzyFilter) && !TreeViewSchema.isTreeViewTable(tableInstance)
                ? o -> Boolean.TRUE.equals(filterVisitor.process(fuzzyFilter, o))
                : null;
      }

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

  private boolean fetchExactDevices(
      TsTable tableInstance,
      ShowDevice showDevice,
      Map<IDeviceID, Expression> exactDevices,
      Map<Integer, List<SchemaFilter>> commonFilters,
      List<DeviceEntry> hits,
      List<String> attributeColumns,
      DeviceEntryFetchContext fetchContext) {
    if (fetchContext.getPlanNodeId() != null) {
      fetchContext.setMaterializer(
          createDataSetMaterializer(
              fetchContext.getQueryContext(), fetchContext.getPlanNodeId(), false));
    }
    exactDevices
        .keySet()
        .removeIf(
            id ->
                tryGetTableDeviceInCache(
                    hits,
                    showDevice.getDatabase(),
                    id,
                    entry -> true,
                    attributeColumns,
                    null,
                    false,
                    fetchContext));
    if (exactDevices.isEmpty()) {
      return false;
    }
    final List<SchemaFilter> firstTag = commonFilters.get(0);
    boolean scanPrefix =
        exactDevices.size() > 1
            && firstTag != null
            && firstTag.get(0) instanceof TagFilter tag
            && tag.getChild() instanceof PreciseFilter;
    if (scanPrefix) {
      // A shared leading TAG can prune all missing keys with a single prefix lookup.
      showDevice.setTagDeterminedFilterList(
          Collections.singletonList(
              commonFilters.values().stream()
                  .flatMap(Collection::stream)
                  .collect(Collectors.toList())));
    }
    showDevice.setExactDevices(exactDevices, scanPrefix);
    final Set<String> requested = Set.copyOf(attributeColumns);
    if (tableInstance.getColumnList().stream()
        .anyMatch(
            column ->
                column.getColumnCategory() == TsTableColumnCategory.ATTRIBUTE
                    && !requested.contains(column.getColumnName()))) {
      showDevice.setAttributeColumns(attributeColumns);
    }
    return true;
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
      final IDeviceID deviceID,
      final Predicate<AlignedDeviceEntry> check,
      final List<String> attributeColumns,
      final List<IDeviceID> fetchPaths,
      final boolean isDirectDeviceQuery,
      final DeviceEntryFetchContext fetchContext) {
    final MPPQueryContext queryContext = fetchContext.getQueryContext();
    final AbstractDeviceEntryMaterializer materializer = fetchContext.getMaterializer();
    final Map<String, Binary> attributeMap =
        cache.getDeviceAttribute(database, deviceID, attributeColumns);

    // 1. AttributeMap == null means cache miss
    // 2. DeviceEntryList == null means that this is update statement, shall not get from cache and
    // shall reach the SchemaRegion to update
    if (Objects.isNull(attributeMap) || Objects.isNull(deviceEntryList) || Objects.isNull(check)) {
      if (Objects.nonNull(fetchPaths)) {
        fetchPaths.add(deviceID);
      }
      return false;
    }

    final AlignedDeviceEntry deviceEntry =
        new AlignedDeviceEntry(
            deviceID, attributeColumns.stream().map(attributeMap::get).toArray(Binary[]::new));
    // TODO table metadata: process cases that selected attr columns different from those used for
    // predicate
    if (check.test(deviceEntry)) {
      if (materializer == null) {
        deviceEntryList.add(deviceEntry);
      } else {
        queryContext.reserveMemoryForFrontEnd(deviceEntry.ramBytesUsed());
        appendToMaterializer(materializer, deviceEntry, queryContext);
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
      appendToMaterializer(materializer, deviceEntry, queryContext);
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
      final ShowDevice statement,
      final Map<String, List<DeviceEntry>> deviceEntryMap,
      final DeviceEntryFetchContext fetchContext) {
    Throwable t = null;
    final AbstractDeviceEntryMaterializer materializer = fetchContext.getMaterializer();
    final MPPQueryContext mppQueryContext = fetchContext.getQueryContext();

    final Set<String> fetchedAttributes =
        !statement.isIdDetermined() || statement.getAttributeColumns() == null
            ? null
            : Set.copyOf(statement.getAttributeColumns());
    final long queryId = SessionManager.getInstance().requestQueryId();
    // For the correctness of attribute remote update
    Set<Long> queryIdSet = null;
    if (!TreeViewSchema.isTreeViewTable(tableInstance)
        && Objects.nonNull(statement.getPartitionKeyList())) {
      queryIdSet = attributeGuard.addFetchQueryId(queryId);
    }

    try (AttributeFetch fetch =
        queryIdSet == null
            ? null
            : cache.beginAttributeFetch(
                database, tableInstance, statement.getPartitionKeyList(), fetchedAttributes)) {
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
                mppQueryContext,
                attributeColumns,
                fetch,
                deviceEntryMap.get(database),
                materializer);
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
      final MPPQueryContext mppQueryContext,
      final List<String> attributeColumns,
      final AttributeFetch fetch,
      final List<DeviceEntry> deviceEntryList,
      final AbstractDeviceEntryMaterializer materializer) {
    final Column[] columns = tsBlock.getValueColumns();
    for (int i = 0; i < tsBlock.getPositionCount(); i++) {
      final String[] nodes = new String[tableInstance.getTagNum() + 1];
      final Map<String, Binary> attributeMap = new HashMap<>();
      constructNodesArrayAndAttributeMap(
          attributeMap,
          nodes,
          tableInstance.getTableName(),
          columnHeaderList,
          columns,
          tableInstance,
          i);
      final IDeviceID deviceID = IDeviceID.Factory.DEFAULT_FACTORY.create(nodes);
      final AlignedDeviceEntry deviceEntry =
          new AlignedDeviceEntry(
              deviceID, attributeColumns.stream().map(attributeMap::get).toArray(Binary[]::new));
      mppQueryContext.reserveMemoryForFrontEnd(deviceEntry.ramBytesUsed());
      if (materializer == null) {
        deviceEntryList.add(deviceEntry);
      } else {
        appendToMaterializer(materializer, deviceEntry, mppQueryContext);
      }
      // Cache rows fetched for known device IDs along with the columns that were actually read.
      if (fetch != null) {
        fetch.cacheAttributes(deviceID, attributeMap);
      }
    }
  }

  private static void appendToMaterializer(
      AbstractDeviceEntryMaterializer materializer,
      DeviceEntry deviceEntry,
      MPPQueryContext queryContext) {
    try {
      materializer.addSeriesPartitionSlot(deviceEntry.getDeviceID());
      long releasedRamBytes = materializer.appendWithMemoryControl(deviceEntry);
      if (releasedRamBytes > 0) {
        queryContext.releaseMemoryReservedForFrontEnd(releasedRamBytes);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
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
          Collections.emptyMap(), nodes, null, columnHeaderList, columns, tableInstance, i);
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
        appendToMaterializer(materializer, deviceEntry, mppQueryContext);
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
      final int rowIndex) {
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
      } else if (!columns[j].isNull(rowIndex)) {
        attributeMap.put(columnSchema.getColumnName(), columns[j].getBinary(rowIndex));
      }
    }
  }
}
