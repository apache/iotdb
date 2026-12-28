/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.queryengine.common;

import org.apache.iotdb.calc.exception.MemoryNotEnoughException;
import org.apache.iotdb.calc.plan.planner.memory.MemoryReservationManager;
import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.commons.audit.AuditEventType;
import org.apache.iotdb.commons.audit.AuditLogOperation;
import org.apache.iotdb.commons.audit.IAuditEntity;
import org.apache.iotdb.commons.auth.entity.PrivilegeType;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.plan.relational.analyzer.NodeRef;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ColumnSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Identifier;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.PivotRelation;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Query;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Table;
import org.apache.iotdb.commons.queryengine.utils.cte.CteDataStore;
import org.apache.iotdb.commons.utils.FileUtils;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.query.QueryTimeoutRuntimeException;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.metric.SeriesScanCostMetricSet;
import org.apache.iotdb.db.queryengine.plan.analyze.Analysis;
import org.apache.iotdb.db.queryengine.plan.analyze.PredicateUtils;
import org.apache.iotdb.db.queryengine.plan.analyze.QueryType;
import org.apache.iotdb.db.queryengine.plan.analyze.TypeProvider;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.SchemaLockType;
import org.apache.iotdb.db.queryengine.plan.execution.IQueryExecution;
import org.apache.iotdb.db.queryengine.plan.planner.LocalExecutionPlanner;
import org.apache.iotdb.db.queryengine.plan.planner.memory.NotThreadSafeMemoryReservationManager;
import org.apache.iotdb.db.queryengine.plan.planner.memory.OperatorMemoryNotEnoughException;
import org.apache.iotdb.db.queryengine.plan.relational.function.tvf.read_tsfile.ExternalTsFileQueryResource;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryIOContext;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ExplainOutputFormat;
import org.apache.iotdb.db.queryengine.statistics.QueryPlanStatistics;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Paths;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import java.util.function.Supplier;

/**
 * This class is used to record the context of a query including QueryId, query statement, session
 * info and so on.
 */
public class MPPQueryContext implements IAuditEntity {
  private static final Logger LOGGER = LoggerFactory.getLogger(MPPQueryContext.class);

  private String sql;
  private String auditSqlString;
  private final QueryId queryId;
  private List<CancellationListener> cancellationListeners;
  private Runnable detachFromParent;
  private volatile boolean cancellationRequested;
  private boolean pivotDiscoveryRegistered;
  private IQueryExecution queryExecution;

  /** The type of explanation for a query. */
  public enum ExplainType {
    NONE,
    EXPLAIN,
    EXPLAIN_ANALYZE,
  }

  // LocalQueryId is kept to adapt to the old client, it's unique in current datanode.
  // Now it's only be used by EXPLAIN ANALYZE to get queryExecution.
  private long localQueryId;
  private SessionInfo session;
  private QueryType queryType = QueryType.READ;

  // Set by analyzers for write statements that persist UDF expressions in schema WAL.
  private boolean udfForbidden;

  // Set when the indexScan of a table scan produced VARIANT column summaries, so that
  // VariantTypeRefiner can skip traversing plans without any VARIANT column.
  private boolean hasVariantColumn;

  /** the max executing time of query in ms. Unit: millisecond */
  private long timeOut;

  // time unit is ms
  private long startTime;

  private int queryAttemptId;

  private TEndPoint localDataBlockEndpoint;
  private TEndPoint localInternalEndpoint;
  private ResultNodeContext resultNodeContext;

  // Main FragmentInstance, the other FragmentInstance should push data result to this
  // FragmentInstance
  private TRegionReplicaSet mainFragmentLocatedRegion;

  // When some DataNode cannot be connected, its endPoint will be put
  // in this list. And the following retry will avoid planning fragment
  // onto this node.
  // When dispatch FI fails, this structure may be modified concurrently
  private final Set<TEndPoint> endPointBlackList;

  private final TypeProvider typeProvider = new TypeProvider();

  private Filter globalTimeFilter;

  private final Set<SchemaLockType> acquiredLocks = new HashSet<>();

  // Determines the explanation mode for the query:
  // - NONE: Normal query execution without explanation
  // - EXPLAIN: Show the logical and physical query plan without execution
  // - EXPLAIN_ANALYZE: Execute the query and collect detailed execution statistics
  private ExplainType explainType = ExplainType.NONE;
  private ExplainOutputFormat explainOutputFormat = ExplainOutputFormat.TEXT;
  private boolean verbose = false;

  private QueryPlanStatistics queryPlanStatistics = null;

  private DeviceEntryIOContext deviceEntryIOContext;
  private final AtomicBoolean deviceEntryDiskIOMetricsRecorded = new AtomicBoolean();
  private boolean deviceEntrySpilled;

  // To avoid query front-end from consuming too much memory, it needs to reserve memory when
  // constructing some Expression and PlanNode.
  private final MemoryReservationManager memoryReservationManager;

  private static final int MIN_SIZE_TO_USE_SAMPLED_TIMESERIES_OPERAND_MEM_COST = 100;
  private double avgTimeseriesOperandMemCost = 0;
  private int numsOfSampledTimeseriesOperand = 0;
  // When there is no view in a last query and no device exists in multiple regions,
  // the updateScanNum process in distributed planning can be skipped.
  private boolean needUpdateScanNumForLastQuery = false;

  private long reservedMemoryCostForSchemaTree = 0;
  private boolean releaseSchemaTreeAfterAnalyzing = true;
  private LongConsumer reserveMemoryForSchemaTreeFunc = null;

  private boolean reservingMemoryForSchemaTree = false;

  private boolean resultSetColumnMemoryTrackingEnabled = false;
  private boolean alignByDeviceForResultSetColumnTracking = false;
  private long seriesLimitForResultSetColumnTracking = 0;
  private long seriesOffsetForResultSetColumnTracking = 0;
  private long matchedSourceColumnsForResultSet = 0;
  private long expandedSourceColumnsForResultSet = 0;
  private long sourceColumnMemoryCostForResultSet = 0;
  private long generatedResultSetColumns = 0;
  private long generatedResultSetColumnMemoryCost = 0;
  private long schemaFetchEstimatedMemoryCost = 0;
  private long schemaFetchReservedMemoryCost = 0;
  private long schemaFetchDeserializedColumnCount = 0;

  private boolean userQuery = false;

  /**
   * When true (e.g. SHOW QUERIES), operator and exchange memory may use fallback when pool is
   * insufficient. Set from analysis via {@link #setNeedSetHighestPriority(boolean)}.
   */
  private boolean needSetHighestPriority = false;

  private boolean debug = false;

  private Map<NodeRef<Table>, Query> cteQueries = new HashMap<>();

  // A child can read the parent's snapshot but must never release it, even on retry.
  private volatile Map<NodeRef<PivotRelation>, PivotInputStore> pivotInputStores;
  private volatile Map<NodeRef<PivotRelation>, PivotInputStore> borrowedPivotInputStores = Map.of();

  // Stores the EXPLAIN/EXPLAIN ANALYZE results for Common Table Expressions (CTEs)
  // Key: CTE table reference
  // Value: Pair containing (max line length of the explain output, list of formatted explain lines)
  // This ensures consistent formatting between the main query and its CTE sub-queries
  private final Map<NodeRef<Table>, Pair<Integer, List<String>>> cteExplainResults =
      new LinkedHashMap<>();
  // Tracks the materialization time cost (in nanoseconds) for each CTE to help optimize query
  // planning
  private final Map<NodeRef<Table>, Long> cteMaterializationCosts = new HashMap<>();

  // Lazily allocated, typed state slots for optional query execution extensions.
  private volatile ConcurrentHashMap<Class<?>, Object> extensionStates;

  // Indicates whether this query context is for a sub-query triggered by the main query.
  // Sub-queries are independent queries spawned from the main query (e.g., CTE sub-queries).
  // When true, CTE materialization is skipped as it's handled by the main query context.
  private boolean innerTriggeredQuery = false;

  // Tables in the subquery
  private final Map<NodeRef<Query>, List<Identifier>> subQueryTables = new HashMap<>();

  private final Set<ExternalTsFileQueryResource> externalTsFileQueryResources =
      ConcurrentHashMap.newKeySet();
  private final AtomicInteger externalTsFileQueryResourceIndex = new AtomicInteger();

  private boolean testInsert;

  public boolean isTestInsert() {
    return testInsert;
  }

  public void setTestInsert(boolean testInsert) {
    this.testInsert = testInsert;
  }

  public void checkSchemaModificationAllowed() {
    if (testInsert) {
      throw new SemanticException(
          DataNodeQueryMessages
              .EXCEPTION_TEST_INSERTION_REQUIRES_EXISTING_SCHEMA_DEVICES_AND_ATTRIBUTES_METADATA_CHANGES_ARE_NOT_ALLOWED_8CF4EF1B);
    }
  }

  @TestOnly
  public MPPQueryContext(QueryId queryId) {
    this.queryId = queryId;
    this.endPointBlackList = ConcurrentHashMap.newKeySet();
    this.memoryReservationManager =
        new NotThreadSafeMemoryReservationManager(queryId, this.getClass().getName());
  }

  @TestOnly
  public MPPQueryContext(
      String sql,
      QueryId queryId,
      SessionInfo session,
      TEndPoint localDataBlockEndpoint,
      TEndPoint localInternalEndpoint) {
    this(sql, queryId, -1, session, localDataBlockEndpoint, localInternalEndpoint);
  }

  public MPPQueryContext(
      String sql,
      QueryId queryId,
      long localQueryId,
      SessionInfo session,
      TEndPoint localDataBlockEndpoint,
      TEndPoint localInternalEndpoint) {
    this(queryId);
    this.sql = sql;
    this.auditSqlString = sql;
    this.session = session;
    this.localQueryId = localQueryId;
    this.localDataBlockEndpoint = localDataBlockEndpoint;
    this.localInternalEndpoint = localInternalEndpoint;
    this.initResultNodeContext();
  }

  public void setReserveMemoryForSchemaTreeFunc(LongConsumer reserveMemoryForSchemaTreeFunc) {
    this.reserveMemoryForSchemaTreeFunc = reserveMemoryForSchemaTreeFunc;
  }

  public void reserveMemoryForSchemaTree(long memoryCost) {
    if (reserveMemoryForSchemaTreeFunc == null) {
      return;
    }
    schemaFetchEstimatedMemoryCost += memoryCost;
    reservingMemoryForSchemaTree = true;
    try {
      reserveMemoryForSchemaTreeFunc.accept(memoryCost);
    } catch (MemoryNotEnoughException e) {
      throw enrichSchemaFetchMemoryNotEnoughException(e, memoryCost);
    } finally {
      reservingMemoryForSchemaTree = false;
    }
    this.reservedMemoryCostForSchemaTree += memoryCost;
    this.schemaFetchReservedMemoryCost += memoryCost;
  }

  public void setReleaseSchemaTreeAfterAnalyzing(boolean releaseSchemaTreeAfterAnalyzing) {
    this.releaseSchemaTreeAfterAnalyzing = releaseSchemaTreeAfterAnalyzing;
  }

  public boolean releaseSchemaTreeAfterAnalyzing() {
    return releaseSchemaTreeAfterAnalyzing;
  }

  public void releaseMemoryForSchemaTree() {
    if (reservedMemoryCostForSchemaTree <= 0) {
      return;
    }
    this.memoryReservationManager.releaseMemoryCumulatively(reservedMemoryCostForSchemaTree);
    reservedMemoryCostForSchemaTree = 0;
  }

  public void prepareForRetry() {
    releaseOwnedPivotInputStores();
    queryAttemptId++;
    if (!isInnerTriggeredQuery()) {
      cleanUpCte();
    }
    this.initResultNodeContext();
    this.releaseAllMemoryReservedForFrontEnd();
    this.resetResultSetColumnMemoryTracking();
  }

  private void cleanUpCte() {
    cteQueries.clear();
    cteExplainResults.clear();
    cteMaterializationCosts.clear();
    subQueryTables.clear();
  }

  private void initResultNodeContext() {
    this.resultNodeContext = new ResultNodeContext(queryId);
  }

  public QueryId getQueryId() {
    return queryId;
  }

  public int getQueryAttemptId() {
    return queryAttemptId;
  }

  public ExternalTsFileQueryResource createExternalTsFileQueryResource(
      String tableName,
      List<String> tsFilePaths,
      Map<Symbol, ColumnSchema> tableColumnSchema,
      long deviceMetadataInfoSwapThreshold) {
    int resourceIndex = externalTsFileQueryResourceIndex.getAndIncrement();
    ExternalTsFileQueryResource externalTsFileQueryResource =
        new ExternalTsFileQueryResource(
            this,
            Paths.get(IoTDBDescriptor.getInstance().getConfig().getSortTmpDir())
                .resolve(ExternalTsFileQueryResource.EXTERNAL_TSFILE_TMP_DIR)
                .resolve(queryId.getId())
                .resolve(String.valueOf(resourceIndex)),
            tableName,
            tsFilePaths,
            tableColumnSchema,
            deviceMetadataInfoSwapThreshold);
    externalTsFileQueryResources.add(externalTsFileQueryResource);
    return externalTsFileQueryResource;
  }

  public void releaseExternalTsFileQueryResources() {
    if (externalTsFileQueryResources.isEmpty()) {
      return;
    }
    for (ExternalTsFileQueryResource externalTsFileQueryResource : externalTsFileQueryResources) {
      try {
        // QueryExecution may finish before all FragmentInstances stop. Close only resources that
        // have not been retained by runtime FragmentInstances.
        externalTsFileQueryResource.closeByQueryExecution();
      } catch (Exception e) {
        LOGGER.warn(
            DataNodeQueryMessages.MESSAGE_FAILED_TO_RELEASE_EXTERNAL_TSFILE_QUERY_RESOURCE_712EE978,
            e);
      }
    }
  }

  public void removeExternalTsFileQueryResource(ExternalTsFileQueryResource resource) {
    externalTsFileQueryResources.remove(resource);
    deleteExternalTsFileQueryTmpRootIfEmpty();
  }

  private void deleteExternalTsFileQueryTmpRootIfEmpty() {
    if (externalTsFileQueryResources.isEmpty()) {
      FileUtils.deleteFileOrDirectory(
          Paths.get(IoTDBDescriptor.getInstance().getConfig().getSortTmpDir())
              .resolve(ExternalTsFileQueryResource.EXTERNAL_TSFILE_TMP_DIR)
              .resolve(queryId.getId())
              .toFile(),
          true);
    }
  }

  public long getLocalQueryId() {
    return localQueryId;
  }

  public QueryType getQueryType() {
    return queryType;
  }

  /** the max executing time of query in ms. Unit: millisecond */
  public long getTimeOut() {
    return timeOut;
  }

  /** the max executing time of query in ms. Unit: millisecond */
  public void setTimeOut(long timeOut) {
    this.timeOut = timeOut;
  }

  public void checkTimeOut() {
    if (isCancellationRequested()) {
      throw new IoTDBRuntimeException(
          DataNodeQueryMessages.QUERY_KILLED_BY_OTHERS,
          TSStatusCode.QUERY_WAS_KILLED.getStatusCode(),
          true);
    }
    long currentTime = System.currentTimeMillis();
    if (currentTime - startTime >= timeOut) {
      throw new QueryTimeoutRuntimeException(startTime, currentTime, timeOut);
    }
  }

  public boolean isPivotDiscoveryRegistered() {
    return pivotDiscoveryRegistered;
  }

  public void setPivotDiscoveryRegistered(boolean registered) {
    pivotDiscoveryRegistered = registered;
  }

  public boolean isCancellationRequested() {
    return cancellationRequested;
  }

  public void cancelQuery() {
    cancelQueryWith(IQueryExecution::cancel);
  }

  @FunctionalInterface
  private interface CancellationListener {
    void onCancel(Consumer<IQueryExecution> cancel);
  }

  /** Propagate the same cancellation action to discovery children for the entire broadcast. */
  public void cancelQueryWith(Consumer<IQueryExecution> cancel) {
    cancelQuery(null, cancel);
  }

  // A KILL routed to an already published execution must also reach discovery during retry.
  public void cancelQuery(IQueryExecution alreadyCancelled, Consumer<IQueryExecution> cancel) {
    List<CancellationListener> listeners;
    IQueryExecution execution;
    synchronized (this) {
      if (cancellationRequested) {
        return;
      }
      cancellationRequested = true;
      listeners = cancellationListeners == null ? List.of() : cancellationListeners;
      cancellationListeners = null;
      execution = queryExecution;
    }
    for (CancellationListener listener : listeners) {
      listener.onCancel(cancel);
    }
    if (execution != null && execution != alreadyCancelled) {
      cancel.accept(execution);
    }
  }

  public void addCancellationListener(Runnable listener) {
    addCancellationListener(ignored -> listener.run());
  }

  private void addCancellationListener(CancellationListener listener) {
    boolean runImmediately;
    synchronized (this) {
      runImmediately = cancellationRequested;
      if (!runImmediately) {
        if (cancellationListeners == null) {
          cancellationListeners = new ArrayList<>();
        }
        cancellationListeners.add(listener);
      }
    }
    if (runImmediately) {
      listener.onCancel(IQueryExecution::cancel);
    }
  }

  private synchronized void removeCancellationListener(CancellationListener listener) {
    if (cancellationListeners != null) {
      cancellationListeners.remove(listener);
    }
  }

  public void setParentQueryContext(MPPQueryContext parent) {
    CancellationListener listener = this::cancelQueryWith;
    detachFromParent = () -> parent.removeCancellationListener(listener);
    parent.addCancellationListener(listener);
  }

  public void setQueryExecution(IQueryExecution execution) {
    boolean cancelImmediately;
    synchronized (this) {
      queryExecution = execution;
      cancelImmediately = cancellationRequested;
    }
    if (cancelImmediately) {
      execution.cancel();
    }
  }

  public void setQueryType(QueryType queryType) {
    this.queryType = queryType;
  }

  public boolean isUdfForbidden() {
    return udfForbidden;
  }

  public void setUdfForbidden(boolean udfForbidden) {
    this.udfForbidden = udfForbidden;
  }

  public boolean hasVariantColumn() {
    return hasVariantColumn;
  }

  public void setHasVariantColumn(boolean hasVariantColumn) {
    this.hasVariantColumn = hasVariantColumn;
  }

  public ResultNodeContext getResultNodeContext() {
    return resultNodeContext;
  }

  public TEndPoint getLocalDataBlockEndpoint() {
    return localDataBlockEndpoint;
  }

  public TEndPoint getLocalInternalEndpoint() {
    return localInternalEndpoint;
  }

  public SessionInfo getSession() {
    return session;
  }

  public void setSession(SessionInfo session) {
    this.session = session;
  }

  public long getStartTime() {
    return startTime;
  }

  public void setStartTime(long startTime) {
    this.startTime = startTime;
  }

  public DeviceEntryIOContext getOrCreateDeviceEntryIOContext() {
    if (deviceEntryIOContext == null) {
      deviceEntryIOContext = new DeviceEntryIOContext(this);
    }
    return deviceEntryIOContext;
  }

  public void setDeviceEntrySpilled() {
    deviceEntrySpilled = true;
  }

  public boolean isDeviceEntrySpilled() {
    return deviceEntrySpilled;
  }

  public void addFailedEndPoint(TEndPoint endPoint) {
    this.endPointBlackList.add(endPoint);
  }

  public Set<TEndPoint> getEndPointBlackList() {
    return endPointBlackList;
  }

  public TRegionReplicaSet getMainFragmentLocatedRegion() {
    return this.mainFragmentLocatedRegion;
  }

  public void setMainFragmentLocatedRegion(TRegionReplicaSet region) {
    this.mainFragmentLocatedRegion = region;
  }

  public TypeProvider getTypeProvider() {
    return typeProvider;
  }

  public String getSql() {
    return sql;
  }

  public Set<SchemaLockType> getAcquiredLocks() {
    return acquiredLocks;
  }

  public boolean addAcquiredLock(final SchemaLockType lockType) {
    return acquiredLocks.add(lockType);
  }

  // used for tree model
  public void generateGlobalTimeFilter(Analysis analysis) {
    this.globalTimeFilter =
        PredicateUtils.convertPredicateToTimeFilter(analysis.getGlobalTimePredicate());
  }

  // used for table model
  public void setGlobalTimeFilter(Filter globalTimeFilter) {
    this.globalTimeFilter = globalTimeFilter;
  }

  public Filter getGlobalTimeFilter() {
    // time filter may be stateful, so we need to copy it
    return globalTimeFilter != null ? globalTimeFilter.copy() : null;
  }

  public ZoneId getZoneId() {
    return session.getZoneId();
  }

  public void setExplainType(ExplainType explainType) {
    this.explainType = explainType;
  }

  public ExplainType getExplainType() {
    return explainType;
  }

  public void setExplainOutputFormat(ExplainOutputFormat explainOutputFormat) {
    this.explainOutputFormat = explainOutputFormat;
  }

  public ExplainOutputFormat getExplainOutputFormat() {
    return explainOutputFormat;
  }

  public boolean isExplainAnalyze() {
    return explainType == ExplainType.EXPLAIN_ANALYZE;
  }

  public boolean isExplain() {
    return explainType == ExplainType.EXPLAIN;
  }

  public void setVerbose(boolean verbose) {
    this.verbose = verbose;
  }

  public boolean isVerbose() {
    return verbose;
  }

  public long getAnalyzeCost() {
    return queryPlanStatistics.getAnalyzeCost();
  }

  public long getDistributionPlanCost() {
    return queryPlanStatistics.getDistributionPlanCost();
  }

  public long getFetchPartitionCost() {
    if (queryPlanStatistics == null) {
      return 0;
    }
    return queryPlanStatistics.getFetchPartitionCost();
  }

  public long getFetchSchemaCost() {
    if (queryPlanStatistics == null) {
      return 0;
    }
    return queryPlanStatistics.getFetchSchemaCost();
  }

  public long getLogicalPlanCost() {
    return queryPlanStatistics.getLogicalPlanCost();
  }

  public long getLogicalOptimizationCost() {
    return queryPlanStatistics.getLogicalOptimizationCost();
  }

  public void recordDispatchCost(long dispatchCost) {
    if (queryPlanStatistics == null) {
      queryPlanStatistics = new QueryPlanStatistics();
    }
    queryPlanStatistics.recordDispatchCost(dispatchCost);
  }

  public long getDispatchCost() {
    return queryPlanStatistics.getDispatchCost();
  }

  public void recordDeviceEntryDiskIODuringFetchSchema(long bytes, long timeCost) {
    getOrCreateQueryPlanStatistics().recordDeviceEntryDiskIODuringFetchSchema(bytes, timeCost);
  }

  public void recordDeviceEntryDiskIODuringDistributionPlan(long bytes, long timeCost) {
    getOrCreateQueryPlanStatistics().recordDeviceEntryDiskIODuringDistributionPlan(bytes, timeCost);
  }

  public void recordDeviceEntryCount(long count) {
    getOrCreateQueryPlanStatistics().recordDeviceEntryCount(count);
  }

  /** Records coordinator-side DeviceEntry spill IO metrics once when the query is released. */
  public void recordDeviceEntryDiskIOMetricsOnRelease() {
    if (queryPlanStatistics == null
        || !deviceEntryDiskIOMetricsRecorded.compareAndSet(false, true)) {
      return;
    }
    SeriesScanCostMetricSet.getInstance()
        .recordDeviceEntryDiskIOMetrics(
            queryPlanStatistics.getDiskIOSizeForDeviceEntryDuringFetchSchema(),
            queryPlanStatistics.getDiskIOTimeCostForDeviceEntryDuringFetchSchema(),
            queryPlanStatistics.getDiskIOSizeForDeviceEntryDuringDistributionPlan(),
            queryPlanStatistics.getDiskIOTimeCostForDeviceEntryDuringDistributionPlan());
  }

  public long getDiskIOSizeForDeviceEntryDuringFetchSchema() {
    return queryPlanStatistics == null
        ? 0
        : queryPlanStatistics.getDiskIOSizeForDeviceEntryDuringFetchSchema();
  }

  public long getDiskIOTimeCostForDeviceEntryDuringFetchSchema() {
    return queryPlanStatistics == null
        ? 0
        : queryPlanStatistics.getDiskIOTimeCostForDeviceEntryDuringFetchSchema();
  }

  public long getDiskIOSizeForDeviceEntryDuringDistributionPlan() {
    return queryPlanStatistics == null
        ? 0
        : queryPlanStatistics.getDiskIOSizeForDeviceEntryDuringDistributionPlan();
  }

  public long getDiskIOTimeCostForDeviceEntryDuringDistributionPlan() {
    return queryPlanStatistics == null
        ? 0
        : queryPlanStatistics.getDiskIOTimeCostForDeviceEntryDuringDistributionPlan();
  }

  public long getDeviceEntryCount() {
    return queryPlanStatistics == null ? 0 : queryPlanStatistics.getDeviceEntryCount();
  }

  private QueryPlanStatistics getOrCreateQueryPlanStatistics() {
    if (queryPlanStatistics == null) {
      queryPlanStatistics = new QueryPlanStatistics();
    }
    return queryPlanStatistics;
  }

  public void setAnalyzeCost(long analyzeCost) {
    if (queryPlanStatistics == null) {
      queryPlanStatistics = new QueryPlanStatistics();
    }
    queryPlanStatistics.setAnalyzeCost(analyzeCost);
  }

  public void setDistributionPlanCost(long distributionPlanCost) {
    if (queryPlanStatistics == null) {
      queryPlanStatistics = new QueryPlanStatistics();
    }
    queryPlanStatistics.setDistributionPlanCost(distributionPlanCost);
  }

  public void setFetchPartitionCost(long fetchPartitionCost) {
    if (queryPlanStatistics == null) {
      queryPlanStatistics = new QueryPlanStatistics();
    }
    queryPlanStatistics.setFetchPartitionCost(fetchPartitionCost);
  }

  public void setFetchSchemaCost(long fetchSchemaCost) {
    if (queryPlanStatistics == null) {
      queryPlanStatistics = new QueryPlanStatistics();
    }
    queryPlanStatistics.setFetchSchemaCost(fetchSchemaCost);
  }

  public void setLogicalPlanCost(long logicalPlanCost) {
    if (queryPlanStatistics == null) {
      queryPlanStatistics = new QueryPlanStatistics();
    }
    queryPlanStatistics.setLogicalPlanCost(logicalPlanCost);
  }

  public void setLogicalOptimizationCost(long logicalOptimizeCost) {
    if (queryPlanStatistics == null) {
      queryPlanStatistics = new QueryPlanStatistics();
    }
    queryPlanStatistics.setLogicalOptimizationCost(logicalOptimizeCost);
  }

  // region =========== FE memory related, make sure its not called concurrently ===========

  /**
   * This method does not require concurrency control because the query plan is generated in a
   * single-threaded manner.
   */
  public void reserveMemoryForFrontEnd(final long bytes) {
    try {
      this.memoryReservationManager.reserveMemoryCumulatively(bytes);
    } catch (MemoryNotEnoughException e) {
      if (reservingMemoryForSchemaTree) {
        throw e;
      }
      throw enrichResultSetColumnMemoryNotEnoughException(e, bytes);
    }
  }

  public void reserveMemoryForFrontEndImmediately() {
    try {
      this.memoryReservationManager.reserveMemoryImmediately();
    } catch (MemoryNotEnoughException e) {
      if (reservingMemoryForSchemaTree) {
        throw e;
      }
      throw enrichResultSetColumnMemoryNotEnoughException(e, extractRequestedMemory(e));
    }
  }

  public void reserveMemoryForTimePartitionSlots(final long bytes) {
    try {
      this.memoryReservationManager.reserveMemoryCumulatively(bytes);
    } catch (MemoryNotEnoughException e) {
      long requestedBytes = bytes;
      long freeBytes;
      if (e instanceof OperatorMemoryNotEnoughException memoryFailure) {
        requestedBytes = memoryFailure.getRequestedBytes();
        freeBytes = memoryFailure.getFreeBytes();
      } else {
        freeBytes = LocalExecutionPlanner.getInstance().getFreeMemoryForOperators();
      }
      throw new MemoryNotEnoughException(
          String.format(
              Locale.ROOT,
              DataNodeQueryMessages
                  .EXCEPTION_NOT_ENOUGH_MEMORY_WHILE_ANALYZING_TIME_PARTITIONS_NARROW_THE_QUERY_TIME_RANGE_OR_INCREASE_QUERY_MEMORY_MEMORY_DETAILS_REQUESTED_THIS_TIME_ARG_CURRENT_FREE_MEMORY_ARG_ORIGINAL_ERROR_ARG_37676B2A,
              formatBytes(requestedBytes),
              formatBytes(freeBytes),
              e.getMessage()));
    }
  }

  public void finishResultSetColumnMemoryTracking() {
    // Column expansion has finished. Later partition/planning reservations must not be diagnosed
    // as excessive result columns just because this context still contains column statistics.
    resultSetColumnMemoryTrackingEnabled = false;
  }

  public void releaseAllMemoryReservedForFrontEnd() {
    this.memoryReservationManager.releaseAllReservedMemory();
  }

  public void releaseMemoryReservedForFrontEnd(final long bytes) {
    this.memoryReservationManager.releaseMemoryCumulatively(bytes);
  }

  public void initResultSetColumnMemoryTracking(
      long seriesLimit, long seriesOffset, boolean alignByDevice) {
    resetResultSetColumnMemoryTracking();
    resultSetColumnMemoryTrackingEnabled = true;
    seriesLimitForResultSetColumnTracking = seriesLimit;
    seriesOffsetForResultSetColumnTracking = seriesOffset;
    alignByDeviceForResultSetColumnTracking = alignByDevice;
  }

  public void recordMatchedSourceColumnsForResultSet(long columnCount) {
    if (resultSetColumnMemoryTrackingEnabled && columnCount > 0) {
      matchedSourceColumnsForResultSet += columnCount;
    }
  }

  public void recordExpandedSourceColumnForResultSet(long memoryCost) {
    if (!resultSetColumnMemoryTrackingEnabled) {
      return;
    }
    expandedSourceColumnsForResultSet++;
    sourceColumnMemoryCostForResultSet += Math.max(memoryCost, 0);
  }

  public void recordGeneratedResultSetColumn(long memoryCost) {
    if (!resultSetColumnMemoryTrackingEnabled) {
      return;
    }
    generatedResultSetColumns++;
    generatedResultSetColumnMemoryCost += Math.max(memoryCost, 0);
  }

  public void recordSchemaFetchDeserializedColumns(long columnCount) {
    if (columnCount > 0) {
      schemaFetchDeserializedColumnCount += columnCount;
    }
  }

  private void resetResultSetColumnMemoryTracking() {
    resultSetColumnMemoryTrackingEnabled = false;
    alignByDeviceForResultSetColumnTracking = false;
    seriesLimitForResultSetColumnTracking = 0;
    seriesOffsetForResultSetColumnTracking = 0;
    matchedSourceColumnsForResultSet = 0;
    expandedSourceColumnsForResultSet = 0;
    sourceColumnMemoryCostForResultSet = 0;
    generatedResultSetColumns = 0;
    generatedResultSetColumnMemoryCost = 0;
    schemaFetchEstimatedMemoryCost = 0;
    schemaFetchReservedMemoryCost = 0;
    schemaFetchDeserializedColumnCount = 0;
  }

  MemoryNotEnoughException enrichResultSetColumnMemoryNotEnoughException(
      MemoryNotEnoughException e, long requestedBytes) {
    if (!resultSetColumnMemoryTrackingEnabled
        || (matchedSourceColumnsForResultSet == 0
            && expandedSourceColumnsForResultSet == 0
            && generatedResultSetColumns == 0)) {
      return e;
    }

    long freeBytes =
        e instanceof OperatorMemoryNotEnoughException
            ? ((OperatorMemoryNotEnoughException) e).getFreeBytes()
            : LocalExecutionPlanner.getInstance().getFreeMemoryForOperators();
    long failedReservationBytes =
        e instanceof OperatorMemoryNotEnoughException
            ? ((OperatorMemoryNotEnoughException) e).getRequestedBytes()
            : requestedBytes;
    long shortageBytes =
        failedReservationBytes > 0 && failedReservationBytes > freeBytes
            ? failedReservationBytes - freeBytes
            : -1;
    long exceededColumns = estimateExceededColumns(freeBytes, requestedBytes);
    long columnEquivalentShortage =
        exceededColumns > 0
            ? 0
            : estimateColumnEquivalentShortage(freeBytes, failedReservationBytes, requestedBytes);

    return new MemoryNotEnoughException(
        String.format(
            Locale.ROOT,
            DataNodeQueryMessages.RESULT_SET_COLUMN_METADATA_MEMORY_NOT_ENOUGH,
            matchedSourceColumnsForResultSet,
            expandedSourceColumnsForResultSet,
            generatedResultSetColumns,
            exceededColumns > 0
                ? String.format(
                    Locale.ROOT,
                    DataNodeQueryMessages.RESULT_SET_COLUMNS_EXCEED_MEMORY_CAPACITY,
                    exceededColumns)
                : String.format(
                    Locale.ROOT,
                    DataNodeQueryMessages.RESULT_SET_COLUMN_MEMORY_SHORTAGE_EQUIVALENT,
                    columnEquivalentShortage),
            formatSeriesPaginationForDiagnostics(),
            alignByDeviceForResultSetColumnTracking
                ? ""
                : DataNodeQueryMessages.USE_ALIGN_BY_DEVICE_TO_REDUCE_RESULT_COLUMNS,
            shortageBytes > 0
                ? String.format(
                    Locale.ROOT,
                    DataNodeQueryMessages.BY_AT_LEAST_MEMORY_SIZE,
                    formatBytes(shortageBytes))
                : DataNodeQueryMessages.FOR_QUERY_ENGINE_OPERATOR_MEMORY_POOL,
            formatBytes(sourceColumnMemoryCostForResultSet),
            formatBytes(generatedResultSetColumnMemoryCost),
            formatBytes(failedReservationBytes),
            formatBytes(freeBytes),
            e.getMessage()));
  }

  private MemoryNotEnoughException enrichSchemaFetchMemoryNotEnoughException(
      MemoryNotEnoughException e, long requestedBytes) {
    long freeBytes = LocalExecutionPlanner.getInstance().getFreeMemoryForOperators();
    if (!resultSetColumnMemoryTrackingEnabled && schemaFetchDeserializedColumnCount == 0) {
      return e;
    }

    long shortageBytes =
        requestedBytes > 0 && requestedBytes > freeBytes ? requestedBytes - freeBytes : -1;
    long exceededColumns = estimateExceededSchemaFetchColumns(freeBytes, requestedBytes);

    return new MemoryNotEnoughException(
        String.format(
            Locale.ROOT,
            DataNodeQueryMessages.SCHEMA_FETCH_METADATA_MEMORY_NOT_ENOUGH,
            schemaFetchDeserializedColumnCount,
            exceededColumns > 0
                ? String.format(
                    Locale.ROOT,
                    DataNodeQueryMessages.SCHEMA_FETCH_COLUMNS_EXCEED_MEMORY_CAPACITY,
                    exceededColumns)
                : "",
            formatSeriesPaginationForDiagnostics(),
            alignByDeviceForResultSetColumnTracking
                ? ""
                : DataNodeQueryMessages.USE_ALIGN_BY_DEVICE_TO_REDUCE_RESULT_COLUMNS,
            shortageBytes > 0
                ? String.format(
                    Locale.ROOT,
                    DataNodeQueryMessages.BY_AT_LEAST_MEMORY_SIZE,
                    formatBytes(shortageBytes))
                : DataNodeQueryMessages.FOR_QUERY_ENGINE_OPERATOR_MEMORY_POOL,
            formatBytes(schemaFetchEstimatedMemoryCost),
            formatBytes(schemaFetchReservedMemoryCost),
            formatBytes(requestedBytes),
            formatBytes(freeBytes),
            e.getMessage()));
  }

  private long estimateExceededColumns(long freeBytes, long requestedBytes) {
    long avgColumnMemory;
    if (expandedSourceColumnsForResultSet > 0 && sourceColumnMemoryCostForResultSet > 0) {
      avgColumnMemory =
          Math.max(1, sourceColumnMemoryCostForResultSet / expandedSourceColumnsForResultSet);
    } else if (requestedBytes > 0) {
      avgColumnMemory = requestedBytes;
    } else {
      return -1;
    }
    long estimatedCapacity =
        (sourceColumnMemoryCostForResultSet + Math.max(freeBytes, 0)) / avgColumnMemory;
    long columnsToCompare =
        Math.max(matchedSourceColumnsForResultSet, expandedSourceColumnsForResultSet + 1);
    return Math.max(0, columnsToCompare - estimatedCapacity);
  }

  /** Converts a failed batch's memory deficit into an observed-column-size equivalent. */
  private long estimateColumnEquivalentShortage(
      long freeBytes, long failedReservationBytes, long requestedBytes) {
    long avgColumnMemory;
    if (generatedResultSetColumns > 0 && generatedResultSetColumnMemoryCost > 0) {
      avgColumnMemory =
          Math.max(1, divideCeil(generatedResultSetColumnMemoryCost, generatedResultSetColumns));
    } else if (expandedSourceColumnsForResultSet > 0 && sourceColumnMemoryCostForResultSet > 0) {
      avgColumnMemory =
          Math.max(
              1, divideCeil(sourceColumnMemoryCostForResultSet, expandedSourceColumnsForResultSet));
    } else {
      avgColumnMemory = Math.max(1, requestedBytes > 0 ? requestedBytes : failedReservationBytes);
    }

    // The failed allocation proves a shortage, even if memory was released before it was read.
    long shortageBytes = Math.max(1, failedReservationBytes - freeBytes);
    return divideCeil(shortageBytes, avgColumnMemory);
  }

  private long estimateExceededSchemaFetchColumns(long freeBytes, long requestedBytes) {
    if (schemaFetchDeserializedColumnCount <= 0) {
      return -1;
    }

    long avgColumnMemory;
    long columnsToCompare = schemaFetchDeserializedColumnCount;
    if (schemaFetchReservedMemoryCost > 0) {
      avgColumnMemory =
          Math.max(
              1, divideCeil(schemaFetchReservedMemoryCost, schemaFetchDeserializedColumnCount));
      if (requestedBytes > 0) {
        columnsToCompare += Math.max(1, divideCeil(requestedBytes, avgColumnMemory));
      }
    } else if (requestedBytes > 0) {
      avgColumnMemory = Math.max(1, divideCeil(requestedBytes, schemaFetchDeserializedColumnCount));
    } else {
      return -1;
    }

    long estimatedCapacity =
        (schemaFetchReservedMemoryCost + Math.max(freeBytes, 0)) / avgColumnMemory;
    return Math.max(0, columnsToCompare - estimatedCapacity);
  }

  private static long divideCeil(long dividend, long divisor) {
    return dividend / divisor + (dividend % divisor == 0 ? 0 : 1);
  }

  private String formatSeriesPaginationForDiagnostics() {
    return String.format(
        Locale.ROOT,
        DataNodeQueryMessages.SERIES_PAGINATION_FOR_DIAGNOSTICS,
        seriesLimitForResultSetColumnTracking > 0
            ? String.format(Locale.ROOT, "%,d", seriesLimitForResultSetColumnTracking)
            : DataNodeQueryMessages.NOT_SET,
        seriesOffsetForResultSetColumnTracking);
  }

  private static long extractRequestedMemory(MemoryNotEnoughException e) {
    String message = e.getMessage();
    if (message == null) {
      return -1;
    }
    String marker = "the memory requested this time is ";
    int start = message.indexOf(marker);
    if (start < 0) {
      return -1;
    }
    start += marker.length();
    int end = message.indexOf('B', start);
    if (end < 0) {
      return -1;
    }
    try {
      return Long.parseLong(message.substring(start, end));
    } catch (NumberFormatException ignored) {
      return -1;
    }
  }

  private static String formatBytes(long bytes) {
    if (bytes < 0) {
      return DataNodeQueryMessages.UNKNOWN;
    }
    if (bytes < 1024) {
      return bytes + " B";
    }
    double value = bytes;
    String[] units = {"B", "KB", "MB", "GB", "TB"};
    int unitIndex = 0;
    while (value >= 1024 && unitIndex < units.length - 1) {
      value /= 1024;
      unitIndex++;
    }
    return String.format(Locale.ROOT, "%.2f %s (%d B)", value, units[unitIndex], bytes);
  }

  public boolean useSampledAvgTimeseriesOperandMemCost() {
    return numsOfSampledTimeseriesOperand >= MIN_SIZE_TO_USE_SAMPLED_TIMESERIES_OPERAND_MEM_COST;
  }

  public long getAvgTimeseriesOperandMemCost() {
    return (long) avgTimeseriesOperandMemCost;
  }

  public void calculateAvgTimeseriesOperandMemCost(long current) {
    numsOfSampledTimeseriesOperand++;
    avgTimeseriesOperandMemCost +=
        (current - avgTimeseriesOperandMemCost) / numsOfSampledTimeseriesOperand;
  }

  // endregion

  public boolean needUpdateScanNumForLastQuery() {
    return needUpdateScanNumForLastQuery;
  }

  public void setNeedUpdateScanNumForLastQuery(boolean needUpdateScanNumForLastQuery) {
    this.needUpdateScanNumForLastQuery = needUpdateScanNumForLastQuery;
  }

  public Optional<String> getDatabaseName() {
    return session.getDatabaseName();
  }

  public boolean isUserQuery() {
    return userQuery;
  }

  public boolean isQuery() {
    return queryType == QueryType.READ || queryType == QueryType.READ_WRITE;
  }

  public void setUserQuery(boolean userQuery) {
    this.userQuery = userQuery;
  }

  public boolean needSetHighestPriority() {
    return needSetHighestPriority;
  }

  public void setNeedSetHighestPriority(boolean needSetHighestPriority) {
    this.needSetHighestPriority = needSetHighestPriority;
  }

  public boolean isDebug() {
    return debug;
  }

  public void setDebug(boolean debug) {
    this.debug = debug;
  }

  public boolean isInnerTriggeredQuery() {
    return innerTriggeredQuery;
  }

  public void setInnerTriggeredQuery(boolean innerTriggeredQuery) {
    this.innerTriggeredQuery = innerTriggeredQuery;
  }

  public void addCteMaterializationCost(Table table, long cost) {
    cteMaterializationCosts.put(NodeRef.of(table), cost);
  }

  public Map<NodeRef<Table>, Long> getCteMaterializationCosts() {
    return cteMaterializationCosts;
  }

  public void addCteQuery(Table table, Query query) {
    cteQueries.put(NodeRef.of(table), query);
  }

  public synchronized PivotInputStore getPivotInputStore(PivotRelation relation) {
    NodeRef<PivotRelation> key = NodeRef.of(relation);
    return pivotInputStores == null
        ? borrowedPivotInputStores.get(key)
        : pivotInputStores.getOrDefault(key, borrowedPivotInputStores.get(key));
  }

  public Map<NodeRef<PivotRelation>, PivotInputStore> getPivotInputStores() {
    if (pivotInputStores == null) {
      return borrowedPivotInputStores;
    }
    synchronized (this) {
      if (pivotInputStores == null) {
        return borrowedPivotInputStores;
      }
      if (borrowedPivotInputStores.isEmpty()) {
        return Map.copyOf(pivotInputStores);
      }
      Map<NodeRef<PivotRelation>, PivotInputStore> stores = new HashMap<>(borrowedPivotInputStores);
      stores.putAll(pivotInputStores);
      return Map.copyOf(stores);
    }
  }

  public void borrowPivotInputStores(Map<NodeRef<PivotRelation>, PivotInputStore> stores) {
    if (!stores.isEmpty()) {
      borrowedPivotInputStores = Map.copyOf(stores);
    }
  }

  public synchronized void addPivotInputStore(PivotRelation relation, PivotInputStore store) {
    // Cancellation may have released the previous stores while discovery was reading its last
    // batch.
    if (cancellationRequested) {
      checkTimeOut();
    }
    if (pivotInputStores == null) {
      pivotInputStores = new HashMap<>();
    }
    PivotInputStore previous = pivotInputStores.put(NodeRef.of(relation), store);
    if (previous != null && previous != store) {
      previous.clear();
    }
  }

  public void releaseOwnedPivotInputStores() {
    if (pivotInputStores == null) {
      return;
    }
    Map<NodeRef<PivotRelation>, PivotInputStore> owned;
    synchronized (this) {
      owned = pivotInputStores;
      pivotInputStores = null;
    }
    if (owned != null) {
      owned.values().forEach(PivotInputStore::clear);
    }
  }

  public void releasePivotInputStores() {
    Runnable detach = detachFromParent;
    if (detach != null) {
      detach.run();
      detachFromParent = null;
    }
    releaseOwnedPivotInputStores();
    if (!borrowedPivotInputStores.isEmpty()) {
      borrowedPivotInputStores = Map.of();
    }
  }

  public Map<NodeRef<Table>, Query> getCteQueries() {
    return cteQueries;
  }

  public CteDataStore getCteDataStore(Table table) {
    Query query = cteQueries.get(NodeRef.of(table));
    if (query == null) {
      return null;
    }
    return query.getCteDataStore();
  }

  public void setCteQueries(Map<NodeRef<Table>, Query> cteQueries) {
    this.cteQueries = cteQueries;
  }

  public void addSubQueryTables(Query query, List<Identifier> tables) {
    subQueryTables.put(NodeRef.of(query), tables);
  }

  public List<Identifier> getTables(Query query) {
    return subQueryTables.getOrDefault(NodeRef.of(query), ImmutableList.of());
  }

  public void addCteExplainResult(Table table, Pair<Integer, List<String>> cteExplainResult) {
    cteExplainResults.put(NodeRef.of(table), cteExplainResult);
  }

  public Map<NodeRef<Table>, Pair<Integer, List<String>>> getCteExplainResults() {
    return cteExplainResults;
  }

  // ================= Authentication Interfaces =========================

  private AuditEventType auditEventType;

  private AuditLogOperation auditLogOperation;

  private List<PrivilegeType> privilegeTypeList;

  private String databaseName;

  private boolean result;

  @Override
  public long getUserId() {
    return session.getUserId();
  }

  @Override
  public String getUsername() {
    return session.getUserName();
  }

  @Override
  public boolean isInternalDatabaseSession() {
    return session != null && session.isInternalDatabaseSession();
  }

  public boolean isInternalRpcSession() {
    return session != null && session.isInternalRpcSession();
  }

  @Override
  public String getCliHostname() {
    if (session == null || session.getCliHostname() == null) {
      return "UNKNOWN";
    }
    return session.getCliHostname();
  }

  @Override
  public AuditEventType getAuditEventType() {
    return auditEventType;
  }

  @Override
  public IAuditEntity setAuditEventType(AuditEventType auditEventType) {
    this.auditEventType = auditEventType;
    return this;
  }

  @Override
  public AuditLogOperation getAuditLogOperation() {
    return auditLogOperation;
  }

  @Override
  public IAuditEntity setAuditLogOperation(AuditLogOperation auditLogOperation) {
    this.auditLogOperation = auditLogOperation;
    return this;
  }

  @Override
  public List<PrivilegeType> getPrivilegeTypes() {
    return privilegeTypeList;
  }

  @Override
  public String getPrivilegeTypeString() {
    return privilegeTypeList.toString();
  }

  @Override
  public IAuditEntity setPrivilegeType(PrivilegeType privilegeType) {
    this.privilegeTypeList = Collections.singletonList(privilegeType);
    return this;
  }

  @Override
  public IAuditEntity setPrivilegeTypes(List<PrivilegeType> privilegeTypes) {
    this.privilegeTypeList = privilegeTypes;
    return this;
  }

  @Override
  public boolean getResult() {
    return result;
  }

  @Override
  public IAuditEntity setResult(boolean result) {
    this.result = result;
    return this;
  }

  @Override
  public String getDatabase() {
    return databaseName;
  }

  @Override
  public IAuditEntity setDatabase(String database) {
    this.databaseName = database;
    return this;
  }

  @Override
  public String getSqlString() {
    return auditSqlString;
  }

  @Override
  public IAuditEntity setSqlString(String sqlString) {
    this.auditSqlString = sqlString;
    return this;
  }

  // ================= Query Extension State =========================

  /**
   * Returns the extension state stored under {@code stateType}, or {@code null} if no state has
   * been created for this query context.
   */
  public <T> T getExtensionState(Class<T> stateType) {
    Objects.requireNonNull(stateType);
    ConcurrentHashMap<Class<?>, Object> states = extensionStates;
    return states == null ? null : stateType.cast(states.get(stateType));
  }

  /**
   * Returns the extension state stored under {@code stateType}, creating it through {@code
   * supplier} if absent. The supplier is invoked at most once per state type for this context and
   * must return a non-null value.
   */
  public <T> T getOrCreateExtensionState(Class<T> stateType, Supplier<T> supplier) {
    Objects.requireNonNull(stateType);
    Objects.requireNonNull(supplier);
    ConcurrentHashMap<Class<?>, Object> states = extensionStates;
    if (states == null) {
      synchronized (this) {
        states = extensionStates;
        if (states == null) {
          states = new ConcurrentHashMap<>();
          extensionStates = states;
        }
      }
    }
    Object existing = states.get(stateType);
    if (existing != null) {
      return stateType.cast(existing);
    }
    synchronized (states) {
      existing = states.get(stateType);
      if (existing != null) {
        return stateType.cast(existing);
      }
      T created = Objects.requireNonNull(supplier.get());
      states.put(stateType, created);
      return created;
    }
  }

  // ================= Authentication Interfaces =========================
}
