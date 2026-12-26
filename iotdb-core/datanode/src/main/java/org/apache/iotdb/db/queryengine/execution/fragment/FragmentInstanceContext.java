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

package org.apache.iotdb.db.queryengine.execution.fragment;

import org.apache.iotdb.calc.exception.MemoryNotEnoughException;
import org.apache.iotdb.calc.exception.QueryProcessException;
import org.apache.iotdb.calc.metric.QueryExecutionMetricSet;
import org.apache.iotdb.calc.plan.planner.memory.MemoryReservationManager;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.audit.UserEntity;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.path.AlignedFullPath;
import org.apache.iotdb.commons.path.IFullPath;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.utils.TimestampPrecisionUtils;
import org.apache.iotdb.commons.udf.service.UDFClassLoaderManager;
import org.apache.iotdb.commons.utils.RegexUtils;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.DeviceContext;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.execution.schedule.DriverTaskAbortedException;
import org.apache.iotdb.db.queryengine.metric.DriverSchedulerMetricSet;
import org.apache.iotdb.db.queryengine.metric.QueryRelatedResourceMetricSet;
import org.apache.iotdb.db.queryengine.metric.QueryResourceMetricSet;
import org.apache.iotdb.db.queryengine.metric.SeriesScanCostMetricSet;
import org.apache.iotdb.db.queryengine.plan.planner.memory.ThreadSafeMemoryReservationManager;
import org.apache.iotdb.db.queryengine.plan.planner.plan.TimePredicate;
import org.apache.iotdb.db.queryengine.plan.relational.function.tvf.read_tsfile.ExternalTsFileQueryDataSource;
import org.apache.iotdb.db.queryengine.plan.relational.function.tvf.read_tsfile.ExternalTsFileQueryResource;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.IDataRegionForQuery;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.dataregion.read.IQueryDataSource;
import org.apache.iotdb.db.storageengine.dataregion.read.QueryDataSource;
import org.apache.iotdb.db.storageengine.dataregion.read.QueryDataSourceForRegionScan;
import org.apache.iotdb.db.storageengine.dataregion.read.QueryDataSourceType;
import org.apache.iotdb.db.storageengine.dataregion.read.control.FileReaderManager;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.utils.datastructure.TVList;
import org.apache.iotdb.mpp.rpc.thrift.TFetchFragmentInstanceStatisticsResp;

import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.read.filter.factory.FilterFactory;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.ZoneId;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.iotdb.calc.metric.QueryExecutionMetricSet.AGGREGATION_FROM_RAW_DATA;
import static org.apache.iotdb.calc.metric.QueryExecutionMetricSet.AGGREGATION_FROM_STATISTICS;
import static org.apache.iotdb.calc.metric.QueryExecutionMetricSet.AGGREGATION_OPERATOR_FROM_RAW_DATA;
import static org.apache.iotdb.calc.metric.QueryExecutionMetricSet.QUERY_RESOURCE_INIT;
import static org.apache.iotdb.commons.utils.ErrorHandlingCommonUtils.getRootCause;
import static org.apache.iotdb.db.queryengine.metric.DriverSchedulerMetricSet.BLOCK_QUEUED_TIME;
import static org.apache.iotdb.db.queryengine.metric.DriverSchedulerMetricSet.READY_QUEUED_TIME;
import static org.apache.iotdb.db.storageengine.dataregion.VirtualDataRegion.EMPTY_QUERY_DATA_SOURCE;
import static org.apache.iotdb.db.storageengine.dataregion.VirtualDataRegion.UNFINISHED_QUERY_DATA_SOURCE;
import static org.apache.iotdb.rpc.TSStatusCode.DATE_OUT_OF_RANGE;
import static org.apache.iotdb.rpc.TSStatusCode.SEMANTIC_ERROR;

public class FragmentInstanceContext extends QueryContext {

  private static final Logger LOGGER = LoggerFactory.getLogger(FragmentInstanceContext.class);
  private static final IoTDBConfig CONFIG = IoTDBDescriptor.getInstance().getConfig();
  private static final CommonConfig COMMON_CONFIG = CommonDescriptor.getInstance().getConfig();
  private static final long END_TIME_INITIAL_VALUE = -1L;
  // wait over 5s for driver to close is abnormal
  private static final long LONG_WAIT_DURATION = 5_000_000_000L;
  private static final int MODS_MEMORY_ESTIMATE_READ_INTERVAL = 10_000;
  private final FragmentInstanceId id;
  private UDFClassLoaderManager.QueryScope udfQueryScope;

  private final FragmentInstanceStateMachine stateMachine;

  private final MemoryReservationManager memoryReservationManager;

  // Initialized after the complete local plan is generated, before drivers start. Both are zero
  // when this FI uses independent per-plan-node exchange quotas.
  private long inputMaxBytes;
  private long outputMaxBytes;

  protected IDataRegionForQuery dataRegion;
  private Filter globalTimeFilter;
  private List<TimeRange> globalTimeFilterTimeRanges;

  // it will only be used once, after sharedQueryDataSource being inited, it will be set to null
  private List<IFullPath> sourcePaths;

  private boolean singleSourcePath = false;

  // Used for region scan, relating methods are to be added.
  private Map<IDeviceID, DeviceContext> devicePathsToContext;

  private ExternalTsFileQueryResource externalTsFileQueryResource;
  private boolean externalTsFileQueryResourceRetained;

  // Shared by all scan operators in this fragment instance to avoid memory problem
  protected IQueryDataSource sharedQueryDataSource;

  /** closed tsfile used in this fragment instance. */
  private Set<TsFileResource> closedFilePaths;

  /** unClosed tsfile used in this fragment instance. */
  private Set<TsFileResource> unClosedFilePaths;

  private final Set<QueryDataSourceLease> batchQueryDataSourceLeases =
      ConcurrentHashMap.newKeySet();

  /** check if there is tmp file to be deleted. */
  private boolean mayHaveTmpFile = false;

  // null for all time partitions
  // empty for zero time partitions
  private List<Long> timePartitions;

  // Queries can start before the data regions finish recovering after a restart. During that
  // window the time index may still change from FILE TIME INDEX to DEVICE TIME INDEX, so an
  // absent device must not be treated as corruption or remembered as absent.
  private boolean isStorageEngineRecovering = false;

  private QueryDataSourceType queryDataSourceType = QueryDataSourceType.SERIES_SCAN;

  private final AtomicLong startNanos = new AtomicLong();
  private final AtomicLong endNanos = new AtomicLong();

  private final AtomicReference<Long> executionStartTime = new AtomicReference<>();
  private final AtomicReference<Long> lastExecutionStartTime = new AtomicReference<>();
  private final AtomicReference<Long> executionEndTime = new AtomicReference<>();

  private CountDownLatch allDriversClosed;

  // session info
  private SessionInfo sessionInfo;

  // Outer query deadline (startTime + timeout) for IoTDBLocal UDF
  private long outerQueryDeadlineMs = -1L;
  private long exchangeDeadlineMs = -1L;

  private QueryAttemptRegistry.Registration queryAttemptRegistration;
  private boolean executionInitialized;
  private DataNodeQueryContext dataNodeQueryContext;

  // Used for EXPLAIN ANALYZE to cache statistics result when the FI is finished,
  // it will not be released until it's fetched.
  private TFetchFragmentInstanceStatisticsResp fragmentInstanceStatistics = null;

  private final AtomicLong initQueryDataSourceCost = new AtomicLong(0);
  private final AtomicInteger initQueryDataSourceRetryCount = new AtomicInteger(0);
  private final AtomicLong readyQueueTime = new AtomicLong(0);
  private final AtomicLong blockQueueTime = new AtomicLong(0);
  private final AtomicLong scanAggregationFromRawDataCost = new AtomicLong(0);
  private final AtomicLong scanAggregationFromStatisticsCost = new AtomicLong(0);
  private final AtomicLong aggregationOperatorFromRawDataCost = new AtomicLong(0);
  private final AtomicLong unclosedSeqFileNum = new AtomicLong(0);
  private final AtomicLong unclosedUnseqFileNum = new AtomicLong(0);
  private final AtomicLong closedSeqFileNum = new AtomicLong(0);
  private final AtomicLong closedUnseqFileNum = new AtomicLong(0);
  private boolean highestPriority = false;

  // accessed value columns on each referenced AlignedTVList.
  private Map<TVList, Set<Integer>> alignedTVListColumnAccessMap = new ConcurrentHashMap<>();

  public static FragmentInstanceContext createFragmentInstanceContext(
      FragmentInstanceId id,
      FragmentInstanceStateMachine stateMachine,
      SessionInfo sessionInfo,
      long outerQueryDeadlineMs,
      boolean debug,
      boolean isVerbose) {
    FragmentInstanceContext instanceContext =
        new FragmentInstanceContext(id, stateMachine, sessionInfo, debug, isVerbose);
    instanceContext.outerQueryDeadlineMs = outerQueryDeadlineMs;
    instanceContext.initialize();
    instanceContext.start();
    return instanceContext;
  }

  // This method is only used in groupby
  public static FragmentInstanceContext createFragmentInstanceContext(
      FragmentInstanceId id,
      FragmentInstanceStateMachine stateMachine,
      SessionInfo sessionInfo,
      IDataRegionForQuery dataRegion,
      Filter timeFilter,
      boolean debug,
      boolean isVerbose) {
    FragmentInstanceContext instanceContext =
        new FragmentInstanceContext(
            id, stateMachine, sessionInfo, dataRegion, timeFilter, debug, isVerbose);
    instanceContext.initialize();
    instanceContext.start();
    return instanceContext;
  }

  public static FragmentInstanceContext createFragmentInstanceContext(
      FragmentInstanceId id,
      FragmentInstanceStateMachine stateMachine,
      SessionInfo sessionInfo,
      IDataRegionForQuery dataRegion,
      TimePredicate globalTimePredicate,
      DataNodeQueryContext dataNodeQueryContext,
      long outerQueryDeadlineMs,
      boolean debug,
      boolean isVerbose) {
    FragmentInstanceContext instanceContext =
        new FragmentInstanceContext(
            id,
            stateMachine,
            sessionInfo,
            dataRegion,
            globalTimePredicate,
            dataNodeQueryContext,
            outerQueryDeadlineMs,
            debug,
            isVerbose);
    instanceContext.initialize();
    instanceContext.start();
    return instanceContext;
  }

  public static FragmentInstanceContext createFragmentInstanceContextForCompaction(long queryId) {
    // Compaction is scheduled after this region's file resources have recovered.
    return new FragmentInstanceContext(queryId, null, null, null, false, false);
  }

  public void setQueryDataSourceType(QueryDataSourceType queryDataSourceType) {
    this.queryDataSourceType = queryDataSourceType;
  }

  @Override
  public boolean isExternalTsFileScan() {
    return queryDataSourceType == QueryDataSourceType.EXTERNAL_TSFILE_SCAN;
  }

  /**
   * Record columns of the AlignedTVList accessed by the query. This method is called from
   * prepareTvListMapForQuery with tvList.lockQueryList() held. Even though the HashSet inside
   * alignedTVListColumnAccessMap is not thread-safe, the calling pattern guarantees thread safety
   * without requiring additional synchronization.
   *
   * @param tvList the TVList being accessed
   * @param columnIndexList list of column indices being accessed
   */
  public void putAccessedColumns(TVList tvList, List<Integer> columnIndexList) {
    Set<Integer> accessedColumns =
        alignedTVListColumnAccessMap.computeIfAbsent(tvList, ignored -> new HashSet<>());
    columnIndexList.stream()
        .filter(Objects::nonNull)
        .forEach(
            index -> {
              if (index >= 0) {
                accessedColumns.add(index);
              }
            });
  }

  /** Remove column-access metadata for an unpublished TVList when clone preparation fails. */
  public void removeAccessedColumns(TVList tvList) {
    alignedTVListColumnAccessMap.remove(tvList);
  }

  /**
   * Get columns of the AlignedTVList accessed by the query. This method is called from
   * prepareTvListMapForQuery with tvList.lockQueryList() held, ensuring that no other thread can
   * change accessed columns for the same TVList concurrently.
   *
   * @param tvList the TVList being accessed
   * @return set of column indices being accessed, or null if the TVList is not tracked by this
   *     query. An empty (non-null) set means the TVList is tracked but only the time column is
   *     accessed (e.g. a time-only scan), which is different from being untracked.
   */
  @Override
  public Set<Integer> getAccessedAlignedColumns(TVList tvList) {
    Set<Integer> accessedColumns = alignedTVListColumnAccessMap.get(tvList);
    return accessedColumns == null ? null : Collections.unmodifiableSet(accessedColumns);
  }

  @TestOnly
  public static FragmentInstanceContext createFragmentInstanceContext(
      FragmentInstanceId id, FragmentInstanceStateMachine stateMachine) {
    FragmentInstanceContext instanceContext =
        new FragmentInstanceContext(
            id,
            stateMachine,
            new SessionInfo(1, new UserEntity(666, "test", "127.0.0.1"), ZoneId.systemDefault()),
            false,
            false);
    instanceContext.initialize();
    instanceContext.start();
    return instanceContext;
  }

  @TestOnly
  public static FragmentInstanceContext createFragmentInstanceContext(
      FragmentInstanceId id,
      FragmentInstanceStateMachine stateMachine,
      MemoryReservationManager memoryReservationManager) {
    FragmentInstanceContext instanceContext =
        new FragmentInstanceContext(
            id,
            stateMachine,
            new SessionInfo(1, new UserEntity(666, "test", "127.0.0.1"), ZoneId.systemDefault()),
            memoryReservationManager,
            false,
            false);
    instanceContext.initialize();
    instanceContext.start();
    return instanceContext;
  }

  private FragmentInstanceContext(
      FragmentInstanceId id,
      FragmentInstanceStateMachine stateMachine,
      SessionInfo sessionInfo,
      IDataRegionForQuery dataRegion,
      TimePredicate globalTimePredicate,
      DataNodeQueryContext dataNodeQueryContext,
      long outerQueryDeadlineMs,
      boolean debug,
      boolean verbose) {
    super(debug, verbose);
    this.id = id;
    this.stateMachine = stateMachine;
    this.executionEndTime.set(END_TIME_INITIAL_VALUE);
    this.sessionInfo = sessionInfo;
    this.outerQueryDeadlineMs = outerQueryDeadlineMs;
    this.dataRegion = dataRegion;
    this.globalTimeFilter =
        globalTimePredicate == null
            ? null
            : globalTimePredicate.convertPredicateToTimeFilter(
                sessionInfo.getZoneId(), TimestampPrecisionUtils.currPrecision);
    this.dataNodeQueryContext = dataNodeQueryContext;
    this.memoryReservationManager =
        new ThreadSafeMemoryReservationManager(id.getQueryId(), this.getClass().getName());
  }

  private FragmentInstanceContext(
      FragmentInstanceId id,
      FragmentInstanceStateMachine stateMachine,
      SessionInfo sessionInfo,
      boolean debug,
      boolean verbose) {
    super(debug, verbose);
    this.id = id;
    this.stateMachine = stateMachine;
    this.executionEndTime.set(END_TIME_INITIAL_VALUE);
    this.sessionInfo = sessionInfo;
    this.dataNodeQueryContext = null;
    this.memoryReservationManager =
        new ThreadSafeMemoryReservationManager(id.getQueryId(), this.getClass().getName());
  }

  private FragmentInstanceContext(
      FragmentInstanceId id,
      FragmentInstanceStateMachine stateMachine,
      SessionInfo sessionInfo,
      MemoryReservationManager memoryReservationManager,
      boolean debug,
      boolean verbose) {
    super(debug, verbose);
    this.id = id;
    this.stateMachine = stateMachine;
    this.executionEndTime.set(END_TIME_INITIAL_VALUE);
    this.sessionInfo = sessionInfo;
    this.dataNodeQueryContext = null;
    this.memoryReservationManager = memoryReservationManager;
  }

  private FragmentInstanceContext(
      FragmentInstanceId id,
      FragmentInstanceStateMachine stateMachine,
      SessionInfo sessionInfo,
      IDataRegionForQuery dataRegion,
      Filter globalTimeFilter,
      boolean debug,
      boolean verbose) {
    super(debug, verbose);
    this.id = id;
    this.stateMachine = stateMachine;
    this.executionEndTime.set(END_TIME_INITIAL_VALUE);
    this.sessionInfo = sessionInfo;
    this.dataRegion = dataRegion;
    this.globalTimeFilter = globalTimeFilter;
    this.memoryReservationManager =
        new ThreadSafeMemoryReservationManager(id.getQueryId(), this.getClass().getName());
  }

  @TestOnly
  public void setDataRegion(IDataRegionForQuery dataRegion) {
    this.dataRegion = dataRegion;
  }

  // used for compaction
  protected FragmentInstanceContext(
      long queryId,
      MemoryReservationManager memoryReservationManager,
      Filter timeFilter,
      DataRegion dataRegion,
      boolean debug,
      boolean verbose) {
    super(debug, verbose);
    this.queryId = queryId;
    this.id = null;
    this.stateMachine = null;
    this.dataNodeQueryContext = null;
    this.dataRegion = dataRegion;
    this.globalTimeFilter = timeFilter;
    this.memoryReservationManager = memoryReservationManager;
  }

  public void start() {
    long now = System.currentTimeMillis();
    isStorageEngineRecovering = !StorageEngine.getInstance().isReadyForNonReadWriteFunctions();
    executionStartTime.compareAndSet(null, now);
    startNanos.compareAndSet(0, System.nanoTime());

    // always update last execution start time
    lastExecutionStartTime.set(now);
  }

  @Override
  public List<ModEntry> getPathModifications(
      TsFileResource tsFileResource, IDeviceID deviceID, String measurement) {
    if (!checkIfModificationExists(tsFileResource)) {
      return Collections.emptyList();
    }
    if (memoryReservationManager == null) {
      return super.getPathModifications(tsFileResource, deviceID, measurement);
    }
    try (QueryModificationLoader modificationLoader =
        getQueryModificationLoader(
            tsFileResource,
            modification -> modification.affects(deviceID) && modification.affects(measurement),
            mods -> getPathModifications(mods, deviceID, measurement))) {
      return modificationLoader.getPathModifications();
    } catch (IllegalPathException e) {
      throw new IllegalStateException(e);
    }
  }

  @Override
  public List<ModEntry> getPathModifications(TsFileResource tsFileResource, IDeviceID deviceID)
      throws IllegalPathException {
    if (!checkIfModificationExists(tsFileResource)) {
      return Collections.emptyList();
    }
    if (memoryReservationManager == null) {
      return super.getPathModifications(tsFileResource, deviceID);
    }
    try (QueryModificationLoader modificationLoader =
        getQueryModificationLoader(
            tsFileResource,
            modification ->
                isTableModel() ? modification.affects(deviceID) : modification.affectsAll(deviceID),
            mods -> getPathModifications(mods, deviceID))) {
      return modificationLoader.getPathModifications();
    }
  }

  private QueryModificationLoader getQueryModificationLoader(
      TsFileResource tsFileResource,
      Predicate<ModEntry> fallbackModificationMatcher,
      QueryModificationLoader.ModsTreeMatcher modsTreeMatcher) {
    return new QueryModificationLoader(
        this,
        tsFileResource,
        memoryReservationManager,
        CONFIG.getModsCacheSizeLimitPerFI(),
        MODS_MEMORY_ESTIMATE_READ_INTERVAL,
        fileModCache,
        cachedModEntriesSize,
        fallbackModificationMatcher,
        modsTreeMatcher);
  }

  // the final-state listener is added here in a separate initialize() method
  // instead of the constructor to prevent leaking the "this" reference to
  // listener code before this instance has been fully constructed.
  private void initialize() {
    stateMachine.addFinalStateChangeListener(this::updateStatsIfDone);
  }

  private void updateStatsIfDone(FragmentInstanceState newState) {
    if (newState.isDone()) {
      if (newState.isFailed() && dataNodeQueryContext != null) {
        // A LAST query that declared last-cache entries may have thrown before putting back a
        // valid value. Drop the whole entries of the devices declared by this query attempt.
        dataNodeQueryContext.invalidateDeclaredLastCaches();
      }
      long now = System.currentTimeMillis();

      // before setting the end times, make sure a start has been recorded
      executionStartTime.compareAndSet(null, now);
      startNanos.compareAndSet(0, System.nanoTime());

      // Only update last start time, if the nothing was started
      lastExecutionStartTime.compareAndSet(null, now);

      // use compare and set from initial value to avoid overwriting if there
      // were a duplicate notification, which shouldn't happen
      executionEndTime.compareAndSet(END_TIME_INITIAL_VALUE, now);
      endNanos.compareAndSet(0, System.nanoTime());

      sourcePaths = null;
    }
  }

  public FragmentInstanceId getId() {
    return id;
  }

  public void initializeExchangeMemoryBudget(long inputMaxBytes, long outputMaxBytes) {
    this.inputMaxBytes = inputMaxBytes;
    this.outputMaxBytes = outputMaxBytes;
  }

  public long getInputMaxBytes() {
    return inputMaxBytes;
  }

  public long getOutputMaxBytes() {
    return outputMaxBytes;
  }

  public void failed(Throwable cause) {
    stateMachine.failed(cause);
  }

  /** return Message string of all failures */
  public String getFailedCause() {
    return stateMachine.getFailureCauses().stream()
        .findFirst()
        .map(Throwable::getMessage)
        .orElse("");
  }

  /** return List of specific throwable and stack trace */
  public List<FragmentInstanceFailureInfo> getFailureInfoList() {
    return stateMachine.getFailureCauses().stream()
        .map(FragmentInstanceFailureInfo::toFragmentInstanceFailureInfo)
        .collect(Collectors.toList());
  }

  public void finished() {
    stateMachine.finished();
  }

  public void transitionToFlushing() {
    stateMachine.transitionToFlushing();
  }

  public void cancel() {
    stateMachine.cancel();
  }

  public void abort() {
    stateMachine.abort();
  }

  public long getEndTime() {
    return executionEndTime.get();
  }

  public boolean isEndTimeUpdate() {
    return executionEndTime.get() != END_TIME_INITIAL_VALUE;
  }

  @Override
  public long getStartTime() {
    return executionStartTime.get();
  }

  public DataNodeQueryContext getDataNodeQueryContext() {
    return dataNodeQueryContext;
  }

  public FragmentInstanceInfo getInstanceInfo() {
    FragmentInstanceState state = stateMachine.getState();
    long endTime = getEndTime();
    LinkedBlockingQueue<Throwable> failures = stateMachine.getFailureCauses();
    String failureCause = "";
    List<FragmentInstanceFailureInfo> failureInfoList = new ArrayList<>();
    TSStatus status = null;

    for (Throwable t : failures) {
      Throwable failure = getRootCause(t);
      if (failureCause.isEmpty() && failure.getMessage() != null) {
        failureCause = failure.getMessage();
      }
      failureInfoList.add(FragmentInstanceFailureInfo.toFragmentInstanceFailureInfo(failure));
      if (failure instanceof IoTDBException) {
        status = new TSStatus(((IoTDBException) failure).getErrorCode());
        status.setMessage(failure.getMessage());
      } else if (failure instanceof IoTDBRuntimeException) {
        status = new TSStatus(((IoTDBRuntimeException) failure).getErrorCode());
        status.setMessage(failure.getMessage());
      } else if (failure instanceof DateTimeParseException) {
        status = new TSStatus(DATE_OUT_OF_RANGE.getStatusCode());
        status.setMessage(failure.getMessage());
      } else if (RegexUtils.isPatternAccessThresholdExceeded(failure)) {
        status = new TSStatus(SEMANTIC_ERROR.getStatusCode());
        status.setMessage(failure.getMessage());
      } else {
        LOGGER.warn(DataNodeQueryMessages.UNKNOWN_EXCEPTION, failure);
      }
    }

    if (status == null) {
      return new FragmentInstanceInfo(state, endTime, failureCause, failureInfoList);
    } else {
      return new FragmentInstanceInfo(state, endTime, failureCause, failureInfoList, status);
    }
  }

  public FragmentInstanceStateMachine getStateMachine() {
    return stateMachine;
  }

  public SessionInfo getSessionInfo() {
    return sessionInfo;
  }

  public long getOuterQueryDeadlineMs() {
    return outerQueryDeadlineMs;
  }

  void setExchangeDeadlineMs(long deadlineMs) {
    exchangeDeadlineMs = deadlineMs;
  }

  public long getExchangeDeadlineMs() {
    // Legacy coordinators only send the remaining FI timeout. Also honor an earlier local FI limit.
    if (exchangeDeadlineMs < 0 || outerQueryDeadlineMs < 0) {
      return Math.max(exchangeDeadlineMs, outerQueryDeadlineMs);
    }
    return Math.min(outerQueryDeadlineMs, exchangeDeadlineMs);
  }

  public Optional<Throwable> getFailureCause() {
    Throwable firstNonAborted = null;
    Throwable first = null;
    for (Throwable cause : stateMachine.getFailureCauses()) {
      if (first == null) {
        first = cause;
      }
      if (cause instanceof IoTDBException || cause instanceof IoTDBRuntimeException) {
        return Optional.of(cause);
      }
      if (firstNonAborted == null && !(cause instanceof DriverTaskAbortedException)) {
        firstNonAborted = cause;
      }
    }
    return Optional.ofNullable(firstNonAborted != null ? firstNonAborted : first);
  }

  public Filter getGlobalTimeFilter() {
    return globalTimeFilter;
  }

  public List<TimeRange> getGlobalTimeFilterTimeRanges() {
    if (globalTimeFilter == null) {
      return Collections.singletonList(new TimeRange(Long.MIN_VALUE, Long.MAX_VALUE));
    }
    List<TimeRange> local = globalTimeFilterTimeRanges;
    if (local == null) {
      synchronized (this) {
        local = globalTimeFilterTimeRanges;
        if (local == null) {
          local = globalTimeFilter.getTimeRanges();
          globalTimeFilterTimeRanges = local;
        }
      }
    }
    return local;
  }

  public void setTimeFilterForTableModel(Filter timeFilter) {
    if (globalTimeFilter == null) {
      globalTimeFilter = timeFilter;
    } else {
      // In join case, there may exist more than one table and time filter
      globalTimeFilter = FilterFactory.or(globalTimeFilter, timeFilter);
      // throw new IllegalStateException(
      //    "globalTimeFilter in FragmentInstanceContext should only be set once in Table Model!");
    }
  }

  @Override
  public boolean collectTable(String table) {
    boolean added = super.collectTable(table);
    if (added && memoryReservationManager != null) {
      memoryReservationManager.reserveMemoryCumulatively(
          RamUsageEstimator.sizeOf(table) + RamUsageEstimator.SHALLOW_SIZE_OF_HASHMAP_ENTRY);
    }
    return added;
  }

  public IDataRegionForQuery getDataRegion() {
    return dataRegion;
  }

  public void setSourcePaths(List<IFullPath> sourcePaths) {
    this.sourcePaths = sourcePaths;
    if (sourcePaths != null && sourcePaths.size() == 1) {
      singleSourcePath = true;
    }
  }

  public void setDevicePathsToContext(Map<IDeviceID, DeviceContext> devicePathsToContext) {
    this.devicePathsToContext = devicePathsToContext;
  }

  public void addExternalTsFileQueryResource(
      ExternalTsFileQueryResource externalTsFileQueryResource) {
    if (this.externalTsFileQueryResource != null) {
      throw new IllegalStateException(
          DataNodeQueryMessages.EXTERNAL_TSFILE_QUERY_RESOURCE_HAS_ALREADY_BEEN_SET);
    }
    this.externalTsFileQueryResource = externalTsFileQueryResource;
  }

  public boolean initExternalTsFileQueryDataSource(
      ExternalTsFileQueryResource externalTsFileQueryResource) {
    long startTime = System.nanoTime();
    try {
      if (externalTsFileQueryResource == null) {
        this.sharedQueryDataSource = EMPTY_QUERY_DATA_SOURCE;
      } else {
        if (!externalTsFileQueryResourceRetained) {
          externalTsFileQueryResource.retainFragmentInstanceUsage();
          externalTsFileQueryResourceRetained = true;
        }
        this.sharedQueryDataSource = new ExternalTsFileQueryDataSource(externalTsFileQueryResource);
        closedUnseqFileNum.addAndGet(externalTsFileQueryResource.getSharedTsFileResources().size());
      }
    } finally {
      addInitQueryDataSourceCost(System.nanoTime() - startTime);
    }
    return true;
  }

  private void releaseExternalTsFileQueryResource() {
    if (!externalTsFileQueryResourceRetained || externalTsFileQueryResource == null) {
      externalTsFileQueryResource = null;
      externalTsFileQueryResourceRetained = false;
      return;
    }
    try {
      // This FragmentInstance retained the resource during datasource initialization. Releasing the
      // last runtime usage closes the shared resource and deletes its temporary run files.
      externalTsFileQueryResource.closeByFragmentInstance();
    } catch (Exception e) {
      LOGGER.warn(
          DataNodeQueryMessages.MESSAGE_FAILED_TO_RELEASE_EXTERNAL_TSFILE_QUERY_RESOURCE_712EE978,
          e);
    }
    externalTsFileQueryResource = null;
    externalTsFileQueryResourceRetained = false;
  }

  public MemoryReservationManager getMemoryReservationContext() {
    return memoryReservationManager;
  }

  public void releaseMemoryReservationManager() {
    memoryReservationManager.releaseAllReservedMemory();
  }

  public boolean initQueryDataSource(List<IFullPath> sourcePaths) throws QueryProcessException {
    return initializeQueryDataSource(
        sourcePaths,
        deferredReleases -> {
          sharedQueryDataSource = EMPTY_QUERY_DATA_SOURCE;
          return true;
        },
        () -> false,
        (dataSource, deferredReleases) -> {
          sharedQueryDataSource = dataSource;
          closedFilePaths = new HashSet<>();
          unClosedFilePaths = new HashSet<>();
          addUsedFilesForQuery(dataSource, closedFilePaths, unClosedFilePaths, deferredReleases);
          return true;
        });
  }

  public QueryDataSourceLease initBatchQueryDataSource(List<IFullPath> sourcePaths)
      throws QueryProcessException {
    return initializeQueryDataSource(
        sourcePaths,
        deferredReleases ->
            createBatchQueryDataSourceLease(EMPTY_QUERY_DATA_SOURCE, deferredReleases),
        () -> {
          recordQueryDataSourceRetry();
          return null;
        },
        this::createBatchQueryDataSourceLease);
  }

  private <T> T initializeQueryDataSource(
      List<IFullPath> sourcePaths,
      Function<DeferredFileReaderReleases, T> emptyResultSupplier,
      Supplier<T> unfinishedResultSupplier,
      BiFunction<QueryDataSource, DeferredFileReaderReleases, T> initializer)
      throws QueryProcessException {
    long startTime = System.nanoTime();
    try (DeferredFileReaderReleases deferredReleases = new DeferredFileReaderReleases()) {
      if (sourcePaths == null || sourcePaths.isEmpty()) {
        return emptyResultSupplier.apply(deferredReleases);
      }

      IDeviceID singleDeviceId = findSingleDeviceId(sourcePaths);
      long waitForLockTime = COMMON_CONFIG.getDriverTaskExecutionTimeSliceInMs();
      long startAcquireLockTime = System.nanoTime();
      if (!dataRegion.tryReadLock(waitForLockTime)) {
        return unfinishedResultSupplier.get();
      }
      try {
        // Subtract the time already spent acquiring the read lock from the remaining time slice.
        waitForLockTime -= (System.nanoTime() - startAcquireLockTime) / 1_000_000;
        if (waitForLockTime <= 0) {
          // There is no remaining time slice for querying the DataRegion.
          return unfinishedResultSupplier.get();
        }
        // When all selected series belong to the same device, the QueryDataSource can be
        // filtered by the device's time index.
        QueryDataSource dataSource =
            dataRegion.query(
                sourcePaths,
                singleDeviceId,
                this,
                // The time filter may be stateful, so each QueryDataSource gets its own copy.
                globalTimeFilter != null ? globalTimeFilter.copy() : null,
                timePartitions,
                waitForLockTime);
        if (dataSource == null) {
          // The DataRegion could not be queried within the specified time slice.
          return unfinishedResultSupplier.get();
        }
        dataSource.setSingleDevice(singleDeviceId != null);
        // The initializer retains referenced files while the DataRegion read lock is held;
        // otherwise a concurrent merge may delete them after the lock is released.
        return initializer.apply(dataSource, deferredReleases);
      } finally {
        dataRegion.readUnlock();
      }
    } finally {
      addInitQueryDataSourceCost(System.nanoTime() - startTime);
    }
  }

  private IDeviceID findSingleDeviceId(List<IFullPath> sourcePaths) {
    if (sourcePaths.size() == 1) {
      return sourcePaths.get(0).getDeviceId();
    }
    Set<IDeviceID> selectedDeviceIdSet = new HashSet<>();
    for (IFullPath sourcePath : sourcePaths) {
      if (sourcePath instanceof AlignedFullPath) {
        return null;
      }
      selectedDeviceIdSet.add(sourcePath.getDeviceId());
      if (selectedDeviceIdSet.size() > 1) {
        return null;
      }
    }
    return selectedDeviceIdSet.iterator().next();
  }

  private QueryDataSourceLease createBatchQueryDataSourceLease(
      QueryDataSource dataSource, DeferredFileReaderReleases deferredReleases) {
    Set<TsFileResource> closedResources = new HashSet<>();
    Set<TsFileResource> unclosedResources = new HashSet<>();
    try {
      addUsedFilesForQuery(dataSource, closedResources, unclosedResources, deferredReleases);
      QueryDataSourceLease lease =
          new QueryDataSourceLease(dataSource, closedResources, unclosedResources, this);
      batchQueryDataSourceLeases.add(lease);
      return lease;
    } catch (RuntimeException | Error e) {
      // No lease owns a partially initialized batch. Release its retained files after region
      // unlock.
      deferredReleases.addAll(closedResources, true);
      deferredReleases.addAll(unclosedResources, false);
      throw e;
    }
  }

  public boolean initRegionScanQueryDataSource(Map<IDeviceID, DeviceContext> devicePathsToContext) {
    long startTime = System.nanoTime();
    if (devicePathsToContext == null) {
      return true;
    }

    try (DeferredFileReaderReleases deferredReleases = new DeferredFileReaderReleases()) {
      long waitForLockTime = COMMON_CONFIG.getDriverTaskExecutionTimeSliceInMs();
      if (!dataRegion.tryReadLock(waitForLockTime)) {
        return false;
      }
      try {
        // minus already consumed time
        waitForLockTime -= (System.nanoTime() - startTime) / 1_000_000;

        // no remaining time slice
        if (waitForLockTime <= 0) {
          return false;
        }
        this.sharedQueryDataSource =
            dataRegion.queryForDeviceRegionScan(
                devicePathsToContext,
                this,
                globalTimeFilter != null ? globalTimeFilter.copy() : null,
                timePartitions,
                waitForLockTime);

        if (sharedQueryDataSource != null) {
          closedFilePaths = new HashSet<>();
          unClosedFilePaths = new HashSet<>();
          addUsedFilesForRegionQuery(
              (QueryDataSourceForRegionScan) sharedQueryDataSource, deferredReleases);
          return true;
        } else {
          // failed to acquire lock within the specific time
          return false;
        }
      } finally {
        dataRegion.readUnlock();
      }
    } finally {
      addInitQueryDataSourceCost(System.nanoTime() - startTime);
    }
  }

  public boolean initRegionScanQueryDataSource(List<IFullPath> pathList) {
    long startTime = System.nanoTime();
    if (pathList == null) {
      return true;
    }

    try (DeferredFileReaderReleases deferredReleases = new DeferredFileReaderReleases()) {
      long waitForLockTime = COMMON_CONFIG.getDriverTaskExecutionTimeSliceInMs();
      if (!dataRegion.tryReadLock(waitForLockTime)) {
        return false;
      }
      try {
        // minus already consumed time
        waitForLockTime -= (System.nanoTime() - startTime) / 1_000_000;

        // no remaining time slice
        if (waitForLockTime <= 0) {
          return false;
        }
        this.sharedQueryDataSource =
            dataRegion.queryForSeriesRegionScan(
                pathList,
                this,
                globalTimeFilter != null ? globalTimeFilter.copy() : null,
                timePartitions,
                waitForLockTime);

        if (sharedQueryDataSource != null) {
          closedFilePaths = new HashSet<>();
          unClosedFilePaths = new HashSet<>();
          addUsedFilesForRegionQuery(
              (QueryDataSourceForRegionScan) sharedQueryDataSource, deferredReleases);
          return true;
        } else {
          // failed to acquire lock within the specific time
          return false;
        }
      } finally {
        dataRegion.readUnlock();
      }
    } finally {
      addInitQueryDataSourceCost(System.nanoTime() - startTime);
    }
  }

  public synchronized IQueryDataSource getSharedQueryDataSource() throws QueryProcessException {
    if (sharedQueryDataSource == null) {
      switch (queryDataSourceType) {
        case SERIES_SCAN:
          if (initQueryDataSource(sourcePaths)) {
            // Friendly for gc
            sourcePaths = null;
          } else {
            return getUnfinishedQueryDataSource();
          }
          break;
        case DEVICE_REGION_SCAN:
          if (initRegionScanQueryDataSource(devicePathsToContext)) {
            devicePathsToContext = null;
          } else {
            return getUnfinishedQueryDataSource();
          }
          break;
        case TIME_SERIES_REGION_SCAN:
          if (initRegionScanQueryDataSource(sourcePaths)) {
            sourcePaths = null;
          } else {
            return getUnfinishedQueryDataSource();
          }
          break;
        case EXTERNAL_TSFILE_SCAN:
          if (!initExternalTsFileQueryDataSource(externalTsFileQueryResource)) {
            return getUnfinishedQueryDataSource();
          }
          break;
        default:
          throw new QueryProcessException(
              String.format(
                  DataNodeQueryMessages
                      .QUERY_EXCEPTION_UNSUPPORTED_QUERY_DATA_SOURCE_TYPE_S_7424E63F,
                  queryDataSourceType));
      }
    }
    return sharedQueryDataSource;
  }

  private IQueryDataSource getUnfinishedQueryDataSource() {
    recordQueryDataSourceRetry();
    return UNFINISHED_QUERY_DATA_SOURCE;
  }

  private void recordQueryDataSourceRetry() {
    int retryCount = increaseInitQueryDataSourceRetryCount();
    // record warn log every 10 times retry
    if (retryCount % 10 == 0) {
      LOGGER.warn(
          DataNodeQueryMessages.FAILED_TO_ACQUIRE_THE_READ_LOCK_OF_DATAREGION_ARG_FOR_ARG_TIMES,
          dataRegion == null ? "UNKNOWN" : dataRegion.getDataRegionIdString(),
          retryCount);
    }
  }

  /** Owns pending file references until they can be released outside region locks. */
  static final class DeferredFileReaderReleases implements AutoCloseable {
    private final List<Pair<TsFileResource, Boolean>> references = new ArrayList<>();

    private void add(TsFileResource resource, boolean isClosed, Set<TsFileResource> owners) {
      if (!owners.contains(resource)) {
        return;
      }
      // Allocate the pending record before removing its old owner, including on allocation failure.
      references.add(new Pair<>(resource, isClosed));
      if (!owners.remove(resource)) {
        references.remove(references.size() - 1);
      }
    }

    void addAll(Set<TsFileResource> owners, boolean isClosed) {
      Iterator<TsFileResource> iterator = owners.iterator();
      while (iterator.hasNext()) {
        references.add(new Pair<>(iterator.next(), isClosed));
        iterator.remove();
      }
    }

    @Override
    public void close() {
      Throwable failure = null;
      try {
        for (Pair<TsFileResource, Boolean> reference : references) {
          try {
            FileReaderManager.getInstance()
                .decreaseFileReaderReference(reference.left, reference.right);
          } catch (RuntimeException | Error e) {
            if (failure == null) {
              failure = e;
            } else if (failure != e) {
              failure.addSuppressed(e);
            }
          }
        }
      } finally {
        references.clear();
      }
      if (failure instanceof Error) {
        throw (Error) failure;
      }
      if (failure != null) {
        throw (RuntimeException) failure;
      }
    }
  }

  /** Lock and check if tsFileResource is deleted */
  private boolean processTsFileResource(
      TsFileResource tsFileResource,
      boolean isClosed,
      DeferredFileReaderReleases deferredReleases) {
    return processTsFileResource(
        tsFileResource, isClosed, closedFilePaths, unClosedFilePaths, deferredReleases);
  }

  private boolean processTsFileResource(
      TsFileResource tsFileResource,
      boolean isClosed,
      Set<TsFileResource> closedResources,
      Set<TsFileResource> unclosedResources,
      DeferredFileReaderReleases deferredReleases) {
    addFilePathToMap(tsFileResource, isClosed, closedResources, unclosedResources);
    // this file may be deleted just before we lock it
    if (tsFileResource.isDeleted()) {
      Set<TsFileResource> pathSet = isClosed ? closedResources : unclosedResources;
      // Keep the file reference until region unlock; the last release may wait for reader I/O.
      deferredReleases.add(tsFileResource, isClosed, pathSet);
      return true;
    } else {
      return false;
    }
  }

  /** Add the unique file paths to closeddFilePathsMap and unClosedFilePathsMap. */
  private void addUsedFilesForQuery(
      QueryDataSource dataSource,
      Set<TsFileResource> closedResources,
      Set<TsFileResource> unclosedResources,
      DeferredFileReaderReleases deferredReleases) {

    // sequence data
    dataSource
        .getSeqResources()
        .removeIf(
            tsFileResource ->
                processTsFileResource(
                    tsFileResource,
                    tsFileResource.isClosed(),
                    closedResources,
                    unclosedResources,
                    deferredReleases));

    // Record statistics of seqFiles
    int unclosedSeqFileCount = unclosedResources.size();
    int closedSeqFileCount = closedResources.size();
    unclosedSeqFileNum.addAndGet(unclosedSeqFileCount);
    closedSeqFileNum.addAndGet(closedSeqFileCount);

    // unsequence data
    dataSource
        .getUnseqResources()
        .removeIf(
            tsFileResource ->
                processTsFileResource(
                    tsFileResource,
                    tsFileResource.isClosed(),
                    closedResources,
                    unclosedResources,
                    deferredReleases));

    // Record statistics of files of unseqFiles
    unclosedUnseqFileNum.addAndGet(unclosedResources.size() - unclosedSeqFileCount);
    closedUnseqFileNum.addAndGet(closedResources.size() - closedSeqFileCount);
  }

  private void addUsedFilesForRegionQuery(
      QueryDataSourceForRegionScan dataSource, DeferredFileReaderReleases deferredReleases) {
    dataSource
        .getSeqFileScanHandles()
        .removeIf(
            fileScanHandle ->
                processTsFileResource(
                    fileScanHandle.getTsResource(), fileScanHandle.isClosed(), deferredReleases));

    int unclosedSeqFileCount = unClosedFilePaths.size();
    int closedSeqFileCount = closedFilePaths.size();
    unclosedSeqFileNum.addAndGet(unclosedSeqFileCount);
    closedSeqFileNum.addAndGet(closedSeqFileCount);

    dataSource
        .getUnseqFileScanHandles()
        .removeIf(
            fileScanHandle ->
                processTsFileResource(
                    fileScanHandle.getTsResource(), fileScanHandle.isClosed(), deferredReleases));

    unclosedUnseqFileNum.addAndGet(unClosedFilePaths.size() - unclosedSeqFileCount);
    closedUnseqFileNum.addAndGet(closedFilePaths.size() - closedSeqFileCount);
  }

  /**
   * Increase the usage reference of filePath of job id. Before the invoking of this method, <code>
   * this.setqueryIdForCurrentRequestThread</code> has been invoked, so <code>
   * sealedFilePathsMap.get(queryId)</code> or <code>unsealedFilePathsMap.get(queryId)</code> must
   * not return null.
   */
  private void addFilePathToMap(TsFileResource tsFile, boolean isClosed) {
    addFilePathToMap(tsFile, isClosed, closedFilePaths, unClosedFilePaths);
  }

  static void addFilePathToMap(
      TsFileResource tsFile,
      boolean isClosed,
      Set<TsFileResource> closedResources,
      Set<TsFileResource> unclosedResources) {
    Set<TsFileResource> pathSet = isClosed ? closedResources : unclosedResources;
    if (pathSet.add(tsFile)) {
      try {
        FileReaderManager.getInstance().increaseFileReaderReference(tsFile, isClosed);
      } catch (RuntimeException | Error e) {
        // Registration already rolled back its read lock. Do not release it a second time later.
        pathSet.remove(tsFile);
        throw e;
      }
    }
  }

  void releaseBatchQueryDataSource(
      QueryDataSourceLease lease,
      Set<TsFileResource> closedResources,
      Set<TsFileResource> unclosedResources) {
    closedResources.forEach(
        resource -> FileReaderManager.getInstance().decreaseFileReaderReference(resource, true));
    unclosedResources.forEach(
        resource -> FileReaderManager.getInstance().decreaseFileReaderReference(resource, false));
    batchQueryDataSourceLeases.remove(lease);
  }

  public void initializeNumOfDrivers(int numOfDrivers) {
    // initialize with the num of Drivers
    allDriversClosed = new CountDownLatch(numOfDrivers);
  }

  public void decrementNumOfUnClosedDriver() {
    allDriversClosed.countDown();
  }

  @SuppressWarnings("squid:S2142")
  public void releaseResourceWhenAllDriversAreClosed() {
    long startTime = System.nanoTime();
    while (true) {
      try {
        allDriversClosed.await();
        break;
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        LOGGER.warn(
            DataNodeQueryMessages
                .INTERRUPTED_WHEN_AWAIT_ON_ALLDRIVERSCLOSED_FRAGMENTINSTANCE_ID_IS_ARG,
            this.getId());
      }
    }
    long duration = System.nanoTime() - startTime;
    if (duration >= LONG_WAIT_DURATION) {
      LOGGER.warn(DataNodeQueryMessages.WAIT_MS_FOR_ALL_DRIVERS_CLOSED, duration / 1_000_000);
    }
    releaseResource();
  }

  /**
   * It checks all referenced TVList by the query: 1. If current is not the owner, just remove
   * itself from query context list 2. If current query is the owner and no other query use it now,
   * release the TVList 3. If current query is the owner and other queries still use it, set the
   * next query as owner
   */
  private void releaseTVListOwnedByQuery() {
    for (TVList tvList : tvListSet) {
      tvList.lockQueryList();
      Set<QueryContext> queryContextSet = tvList.getQueryContextSet();
      try {
        queryContextSet.remove(this);
        if (tvList.getOwnerQuery() == this) {
          long tvListRamSize = tvList.calculateRamSize().getRamSize();
          if (tvList.getReservedMemoryBytes() != tvListRamSize) {
            LOGGER.warn(
                DataNodeQueryMessages
                    .RELEASE_TVLIST_OWNED_BY_QUERY_ALLOCATE_SIZE_ARG_RELEASE_SIZE_ARG,
                tvList.getReservedMemoryBytes(),
                tvListRamSize);
          }
          if (queryContextSet.isEmpty()) {
            if (LOGGER.isDebugEnabled()) {
              LOGGER.debug(
                  DataNodeQueryMessages
                      .TVLIST_ARG_IS_RELEASED_BY_THE_QUERY_FRAGMENTINSTANCE_ID_IS_ARG,
                  tvList,
                  this.getId());
            }
            memoryReservationManager.releaseMemoryCumulatively(tvList.getReservedMemoryBytes());
            tvList.clear();
          } else {
            // Transfer memory to next query. It must be exception-safe as this method is called
            // during FragmentInstanceExecution cleanup. Any exception during this process could
            // prevent proper resource cleanup and cause memory leaks.
            Pair<Long, Long> releasedBytes =
                memoryReservationManager.releaseMemoryVirtually(tvList.getReservedMemoryBytes());
            FragmentInstanceContext queryContext =
                (FragmentInstanceContext) queryContextSet.iterator().next();
            try {
              queryContext
                  .getMemoryReservationContext()
                  .reserveMemoryVirtually(releasedBytes.left, releasedBytes.right);
            } catch (MemoryNotEnoughException ex) {
              LOGGER.warn(
                  DataNodeQueryMessages
                      .MEMORYNOTENOUGHEXCEPTION_WHEN_TRANSFERRING_TVLIST_OWNERSHIP_FROM_QUERY_ARG_TO_ANOTHER,
                  this.getId(),
                  queryContext.getId());
            } catch (RuntimeException ex) {
              LOGGER.warn(
                  DataNodeQueryMessages
                      .UNEXPECTED_EXCEPTION_WHEN_TRANSFERRING_TVLIST_OWNERSHIP_FROM_QUERY_ARG_TO_ANOTHER_QUERY,
                  this.getId(),
                  queryContext.getId(),
                  ex);
            }

            if (LOGGER.isDebugEnabled()) {
              LOGGER.debug(
                  DataNodeQueryMessages
                      .TVLIST_ARG_IS_NOW_OWNED_BY_ANOTHER_QUERY_FRAGMENTINSTANCE_ID_IS_ARG,
                  tvList,
                  queryContext.getId());
            }
            tvList.setOwnerQuery(queryContext);
          }
        }
      } finally {
        tvList.unlockQueryList();
      }
    }
  }

  /**
   * All file paths used by this fragment instance must be cleared and thus the usage reference must
   * be decreased.
   */
  public synchronized void releaseResource() {
    try {
      finalizeUDFQuery();
      releaseResourceInternal();
    } finally {
      releaseDataNodeQueryContext();
    }
  }

  private void releaseResourceInternal() {
    try {
      getQueryChunkReaders().close();
    } catch (IOException e) {
      LOGGER.warn(DataNodeQueryMessages.LOG_FAILED_TO_RELEASE_QUERY_CHUNK_RESOURCES_91573FE5, e);
    }
    batchQueryDataSourceLeases.forEach(QueryDataSourceLease::close);
    // For schema related query FI, closedFilePaths and unClosedFilePaths will be null
    if (closedFilePaths != null) {
      for (TsFileResource tsFile : closedFilePaths) {
        FileReaderManager.getInstance().decreaseFileReaderReference(tsFile, true);
      }
      closedFilePaths = null;
    }

    if (unClosedFilePaths != null) {
      for (TsFileResource tsFile : unClosedFilePaths) {
        FileReaderManager.getInstance().decreaseFileReaderReference(tsFile, false);
      }
      unClosedFilePaths = null;
    }

    releaseExternalTsFileQueryResource();

    // release TVList/AlignedTVList owned by current query
    releaseTVListOwnedByQuery();
    alignedTVListColumnAccessMap = null;

    fileModCache = null;
    tables = null;
    dataRegion = null;
    globalTimeFilter = null;
    sharedQueryDataSource = null;

    // record fragment instance execution time and metadata get time to metrics
    long durationTime = System.currentTimeMillis() - executionStartTime.get();
    DriverSchedulerMetricSet.getInstance()
        .recordTaskQueueTime(BLOCK_QUEUED_TIME, blockQueueTime.get());
    DriverSchedulerMetricSet.getInstance()
        .recordTaskQueueTime(READY_QUEUED_TIME, readyQueueTime.get());

    QueryRelatedResourceMetricSet.getInstance().updateFragmentInstanceTime(durationTime);

    recordAggregationCostToMetric();

    QueryResourceMetricSet.getInstance()
        .recordInitQueryResourceRetryCount(getInitQueryDataSourceRetryCount());

    SeriesScanCostMetricSet.getInstance()
        .recordBloomFilterMetrics(
            getQueryStatistics().getLoadBloomFilterFromCacheCount().get(),
            getQueryStatistics().getLoadBloomFilterFromDiskCount().get(),
            getQueryStatistics().getLoadBloomFilterActualIOSize().get(),
            getQueryStatistics().getLoadBloomFilterTime().get());

    SeriesScanCostMetricSet.getInstance()
        .recordNonAlignedTimeSeriesMetadataCount(
            getQueryStatistics().getLoadTimeSeriesMetadataDiskSeqCount().get(),
            getQueryStatistics().getLoadTimeSeriesMetadataDiskUnSeqCount().get(),
            getQueryStatistics().getLoadTimeSeriesMetadataMemSeqCount().get(),
            getQueryStatistics().getLoadTimeSeriesMetadataMemUnSeqCount().get());
    SeriesScanCostMetricSet.getInstance()
        .recordNonAlignedTimeSeriesMetadataTime(
            getQueryStatistics().getLoadTimeSeriesMetadataDiskSeqTime().get(),
            getQueryStatistics().getLoadTimeSeriesMetadataDiskUnSeqTime().get(),
            getQueryStatistics().getLoadTimeSeriesMetadataMemSeqTime().get(),
            getQueryStatistics().getLoadTimeSeriesMetadataMemUnSeqTime().get());
    SeriesScanCostMetricSet.getInstance()
        .recordAlignedTimeSeriesMetadataCount(
            getQueryStatistics().getLoadTimeSeriesMetadataAlignedDiskSeqCount().get(),
            getQueryStatistics().getLoadTimeSeriesMetadataAlignedDiskUnSeqCount().get(),
            getQueryStatistics().getLoadTimeSeriesMetadataAlignedMemSeqCount().get(),
            getQueryStatistics().getLoadTimeSeriesMetadataAlignedMemUnSeqCount().get());
    SeriesScanCostMetricSet.getInstance()
        .recordAlignedTimeSeriesMetadataTime(
            getQueryStatistics().getLoadTimeSeriesMetadataAlignedDiskSeqTime().get(),
            getQueryStatistics().getLoadTimeSeriesMetadataAlignedDiskUnSeqTime().get(),
            getQueryStatistics().getLoadTimeSeriesMetadataAlignedMemSeqTime().get(),
            getQueryStatistics().getLoadTimeSeriesMetadataAlignedMemUnSeqTime().get());

    SeriesScanCostMetricSet.getInstance()
        .recordTimeSeriesMetadataMetrics(
            getQueryStatistics().getLoadTimeSeriesMetadataFromCacheCount().get(),
            getQueryStatistics().getLoadTimeSeriesMetadataFromDiskCount().get(),
            getQueryStatistics().getLoadTimeSeriesMetadataActualIOSize().get(),
            getQueryStatistics().getLoadTimeSeriesMetadataFromCacheTime().get(),
            getQueryStatistics().getLoadTimeSeriesMetadataFromDiskTime().get());

    SeriesScanCostMetricSet.getInstance()
        .recordConstructChunkReadersCount(
            getQueryStatistics().getConstructAlignedChunkReadersMemCount().get(),
            getQueryStatistics().getConstructAlignedChunkReadersDiskCount().get(),
            getQueryStatistics().getConstructNonAlignedChunkReadersMemCount().get(),
            getQueryStatistics().getConstructNonAlignedChunkReadersDiskCount().get());
    SeriesScanCostMetricSet.getInstance()
        .recordConstructChunkReadersTime(
            getQueryStatistics().getConstructAlignedChunkReadersMemTime().get(),
            getQueryStatistics().getConstructAlignedChunkReadersDiskTime().get(),
            getQueryStatistics().getConstructNonAlignedChunkReadersMemTime().get(),
            getQueryStatistics().getConstructNonAlignedChunkReadersDiskTime().get());

    SeriesScanCostMetricSet.getInstance()
        .recordChunkMetrics(
            getQueryStatistics().getLoadChunkFromCacheCount().get(),
            getQueryStatistics().getLoadChunkFromDiskCount().get(),
            getQueryStatistics().getLoadChunkActualIOSize().get());

    SeriesScanCostMetricSet.getInstance()
        .recordPageReadersDecompressCount(
            getQueryStatistics().getPageReadersDecodeAlignedMemCount().get(),
            getQueryStatistics().getPageReadersDecodeAlignedDiskCount().get(),
            getQueryStatistics().getPageReadersDecodeNonAlignedMemCount().get(),
            getQueryStatistics().getPageReadersDecodeNonAlignedDiskCount().get());
    SeriesScanCostMetricSet.getInstance()
        .recordPageReadersDecompressTime(
            getQueryStatistics().getPageReadersDecodeAlignedMemTime().get(),
            getQueryStatistics().getPageReadersDecodeAlignedDiskTime().get(),
            getQueryStatistics().getPageReadersDecodeNonAlignedMemTime().get(),
            getQueryStatistics().getPageReadersDecodeNonAlignedDiskTime().get());

    SeriesScanCostMetricSet.getInstance()
        .recordTimeSeriesMetadataModification(
            getQueryStatistics().getAlignedTimeSeriesMetadataModificationCount().get(),
            getQueryStatistics().getNonAlignedTimeSeriesMetadataModificationCount().get(),
            getQueryStatistics().getAlignedTimeSeriesMetadataModificationTime().get(),
            getQueryStatistics().getNonAlignedTimeSeriesMetadataModificationTime().get());

    SeriesScanCostMetricSet.getInstance()
        .updatePageReaderMemoryUsage(getQueryStatistics().getPageReaderMaxUsedMemorySize().get());

    QueryExecutionMetricSet.getInstance()
        .recordExecutionCost(QUERY_RESOURCE_INIT, getInitQueryDataSourceCost());
  }

  void setQueryAttemptRegistration(QueryAttemptRegistry.Registration registration) {
    this.queryAttemptRegistration = registration;
  }

  void setExecutionInitialized() {
    executionInitialized = true;
  }

  boolean isExecutionInitialized() {
    return executionInitialized;
  }

  synchronized void releaseDataNodeQueryContext() {
    if (queryAttemptRegistration != null) {
      queryAttemptRegistration.close();
      queryAttemptRegistration = null;
    }
    dataNodeQueryContext = null;
  }

  synchronized void adoptUDFQueryScope(UDFClassLoaderManager.QueryScope transferredScope) {
    if (udfQueryScope == null) {
      udfQueryScope = transferredScope;
    }
  }

  public synchronized UDFClassLoaderManager.QueryScope getOrCreateUDFQueryScope() {
    UDFClassLoaderManager classLoaderManager = UDFClassLoaderManager.getInstance();
    if (udfQueryScope == null && classLoaderManager != null) {
      udfQueryScope = classLoaderManager.openQueryScope(id.getFullId());
    }
    return udfQueryScope;
  }

  synchronized void finalizeUDFQuery() {
    UDFClassLoaderManager.QueryScope queryScope = udfQueryScope;
    udfQueryScope = null;
    UDFClassLoaderManager classLoaderManager = UDFClassLoaderManager.getInstance();
    if (queryScope != null && classLoaderManager != null) {
      classLoaderManager.finalizeUDFQuery(queryScope);
    }
  }

  public void setMayHaveTmpFile(boolean mayHaveTmpFile) {
    this.mayHaveTmpFile = mayHaveTmpFile;
  }

  public boolean mayHaveTmpFile() {
    return mayHaveTmpFile;
  }

  public Optional<List<Long>> getTimePartitions() {
    return Optional.ofNullable(timePartitions);
  }

  public void setTimePartitions(List<Long> timePartitions) {
    this.timePartitions = timePartitions;
  }

  // Only used in EXPLAIN ANALYZE
  public void setFragmentInstanceStatistics(TFetchFragmentInstanceStatisticsResp statistics) {
    this.fragmentInstanceStatistics = statistics;
  }

  public TFetchFragmentInstanceStatisticsResp getFragmentInstanceStatistics() {
    return fragmentInstanceStatistics;
  }

  public void addInitQueryDataSourceCost(long initQueryDataSourceCost) {
    this.initQueryDataSourceCost.addAndGet(initQueryDataSourceCost);
  }

  public long getInitQueryDataSourceCost() {
    return initQueryDataSourceCost.get();
  }

  public int increaseInitQueryDataSourceRetryCount() {
    return initQueryDataSourceRetryCount.incrementAndGet();
  }

  public int getInitQueryDataSourceRetryCount() {
    return initQueryDataSourceRetryCount.get();
  }

  public void addReadyQueuedTime(long time) {
    readyQueueTime.addAndGet(time);
  }

  public void addBlockQueuedTime(long time) {
    blockQueueTime.addAndGet(time);
  }

  public void recordScanAggregationFromRawDataCost(long costTimeInNanos) {
    addCost(scanAggregationFromRawDataCost, costTimeInNanos);
  }

  public void recordScanAggregationFromStatisticsCost(long costTimeInNanos) {
    addCost(scanAggregationFromStatisticsCost, costTimeInNanos);
  }

  public void recordAggregationOperatorFromRawDataCost(long costTimeInNanos) {
    addCost(aggregationOperatorFromRawDataCost, costTimeInNanos);
  }

  private void addCost(AtomicLong cost, long costTimeInNanos) {
    if (costTimeInNanos > 0) {
      cost.addAndGet(costTimeInNanos);
    }
  }

  long drainScanAggregationFromRawDataCost() {
    return scanAggregationFromRawDataCost.getAndSet(0);
  }

  long drainScanAggregationFromStatisticsCost() {
    return scanAggregationFromStatisticsCost.getAndSet(0);
  }

  long drainAggregationOperatorFromRawDataCost() {
    return aggregationOperatorFromRawDataCost.getAndSet(0);
  }

  void recordAggregationCostToMetric() {
    recordAggregationCost(AGGREGATION_FROM_RAW_DATA, drainScanAggregationFromRawDataCost());
    recordAggregationCost(AGGREGATION_FROM_STATISTICS, drainScanAggregationFromStatisticsCost());
    recordAggregationCost(
        AGGREGATION_OPERATOR_FROM_RAW_DATA, drainAggregationOperatorFromRawDataCost());
  }

  private void recordAggregationCost(String stage, long costTimeInNanos) {
    if (costTimeInNanos > 0) {
      QueryExecutionMetricSet.getInstance().recordExecutionCost(stage, costTimeInNanos);
    }
  }

  public long getReadyQueueTime() {
    return readyQueueTime.get();
  }

  public long getBlockQueueTime() {
    return blockQueueTime.get();
  }

  public long getClosedSeqFileNum() {
    return closedSeqFileNum.get();
  }

  public long getUnclosedUnseqFileNum() {
    return unclosedUnseqFileNum.get();
  }

  public long getClosedUnseqFileNum() {
    return closedUnseqFileNum.get();
  }

  public long getUnclosedSeqFileNum() {
    return unclosedSeqFileNum.get();
  }

  @Override
  public boolean isStorageEngineRecovering() {
    return isStorageEngineRecovering;
  }

  /**
   * Same flag as {@link
   * org.apache.iotdb.db.queryengine.plan.analyze.IAnalysis#needSetHighestPriority()}.
   */
  public boolean isHighestPriority() {
    return highestPriority;
  }

  public void setHighestPriority(boolean highestPriority) {
    this.highestPriority = highestPriority;
    if (memoryReservationManager != null) {
      memoryReservationManager.setHighestPriority(highestPriority);
    }
  }

  public boolean isSingleSourcePath() {
    return singleSourcePath;
  }
}
