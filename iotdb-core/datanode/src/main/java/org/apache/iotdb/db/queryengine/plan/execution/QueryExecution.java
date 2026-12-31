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
package org.apache.iotdb.db.queryengine.plan.execution;

import org.apache.iotdb.calc.metric.QueryExecutionMetricSet;
import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.queryengine.common.SqlDialect;
import org.apache.iotdb.commons.service.metric.PerformanceOverviewMetrics;
import org.apache.iotdb.commons.udf.service.UDFClassLoaderManager;
import org.apache.iotdb.commons.utils.RegexUtils;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.query.KilledByOthersException;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeader;
import org.apache.iotdb.db.queryengine.execution.QueryState;
import org.apache.iotdb.db.queryengine.execution.QueryStateMachine;
import org.apache.iotdb.db.queryengine.execution.exchange.MPPDataExchangeService;
import org.apache.iotdb.db.queryengine.execution.exchange.source.ISourceHandle;
import org.apache.iotdb.db.queryengine.execution.exchange.source.SourceHandle;
import org.apache.iotdb.db.queryengine.metric.QueryPlanCostMetricSet;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.analyze.IAnalysis;
import org.apache.iotdb.db.queryengine.plan.analyze.QueryType;
import org.apache.iotdb.db.queryengine.plan.execution.memory.MemorySourceHandle;
import org.apache.iotdb.db.queryengine.plan.planner.IPlanner;
import org.apache.iotdb.db.queryengine.plan.planner.plan.DistributedQueryPlan;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;
import org.apache.iotdb.db.queryengine.plan.planner.plan.LogicalQueryPlan;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.PlanNodeUtil;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntrySpillManager;
import org.apache.iotdb.db.queryengine.plan.scheduler.IScheduler;
import org.apache.iotdb.db.utils.SetThreadName;
import org.apache.iotdb.mpp.rpc.thrift.TFragmentInstanceId;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.SettableFuture;
import org.apache.tsfile.read.common.block.TsBlock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.time.format.DateTimeParseException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.apache.iotdb.calc.metric.QueryExecutionMetricSet.WAIT_FOR_RESULT;
import static org.apache.iotdb.commons.utils.ErrorHandlingCommonUtils.getRootCause;
import static org.apache.iotdb.db.queryengine.common.DataNodeEndPoints.LOCAL_CLIENT_RPC_ENDPOINT;
import static org.apache.iotdb.db.queryengine.common.DataNodeEndPoints.LOCAL_HOST_INTERNAL_ENDPOINT;
import static org.apache.iotdb.db.queryengine.common.DataNodeEndPoints.isSameNode;
import static org.apache.iotdb.rpc.TSStatusCode.DATE_OUT_OF_RANGE;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;
import static org.apache.ratis.thirdparty.com.google.common.base.Throwables.throwIfUnchecked;

/**
 * QueryExecution stores all the status of a query which is being prepared or running inside the MPP
 * frame. It takes three main responsibilities: 1. Prepare a query. Transform a query from statement
 * to DistributedQueryPlan with fragment instances. 2. Dispatch all the fragment instances to
 * corresponding physical nodes. 3. Collect and monitor the progress/states of this query.
 */
public class QueryExecution implements IQueryExecution {
  private static final Logger LOGGER = LoggerFactory.getLogger(QueryExecution.class);

  private static final IoTDBConfig CONFIG = IoTDBDescriptor.getInstance().getConfig();
  private static final int MAX_RETRY_COUNT = 3;
  private static final long RETRY_INTERVAL_IN_MS = 2000;
  private int retryCount = 0;
  private final MPPQueryContext context;
  private final AtomicReference<SchedulingAttempt> schedulingAttempt =
      new AtomicReference<>(new SchedulingAttempt());
  private final QueryStateMachine stateMachine;

  private final IPlanner planner;

  private IAnalysis analysis;
  private LogicalQueryPlan logicalPlan;
  private DistributedQueryPlan distributedPlan;

  // The result of QueryExecution will be written to the MPPDataExchangeManager in current Node.
  // We use this SourceHandle to fetch the TsBlock from it.
  private ISourceHandle resultHandle;

  // used for cleaning resultHandle up exactly once
  private final AtomicBoolean resultHandleCleanUp;

  // the serialized TsBlock partially sent to the client, accounted by the query-owned account
  private final PendingResultFragment pendingResultFragment;
  private final QueryOwnedFragmentAccount pendingFragmentAccount;

  private final UDFClassLoaderManager.QueryScope udfQueryScope;

  // cost time in ns of finished rpc
  private long totalExecutionTime = 0;

  // -1 if previous rpc is finished and next client req hasn't come yet, unit is ns
  // it will be updated in fetchResult rpc
  // protected by synchronized(this)
  private volatile long startTimeOfCurrentRpc = System.nanoTime();

  private static final QueryExecutionMetricSet QUERY_EXECUTION_METRIC_SET =
      QueryExecutionMetricSet.getInstance();
  private static final QueryPlanCostMetricSet QUERY_PLAN_COST_METRIC_SET =
      QueryPlanCostMetricSet.getInstance();
  private static final PerformanceOverviewMetrics PERFORMANCE_OVERVIEW_METRICS =
      PerformanceOverviewMetrics.getInstance();

  @SuppressWarnings("squid:S107")
  public QueryExecution(IPlanner planner, MPPQueryContext context, ExecutorService executor) {
    this.context = context;
    this.planner = planner;
    this.pendingFragmentAccount = new QueryOwnedFragmentAccount(context.getQueryId().getId());
    this.pendingResultFragment = new PendingResultFragment(pendingFragmentAccount);
    UDFClassLoaderManager classLoaderManager = UDFClassLoaderManager.getInstance();
    this.udfQueryScope =
        classLoaderManager == null
            ? null
            : classLoaderManager.openQueryScope(context.getQueryId().getId());
    planner.beginAnalysisAttempt();
    try {
      this.analysis = analyzeWithCleanupOnFailure(context);
    } catch (RuntimeException | Error e) {
      planner.rollbackAnalysisAttempt();
      throw e;
    }
    context.setNeedSetHighestPriority(analysis.needSetHighestPriority());
    this.stateMachine = new QueryStateMachine(context.getQueryId(), executor);

    // We add the abort logic inside the QueryExecution.
    // So that the other components can only focus on the state change.
    stateMachine.addStateChangeListener(
        state -> {
          try (SetThreadName queryName = new SetThreadName(context.getQueryId().getId())) {
            if (!state.isDone()) {
              return;
            }
            Throwable cause = null;
            if (state == QueryState.FAILED
                || state == QueryState.ABORTED
                || state == QueryState.CANCELED) {
              if (LOGGER.isDebugEnabled()) {
                LOGGER.debug(DataNodeQueryMessages.RELEASE_QUERY_RESOURCE_STATE, state);
              }
              cause = stateMachine.getFailureException();
              releaseResource(cause, false);

              this.cleanUpCoordinatorContextMapIfNeeded(cause);
            }
            // Signal all ExternalTsFileQueryResource instances that the query has ended.
            // Each resource closes only when its fragmentInstanceUsageCount reaches zero,
            // preventing a premature close raced with late-scheduled FragmentInstances.
            context.releaseExternalTsFileQueryResources();
            this.stop(cause);
            if (context.isQuery() || state != QueryState.FINISHED) {
              finalizeUDFClassLoader();
            }
          }
        });
    this.resultHandleCleanUp = new AtomicBoolean(false);
  }

  @FunctionalInterface
  interface ISourceHandleSupplier<T> {
    T get() throws IoTDBException;
  }

  @Override
  public void start() {
    startWithPreDispatch(null);
  }

  @Override
  public void startWithPreDispatch(Runnable beforeDispatch) {
    boolean failed = false;
    try {
      UDFClassLoaderManager classLoaderManager = UDFClassLoaderManager.getInstance();
      if (classLoaderManager == null || udfQueryScope == null) {
        startInternalWithPlanCleanup(beforeDispatch);
      } else {
        classLoaderManager.withQueryScope(
            udfQueryScope,
            () -> {
              startInternalWithPlanCleanup(beforeDispatch);
              return null;
            });
      }
    } catch (RuntimeException e) {
      failed = true;
      finishAnalysisAttemptForCurrentState();
      if (stateMachine.getState().isDone()) {
        // The query has already reached a terminal state (e.g. killed by others), and the status
        // recorded by the state machine is the authoritative result. An exception thrown here is
        // usually caused by resources being released concurrently, so it must not override it.
        LOGGER.warn(
            DataNodeQueryMessages.IGNORE_EXCEPTION_AFTER_QUERY_DONE,
            context.getQueryId(),
            stateMachine.getState(),
            e.getMessage());
        return;
      }
      throw e;
    } catch (Error e) {
      failed = true;
      finishAnalysisAttemptForCurrentState();
      throw e;
    } finally {
      if (failed || (!context.isQuery() && stateMachine.getState() != QueryState.PENDING_RETRY)) {
        finalizeUDFClassLoader();
      }
    }
  }

  private void startInternalWithPlanCleanup(Runnable beforeDispatch) {
    final long startTime = System.nanoTime();
    if (skipExecute()) {
      LOGGER.debug(DataNodeQueryMessages.SKIP_EXECUTE);
      if (analysis.isFailed()) {
        stateMachine.transitionToFailed(analysis.getFailStatus());
      } else {
        constructResultForMemorySource();
        stateMachine.transitionToRunning();
      }
      finishAnalysisAttemptForCurrentState();
      return;
    }

    // check timeout for query first
    checkTimeOutForQuery();
    doLogicalPlan();

    if (skipExecute()) {
      // TODO move this judgement to analyze state?
      LOGGER.debug(DataNodeQueryMessages.SKIP_EXECUTE_AFTER_LOGICAL_PLAN);
      if (analysis.isFailed()) {
        stateMachine.transitionToFailed(analysis.getFailStatus());
      } else {
        constructResultForMemorySource();
        stateMachine.transitionToRunning();
      }
      finishAnalysisAttemptForCurrentState();
      return;
    }

    doDistributedPlan();

    stateMachine.transitionToPlanned();
    if (context.isQuery()) {
      initResultHandle();
    }
    PERFORMANCE_OVERVIEW_METRICS.recordPlanCost(System.nanoTime() - startTime);
    schedule(beforeDispatch);

    // The last batch of memory reserved by the front end
    context.reserveMemoryForFrontEndImmediately();

    // friendly for gc
    logicalPlan.clearUselessMemory();

    // set partial insert error message
    // When some columns in one insert failed, other column will continue executing insertion.
    // The error message should be return to client, therefore we need to set it after the insertion
    // of other column finished.
    if (!context.isQuery() && analysis.isFailed()) {
      stateMachine.transitionToFailed(analysis.getFailStatus());
    }
    finishAnalysisAttemptForCurrentState();
  }

  private void checkTimeOutForQuery() {
    // only check query operation's timeout because we will never limit write operation's execution
    // time
    if (isQuery()) {
      context.checkTimeOut();
    }
  }

  private ExecutionResult retry() {
    if (retryCount >= MAX_RETRY_COUNT) {
      LOGGER.warn(DataNodeQueryMessages.REACHMAXRETRYCOUNT);
      // Keep the same ownership order as an ordinary retry: plans and scheduler stop using the
      // analysis working state before the journal restores parser-owned objects.
      cleanupForRetry(stateMachine.getFailureException());
      planner.rollbackAnalysisAttempt();
      stateMachine.transitionToFailed();
      return getStatus();
    }
    LOGGER.warn(DataNodeQueryMessages.ERROR_WHEN_EXECUTING_QUERY, stateMachine.getFailureMessage());
    // stop and clean up resources the QueryExecution used
    cleanupForRetry(stateMachine.getFailureException());
    // The generated plans no longer read the statement after cleanup. Restore the parser-owned
    // state before the next analysis attempt so retry observes the same SQL as the first attempt.
    planner.rollbackAnalysisAttempt();
    LOGGER.info(DataNodeQueryMessages.WAITBEFORERETRY_WAIT_MS, RETRY_INTERVAL_IN_MS);
    try {
      Thread.sleep(RETRY_INTERVAL_IN_MS);
    } catch (InterruptedException e) {
      LOGGER.warn(DataNodeQueryMessages.INTERRUPTED_WHEN_WAITING_RETRY);
      Thread.currentThread().interrupt();
    }
    retryCount++;
    LOGGER.info(DataNodeQueryMessages.RETRY_RETRY_COUNT_IS, retryCount);
    stateMachine.transitionToQueued();
    // force invalid PartitionCache
    planner.invalidatePartitionCache();
    // clear runtime variables in MPPQueryContext
    context.prepareForRetry();
    // re-stop
    this.schedulingAttempt.set(new SchedulingAttempt());
    this.resultHandleCleanUp.compareAndSet(true, false);
    if (stateMachine.getState().isDone()) {
      return getStatus();
    }
    // re-analyze the query
    planner.beginAnalysisAttempt();
    try {
      this.analysis = analyzeWithCleanupOnFailure(context);
    } catch (RuntimeException | Error e) {
      planner.rollbackAnalysisAttempt();
      throw e;
    }
    if (stateMachine.getState().isDone()) {
      return getStatus();
    }
    // re-start the QueryExecution
    this.start();
    return getStatus();
  }

  private void finishAnalysisAttemptForCurrentState() {
    QueryState state = stateMachine.getState();
    if (state == QueryState.PENDING_RETRY) {
      return;
    }
    if (state == QueryState.RUNNING || state == QueryState.FINISHED) {
      planner.commitAnalysisAttempt();
    } else {
      planner.rollbackAnalysisAttempt();
    }
  }

  private boolean skipExecute() {
    return analysis.canSkipExecute(context);
  }

  private void constructResultForMemorySource() {
    TsBlock tsBlock = analysis.constructResultForMemorySource(context);
    this.resultHandle = new MemorySourceHandle(tsBlock);
  }

  // Analyze the statement in QueryContext. Generate the analysis this query need
  private IAnalysis analyzeWithCleanupOnFailure(MPPQueryContext context) {
    try {
      UDFClassLoaderManager classLoaderManager = UDFClassLoaderManager.getInstance();
      if (classLoaderManager == null || udfQueryScope == null) {
        return planner.analyze(context);
      }
      return classLoaderManager.withQueryScope(udfQueryScope, () -> planner.analyze(context));
    } catch (RuntimeException | Error e) {
      finalizeUDFClassLoader();
      throw e;
    }
  }

  private void schedule(Runnable beforeDispatch) {
    final long startTime = System.nanoTime();
    if (beforeDispatch != null) {
      beforeDispatch.run();
    }
    SchedulingAttempt attempt = schedulingAttempt.get();
    IScheduler scheduler =
        planner.createScheduler(analysis, distributedPlan, context, stateMachine);
    if (stateMachine.getState().isDone()) {
      attempt.stop(stateMachine.getFailureException());
    }
    attempt.start(scheduler);
    PERFORMANCE_OVERVIEW_METRICS.recordScheduleCost(System.nanoTime() - startTime);
  }

  // Use LogicalPlanner to do the logical query plan and logical optimization
  public void doLogicalPlan() {
    this.logicalPlan = planner.doLogicalPlan(analysis, context);
    if (isQuery() && LOGGER.isDebugEnabled()) {
      LOGGER.debug(
          DataNodeQueryMessages.LOGICAL_PLAN_IS_ARG,
          PlanNodeUtil.nodeToString(this.logicalPlan.getRootNode()));
    }
    // check timeout after building logical plan because it could be time-consuming in some cases.
    checkTimeOutForQuery();
  }

  // Generate the distributed plan and split it into fragments
  public void doDistributedPlan() {
    this.distributedPlan = planner.doDistributionPlan(analysis, logicalPlan, context);

    // if is this Statement is ShowQueryStatement, set its instances to the highest priority, so
    // that the sub-tasks of the ShowQueries instances could be executed first.
    if (analysis.needSetHighestPriority()) {
      distributedPlan.getInstances().forEach(instance -> instance.setHighestPriority(true));
    }

    if (LOGGER.isDebugEnabled() && isQuery()) {
      LOGGER.debug(
          DataNodeQueryMessages
              .DISTRIBUTION_PLAN_DONE_FRAGMENT_INSTANCE_COUNT_IS_ARG_DETAILS_IS_ARG,
          distributedPlan.getInstances().size(),
          printFragmentInstances(distributedPlan.getInstances()));
    }

    // check timeout after building distribution plan because it could be time-consuming in some
    // cases.
    checkTimeOutForQuery();
  }

  private String printFragmentInstances(List<FragmentInstance> instances) {
    StringBuilder ret = new StringBuilder();
    for (FragmentInstance instance : instances) {
      ret.append(System.lineSeparator()).append(instance);
    }
    return ret.toString();
  }

  // Stop the workers for this query
  @Override
  public void stop(Throwable t) {
    schedulingAttempt.get().stop(t);
  }

  /** One-shot handoff between scheduler creation and concurrent stop requests. */
  static class SchedulingAttempt {
    private IScheduler scheduler;
    private boolean stopped;
    private Throwable stopCause;

    void start(IScheduler candidate) {
      boolean stopBeforeStart;
      Throwable cause;
      synchronized (this) {
        scheduler = candidate;
        stopBeforeStart = stopped;
        cause = stopCause;
      }
      if (stopBeforeStart) {
        candidate.stop(cause);
      } else {
        // The scheduler also supports stop-before-start: stop may win after publication above.
        candidate.start();
      }
    }

    void stop(Throwable cause) {
      IScheduler toStop;
      synchronized (this) {
        if (stopped) {
          return;
        }
        stopped = true;
        stopCause = cause;
        toStop = scheduler;
      }
      if (toStop != null) {
        toStop.stop(cause);
      }
    }
  }

  /**
   * One synchronous KILL ALL traversal, including children of already published retrying queries.
   */
  public static final class CancellationBatch implements Consumer<IQueryExecution> {
    private final Set<IQueryExecution> cancelled =
        Collections.newSetFromMap(new IdentityHashMap<>());

    @Override
    public void accept(IQueryExecution execution) {
      if (!cancelled.add(execution)) {
        return;
      }
      if (execution instanceof QueryExecution query) {
        query.cancel(this);
      } else {
        execution.cancel();
      }
    }
  }

  @Override
  public void cancel() {
    cancel(IQueryExecution::cancel);
  }

  private void cancel(Consumer<IQueryExecution> cancelChild) {
    Throwable cause = new KilledByOthersException();
    boolean cancelled =
        stateMachine.transitionToCanceled(
            cause,
            new TSStatus(TSStatusCode.QUERY_WAS_KILLED.getStatusCode())
                .setMessage(KilledByOthersException.MESSAGE));
    if (cancelled) {
      context.cancelQuery(this, cancelChild);
    } else {
      // cancel failed, means this query has already in a done state, we can do nothing to change
      // the state but clean up the resource if needed
      // we don't need to do cleanUpCoordinatorContextMapIfNeeded if cancel succeed, because it will
      // be called in callback logic in QueryStateMachine of this QueryExecution
      this.cleanUpCoordinatorContextMapIfNeeded(cause);
    }
  }

  private void cleanUpResultHandle() {
    // Result handle belongs to special fragment instance, so we need to deregister it alone
    // We don't need to deal with MemorySourceHandle because it doesn't register to memory pool
    // We don't need to deal with LocalSourceHandle because the SharedTsBlockQueue uses the upstream
    // FragmentInstanceId to register
    if (resultHandle instanceof SourceHandle) {
      TFragmentInstanceId fragmentInstanceId = resultHandle.getLocalFragmentInstanceId();
      MPPDataExchangeService.getInstance()
          .getMPPDataExchangeManager()
          .deRegisterFragmentInstanceFromMemoryPool(
              fragmentInstanceId.queryId,
              FragmentInstanceId.createFragmentInstanceIdFromTFragmentInstanceId(
                  fragmentInstanceId),
              true);
    }
  }

  // Stop the query and clean up all the resources this query occupied
  @Override
  public void stopAndCleanup(Throwable t) {
    try {
      // Terminal cleanup must wake status waiters, while retry cleanup keeps the query and its
      // UDF scope alive for the next execution attempt.
      if (!stateMachine.getState().isDone()) {
        if (t == null) {
          stateMachine.transitionToAborted();
        } else {
          stateMachine.transitionToFailed(t);
        }
      }
    } finally {
      try {
        stop(t);
      } finally {
        releaseResource(t, false);
      }
    }
  }

  private void cleanupForRetry(Throwable t) {
    try {
      stop(t);
    } finally {
      releaseResource(t, true);
    }
  }

  /**
   * Release the resources that the current QueryExecution holds.
   *
   * @param isRetry whether cleanup is for retry; the UDF query scope remains reusable in this case
   */
  private void releaseResource(Throwable t, boolean isRetry) {
    if (isRetry) {
      context.releaseOwnedPivotInputStores();
    } else {
      context.releasePivotInputStores();
    }
    context.recordDeviceEntryDiskIOMetricsOnRelease();
    // release the pending fragment, so that a retried execution does not continue a stale one
    pendingResultFragment.clear();
    if (!isRetry) {
      pendingFragmentAccount.deregister();
    }
    // close ResultHandle to unblock client's getResult request
    // Actually, we should not close the ResultHandle when the QueryExecution is Finished.
    // There are only two scenarios where the ResultHandle should be closed:
    //   1. The client fetch all the result and the ResultHandle is finished.
    //   2. The client's connection is closed that all owned QueryExecution should be cleaned up
    // If the QueryExecution's state is abnormal, we should also abort the resultHandle without
    // waiting it to be finished.
    if (resultHandle != null && resultHandleCleanUp.compareAndSet(false, true)) {
      if (t != null) {
        resultHandle.abort(t);
      } else {
        resultHandle.close();
      }
      cleanUpResultHandle();
    }
    context.releaseExternalTsFileQueryResources();
    if (context.isDeviceEntrySpilled()) {
      try {
        DeviceEntrySpillManager.getInstance().deregisterQuery(context.getQueryId().getId());
      } catch (Exception e) {
        LOGGER.warn(
            String.format(
                DataNodeQueryMessages
                    .LOG_FAILED_TO_CLEAN_DEVICEENTRY_SPILL_DIRECTORY_FOR_QUERY_ARG_53D9C1FC,
                context.getQueryId().getId()));
      }
    }
    if (!isRetry) {
      finalizeUDFClassLoader();
    }
  }

  private void finalizeUDFClassLoader() {
    UDFClassLoaderManager classLoaderManager = UDFClassLoaderManager.getInstance();
    if (classLoaderManager != null && udfQueryScope != null) {
      classLoaderManager.finalizeUDFQuery(udfQueryScope);
    }
  }

  /**
   * Clear up Coordinator.queryExecutionMap by calling Coordinator.cleanupQueryExecution if there is
   * no RPC in progress for this query (that is, the current RPC has finished and {@code
   * startTimeOfCurrentRpc == -1}). In cases where an RPC is still active, the finally block in
   * ClientRPCServiceImpl is responsible for performing the cleanup.
   */
  private synchronized void cleanUpCoordinatorContextMapIfNeeded(Throwable t) {
    if (!isActive()) {
      Coordinator.getInstance()
          .cleanupQueryExecution(
              context.getLocalQueryId(), (org.apache.thrift.TBase<?, ?>) null, t);
    }
  }

  /**
   * Check if there is an active RPC for this query. If {@code startTimeOfCurrentRpc == -1}, it
   * means there is no active RPC, otherwise there is an active RPC. An active RPC means that the
   * client is still fetching results and the QueryExecution should not be cleaned up until the RPC
   * finishes. On the other hand, if there is no active RPC, it means that the client has finished
   * fetching results or has not started fetching results yet, and the QueryExecution can be safely
   * cleaned up.
   */
  public synchronized boolean isActive() {
    return startTimeOfCurrentRpc != -1;
  }

  /**
   * This method will be called by the request thread from client connection. This method will block
   * until one of these conditions occurs: 1. There is a batch of result 2. There is no more result
   * 3. The query has been cancelled 4. The query is timeout This method will fetch the result from
   * DataStreamManager use the virtual ResultOperator's ID (This part will be designed and
   * implemented with DataStreamManager)
   */
  private <T> Optional<T> getResult(ISourceHandleSupplier<T> dataSupplier) throws IoTDBException {
    checkArgument(
        resultHandle != null,
        DataNodeQueryMessages
            .EXCEPTION_RESULTHANDLE_IN_COORDINATOR_SHOULD_BE_INIT_FIRSTLY_DOT_0F44159B);
    // iterate until we get a non-nullable TsBlock or result is finished
    while (true) {
      try {
        if (resultHandle.isAborted()) {
          LOGGER.warn(DataNodeQueryMessages.RESULTHANDLEABORTED);
          stateMachine.transitionToAborted();
          if (stateMachine.getFailureStatus() != null) {
            throw new IoTDBException(
                stateMachine.getFailureStatus().getMessage(), stateMachine.getFailureStatus().code);
          } else {
            Throwable rootCause = stateMachine.getFailureException();
            if (rootCause instanceof IoTDBRuntimeException) {
              throw (IoTDBRuntimeException) rootCause;
            } else if (rootCause instanceof IoTDBException) {
              throw (IoTDBException) rootCause;
            } else if (RegexUtils.isPatternAccessThresholdExceeded(rootCause)) {
              throw new IoTDBRuntimeException(
                  rootCause.getMessage(), TSStatusCode.SEMANTIC_ERROR.getStatusCode(), true);
            }
            throw new IoTDBException(
                stateMachine.getFailureMessage(),
                TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
          }
        } else if (resultHandle.isFinished()) {
          LOGGER.debug(DataNodeQueryMessages.RESULT_HANDLE_FINISHED);
          stateMachine.transitionToFinished();
          return Optional.empty();
        }

        long startTime = System.nanoTime();
        try {
          ListenableFuture<?> blocked = resultHandle.isBlocked();
          blocked.get();
        } finally {
          QUERY_EXECUTION_METRIC_SET.recordExecutionCost(
              WAIT_FOR_RESULT, System.nanoTime() - startTime);
        }

        if (!resultHandle.isFinished()) {
          // use the getSerializedTsBlock instead of receive to get ByteBuffer result
          T res = dataSupplier.get();
          if (res == null) {
            continue;
          }
          return Optional.of(res);
        } else {
          return Optional.empty();
        }
      } catch (ExecutionException | CancellationException e) {
        dealWithException(e.getCause() != null ? e.getCause() : e);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        dealWithException(e);
      } catch (Throwable t) {
        dealWithException(t);
      }
    }
  }

  private void dealWithException(Throwable t) throws IoTDBException {
    t = getRootCause(t);
    stateMachine.transitionToFailed(t);
    TSStatus status = stateMachine.getFailureStatus();
    if (status != null) {
      throw new IoTDBException(status);
    } else {
      Throwable rootCause = stateMachine.getFailureException();
      if (rootCause != null) {
        if (rootCause instanceof IoTDBRuntimeException) {
          throw (IoTDBRuntimeException) rootCause;
        } else if (rootCause instanceof IoTDBException) {
          throw (IoTDBException) rootCause;
        } else if (rootCause instanceof DateTimeParseException) {
          throw new IoTDBRuntimeException(
              rootCause.getMessage(), DATE_OUT_OF_RANGE.getStatusCode(), true);
        } else if (RegexUtils.isPatternAccessThresholdExceeded(rootCause)) {
          throw new IoTDBRuntimeException(
              rootCause.getMessage(), TSStatusCode.SEMANTIC_ERROR.getStatusCode(), true);
        }
        throw new IoTDBException(rootCause, TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      } else {
        throwIfUnchecked(t);
        throw new IoTDBException(t, TSStatusCode.QUERY_PROCESS_ERROR.getStatusCode());
      }
    }
  }

  @Override
  public Optional<TsBlock> getBatchResult() throws IoTDBException {
    return getResult(this::getDeserializedTsBlock);
  }

  private TsBlock getDeserializedTsBlock() {
    return resultHandle.receive();
  }

  @Override
  public Optional<ByteBuffer> getByteBufferBatchResult() throws IoTDBException {
    return getResult(this::getSerializedTsBlock);
  }

  @Override
  public PendingResultFragment getPendingResultFragment() {
    return pendingResultFragment;
  }

  /**
   * Mirrors the waiting conditions of {@link #getResult}: a batch can be obtained without waiting
   * once the result handle is finished or aborted, or once the future returned by {@link
   * ISourceHandle#isBlocked()} completes, since the request thread is the only consumer.
   */
  @Override
  public boolean isResultAvailable() {
    return resultHandle == null
        || resultHandle.isFinished()
        || resultHandle.isAborted()
        || resultHandle.isBlocked().isDone();
  }

  private ByteBuffer getSerializedTsBlock() throws IoTDBException {
    return resultHandle.getSerializedTsBlock();
  }

  /**
   * @return true if there is more tsblocks, otherwise false
   */
  @Override
  public boolean hasNextResult() {
    return resultHandle != null && !resultHandle.isFinished();
  }

  /** return the result column count without the time column */
  @Override
  public int getOutputValueColumnCount() {
    return analysis.getRespDatasetHeader().getOutputValueColumnCount();
  }

  @Override
  public DatasetHeader getDatasetHeader() {
    return analysis.getRespDatasetHeader();
  }

  /**
   * This method is a synchronized method. For READ, it will block until all the FragmentInstances
   * have been submitted. For WRITE, it will block until all the FragmentInstances have finished.
   *
   * @return ExecutionStatus. Contains the QueryId and the TSStatus.
   */
  @Override
  public ExecutionResult getStatus() {
    // Although we monitor the state to transition to RUNNING, the future will return if any
    // Terminated state is triggered
    try {
      if (stateMachine.getState() == QueryState.FINISHED) {
        return getExecutionResult(QueryState.FINISHED);
      }
      SettableFuture<QueryState> future = SettableFuture.create();
      stateMachine.addStateChangeListener(
          state -> {
            if (state == QueryState.RUNNING
                || state.isDone()
                || state == QueryState.PENDING_RETRY) {
              future.set(state);
            }
          });
      QueryState state = future.get();
      if (state == QueryState.PENDING_RETRY) {
        // That we put retry() here is aimed to leverage the ClientRPC thread rather than
        // create another new thread to do the retry() logic.
        // This way will lead to recursive call because retry() calls getStatus() inside.
        // The max depths of recursive call is equal to the max retry count.
        return retry();
      }
      // TODO: (xingtanzjr) use more TSStatusCode if the QueryState isn't FINISHED
      return getExecutionResult(state);
    } catch (InterruptedException e) {
      // TODO: (xingtanzjr) use more accurate error handling
      Thread.currentThread().interrupt();
      // Dispatch may already have converted an interruption to a failure status. Preserve its
      // recorded origin without reclassifying an unrelated failure.
      TSStatus failureStatus = stateMachine.getFailureStatus();
      if (failureStatus != null) {
        return new ExecutionResult(
            context.getQueryId(),
            failureStatus,
            stateMachine.isFailureCausedByInterruption(failureStatus));
      }
      return new ExecutionResult(
          context.getQueryId(),
          RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR, stateMachine.getFailureMessage()),
          // A terminal query may have failed with an exception that has no dedicated status code.
          !stateMachine.getState().isDone());
    } catch (ExecutionException e) {
      TSStatus failureStatus = stateMachine.getFailureStatus();
      return new ExecutionResult(
          context.getQueryId(),
          failureStatus == null
              ? RpcUtils.getStatus(
                  TSStatusCode.INTERNAL_SERVER_ERROR, stateMachine.getFailureMessage())
              : failureStatus,
          stateMachine.isFailureCausedByInterruption(failureStatus));
    }
  }

  private void initResultHandle() {
    TEndPoint upstreamEndPoint = context.getResultNodeContext().getUpStreamEndpoint();

    this.resultHandle =
        isSameNode(upstreamEndPoint)
            ? MPPDataExchangeService.getInstance()
                .getMPPDataExchangeManager()
                .createLocalSourceHandleForFragment(
                    context.getResultNodeContext().getVirtualFragmentInstanceId().toThrift(),
                    context.getResultNodeContext().getVirtualResultNodeId().getId(),
                    context.getResultNodeContext().getUpStreamPlanNodeId().getId(),
                    context.getResultNodeContext().getUpStreamFragmentInstanceId().toThrift(),
                    0, // Upstream of result ExchangeNode will only have one child.
                    stateMachine::transitionToFailed,
                    context.needSetHighestPriority())
            : MPPDataExchangeService.getInstance()
                .getMPPDataExchangeManager()
                .createSourceHandle(
                    context.getResultNodeContext().getVirtualFragmentInstanceId().toThrift(),
                    context.getResultNodeContext().getVirtualResultNodeId().getId(),
                    0,
                    upstreamEndPoint,
                    context.getResultNodeContext().getUpStreamFragmentInstanceId().toThrift(),
                    stateMachine::transitionToFailed,
                    context.needSetHighestPriority());
  }

  @SuppressWarnings("squid:S3776") // Suppress high Cognitive Complexity warning
  private ExecutionResult getExecutionResult(QueryState state) {
    TSStatusCode statusCode;
    if (!context.isQuery() && analysis.isFailed()) {
      // For WRITE, the state should be FINISHED
      statusCode =
          state == QueryState.FINISHED
              ? TSStatusCode.SUCCESS_STATUS
              : TSStatusCode.WRITE_PROCESS_ERROR;
    } else {
      // For READ, the state could be FINISHED and RUNNING
      statusCode =
          state == QueryState.FINISHED || state == QueryState.RUNNING
              ? TSStatusCode.SUCCESS_STATUS
              : TSStatusCode.EXECUTE_STATEMENT_ERROR;
    }

    TSStatus tsstatus =
        RpcUtils.getStatus(
            statusCode,
            statusCode == TSStatusCode.SUCCESS_STATUS ? "" : stateMachine.getFailureMessage());

    // If RETRYING is triggered by this QueryExecution, the stateMachine.getFailureStatus() is also
    // not null. We should only return the failure status when QueryExecution is in Done state.
    // a partial insert also returns an error code but the QueryState is FINISHED
    if (state.isDone()) {
      if (analysis.getFailStatus() != null) {
        tsstatus = analysis.getFailStatus();
      } else if (stateMachine.getFailureStatus() != null) {
        tsstatus = stateMachine.getFailureStatus();
      }
    }

    if (tsstatus.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      final List<TSStatus> successStatuses = stateMachine.getSuccessStatusesWithData();
      if (successStatuses != null && !successStatuses.isEmpty()) {
        tsstatus.setSubStatus(successStatuses);
      }
    }

    // collect redirect info to client for writing
    // if 0.13_data_insert_adapt is true and ClientVersion is NOT V_1_0, stop returning redirect
    // info to client
    if (!CONFIG.isEnable13DataInsertAdapt()
        || IoTDBConstant.ClientVersion.V_1_0.equals(context.getSession().getVersion())) {
      planner.setRedirectInfo(
          analysis,
          context.isInternalRpcSession() ? LOCAL_HOST_INTERNAL_ENDPOINT : LOCAL_CLIENT_RPC_ENDPOINT,
          tsstatus);
    }
    return new ExecutionResult(
        context.getQueryId(), tsstatus, stateMachine.isFailureCausedByInterruption(tsstatus));
  }

  public DistributedQueryPlan getDistributedPlan() {
    return distributedPlan;
  }

  @Override
  public boolean isQuery() {
    return context.isQuery();
  }

  @Override
  public QueryType getQueryType() {
    return context.getQueryType();
  }

  @Override
  public boolean isUserQuery() {
    return context.isUserQuery();
  }

  @Override
  public String getQueryId() {
    return context.getQueryId().getId();
  }

  @Override
  public long getStartExecutionTime() {
    return context.getStartTime();
  }

  @Override
  public synchronized void recordExecutionTime(long executionTime) {
    totalExecutionTime += executionTime;
    // recordExecutionTime is called after current rpc finished, so we need to set
    // startTimeOfCurrentRpc to -1
    this.startTimeOfCurrentRpc = -1;
  }

  @Override
  public synchronized void updateCurrentRpcStartTime(long startTime) {
    this.startTimeOfCurrentRpc = startTime;
  }

  @Override
  public synchronized long getTotalExecutionTime() {
    return totalExecutionTime
        + (startTimeOfCurrentRpc == -1 ? 0 : System.nanoTime() - startTimeOfCurrentRpc);
  }

  @Override
  public long getTimeout() {
    return context.getTimeOut();
  }

  @Override
  public Optional<String> getExecuteSQL() {
    return Optional.ofNullable(context.getSql());
  }

  @Override
  public String getStatementType() {
    return analysis.getStatementType();
  }

  @Override
  public SqlDialect getSQLDialect() {
    return context.getSession().getSqlDialect();
  }

  @Override
  public String getUser() {
    return context.getSession().getUserName();
  }

  @Override
  public String getClientHostname() {
    return context.getCliHostname();
  }

  @Override
  public boolean isDebug() {
    return context.isDebug();
  }

  public MPPQueryContext getContext() {
    return context;
  }

  @Override
  public String toString() {
    return String.format("QueryExecution[%s]", context.getQueryId());
  }

  public ScheduledExecutorService getScheduledExecutor() {
    return planner.getScheduledExecutorService();
  }
}
