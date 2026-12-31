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

package org.apache.iotdb.db.queryengine.plan.scheduler;

import org.apache.iotdb.calc.metric.QueryExecutionMetricSet;
import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.async.AsyncDataNodeInternalServiceClient;
import org.apache.iotdb.commons.client.sync.SyncDataNodeInternalServiceClient;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.execution.QueryStateMachine;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInfo;
import org.apache.iotdb.db.queryengine.plan.analyze.QueryType;
import org.apache.iotdb.db.queryengine.plan.planner.plan.DistributedQueryPlan;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;
import org.apache.iotdb.db.queryengine.plan.planner.plan.SubPlan;
import org.apache.iotdb.mpp.rpc.thrift.TQueryAdmissionToken;
import org.apache.iotdb.rpc.TSStatusCode;

import io.airlift.units.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Supplier;

import static org.apache.iotdb.calc.metric.QueryExecutionMetricSet.WAIT_FOR_DISPATCH;

/**
 * Common query scheduling lifecycle shared by distributed ({@link ClusterScheduler}) and
 * single-node standalone ({@link StandaloneScheduler}) schedulers. Subclasses only supply their
 * state-tracking and query-termination strategies.
 */
public abstract class AbstractQueryScheduler implements IScheduler {

  private static final Logger logger = LoggerFactory.getLogger(AbstractQueryScheduler.class);
  private static final QueryExecutionMetricSet QUERY_EXECUTION_METRICS =
      QueryExecutionMetricSet.getInstance();

  protected final QueryStateMachine stateMachine;
  protected final QueryType queryType;
  protected final SubPlan rootSubPlan;
  protected final List<FragmentInstance> instances;

  protected final IFragInstanceDispatcher dispatcher;
  protected final IFragInstanceStateTracker stateTracker;
  protected final IQueryTerminator queryTerminator;
  private final IQueryDispatchCoordinator queryDispatchCoordinator;

  private volatile boolean dispatchFailed = false;
  private boolean started;
  private boolean stopped;
  private boolean dispatchComplete;
  private Throwable stopCause;

  protected AbstractQueryScheduler(
      MPPQueryContext queryContext,
      QueryStateMachine stateMachine,
      DistributedQueryPlan distributedQueryPlan,
      QueryType queryType,
      ScheduledExecutorService scheduledExecutor,
      IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> syncInternalServiceClientManager,
      IClientManager<TEndPoint, AsyncDataNodeInternalServiceClient>
          asyncInternalServiceClientManager) {
    this.stateMachine = stateMachine;
    this.rootSubPlan = distributedQueryPlan.getRootSubPlan();
    this.instances = distributedQueryPlan.getInstances();
    this.queryType = queryType;
    FragmentInstanceDispatcherImpl fragmentDispatcher =
        new FragmentInstanceDispatcherImpl(
            queryType,
            queryContext,
            syncInternalServiceClientManager,
            asyncInternalServiceClientManager);
    this.dispatcher = fragmentDispatcher;
    if (isQuery()) {
      this.stateTracker =
          createStateTracker(
              stateMachine, scheduledExecutor, instances, syncInternalServiceClientManager);
      this.queryTerminator =
          createQueryTerminator(
              scheduledExecutor,
              queryContext,
              instances,
              syncInternalServiceClientManager,
              this.stateTracker,
              fragmentDispatcher::getIssuedAdmissionTokens);
    } else {
      this.stateTracker = null;
      this.queryTerminator = null;
    }
    IQueryDispatchExtension dispatchExtension = QueryDispatchExtensions.getExtension();
    this.queryDispatchCoordinator =
        dispatchExtension == null
            ? null
            : dispatchExtension.createCoordinator(
                this,
                queryContext,
                queryType,
                stateMachine,
                instances,
                scheduledExecutor,
                syncInternalServiceClientManager,
                this::markDispatchFailed);
  }

  protected AbstractQueryScheduler(
      QueryStateMachine stateMachine,
      IFragInstanceDispatcher dispatcher,
      IFragInstanceStateTracker stateTracker,
      IQueryTerminator queryTerminator) {
    this.stateMachine = stateMachine;
    this.queryType = QueryType.READ;
    this.rootSubPlan = null;
    this.instances = Collections.emptyList();
    this.dispatcher = dispatcher;
    this.stateTracker = stateTracker;
    this.queryTerminator = queryTerminator;
    this.queryDispatchCoordinator = null;
  }

  protected abstract IFragInstanceStateTracker createStateTracker(
      QueryStateMachine stateMachine,
      ScheduledExecutorService scheduledExecutor,
      List<FragmentInstance> instances,
      IClientManager<TEndPoint, SyncDataNodeInternalServiceClient>
          syncInternalServiceClientManager);

  protected abstract IQueryTerminator createQueryTerminator(
      ScheduledExecutorService scheduledExecutor,
      MPPQueryContext queryContext,
      List<FragmentInstance> instances,
      IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> syncInternalServiceClientManager,
      IFragInstanceStateTracker stateTracker,
      Supplier<Map<TEndPoint, TQueryAdmissionToken>> admissionTokensSupplier);

  protected abstract void terminateQuery(
      Throwable cause, boolean terminateImmediately, boolean firstStop, boolean inFlightDispatch);

  protected void onAbortedDispatchCompleted(Throwable cause) {
    // default no-op
  }

  protected Future<FragInstanceDispatchResult> dispatch()
      throws InterruptedException, ExecutionException {
    return dispatcher.dispatch(rootSubPlan, instances);
  }

  protected boolean beforeDispatchStart() {
    return queryDispatchCoordinator == null || queryDispatchCoordinator.beforeDispatch();
  }

  protected void afterDispatchRunning() {
    if (queryDispatchCoordinator != null) {
      queryDispatchCoordinator.afterRunning();
    }
  }

  protected void releaseAuxiliaryDispatchResources() {
    if (queryDispatchCoordinator != null) {
      queryDispatchCoordinator.release();
    }
  }

  public synchronized boolean isStopped() {
    return stopped;
  }

  protected void markDispatchFailed() {
    dispatchFailed = true;
  }

  private boolean needRetry(TSStatus failureStatus) {
    return failureStatus != null
        && isQuery()
        && (failureStatus.getCode() == TSStatusCode.DISPATCH_ERROR.getStatusCode()
            || failureStatus.getCode()
                == TSStatusCode.TOO_MANY_CONCURRENT_QUERIES_ERROR.getStatusCode());
  }

  @Override
  public void start() {
    if (!markStarted()) {
      return;
    }
    stateMachine.transitionToDispatching();
    long startTime = System.nanoTime();

    // NOTICE: the FragmentInstance may be dispatched to another Host due to consensus redirect.
    // So we need to start the state fetcher after the dispatching stage.
    try {
      if (!beforeDispatchStart()) {
        return;
      }
      FragInstanceDispatchResult result = dispatch().get();
      if (result.isSuccessful()
          && queryDispatchCoordinator != null
          && !isStopped()
          && !queryDispatchCoordinator.validateAfterDispatch()) {
        return;
      }
      if (!completeDispatch(result)) {
        return;
      }
    } catch (InterruptedException | ExecutionException | RuntimeException e) {
      failDispatch(e);
      return;
    } finally {
      if (dispatchFailed || !dispatchComplete) {
        releaseAuxiliaryDispatchResources();
      }
      QUERY_EXECUTION_METRICS.recordExecutionCost(WAIT_FOR_DISPATCH, System.nanoTime() - startTime);
    }

    // For the FragmentInstance of non-query, it will be executed directly when dispatching.
    if (!isQuery()) {
      stateMachine.transitionToFinished();
      return;
    }

    // The FragmentInstances has been dispatched successfully to corresponding host, we mark the
    // QueryState to Running
    stateMachine.transitionToRunning();
    afterDispatchRunning();

    this.stateTracker.start();
    logger.debug(DataNodeQueryMessages.STATE_TRACKER_STARTS);
  }

  private synchronized boolean markStarted() {
    if (started || stopped) {
      return false;
    }
    started = true;
    return true;
  }

  private boolean completeDispatch(FragInstanceDispatchResult result) {
    boolean abortedDuringDispatch;
    Throwable abortCause;
    synchronized (this) {
      dispatchComplete = true;
      abortedDuringDispatch = stopped;
      abortCause = stopCause;
      if (!abortedDuringDispatch) {
        dispatchFailed = !result.isSuccessful();
      }
    }
    if (abortedDuringDispatch) {
      onAbortedDispatchCompleted(abortCause);
      return false;
    }
    if (result.isSuccessful()) {
      stateMachine.recordSuccessStatuses(result.getSuccessStatuses());
      return true;
    }
    if (needRetry(result.getFailureStatus())) {
      stateMachine.transitionToPendingRetry(result.getFailureStatus());
    } else {
      stateMachine.transitionToFailed(
          result.getFailureStatus(), result.isFailureCausedByInterruption());
    }
    return false;
  }

  private void failDispatch(Exception e) {
    dispatchFailed = true;
    boolean abortedDuringDispatch;
    Throwable abortCause;
    synchronized (this) {
      dispatchComplete = true;
      abortedDuringDispatch = stopped;
      abortCause = stopCause;
    }
    if (e instanceof InterruptedException) {
      Thread.currentThread().interrupt();
    }
    if (abortedDuringDispatch) {
      onAbortedDispatchCompleted(abortCause != null ? abortCause : e);
    } else {
      stateMachine.transitionToFailed(e);
    }
  }

  @Override
  public void stop(Throwable t) {
    boolean firstStop;
    boolean terminateImmediately;
    boolean inFlightDispatch;
    Throwable effectiveCause;
    synchronized (this) {
      firstStop = !stopped;
      if (firstStop) {
        stopped = true;
        stopCause = t;
      } else if (stopCause == null && t != null) {
        stopCause = t;
      }
      terminateImmediately = dispatchFailed || !dispatchComplete;
      inFlightDispatch = started && !dispatchComplete;
      effectiveCause = stopCause;
    }
    if (firstStop) {
      releaseAuxiliaryDispatchResources();
      dispatcher.abort();
      if (stateTracker != null) {
        stateTracker.abort();
      }
    }
    terminateQuery(effectiveCause, terminateImmediately, firstStop, inFlightDispatch);
  }

  @Override
  public Duration getTotalCpuTime() {
    return null;
  }

  @Override
  public FragmentInfo getFragmentInfo() {
    return null;
  }

  protected final boolean isQuery() {
    return queryType == QueryType.READ || queryType == QueryType.READ_WRITE;
  }
}
