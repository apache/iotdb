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
import org.apache.iotdb.rpc.TSStatusCode;

import io.airlift.units.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;

import static org.apache.iotdb.calc.metric.QueryExecutionMetricSet.WAIT_FOR_DISPATCH;

/**
 * {@link IScheduler} implementation for single-node standalone deployments where all fragment
 * instances execute inside the local DataNode process. IoTDB Edge (running ConfigNode and DataNode
 * in one JVM) is a special form of standalone deployment.
 *
 * <p>Pairs local fragment dispatch with event-driven state tracking ({@link
 * StandaloneFragInsStateTracker}) and immediate post-query {@code FragmentInstanceContext} removal
 * ({@link StandaloneQueryTerminator}).
 */
public class StandaloneScheduler implements IScheduler {

  private static final Logger logger = LoggerFactory.getLogger(StandaloneScheduler.class);
  private static final QueryExecutionMetricSet QUERY_EXECUTION_METRICS =
      QueryExecutionMetricSet.getInstance();

  private final QueryStateMachine stateMachine;
  private final QueryType queryType;
  private final SubPlan rootSubPlan;
  private final List<FragmentInstance> instances;

  private final IFragInstanceDispatcher dispatcher;
  private final IFragInstanceStateTracker stateTracker;
  private final IQueryTerminator queryTerminator;

  private boolean started;
  private boolean stopped;
  private boolean dispatchComplete;
  private Throwable stopCause;

  public StandaloneScheduler(
      MPPQueryContext queryContext,
      QueryStateMachine stateMachine,
      DistributedQueryPlan distributedQueryPlan,
      QueryType queryType,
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
      this.stateTracker = new StandaloneFragInsStateTracker(stateMachine, instances);
      this.queryTerminator =
          new StandaloneQueryTerminator(
              queryContext, instances, fragmentDispatcher::getIssuedAdmissionTokens);
    } else {
      this.stateTracker = null;
      this.queryTerminator = null;
    }
  }

  @SuppressWarnings("unused")
  public StandaloneScheduler(
      MPPQueryContext queryContext,
      QueryStateMachine stateMachine,
      DistributedQueryPlan distributedQueryPlan,
      QueryType queryType,
      ScheduledExecutorService scheduledExecutor,
      IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> syncInternalServiceClientManager,
      IClientManager<TEndPoint, AsyncDataNodeInternalServiceClient>
          asyncInternalServiceClientManager) {
    this(
        queryContext,
        stateMachine,
        distributedQueryPlan,
        queryType,
        syncInternalServiceClientManager,
        asyncInternalServiceClientManager);
  }

  StandaloneScheduler(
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
    synchronized (this) {
      if (started || stopped) {
        return;
      }
      started = true;
    }
    stateMachine.transitionToDispatching();
    long startTime = System.nanoTime();

    boolean abortedDuringDispatch = false;
    Throwable abortCause = null;
    try {
      Future<FragInstanceDispatchResult> dispatchResultFuture =
          dispatcher.dispatch(rootSubPlan, instances);
      FragInstanceDispatchResult result = dispatchResultFuture.get();
      synchronized (this) {
        dispatchComplete = true;
        if (stopped) {
          abortedDuringDispatch = true;
          abortCause = stopCause;
        }
      }
      if (abortedDuringDispatch) {
        sweepAfterAbortedDispatch(abortCause);
        return;
      }
      if (!result.isSuccessful()) {
        if (needRetry(result.getFailureStatus())) {
          stateMachine.transitionToPendingRetry(result.getFailureStatus());
        } else {
          stateMachine.transitionToFailed(
              result.getFailureStatus(), result.isFailureCausedByInterruption());
        }
        return;
      }
    } catch (InterruptedException | ExecutionException | RuntimeException e) {
      synchronized (this) {
        dispatchComplete = true;
        if (stopped) {
          abortedDuringDispatch = true;
          abortCause = stopCause;
        }
      }
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      if (abortedDuringDispatch) {
        sweepAfterAbortedDispatch(abortCause != null ? abortCause : e);
        return;
      }
      stateMachine.transitionToFailed(e);
      return;
    } finally {
      QUERY_EXECUTION_METRICS.recordExecutionCost(WAIT_FOR_DISPATCH, System.nanoTime() - startTime);
    }

    if (!isQuery()) {
      stateMachine.transitionToFinished();
      return;
    }

    stateMachine.transitionToRunning();
    this.stateTracker.start();
    logger.debug(DataNodeQueryMessages.STATE_TRACKER_STARTS);
  }

  private void sweepAfterAbortedDispatch(Throwable cause) {
    if (queryTerminator instanceof StandaloneQueryTerminator standaloneTerminator) {
      standaloneTerminator.terminateSync(cause, false);
    }
  }

  @Override
  public void stop(Throwable t) {
    boolean firstStop;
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
      inFlightDispatch = started && !dispatchComplete;
      effectiveCause = stopCause;
    }
    if (firstStop) {
      dispatcher.abort();
      if (stateTracker != null) {
        stateTracker.abort();
      }
    }
    if (queryTerminator != null) {
      if (queryTerminator instanceof StandaloneQueryTerminator standaloneTerminator) {
        standaloneTerminator.terminateSync(effectiveCause, inFlightDispatch);
      } else if (firstStop) {
        queryTerminator.terminateImmediately(effectiveCause);
      }
    }
  }

  @Override
  public Duration getTotalCpuTime() {
    return null;
  }

  @Override
  public FragmentInfo getFragmentInfo() {
    return null;
  }

  private boolean isQuery() {
    return queryType == QueryType.READ || queryType == QueryType.READ_WRITE;
  }
}
