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

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.async.AsyncDataNodeInternalServiceClient;
import org.apache.iotdb.commons.client.sync.SyncDataNodeInternalServiceClient;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.execution.QueryStateMachine;
import org.apache.iotdb.db.queryengine.plan.analyze.QueryType;
import org.apache.iotdb.db.queryengine.plan.planner.plan.DistributedQueryPlan;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;
import org.apache.iotdb.mpp.rpc.thrift.TQueryAdmissionToken;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Supplier;

/**
 * Distributed {@link AbstractQueryScheduler} used to dispatch fragment instances to target nodes
 * across a cluster and poll/terminate them via RPC-aware state tracking and a termination grace
 * period.
 */
public class ClusterScheduler extends AbstractQueryScheduler {

  public ClusterScheduler(
      MPPQueryContext queryContext,
      QueryStateMachine stateMachine,
      DistributedQueryPlan distributedQueryPlan,
      QueryType queryType,
      ScheduledExecutorService scheduledExecutor,
      IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> syncInternalServiceClientManager,
      IClientManager<TEndPoint, AsyncDataNodeInternalServiceClient>
          asyncInternalServiceClientManager) {
    super(
        queryContext,
        stateMachine,
        distributedQueryPlan,
        queryType,
        scheduledExecutor,
        syncInternalServiceClientManager,
        asyncInternalServiceClientManager);
  }

  protected ClusterScheduler(
      QueryStateMachine stateMachine,
      IFragInstanceDispatcher dispatcher,
      IFragInstanceStateTracker stateTracker,
      IQueryTerminator queryTerminator) {
    super(stateMachine, dispatcher, stateTracker, queryTerminator);
  }

  @Override
  protected IFragInstanceStateTracker createStateTracker(
      QueryStateMachine stateMachine,
      ScheduledExecutorService scheduledExecutor,
      List<FragmentInstance> instances,
      IClientManager<TEndPoint, SyncDataNodeInternalServiceClient>
          syncInternalServiceClientManager) {
    return new FixedRateFragInsStateTracker(
        stateMachine, scheduledExecutor, instances, syncInternalServiceClientManager);
  }

  @Override
  protected IQueryTerminator createQueryTerminator(
      ScheduledExecutorService scheduledExecutor,
      MPPQueryContext queryContext,
      List<FragmentInstance> instances,
      IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> syncInternalServiceClientManager,
      IFragInstanceStateTracker stateTracker,
      Supplier<Map<TEndPoint, TQueryAdmissionToken>> admissionTokensSupplier) {
    return new SimpleQueryTerminator(
        scheduledExecutor,
        queryContext,
        instances,
        syncInternalServiceClientManager,
        stateTracker,
        admissionTokensSupplier);
  }

  @Override
  protected void terminateQuery(
      Throwable cause, boolean terminateImmediately, boolean firstStop, boolean inFlightDispatch) {
    if (!firstStop || queryTerminator == null) {
      return;
    }
    if (terminateImmediately) {
      // Dispatch failed, or stop arrived before dispatch completed. The FIs already sent may
      // depend on unsent FIs and hold operator memory, so do not wait for the grace period.
      queryTerminator.terminateImmediately(cause);
    } else {
      queryTerminator.terminate(cause);
    }
  }
}
