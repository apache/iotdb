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
import org.apache.iotdb.commons.conf.StandaloneMode;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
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
 * {@link AbstractQueryScheduler} implementation for single-node standalone deployments where all
 * fragment instances execute inside the local DataNode process. IoTDB Edge (running ConfigNode and
 * DataNode in one JVM) is a special form of standalone deployment.
 *
 * <p>Pairs the shared scheduling lifecycle with event-driven local state tracking ({@link
 * StandaloneFragInsStateTracker}) and immediate post-query {@code FragmentInstanceContext} removal
 * ({@link StandaloneQueryTerminator}).
 */
public class StandaloneScheduler extends AbstractQueryScheduler {

  public StandaloneScheduler(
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

  StandaloneScheduler(
      QueryStateMachine stateMachine,
      IFragInstanceDispatcher dispatcher,
      IFragInstanceStateTracker stateTracker,
      IQueryTerminator queryTerminator) {
    super(stateMachine, dispatcher, stateTracker, queryTerminator);
  }

  /**
   * Returns {@code true} only when {@link StandaloneMode} is enabled and every fragment instance in
   * the plan is hosted on this DataNode's local internal endpoint. If a node started in standalone
   * mode coordinates a query involving regions on another DataNode, planners fall back to {@link
   * ClusterScheduler}.
   */
  public static boolean canScheduleLocally(DistributedQueryPlan distributedPlan) {
    if (!StandaloneMode.isEnabled() || distributedPlan == null) {
      return false;
    }
    List<FragmentInstance> planInstances = distributedPlan.getInstances();
    if (planInstances == null) {
      return false;
    }
    String localIp = IoTDBDescriptor.getInstance().getConfig().getInternalAddress();
    int localPort = IoTDBDescriptor.getInstance().getConfig().getInternalPort();
    for (FragmentInstance instance : planInstances) {
      TEndPoint hostEndPoint = extractInternalEndPoint(instance);
      if (hostEndPoint == null
          || !localIp.equals(hostEndPoint.getIp())
          || localPort != hostEndPoint.getPort()) {
        return false;
      }
    }
    return true;
  }

  private static TEndPoint extractInternalEndPoint(FragmentInstance instance) {
    if (instance == null || instance.getHostDataNode() == null) {
      return null;
    }
    return instance.getHostDataNode().getInternalEndPoint();
  }

  @Override
  protected IFragInstanceStateTracker createStateTracker(
      QueryStateMachine stateMachine,
      ScheduledExecutorService scheduledExecutor,
      List<FragmentInstance> instances,
      IClientManager<TEndPoint, SyncDataNodeInternalServiceClient>
          syncInternalServiceClientManager) {
    return new StandaloneFragInsStateTracker(stateMachine, instances);
  }

  @Override
  protected IQueryTerminator createQueryTerminator(
      ScheduledExecutorService scheduledExecutor,
      MPPQueryContext queryContext,
      List<FragmentInstance> instances,
      IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> syncInternalServiceClientManager,
      IFragInstanceStateTracker stateTracker,
      Supplier<Map<TEndPoint, TQueryAdmissionToken>> admissionTokensSupplier) {
    return new StandaloneQueryTerminator(queryContext, instances, admissionTokensSupplier);
  }

  @Override
  protected void terminateQuery(
      Throwable cause, boolean terminateImmediately, boolean firstStop, boolean inFlightDispatch) {
    if (queryTerminator == null) {
      return;
    }
    if (queryTerminator instanceof StandaloneQueryTerminator standaloneTerminator) {
      standaloneTerminator.terminateSync(cause, inFlightDispatch);
    } else if (firstStop) {
      queryTerminator.terminateImmediately(cause);
    }
  }

  @Override
  protected void onAbortedDispatchCompleted(Throwable cause) {
    if (queryTerminator instanceof StandaloneQueryTerminator standaloneTerminator) {
      standaloneTerminator.terminateSync(cause, false);
    }
  }
}
