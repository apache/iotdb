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
import org.apache.iotdb.commons.client.sync.SyncDataNodeInternalServiceClient;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.execution.QueryStateMachine;
import org.apache.iotdb.db.queryengine.plan.analyze.QueryType;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;

import java.util.List;
import java.util.concurrent.ScheduledExecutorService;

/**
 * Creates an optional {@link IQueryDispatchCoordinator} for each query scheduler.
 *
 * <p>The extension is invoked while a scheduler is being constructed and receives the scheduler,
 * the query context, query type, state machine, fragment instances, scheduler executor, internal
 * client manager, and a callback that marks the scheduler's dispatch as failed. It must not start
 * or stop the scheduler. Returning {@code null} disables dispatch coordination for that scheduler.
 */
public interface IQueryDispatchExtension {

  IQueryDispatchCoordinator createCoordinator(
      AbstractQueryScheduler scheduler,
      MPPQueryContext queryContext,
      QueryType queryType,
      QueryStateMachine stateMachine,
      List<FragmentInstance> instances,
      ScheduledExecutorService scheduledExecutor,
      IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> syncInternalServiceClientManager,
      Runnable markDispatchFailed);
}
