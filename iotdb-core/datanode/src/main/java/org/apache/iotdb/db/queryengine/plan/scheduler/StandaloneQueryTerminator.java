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
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceManager;
import org.apache.iotdb.db.queryengine.execution.fragment.StandaloneFragmentInstanceManager;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;
import org.apache.iotdb.mpp.rpc.thrift.TQueryAdmissionToken;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.ratis.thirdparty.com.google.common.util.concurrent.Futures.immediateFuture;

/**
 * Synchronous {@link IQueryTerminator} for single-node standalone deployments where all fragment
 * instances execute locally. IoTDB Edge (running ConfigNode and DataNode in one JVM) is a special
 * form of standalone deployment.
 *
 * <p>Unlike {@link SimpleQueryTerminator}, which waits for a 1-second grace period and only cancels
 * unfinished fragment instances (leaving finished {@code FragmentInstanceContext} entries cached
 * for 5 minutes), this terminator immediately removes every {@code FragmentInstanceContext} owned
 * by the query as soon as the query terminates.
 */
public class StandaloneQueryTerminator implements IQueryTerminator {

  private final QueryId queryId;
  private final int queryAttemptId;
  private final List<FragmentInstanceId> instanceIds;
  private final Supplier<Map<TEndPoint, TQueryAdmissionToken>> admissionTokensSupplier;
  private final FragmentInstanceManager fragmentInstanceManager;

  public StandaloneQueryTerminator(
      MPPQueryContext queryContext,
      List<FragmentInstance> fragmentInstances,
      Supplier<Map<TEndPoint, TQueryAdmissionToken>> admissionTokensSupplier) {
    this(
        queryContext,
        fragmentInstances,
        admissionTokensSupplier,
        FragmentInstanceManager.getInstance());
  }

  public StandaloneQueryTerminator(
      MPPQueryContext queryContext,
      List<FragmentInstance> fragmentInstances,
      Supplier<Map<TEndPoint, TQueryAdmissionToken>> admissionTokensSupplier,
      FragmentInstanceManager fragmentInstanceManager) {
    this.queryId = queryContext.getQueryId();
    this.queryAttemptId = queryContext.getQueryAttemptId();
    this.instanceIds =
        fragmentInstances.stream().map(FragmentInstance::getId).collect(Collectors.toList());
    this.admissionTokensSupplier = admissionTokensSupplier;
    this.fragmentInstanceManager = fragmentInstanceManager;
  }

  @Override
  public Future<Boolean> terminate(Throwable t) {
    terminateSync(t, false);
    return immediateFuture(Boolean.TRUE);
  }

  @Override
  public Future<Boolean> terminateImmediately(Throwable t) {
    terminateSync(t, false);
    return immediateFuture(Boolean.TRUE);
  }

  public synchronized void terminateSync(Throwable t, boolean retainAttemptFence) {
    boolean hasThrowable = t != null;
    Collection<TQueryAdmissionToken> tokens = admissionTokensSupplier.get().values();
    if (fragmentInstanceManager instanceof StandaloneFragmentInstanceManager standaloneManager) {
      if (tokens.isEmpty()) {
        standaloneManager.cleanupQueryInstances(
            queryId, queryAttemptId, null, instanceIds, hasThrowable, retainAttemptFence);
      } else {
        for (TQueryAdmissionToken token : tokens) {
          standaloneManager.cleanupQueryInstances(
              queryId, queryAttemptId, token, instanceIds, hasThrowable, retainAttemptFence);
        }
      }
    } else {
      for (TQueryAdmissionToken token : tokens) {
        fragmentInstanceManager.closeQueryAttempt(queryId, queryAttemptId, token, hasThrowable);
      }
      for (FragmentInstanceId instanceId : instanceIds) {
        fragmentInstanceManager.cancelTask(instanceId, hasThrowable);
      }
    }
  }
}
