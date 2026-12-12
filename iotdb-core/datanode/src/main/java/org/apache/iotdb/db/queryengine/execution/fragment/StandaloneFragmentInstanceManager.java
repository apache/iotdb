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

package org.apache.iotdb.db.queryengine.execution.fragment;

import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.common.QueryAttemptId;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.metric.QueryRelatedResourceMetricSet;
import org.apache.iotdb.mpp.rpc.thrift.TQueryAdmissionToken;

import io.airlift.units.Duration;

import java.util.Collection;
import java.util.concurrent.TimeUnit;

/**
 * {@link FragmentInstanceManager} implementation for single-node standalone deployments where all
 * fragment instances run locally without cross-node state polling. IoTDB Edge (running ConfigNode
 * and DataNode in one JVM) is a special form of standalone deployment.
 *
 * <p>Unlike distributed deployments that retain finished {@link FragmentInstanceContext} entries
 * for minutes to serve asynchronous remote RPC state/statistics fetches, standalone queries remove
 * all associated {@link FragmentInstanceContext} entries immediately once the query finishes.
 */
public class StandaloneFragmentInstanceManager extends FragmentInstanceManager {

  private static final Duration STANDALONE_FALLBACK_INFO_CACHE_TIME =
      new Duration(15, TimeUnit.SECONDS);

  public StandaloneFragmentInstanceManager() {
    super(STANDALONE_FALLBACK_INFO_CACHE_TIME);
  }

  /**
   * Synchronously closes the local query attempt and removes all {@link FragmentInstanceContext}
   * entries belonging to the query.
   *
   * @param retainAttemptFence {@code true} only when termination races with an in-flight local
   *     dispatch that has not returned yet; {@code false} once dispatch has completed so no
   *     closed-attempt fence is retained in memory
   */
  public void cleanupQueryInstances(
      QueryId queryId,
      int attemptId,
      TQueryAdmissionToken token,
      Collection<FragmentInstanceId> instanceIds,
      boolean hasThrowable,
      boolean retainAttemptFence) {
    if (token != null) {
      queryAttempts.close(
          new QueryAttemptId(queryId, attemptId), token, hasThrowable, retainAttemptFence);
    }
    if (instanceIds != null) {
      for (FragmentInstanceId instanceId : instanceIds) {
        cancelTask(instanceId, hasThrowable);
      }
    }
    QueryRelatedResourceMetricSet.getInstance()
        .updateFragmentInstanceCount(instanceContext.size(), instanceExecution.size(), 0);
  }

  @TestOnly
  public int getRetainedContextCount() {
    return instanceContext.size();
  }

  @TestOnly
  public int getRetainedAttemptCount() {
    return queryAttempts.getRetainedEntryCount();
  }

  @TestOnly
  public void shutdown() {
    instanceManagementExecutor.shutdownNow();
    instanceNotificationExecutor.shutdownNow();
    getIntoOperationExecutor().shutdownNow();
    getModelInferenceExecutor().shutdownNow();
  }
}
