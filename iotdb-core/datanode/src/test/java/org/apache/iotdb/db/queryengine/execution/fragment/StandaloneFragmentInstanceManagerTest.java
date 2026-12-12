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

import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.common.PlanFragmentId;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.QueryState;
import org.apache.iotdb.db.queryengine.execution.QueryStateMachine;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;
import org.apache.iotdb.db.queryengine.plan.planner.plan.PlanFragment;
import org.apache.iotdb.db.queryengine.plan.scheduler.StandaloneFragInsStateTracker;
import org.apache.iotdb.db.storageengine.dataregion.IDataRegionForQuery;
import org.apache.iotdb.mpp.rpc.thrift.TFetchFragmentInstanceStatisticsResp;
import org.apache.iotdb.mpp.rpc.thrift.TQueryAdmissionToken;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.MoreExecutors;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class StandaloneFragmentInstanceManagerTest {

  private StandaloneFragmentInstanceManager manager;

  @BeforeClass
  public static void setUpClass() {
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(1);
  }

  @Before
  public void setUp() {
    manager = new StandaloneFragmentInstanceManager();
  }

  @After
  public void tearDown() {
    if (manager != null) {
      manager.shutdown();
    }
  }

  @Test
  public void testCleanupQueryInstancesRemovesFinishedContextsAndAttemptFencesImmediately() {
    QueryId queryId = new QueryId("standalone_immediate_cleanup");
    TQueryAdmissionToken token = manager.fetchQueryAdmissionToken(TimeUnit.MINUTES.toMillis(1));
    FragmentInstanceId childId = new FragmentInstanceId(new PlanFragmentId(queryId, 1), "0");
    FragmentInstanceId rootId = new FragmentInstanceId(new PlanFragmentId(queryId, 0), "0");

    FragmentInstance child = mockFailingPlanningInstance(childId, token, 2);
    FragmentInstance root = mockFailingPlanningInstance(rootId, token, 2);

    manager.execDataQueryFragmentInstance(child, mock(IDataRegionForQuery.class));
    manager.execDataQueryFragmentInstance(root, mock(IDataRegionForQuery.class));

    // Before query cleanup, finished/failed contexts remain accessible (e.g. for EXPLAIN ANALYZE).
    assertNotNull(manager.getInstanceInfo(childId));
    assertNotNull(manager.getInstanceInfo(rootId));
    TFetchFragmentInstanceStatisticsResp cachedStats = new TFetchFragmentInstanceStatisticsResp();
    cachedStats.setState(FragmentInstanceState.FINISHED.toString());
    manager.getInstanceContext(childId).setFragmentInstanceStatistics(cachedStats);
    assertEquals(
        FragmentInstanceState.FINISHED.toString(),
        manager.getFragmentInstanceStatistics(childId).getState());

    // Once the query finishes, StandaloneFragmentInstanceManager purges both FIContexts and
    // closed-attempt fences immediately in 0ms.
    manager.cleanupQueryInstances(queryId, 0, token, Arrays.asList(childId, rootId), false, false);

    assertNull(manager.getInstanceInfo(childId));
    assertNull(manager.getInstanceInfo(rootId));
    assertEquals(0, manager.getRetainedContextCount());
    assertEquals(0, manager.getRetainedAttemptCount());
  }

  @Test
  public void testInFlightAbortFencesLateDispatchThenPurgesFenceAfterSweep() {
    QueryId queryId = new QueryId("standalone_inflight_abort");
    TQueryAdmissionToken token = manager.fetchQueryAdmissionToken(TimeUnit.MINUTES.toMillis(1));
    FragmentInstanceId firstId = new FragmentInstanceId(new PlanFragmentId(queryId, 0), "0");
    FragmentInstanceId lateId = new FragmentInstanceId(new PlanFragmentId(queryId, 1), "0");

    FragmentInstance first = mockFailingPlanningInstance(firstId, token, 2);
    manager.execDataQueryFragmentInstance(first, mock(IDataRegionForQuery.class));

    // Abort while dispatch is still in flight: retainAttemptFence = true blocks late FIs.
    manager.cleanupQueryInstances(
        queryId, 0, token, Collections.singletonList(firstId), true, true);
    assertEquals(0, manager.getRetainedContextCount());
    assertEquals(1, manager.getRetainedAttemptCount());

    FragmentInstance late = mockFailingPlanningInstance(lateId, token, 2);
    IoTDBRuntimeException rejected =
        assertThrows(
            IoTDBRuntimeException.class,
            () -> manager.execDataQueryFragmentInstance(late, mock(IDataRegionForQuery.class)));
    assertEquals(TSStatusCode.QUERY_WAS_KILLED.getStatusCode(), rejected.getErrorCode());

    // Post-dispatch sweep drops the temporary closed-attempt fence immediately.
    manager.cleanupQueryInstances(queryId, 0, token, Arrays.asList(firstId, lateId), true, false);
    assertEquals(0, manager.getRetainedContextCount());
    assertEquals(0, manager.getRetainedAttemptCount());
  }

  @Test
  public void testEventDrivenStateTrackerFinishesOnlyWhenRootInstancesComplete() {
    QueryId queryId = new QueryId("standalone_tracker_finish");
    QueryStateMachine queryState =
        new QueryStateMachine(queryId, MoreExecutors.newDirectExecutorService());
    queryState.transitionToPlanned();
    queryState.transitionToDispatching();
    queryState.transitionToRunning();

    FragmentInstanceId childId = new FragmentInstanceId(new PlanFragmentId(queryId, 1), "0");
    FragmentInstanceId rootId = new FragmentInstanceId(new PlanFragmentId(queryId, 0), "0");

    FragmentInstanceContext childCtx = registerRunningContext(childId);
    FragmentInstanceContext rootCtx = registerRunningContext(rootId);

    FragmentInstance childInstance = mockTrackerInstance(childId, false);
    FragmentInstance rootInstance = mockTrackerInstance(rootId, true);
    List<FragmentInstance> instances = Arrays.asList(childInstance, rootInstance);

    StandaloneFragInsStateTracker tracker =
        new StandaloneFragInsStateTracker(queryState, instances, manager);
    tracker.start();

    // Child finishing must not mark query finished yet (root ExplainAnalyze/aggregation still
    // runs).
    childCtx.finished();
    assertEquals(QueryState.RUNNING, queryState.getState());
    assertEquals(
        Collections.singletonList(rootId),
        tracker.filterUnFinishedFIs(Arrays.asList(childId, rootId)));

    // Root finishing immediately transitions QueryStateMachine to FINISHED without 500ms polling.
    rootCtx.finished();
    assertEquals(QueryState.FINISHED, queryState.getState());
    assertEquals(
        Collections.emptyList(), tracker.filterUnFinishedFIs(Arrays.asList(childId, rootId)));
  }

  @Test
  public void testEventDrivenStateTrackerPropagatesChildFailureImmediately() {
    QueryId queryId = new QueryId("standalone_tracker_fail");
    QueryStateMachine queryState =
        new QueryStateMachine(queryId, MoreExecutors.newDirectExecutorService());
    queryState.transitionToPlanned();
    queryState.transitionToDispatching();
    queryState.transitionToRunning();

    FragmentInstanceId childId = new FragmentInstanceId(new PlanFragmentId(queryId, 1), "0");
    FragmentInstanceId rootId = new FragmentInstanceId(new PlanFragmentId(queryId, 0), "0");

    FragmentInstanceContext childCtx = registerRunningContext(childId);
    registerRunningContext(rootId);

    StandaloneFragInsStateTracker tracker =
        new StandaloneFragInsStateTracker(
            queryState,
            Arrays.asList(mockTrackerInstance(childId, false), mockTrackerInstance(rootId, true)),
            manager);
    tracker.start();

    childCtx.failed(
        new IoTDBRuntimeException(
            "standalone child boom", TSStatusCode.SEMANTIC_ERROR.getStatusCode(), true));

    assertEquals(QueryState.FAILED, queryState.getState());
    assertNotNull(queryState.getFailureStatus());
    assertEquals(
        TSStatusCode.SEMANTIC_ERROR.getStatusCode(), queryState.getFailureStatus().getCode());
  }

  private FragmentInstanceContext registerRunningContext(FragmentInstanceId id) {
    FragmentInstanceStateMachine sm =
        new FragmentInstanceStateMachine(id, MoreExecutors.directExecutor());
    FragmentInstanceContext context =
        FragmentInstanceContext.createFragmentInstanceContext(id, sm, null, -1L, false, false);
    context.initializeNumOfDrivers(0);
    manager.instanceContext.put(id, context);
    return context;
  }

  private static FragmentInstance mockTrackerInstance(FragmentInstanceId id, boolean root) {
    FragmentInstance instance = mock(FragmentInstance.class);
    when(instance.getId()).thenReturn(id);
    when(instance.isRoot()).thenReturn(root);
    return instance;
  }

  private static FragmentInstance mockFailingPlanningInstance(
      FragmentInstanceId id, TQueryAdmissionToken token, int dataNodeFiNum) {
    FragmentInstance instance = mock(FragmentInstance.class);
    PlanFragment fragment = mock(PlanFragment.class);
    when(instance.getId()).thenReturn(id);
    when(instance.getFragment()).thenReturn(fragment);
    when(instance.hasQueryAttempt()).thenReturn(true);
    when(instance.getQueryAttemptId()).thenReturn(0);
    when(instance.getAdmissionToken()).thenReturn(token);
    when(instance.getDataNodeFINum()).thenReturn(dataNodeFiNum);
    when(instance.getTimeOut()).thenReturn(TimeUnit.MINUTES.toMillis(1));
    when(fragment.getPlanNodeTree())
        .thenThrow(
            new IoTDBRuntimeException(
                "planned failure", TSStatusCode.SEMANTIC_ERROR.getStatusCode(), true));
    return instance;
  }
}
