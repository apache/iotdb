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

import org.apache.iotdb.calc.utils.Duration;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.common.PlanFragmentId;
import org.apache.iotdb.db.queryengine.common.QueryAttemptId;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.QueryState;
import org.apache.iotdb.db.queryengine.execution.QueryStateMachine;
import org.apache.iotdb.db.queryengine.metric.QueryRelatedResourceMetricSet;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;
import org.apache.iotdb.db.queryengine.plan.planner.plan.PlanFragment;
import org.apache.iotdb.db.queryengine.plan.scheduler.StandaloneFragInsStateTracker;
import org.apache.iotdb.db.storageengine.dataregion.IDataRegionForQuery;
import org.apache.iotdb.metrics.type.Histogram;
import org.apache.iotdb.mpp.rpc.thrift.TFetchFragmentInstanceStatisticsResp;
import org.apache.iotdb.mpp.rpc.thrift.TQueryAdmissionToken;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.MoreExecutors;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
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
    // closed-attempt fences immediately in 0ms without recording a 0 driver-size sample.
    Histogram driverHistogram = mock(Histogram.class);
    Histogram prevDriverHistogram = swapDriverSizeHistogram(driverHistogram);
    try {
      manager.cleanupQueryInstances(
          queryId, 0, token, Arrays.asList(childId, rootId), false, false);
      // Null token / null instance list must also be handled safely.
      manager.cleanupQueryInstances(queryId, 0, null, null, false, false);
      verify(driverHistogram, never()).update(anyLong());
    } finally {
      swapDriverSizeHistogram(prevDriverHistogram);
    }

    assertNull(manager.getInstanceInfo(childId));
    assertNull(manager.getInstanceInfo(rootId));
    assertEquals(0, manager.getRetainedContextCount());
    assertEquals(0, manager.getRetainedAttemptCount());
  }

  @Test
  public void testBackgroundSweeperPreservesFinishedChildContextsWhileQueryStillHasLiveExecution()
      throws InterruptedException {
    StandaloneFragmentInstanceManager shortTtlManager =
        new StandaloneFragmentInstanceManager(new Duration(20, TimeUnit.MILLISECONDS));
    try {
      QueryId activeQueryId = new QueryId("standalone_long_explain_analyze");
      FragmentInstanceId childId =
          new FragmentInstanceId(new PlanFragmentId(activeQueryId, 1), "0");
      FragmentInstanceId rootId = new FragmentInstanceId(new PlanFragmentId(activeQueryId, 0), "0");

      QueryId orphanQueryId = new QueryId("standalone_orphan_finished");
      FragmentInstanceId orphanId =
          new FragmentInstanceId(new PlanFragmentId(orphanQueryId, 0), "0");

      FragmentInstanceContext childCtx =
          FragmentInstanceContext.createFragmentInstanceContext(
              childId,
              new FragmentInstanceStateMachine(childId, MoreExecutors.directExecutor()),
              null,
              -1L,
              false,
              false);
      TFetchFragmentInstanceStatisticsResp childStats = new TFetchFragmentInstanceStatisticsResp();
      childStats.setState(FragmentInstanceState.FINISHED.toString());
      childStats.setDataRegion("1");
      childCtx.setFragmentInstanceStatistics(childStats);
      childCtx.finished();

      FragmentInstanceContext rootCtx =
          FragmentInstanceContext.createFragmentInstanceContext(
              rootId,
              new FragmentInstanceStateMachine(rootId, MoreExecutors.directExecutor()),
              null,
              -1L,
              false,
              false);

      FragmentInstanceContext orphanCtx =
          FragmentInstanceContext.createFragmentInstanceContext(
              orphanId,
              new FragmentInstanceStateMachine(orphanId, MoreExecutors.directExecutor()),
              null,
              -1L,
              false,
              false);
      orphanCtx.finished();

      shortTtlManager.instanceContext.put(childId, childCtx);
      shortTtlManager.instanceContext.put(rootId, rootCtx);
      shortTtlManager.instanceContext.put(orphanId, orphanCtx);
      // Root FI is still executing in this process.
      shortTtlManager.instanceExecution.put(rootId, mock(FragmentInstanceExecution.class));

      Thread.sleep(50L);
      shortTtlManager.removeOldInstances();

      // Orphan finished context is swept after TTL, while active query's finished child context
      // and EXPLAIN ANALYZE statistics remain intact!
      assertNull(shortTtlManager.getInstanceContext(orphanId));
      assertNotNull(shortTtlManager.getInstanceContext(childId));
      assertEquals("1", shortTtlManager.getFragmentInstanceStatistics(childId).getDataRegion());

      // Once root execution finishes (or no live execution remains), background sweep can expire.
      shortTtlManager.instanceExecution.remove(rootId);
      shortTtlManager.removeOldInstances();
      assertNull(shortTtlManager.getInstanceContext(childId));
    } finally {
      shortTtlManager.shutdown();
    }
  }

  @Test
  public void testCloseActiveRegistrationWithoutRetainingFence() {
    QueryId queryId = new QueryId("standalone_active_retire_no_fence");
    TQueryAdmissionToken token = manager.fetchQueryAdmissionToken(TimeUnit.MINUTES.toMillis(1));
    FragmentInstanceId id = new FragmentInstanceId(new PlanFragmentId(queryId, 0), "0");
    FragmentInstance instance = mock(FragmentInstance.class);
    when(instance.getId()).thenReturn(id);
    when(instance.hasQueryAttempt()).thenReturn(true);
    when(instance.getQueryAttemptId()).thenReturn(0);
    when(instance.getAdmissionToken()).thenReturn(token);
    when(instance.getDataNodeFINum()).thenReturn(1);
    when(instance.getTimeOut()).thenReturn(TimeUnit.MINUTES.toMillis(1));

    FragmentInstanceStateMachine sm =
        new FragmentInstanceStateMachine(id, MoreExecutors.directExecutor());
    QueryAttemptRegistry.Registration registration =
        manager.getQueryAttempts().register(instance, sm, true);
    assertEquals(1, manager.getRetainedAttemptCount());

    // Closing with retainFence = false while registration is still active marks
    // retainFenceOnRetire = false, so registration.close() drops the entry without adding a fence.
    manager.getQueryAttempts().close(new QueryAttemptId(queryId, 0), token, false, false);
    assertEquals(1, manager.getRetainedAttemptCount());
    registration.close();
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
    QueryStateMachine queryState = newRunningQueryStateMachine(queryId);

    FragmentInstanceId childId = new FragmentInstanceId(new PlanFragmentId(queryId, 1), "0");
    FragmentInstanceId rootId = new FragmentInstanceId(new PlanFragmentId(queryId, 0), "0");

    FragmentInstanceContext childCtx = registerRunningContext(childId);
    FragmentInstanceContext rootCtx = registerRunningContext(rootId);

    FragmentInstance childInstance = mockTrackerInstance(childId, false);
    FragmentInstance rootInstance = mockTrackerInstance(rootId, true);
    List<FragmentInstance> instances = Arrays.asList(childInstance, rootInstance);

    StandaloneFragInsStateTracker tracker =
        new StandaloneFragInsStateTracker(queryState, instances, manager);
    assertTrue(tracker.filterUnFinishedFIs(null).isEmpty());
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
  public void testEventDrivenStateTrackerFailureAndAbortBranches() {
    // 1. IoTDBRuntimeException carrying error code.
    QueryId codedId = new QueryId("standalone_tracker_coded_fail");
    QueryStateMachine codedState = newRunningQueryStateMachine(codedId);
    FragmentInstanceId codedChildId = new FragmentInstanceId(new PlanFragmentId(codedId, 1), "0");
    FragmentInstanceId codedRootId = new FragmentInstanceId(new PlanFragmentId(codedId, 0), "0");
    FragmentInstanceContext codedChildCtx = registerRunningContext(codedChildId);
    registerRunningContext(codedRootId);

    StandaloneFragInsStateTracker codedTracker =
        new StandaloneFragInsStateTracker(
            codedState,
            Arrays.asList(
                mockTrackerInstance(codedChildId, false), mockTrackerInstance(codedRootId, true)),
            manager);
    codedTracker.start();
    codedChildCtx.failed(
        new IoTDBRuntimeException(
            "standalone child boom", TSStatusCode.SEMANTIC_ERROR.getStatusCode(), true));
    assertEquals(QueryState.FAILED, codedState.getState());
    assertNotNull(codedState.getFailureStatus());
    assertEquals(
        TSStatusCode.SEMANTIC_ERROR.getStatusCode(), codedState.getFailureStatus().getCode());

    // 2. Plain unchecked exception (non-IoTDBException -> failureInfoList.get(0).toException()).
    QueryId plainId = new QueryId("standalone_tracker_plain_fail");
    QueryStateMachine plainState = newRunningQueryStateMachine(plainId);
    FragmentInstanceId plainFiId = new FragmentInstanceId(new PlanFragmentId(plainId, 0), "0");
    FragmentInstanceContext plainCtx = registerRunningContext(plainFiId);
    StandaloneFragInsStateTracker plainTracker =
        new StandaloneFragInsStateTracker(
            plainState, Collections.singletonList(mockTrackerInstance(plainFiId, true)), manager);
    plainTracker.start();
    plainCtx.failed(new IllegalStateException("plain driver failure"));
    assertEquals(QueryState.FAILED, plainState.getState());
    assertTrue(plainState.getFailureMessage().contains("plain driver failure"));

    // 3. Cancelled FI without failure cause (empty failureInfoList -> RuntimeException message).
    QueryId cancelledId = new QueryId("standalone_tracker_cancel_fail");
    QueryStateMachine cancelledState = newRunningQueryStateMachine(cancelledId);
    FragmentInstanceId cancelledFiId =
        new FragmentInstanceId(new PlanFragmentId(cancelledId, 0), "0");
    FragmentInstanceContext cancelledCtx = registerRunningContext(cancelledFiId);
    StandaloneFragInsStateTracker cancelledTracker =
        new StandaloneFragInsStateTracker(
            cancelledState,
            Collections.singletonList(mockTrackerInstance(cancelledFiId, true)),
            manager);
    cancelledTracker.start();
    cancelledCtx.cancel();
    assertEquals(QueryState.FAILED, cancelledState.getState());

    // 4. Missing context during start() -> NO_SUCH_INSTANCE -> CANNOT_FETCH_FI_STATE.
    QueryId missingId = new QueryId("standalone_tracker_missing");
    QueryStateMachine missingState = newRunningQueryStateMachine(missingId);
    FragmentInstanceId missingFiId = new FragmentInstanceId(new PlanFragmentId(missingId, 0), "0");
    StandaloneFragInsStateTracker defaultTracker =
        new StandaloneFragInsStateTracker(
            missingState, Collections.singletonList(mockTrackerInstance(missingFiId, true)));
    defaultTracker.start();
    assertEquals(QueryState.FAILED, missingState.getState());
    assertEquals(
        TSStatusCode.CANNOT_FETCH_FI_STATE.getStatusCode(),
        missingState.getFailureStatus().getCode());

    // 5. Aborted before start() and aborted before FI finishes -> does not transition state.
    QueryId abortedId = new QueryId("standalone_tracker_aborted");
    QueryStateMachine abortedState = newRunningQueryStateMachine(abortedId);
    FragmentInstanceId abortedFiId = new FragmentInstanceId(new PlanFragmentId(abortedId, 0), "0");
    FragmentInstanceContext abortedCtx = registerRunningContext(abortedFiId);

    StandaloneFragInsStateTracker abortedBeforeStart =
        new StandaloneFragInsStateTracker(
            abortedState,
            Collections.singletonList(mockTrackerInstance(abortedFiId, true)),
            manager);
    abortedBeforeStart.abort();
    abortedBeforeStart.start();
    assertEquals(QueryState.RUNNING, abortedState.getState());

    StandaloneFragInsStateTracker abortedAfterStart =
        new StandaloneFragInsStateTracker(
            abortedState,
            Collections.singletonList(mockTrackerInstance(abortedFiId, true)),
            manager);
    abortedAfterStart.start();
    abortedAfterStart.abort();
    abortedCtx.finished();
    assertEquals(QueryState.RUNNING, abortedState.getState());
  }

  private static QueryStateMachine newRunningQueryStateMachine(QueryId queryId) {
    QueryStateMachine queryState =
        new QueryStateMachine(queryId, MoreExecutors.newDirectExecutorService());
    queryState.transitionToPlanned();
    queryState.transitionToDispatching();
    queryState.transitionToRunning();
    return queryState;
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

  private static Histogram swapDriverSizeHistogram(Histogram replacement) {
    try {
      Field field =
          QueryRelatedResourceMetricSet.class.getDeclaredField(
              "fragmentInstanceDriverSizeHistogram");
      field.setAccessible(true);
      QueryRelatedResourceMetricSet metrics = QueryRelatedResourceMetricSet.getInstance();
      Histogram previous = (Histogram) field.get(metrics);
      field.set(metrics, replacement);
      return previous;
    } catch (ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }
}
