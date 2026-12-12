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
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.sync.SyncDataNodeInternalServiceClient;
import org.apache.iotdb.commons.conf.StandaloneMode;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.PlanFragmentId;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.QueryState;
import org.apache.iotdb.db.queryengine.execution.QueryStateMachine;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceStateMachine;
import org.apache.iotdb.db.queryengine.execution.fragment.StandaloneFragmentInstanceManager;
import org.apache.iotdb.db.queryengine.plan.analyze.IAnalysis;
import org.apache.iotdb.db.queryengine.plan.analyze.IPartitionFetcher;
import org.apache.iotdb.db.queryengine.plan.analyze.QueryType;
import org.apache.iotdb.db.queryengine.plan.planner.TreeModelPlanner;
import org.apache.iotdb.db.queryengine.plan.planner.plan.DistributedQueryPlan;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;
import org.apache.iotdb.db.queryengine.plan.planner.plan.PlanFragment;
import org.apache.iotdb.db.queryengine.plan.planner.plan.SubPlan;
import org.apache.iotdb.db.queryengine.plan.relational.planner.TableModelPlanner;
import org.apache.iotdb.db.queryengine.plan.scheduler.load.LoadTsFileScheduler;
import org.apache.iotdb.db.queryengine.plan.statement.crud.LoadTsFileStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.QueryStatement;
import org.apache.iotdb.mpp.rpc.thrift.TQueryAdmissionToken;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.MoreExecutors;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.apache.ratis.thirdparty.com.google.common.util.concurrent.Futures.immediateFuture;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class StandaloneSchedulerTest {

  @BeforeClass
  public static void setUpClass() {
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(1);
  }

  @After
  public void resetStandaloneMode() {
    StandaloneMode.setEnabledForTest(false);
  }

  @Test
  public void stopBeforeStartPreventsDispatchAndTerminatesOnce() {
    QueryStateMachine state =
        new QueryStateMachine(
            new QueryId("standalone_stop_before_start"), MoreExecutors.newDirectExecutorService());
    IFragInstanceDispatcher dispatcher = mock(IFragInstanceDispatcher.class);
    IFragInstanceStateTracker tracker = mock(IFragInstanceStateTracker.class);
    IQueryTerminator terminator = mock(IQueryTerminator.class);
    StandaloneScheduler scheduler = new StandaloneScheduler(state, dispatcher, tracker, terminator);

    Throwable cause = new RuntimeException("stopped before start");
    scheduler.stop(cause);
    scheduler.start();
    scheduler.stop(cause);

    verify(dispatcher).abort();
    verify(dispatcher, never()).dispatch(any(), any());
    verify(terminator).terminateImmediately(cause);
    verify(tracker, never()).start();
  }

  @Test
  public void stopDuringDispatchFencesAttemptAndSweepsAfterDispatchUnwinds() throws Exception {
    StandaloneFragmentInstanceManager manager = new StandaloneFragmentInstanceManager();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    CountDownLatch dispatching = new CountDownLatch(1);
    CountDownLatch finishDispatch = new CountDownLatch(1);
    try {
      QueryId queryId = new QueryId("standalone_stop_during_dispatch");
      QueryStateMachine state =
          new QueryStateMachine(queryId, MoreExecutors.newDirectExecutorService());
      TEndPoint local = new TEndPoint("127.0.0.1", 10730);
      MPPQueryContext context =
          new MPPQueryContext(
              "SELECT * FROM root.sg.d1", queryId, mock(SessionInfo.class), local, local);
      context.setQueryType(QueryType.READ);
      TQueryAdmissionToken token = manager.fetchQueryAdmissionToken(TimeUnit.MINUTES.toMillis(1));
      Map<TEndPoint, TQueryAdmissionToken> tokens = Collections.singletonMap(local, token);

      FragmentInstanceId fiId = new FragmentInstanceId(new PlanFragmentId(queryId, 0), "0");
      FragmentInstance fi = mock(FragmentInstance.class);
      when(fi.getId()).thenReturn(fiId);
      when(fi.isRoot()).thenReturn(true);
      List<FragmentInstance> instances = Collections.singletonList(fi);

      IFragInstanceDispatcher dispatcher = mock(IFragInstanceDispatcher.class);
      when(dispatcher.dispatch(any(), any()))
          .thenAnswer(
              ignored -> {
                dispatching.countDown();
                assertTrue(finishDispatch.await(10, TimeUnit.SECONDS));
                return immediateFuture(new FragInstanceDispatchResult(true));
              });
      IFragInstanceStateTracker tracker = mock(IFragInstanceStateTracker.class);
      StandaloneQueryTerminator terminator =
          new StandaloneQueryTerminator(context, instances, () -> tokens, manager);
      StandaloneScheduler scheduler =
          new StandaloneScheduler(state, dispatcher, tracker, terminator);

      Future<?> startFuture = executor.submit(scheduler::start);
      assertTrue(dispatching.await(10, TimeUnit.SECONDS));

      // Stopping mid-dispatch retains a temporary closed-attempt fence while dispatch is still
      // unwinding.
      scheduler.stop(new RuntimeException("killed during dispatch"));
      verify(dispatcher).abort();
      assertEquals(1, manager.getRetainedAttemptCount());

      // Once dispatch returns, StandaloneScheduler sweeps and purges the temporary fence.
      finishDispatch.countDown();
      startFuture.get(10, TimeUnit.SECONDS);
      verify(tracker, never()).start();
      assertEquals(0, manager.getRetainedAttemptCount());
      assertEquals(0, manager.getRetainedContextCount());
    } finally {
      finishDispatch.countDown();
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
      manager.shutdown();
    }
  }

  @Test
  public void normalCompletionRemovesAllFinishedContextsImmediatelyWithoutGraceDelay() {
    StandaloneFragmentInstanceManager manager = new StandaloneFragmentInstanceManager();
    try {
      QueryId queryId = new QueryId("standalone_normal_completion");
      QueryStateMachine state =
          new QueryStateMachine(queryId, MoreExecutors.newDirectExecutorService());
      state.transitionToPlanned();
      TEndPoint local = new TEndPoint("127.0.0.1", 10730);
      MPPQueryContext context =
          new MPPQueryContext(
              "SELECT s1 FROM root.sg.d1", queryId, mock(SessionInfo.class), local, local);
      context.setQueryType(QueryType.READ);
      TQueryAdmissionToken token = manager.fetchQueryAdmissionToken(TimeUnit.MINUTES.toMillis(1));
      Map<TEndPoint, TQueryAdmissionToken> tokens = Collections.singletonMap(local, token);

      FragmentInstanceId childId = new FragmentInstanceId(new PlanFragmentId(queryId, 1), "0");
      FragmentInstanceId rootId = new FragmentInstanceId(new PlanFragmentId(queryId, 0), "0");
      FragmentInstance child = mock(FragmentInstance.class);
      when(child.getId()).thenReturn(childId);
      when(child.isRoot()).thenReturn(false);
      FragmentInstance root = mock(FragmentInstance.class);
      when(root.getId()).thenReturn(rootId);
      when(root.isRoot()).thenReturn(true);
      List<FragmentInstance> instances = Arrays.asList(child, root);

      FragmentInstanceContext childCtx =
          FragmentInstanceContext.createFragmentInstanceContext(
              childId,
              new FragmentInstanceStateMachine(childId, MoreExecutors.directExecutor()),
              null,
              -1L,
              false,
              false);
      FragmentInstanceContext rootCtx =
          FragmentInstanceContext.createFragmentInstanceContext(
              rootId,
              new FragmentInstanceStateMachine(rootId, MoreExecutors.directExecutor()),
              null,
              -1L,
              false,
              false);

      IFragInstanceDispatcher dispatcher = mock(IFragInstanceDispatcher.class);
      when(dispatcher.dispatch(any(), any()))
          .thenAnswer(
              ignored -> {
                // Simulate local execution registering both FIs during dispatch.
                registerContextInManager(manager, childId, childCtx);
                registerContextInManager(manager, rootId, rootCtx);
                return immediateFuture(new FragInstanceDispatchResult(true));
              });

      StandaloneFragInsStateTracker tracker =
          new StandaloneFragInsStateTracker(state, instances, manager);
      StandaloneQueryTerminator terminator =
          new StandaloneQueryTerminator(context, instances, () -> tokens, manager);
      StandaloneScheduler scheduler =
          new StandaloneScheduler(state, dispatcher, tracker, terminator);

      state.addStateChangeListener(
          newState -> {
            if (newState.isDone()) {
              scheduler.stop(null);
            }
          });

      scheduler.start();
      assertEquals(QueryState.RUNNING, state.getState());
      assertEquals(2, manager.getRetainedContextCount());

      childCtx.finished();
      assertEquals(QueryState.RUNNING, state.getState());
      assertEquals(2, manager.getRetainedContextCount());

      // Root FI finishes -> QueryStateMachine transitions to FINISHED -> scheduler.stop(null)
      // synchronously removes all FIContexts and attempt fences with zero grace-period delay.
      rootCtx.finished();
      assertEquals(QueryState.FINISHED, state.getState());
      assertNull(manager.getInstanceInfo(childId));
      assertNull(manager.getInstanceInfo(rootId));
      assertEquals(0, manager.getRetainedContextCount());
      assertEquals(0, manager.getRetainedAttemptCount());
    } finally {
      manager.shutdown();
    }
  }

  @Test
  public void retryableDispatchFailureTransitionsToPendingRetry() {
    QueryStateMachine state =
        new QueryStateMachine(
            new QueryId("standalone_retry"), MoreExecutors.newDirectExecutorService());
    state.transitionToPlanned();
    IFragInstanceDispatcher dispatcher = mock(IFragInstanceDispatcher.class);
    when(dispatcher.dispatch(any(), any()))
        .thenReturn(
            immediateFuture(
                new FragInstanceDispatchResult(
                    new TSStatus(TSStatusCode.TOO_MANY_CONCURRENT_QUERIES_ERROR.getStatusCode()))));
    StandaloneScheduler scheduler =
        new StandaloneScheduler(
            state, dispatcher, mock(IFragInstanceStateTracker.class), mock(IQueryTerminator.class));
    scheduler.start();
    assertEquals(QueryState.PENDING_RETRY, state.getState());
  }

  @Test
  public void plannerSelectsStandaloneSchedulerOnlyWhenStandaloneModeEnabled() {
    QueryId queryId = new QueryId("planner_scheduler_selection");
    TEndPoint local = new TEndPoint("127.0.0.1", 10730);
    MPPQueryContext context =
        new MPPQueryContext("SELECT * FROM root.sg.d1", queryId, null, local, local);
    context.setQueryType(QueryType.READ);
    DistributedQueryPlan plan = mock(DistributedQueryPlan.class);
    when(plan.getInstances()).thenReturn(Collections.emptyList());
    when(plan.getRootSubPlan())
        .thenReturn(new SubPlan(new PlanFragment(new PlanFragmentId(queryId, 0), null)));
    QueryStateMachine state =
        new QueryStateMachine(queryId, MoreExecutors.newDirectExecutorService());

    TreeModelPlanner queryPlanner =
        new TreeModelPlanner(mock(QueryStatement.class), null, null, null, null, null, null);
    TableModelPlanner tablePlanner =
        new TableModelPlanner(
            mock(org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Query.class),
            null,
            null,
            null,
            null,
            null,
            null,
            Collections.emptyList(),
            Collections.emptyList(),
            null,
            null,
            Collections.emptyList(),
            Collections.emptyMap(),
            null);
    StandaloneMode.setEnabledForTest(false);
    assertTrue(
        queryPlanner.createScheduler(mock(IAnalysis.class), plan, context, state)
            instanceof ClusterScheduler);
    assertTrue(
        tablePlanner.createScheduler(mock(IAnalysis.class), plan, context, state)
            instanceof ClusterScheduler);

    StandaloneMode.setEnabledForTest(true);
    assertTrue(
        queryPlanner.createScheduler(mock(IAnalysis.class), plan, context, state)
            instanceof StandaloneScheduler);
    assertTrue(
        tablePlanner.createScheduler(mock(IAnalysis.class), plan, context, state)
            instanceof StandaloneScheduler);

    // LoadTsFileStatement keeps its dedicated LoadTsFileScheduler even in standalone mode.
    LoadTsFileStatement loadStmt = mock(LoadTsFileStatement.class);
    when(loadStmt.getTsFiles()).thenReturn(Collections.emptyList());
    @SuppressWarnings("unchecked")
    IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> syncClients =
        mock(IClientManager.class);
    TreeModelPlanner loadPlanner =
        new TreeModelPlanner(
            loadStmt, null, null, mock(IPartitionFetcher.class), null, syncClients, null);
    IScheduler loadScheduler =
        loadPlanner.createScheduler(mock(IAnalysis.class), plan, context, state);
    try {
      assertTrue(loadScheduler instanceof LoadTsFileScheduler);
    } finally {
      loadScheduler.stop(null);
    }
  }

  private static void registerContextInManager(
      StandaloneFragmentInstanceManager manager,
      FragmentInstanceId id,
      FragmentInstanceContext context) {
    try {
      java.lang.reflect.Field field =
          org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceManager.class
              .getDeclaredField("instanceContext");
      field.setAccessible(true);
      @SuppressWarnings("unchecked")
      Map<FragmentInstanceId, FragmentInstanceContext> map =
          (Map<FragmentInstanceId, FragmentInstanceContext>) field.get(manager);
      map.put(id, context);
    } catch (ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }
}
