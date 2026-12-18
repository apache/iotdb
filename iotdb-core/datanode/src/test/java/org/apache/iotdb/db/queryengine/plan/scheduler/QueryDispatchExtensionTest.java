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
import org.apache.iotdb.commons.client.async.AsyncDataNodeInternalServiceClient;
import org.apache.iotdb.commons.client.sync.SyncDataNodeInternalServiceClient;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.QueryStateMachine;
import org.apache.iotdb.db.queryengine.plan.analyze.QueryType;
import org.apache.iotdb.db.queryengine.plan.planner.plan.DistributedQueryPlan;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.MoreExecutors;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.ratis.thirdparty.com.google.common.util.concurrent.Futures.immediateFuture;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class QueryDispatchExtensionTest {

  @Before
  public void setUp() {
    QueryDispatchExtensions.clearExtension();
  }

  @After
  public void tearDown() {
    QueryDispatchExtensions.clearExtension();
  }

  @Test
  public void testCoordinatorLifecycleCallbacks() {
    List<String> events = new ArrayList<>();
    AtomicReference<AbstractQueryScheduler> capturedScheduler = new AtomicReference<>();
    AtomicReference<MPPQueryContext> capturedContext = new AtomicReference<>();
    AtomicReference<QueryType> capturedType = new AtomicReference<>();
    AtomicReference<QueryStateMachine> capturedStateMachine = new AtomicReference<>();
    AtomicReference<List<FragmentInstance>> capturedInstances = new AtomicReference<>();
    AtomicReference<ScheduledExecutorService> capturedExecutor = new AtomicReference<>();
    AtomicReference<IClientManager<TEndPoint, SyncDataNodeInternalServiceClient>>
        capturedClientManager = new AtomicReference<>();
    AtomicReference<Runnable> capturedMarkDispatchFailed = new AtomicReference<>();
    IQueryDispatchCoordinator coordinator =
        new IQueryDispatchCoordinator() {
          @Override
          public boolean beforeDispatch() {
            events.add("before");
            return true;
          }

          @Override
          public boolean validateAfterDispatch() {
            events.add("validate");
            return true;
          }

          @Override
          public void afterRunning() {
            events.add("afterRunning");
          }

          @Override
          public void release() {
            events.add("release");
          }
        };
    QueryDispatchExtensions.registerExtension(
        (scheduler,
            queryContext,
            queryType,
            stateMachine,
            instances,
            scheduledExecutor,
            syncInternalServiceClientManager,
            markDispatchFailed) -> {
          capturedScheduler.set(scheduler);
          capturedContext.set(queryContext);
          capturedType.set(queryType);
          capturedStateMachine.set(stateMachine);
          capturedInstances.set(instances);
          capturedExecutor.set(scheduledExecutor);
          capturedClientManager.set(syncInternalServiceClientManager);
          capturedMarkDispatchFailed.set(markDispatchFailed);
          return coordinator;
        });
    IllegalStateException duplicate =
        assertThrows(
            IllegalStateException.class,
            () -> QueryDispatchExtensions.registerExtension((a, b, c, d, e, f, g, h) -> null));
    assertEquals(
        DataNodeQueryMessages.EXCEPTION_QUERY_DISPATCH_EXTENSION_IS_ALREADY_REGISTERED_B35169AD,
        duplicate.getMessage());

    TestScheduler testScheduler = new TestScheduler();
    try {
      testScheduler.scheduler.start();

      assertEquals(Arrays.asList("before", "validate", "afterRunning"), events);
      assertSame(testScheduler.scheduler, capturedScheduler.get());
      assertSame(testScheduler.context, capturedContext.get());
      assertEquals(QueryType.READ, capturedType.get());
      assertSame(testScheduler.stateMachine, capturedStateMachine.get());
      assertNotNull(capturedInstances.get());
      assertTrue(capturedInstances.get().isEmpty());
      assertSame(testScheduler.executor, capturedExecutor.get());
      assertSame(testScheduler.syncClientManager, capturedClientManager.get());
      assertNotNull(capturedMarkDispatchFailed.get());

      testScheduler.scheduler.stop(null);

      assertEquals(Arrays.asList("before", "validate", "afterRunning", "release"), events);
    } finally {
      testScheduler.close();
    }
  }

  @Test
  public void testBeforeDispatchFalseSkipsDispatchAndReleases() throws Exception {
    List<String> events = new ArrayList<>();
    AtomicReference<Runnable> markDispatchFailed = new AtomicReference<>();
    IQueryDispatchCoordinator coordinator =
        new IQueryDispatchCoordinator() {
          @Override
          public boolean beforeDispatch() {
            events.add("before");
            return false;
          }

          @Override
          public boolean validateAfterDispatch() {
            events.add("validate");
            return true;
          }

          @Override
          public void afterRunning() {
            events.add("afterRunning");
          }

          @Override
          public void release() {
            events.add("release");
          }
        };
    QueryDispatchExtensions.registerExtension(
        (scheduler,
            queryContext,
            queryType,
            stateMachine,
            instances,
            scheduledExecutor,
            syncInternalServiceClientManager,
            callback) -> {
          markDispatchFailed.set(callback);
          return coordinator;
        });
    TestScheduler testScheduler = new TestScheduler();
    try {
      testScheduler.scheduler.start();

      assertEquals(Arrays.asList("before", "release"), events);
      assertFalse(testScheduler.scheduler.isStopped());
      assertEquals(false, getDispatchFailed(testScheduler.scheduler));
      assertNotNull(markDispatchFailed.get());
      markDispatchFailed.get().run();
      assertEquals(true, getDispatchFailed(testScheduler.scheduler));
    } finally {
      testScheduler.close();
    }
  }

  @Test
  public void testValidateFailureReleasesWithoutRunning() {
    List<String> events = new ArrayList<>();
    QueryDispatchExtensions.registerExtension(
        (scheduler,
            queryContext,
            queryType,
            stateMachine,
            instances,
            scheduledExecutor,
            syncInternalServiceClientManager,
            markDispatchFailed) ->
            new IQueryDispatchCoordinator() {
              @Override
              public boolean beforeDispatch() {
                events.add("before");
                return true;
              }

              @Override
              public boolean validateAfterDispatch() {
                events.add("validate");
                return false;
              }

              @Override
              public void afterRunning() {
                events.add("afterRunning");
              }

              @Override
              public void release() {
                events.add("release");
              }
            });
    TestScheduler testScheduler = new TestScheduler();
    try {
      testScheduler.scheduler.start();

      assertEquals(Arrays.asList("before", "validate", "release"), events);
    } finally {
      testScheduler.close();
    }
  }

  @Test
  public void testDispatchFailureReleasesCoordinator() throws Exception {
    List<String> events = new ArrayList<>();
    QueryDispatchExtensions.registerExtension(
        (scheduler,
            queryContext,
            queryType,
            stateMachine,
            instances,
            scheduledExecutor,
            syncInternalServiceClientManager,
            markDispatchFailed) ->
            new IQueryDispatchCoordinator() {
              @Override
              public boolean beforeDispatch() {
                events.add("before");
                return true;
              }

              @Override
              public boolean validateAfterDispatch() {
                events.add("validate");
                return true;
              }

              @Override
              public void afterRunning() {
                events.add("afterRunning");
              }

              @Override
              public void release() {
                events.add("release");
              }
            });
    TestScheduler testScheduler = new TestScheduler();
    IFragInstanceDispatcher dispatcher = mock(IFragInstanceDispatcher.class);
    when(dispatcher.dispatch(any(), any()))
        .thenReturn(
            immediateFuture(
                new FragInstanceDispatchResult(
                    new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode()))));
    Field dispatcherField = AbstractQueryScheduler.class.getDeclaredField("dispatcher");
    dispatcherField.setAccessible(true);
    dispatcherField.set(testScheduler.scheduler, dispatcher);
    try {
      testScheduler.scheduler.start();

      assertEquals(Arrays.asList("before", "release"), events);
      verify(dispatcher).dispatch(any(), any());
    } finally {
      testScheduler.close();
    }
  }

  private static boolean getDispatchFailed(AbstractQueryScheduler scheduler) throws Exception {
    Field field = AbstractQueryScheduler.class.getDeclaredField("dispatchFailed");
    field.setAccessible(true);
    return (boolean) field.get(scheduler);
  }

  private static final class TestScheduler {
    private final MPPQueryContext context = new MPPQueryContext(new QueryId("dispatch_extension"));
    private final QueryStateMachine stateMachine =
        new QueryStateMachine(context.getQueryId(), MoreExecutors.newDirectExecutorService());
    private final ScheduledExecutorService executor = mock(ScheduledExecutorService.class);

    @SuppressWarnings("unchecked")
    private final IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> syncClientManager =
        mock(IClientManager.class);

    private final ClusterScheduler scheduler;

    @SuppressWarnings("unchecked")
    private TestScheduler() {
      context.setQueryType(QueryType.READ);
      IClientManager<TEndPoint, AsyncDataNodeInternalServiceClient> asyncClientManager =
          mock(IClientManager.class);
      scheduler =
          new ClusterScheduler(
              context,
              stateMachine,
              new DistributedQueryPlan(null, Collections.emptyList()),
              QueryType.READ,
              executor,
              syncClientManager,
              asyncClientManager);
    }

    private void close() {
      QueryDispatchExtensions.clearExtension();
    }
  }
}
