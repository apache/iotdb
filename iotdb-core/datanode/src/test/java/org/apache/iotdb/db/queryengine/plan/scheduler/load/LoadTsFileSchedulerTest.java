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

package org.apache.iotdb.db.queryengine.plan.scheduler.load;

import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TTimePartitionSlot;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.partition.DataPartitionQueryParam;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.db.exception.load.LoadFileException;
import org.apache.iotdb.db.exception.sql.StatementAnalyzeException;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.PlanFragmentId;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.QueryState;
import org.apache.iotdb.db.queryengine.execution.QueryStateMachine;
import org.apache.iotdb.db.queryengine.plan.analyze.IPartitionFetcher;
import org.apache.iotdb.db.queryengine.plan.planner.plan.DistributedQueryPlan;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;
import org.apache.iotdb.db.queryengine.plan.planner.plan.PlanFragment;
import org.apache.iotdb.db.queryengine.plan.planner.plan.SubPlan;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.load.LoadSingleTsFileNode;
import org.apache.iotdb.db.queryengine.plan.statement.crud.LoadTsFileStatement;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.load.memory.LoadTsFileDataCacheMemoryBlock;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.MoreExecutors;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.Pair;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;

import java.io.File;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Function;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

public class LoadTsFileSchedulerTest {

  @Mock DistributedQueryPlan distributedQueryPlan;
  @Mock SubPlan subPlan;
  @Mock PlanFragment planFragment;

  @Before
  public void before() {
    MockitoAnnotations.initMocks(this);
    when(distributedQueryPlan.getRootSubPlan()).thenReturn(subPlan);
    when(subPlan.getPlanFragment()).thenReturn(planFragment);
    when(planFragment.getId()).thenReturn(new PlanFragmentId("test", 0));
  }

  @Test
  public void tt() {
    LoadTsFileScheduler t =
        spy(
            new LoadTsFileScheduler(
                distributedQueryPlan,
                mock(MPPQueryContext.class),
                newStateMachine("load_start"),
                mock(IClientManager.class),
                mock(IPartitionFetcher.class),
                false));
    t.start();
    Assert.assertNull(t.getTotalCpuTime());
    Assert.assertNull(t.getFragmentInfo());
  }

  /**
   * The coordinator stops the execution of a query once its state is done, and a load that finished
   * passes no failure to that stop. The load must not answer with a failure it was never given:
   * reporting an explicit stop after a successful load makes the client fail a LOAD whose files are
   * already committed.
   */
  @Test
  public void testStopWithoutAFailureKeepsASuccessfulLoadSuccessful() {
    final QueryStateMachine stateMachine = newStateMachine("load_stop_finished");
    stateMachine.transitionToFinished();
    final String failureMessageBeforeTheStop = stateMachine.getFailureMessage();

    newScheduler(stateMachine).stop(null);

    Assert.assertEquals(QueryState.FINISHED, stateMachine.getState());
    Assert.assertEquals(
        "a stop that was given no failure must not invent one",
        failureMessageBeforeTheStop,
        stateMachine.getFailureMessage());
  }

  /** A stop that carries the failure of the load still fails the task. */
  @Test
  public void testStopWithAFailureFailsTheLoad() {
    final QueryStateMachine stateMachine = newStateMachine("load_stop_failed");
    stateMachine.transitionToRunning();

    newScheduler(stateMachine).stop(new LoadFileException("the staging file is gone"));

    Assert.assertEquals(QueryState.FAILED, stateMachine.getState());
    Assert.assertEquals("the staging file is gone", stateMachine.getFailureMessage());
  }

  @Test
  public void testStopBeforeStartReleasesConstructorMemoryOnce() throws Exception {
    QueryStateMachine state = newStateMachine("load_stop_before_start");
    LoadTsFileScheduler scheduler = newScheduler(state);
    java.lang.reflect.Field field = LoadTsFileScheduler.class.getDeclaredField("memoryBlock");
    field.setAccessible(true);
    LoadTsFileDataCacheMemoryBlock block = (LoadTsFileDataCacheMemoryBlock) field.get(scheduler);
    Method referenceCount =
        LoadTsFileDataCacheMemoryBlock.class.getDeclaredMethod("getReferenceCount");
    referenceCount.setAccessible(true);
    int before = (int) referenceCount.invoke(block);
    scheduler.stop(null);
    Assert.assertEquals(before - 1, referenceCount.invoke(block));
    scheduler.start();
    scheduler.stop(null);
    Assert.assertEquals(before - 1, referenceCount.invoke(block));
    Assert.assertEquals(QueryState.QUEUED, state.getState());
  }

  private LoadTsFileScheduler newScheduler(final QueryStateMachine stateMachine) {
    return new LoadTsFileScheduler(
        distributedQueryPlan,
        mock(MPPQueryContext.class),
        stateMachine,
        mock(IClientManager.class),
        mock(IPartitionFetcher.class),
        false);
  }

  /**
   * The state machine of these tests dispatches its listeners on the calling thread: a test must
   * not leave a thread pool behind, and the failure a stop records is written before the listeners
   * run.
   */
  private static QueryStateMachine newStateMachine(final String queryId) {
    return new QueryStateMachine(new QueryId(queryId), MoreExecutors.newDirectExecutorService());
  }

  @Test
  public void testGetPartitionQueryDatabaseForPipeGeneratedTreeModelLoad() {
    final LoadSingleTsFileNode node = mock(LoadSingleTsFileNode.class);
    when(node.isTableModel()).thenReturn(false);
    when(node.getDatabase()).thenReturn("root.test.sg");

    Assert.assertEquals("root.test.sg", LoadTsFileScheduler.getPartitionQueryDatabase(node, true));
    Assert.assertNull(LoadTsFileScheduler.getPartitionQueryDatabase(node, false));
  }

  @Test
  public void testGetPartitionQueryDatabaseForTableModelLoad() {
    final LoadSingleTsFileNode node = mock(LoadSingleTsFileNode.class);
    when(node.isTableModel()).thenReturn(true);
    when(node.getDatabase()).thenReturn("test");

    Assert.assertEquals("test", LoadTsFileScheduler.getPartitionQueryDatabase(node, false));
  }

  @Test
  public void testPartitionClientManagerFailureAllowsTabletFallback() {
    final LoadSingleTsFileNode node = mock(LoadSingleTsFileNode.class);
    final TsFileResource tsFileResource = mock(TsFileResource.class);
    Mockito.when(node.getTsFileResource()).thenReturn(tsFileResource);
    Mockito.when(tsFileResource.getTsFilePath()).thenReturn("partition-failed.tsfile");
    Mockito.when(node.isTsFileEmpty()).thenReturn(false);
    Mockito.when(tsFileResource.getTsFileSize()).thenReturn(0L);
    Mockito.when(node.needDecodeTsFile(Mockito.any()))
        .thenAnswer(
            invocation -> {
              final Function<List<Pair<IDeviceID, TTimePartitionSlot>>, List<TRegionReplicaSet>>
                  partitionQuery = invocation.getArgument(0);
              partitionQuery.apply(
                  Collections.singletonList(
                      new Pair<>(mock(IDeviceID.class), mock(TTimePartitionSlot.class))));
              return true;
            });
    final FragmentInstance instance = Mockito.mock(FragmentInstance.class);
    final PlanFragment fragment = Mockito.mock(PlanFragment.class);
    Mockito.when(instance.getFragment()).thenReturn(fragment);
    Mockito.when(fragment.getPlanNodeTree()).thenReturn(node);
    Mockito.when(distributedQueryPlan.getInstances())
        .thenReturn(Collections.singletonList(instance));

    final QueryStateMachine stateMachine = newStateMachine("load_partition_rpc_failure");
    final MPPQueryContext queryContext = mock(MPPQueryContext.class);
    final SessionInfo sessionInfo = mock(SessionInfo.class);
    Mockito.when(queryContext.getSession()).thenReturn(sessionInfo);
    Mockito.when(sessionInfo.getUserName()).thenReturn("root");
    final IPartitionFetcher partitionFetcher = mock(IPartitionFetcher.class);
    Mockito.when(
            partitionFetcher.getOrCreateDataPartition(
                Mockito.<DataPartitionQueryParam>anyList(), Mockito.anyString()))
        .thenThrow(
            new StatementAnalyzeException(
                "partition query failed", new ClientManagerException("pool failure")));

    final LoadTsFileScheduler scheduler =
        new LoadTsFileScheduler(
            distributedQueryPlan,
            queryContext,
            stateMachine,
            mock(IClientManager.class),
            partitionFetcher,
            false);

    scheduler.start();

    Assert.assertEquals(QueryState.FAILED, stateMachine.getState());
    Assert.assertTrue(stateMachine.getFailureMessage().contains("partition-failed.tsfile"));
    Assert.assertFalse(stateMachine.getFailureMessage().contains("uncertain LOAD outcome"));
    Mockito.verify(partitionFetcher)
        .getOrCreateDataPartition(Mockito.<DataPartitionQueryParam>anyList(), Mockito.anyString());
  }

  @Test
  public void testStrategyFailureBlocksTabletFallback() throws Exception {
    assertTabletFallbackBlocked(false, "load_strategy_failure");
  }

  @Test
  public void testStrategyExceptionBlocksTabletFallback() throws Exception {
    assertTabletFallbackBlocked(true, "load_strategy_exception");
  }

  private void assertTabletFallbackBlocked(final boolean executionThrows, final String queryId)
      throws Exception {
    final LoadSingleTsFileNode node = mock(LoadSingleTsFileNode.class);
    final TsFileResource tsFileResource = mock(TsFileResource.class);
    Mockito.when(node.getTsFileResource()).thenReturn(tsFileResource);
    Mockito.when(tsFileResource.getTsFileSize()).thenReturn(0L);
    Mockito.when(tsFileResource.getTsFilePath()).thenReturn("fallback-blocked.tsfile");
    Mockito.when(node.isTsFileEmpty()).thenReturn(false);

    final FragmentInstance instance = Mockito.mock(FragmentInstance.class);
    final PlanFragment fragment = Mockito.mock(PlanFragment.class);
    Mockito.when(instance.getFragment()).thenReturn(fragment);
    Mockito.when(fragment.getPlanNodeTree()).thenReturn(node);
    Mockito.when(distributedQueryPlan.getInstances())
        .thenReturn(Collections.singletonList(instance));

    final QueryStateMachine stateMachine = newStateMachine(queryId);
    final MPPQueryContext queryContext = mock(MPPQueryContext.class);
    final SessionInfo sessionInfo = mock(SessionInfo.class);
    Mockito.when(queryContext.getSession()).thenReturn(sessionInfo);
    Mockito.when(sessionInfo.getUserName()).thenReturn("root");
    final TsFileLoadStrategy strategy = mock(TsFileLoadStrategy.class);
    if (executionThrows) {
      Mockito.when(strategy.execute(node)).thenThrow(new RuntimeException("strategy failed"));
    } else {
      Mockito.when(strategy.execute(node)).thenReturn(false);
    }
    Mockito.when(strategy.shouldSkipTabletFallback()).thenReturn(true);

    final LoadTsFileScheduler scheduler =
        spy(
            new LoadTsFileScheduler(
                distributedQueryPlan,
                queryContext,
                stateMachine,
                mock(IClientManager.class),
                mock(IPartitionFetcher.class),
                false));
    Mockito.doReturn(strategy).when(scheduler).resolveStrategy(node, "root");

    scheduler.start();

    Assert.assertEquals(QueryState.FAILED, stateMachine.getState());
    Assert.assertTrue(stateMachine.getFailureMessage().contains("fallback-blocked.tsfile"));
    Assert.assertTrue(stateMachine.getFailureMessage().contains("uncertain LOAD outcome"));
    Mockito.verify(strategy).execute(node);
    Mockito.verify(strategy).shouldSkipTabletFallback();
  }

  @Test
  public void testBuildRetryTreeLoadStatementUpdatesDatabaseLevel() throws Exception {
    final LoadFallbackHandler fallbackHandler =
        new LoadFallbackHandler(
            mock(MPPQueryContext.class),
            true,
            Collections.emptyList(),
            new ArrayList<>(),
            mock(QueryStateMachine.class));
    final Method method =
        LoadFallbackHandler.class.getDeclaredMethod(
            "buildRetryTreeLoadStatement", String.class, boolean.class, String.class);
    method.setAccessible(true);

    final File tsFile = File.createTempFile("test", ".tsfile");
    tsFile.deleteOnExit();

    final LoadTsFileStatement statement =
        (LoadTsFileStatement)
            method.invoke(fallbackHandler, tsFile.getAbsolutePath(), true, "root.test.sg_0");

    Assert.assertEquals("root.test.sg_0", statement.getDatabase());
    Assert.assertEquals(2, statement.getDatabaseLevel());
    Assert.assertTrue(statement.isGeneratedByPipe());
  }

  @Test
  public void testMemoryBoundedBufferClearReleasesCachedMemory() throws Exception {
    final Constructor<LoadTsFileDataCacheMemoryBlock> memoryBlockConstructor =
        LoadTsFileDataCacheMemoryBlock.class.getDeclaredConstructor(long.class);
    memoryBlockConstructor.setAccessible(true);
    final LoadTsFileDataCacheMemoryBlock memoryBlock =
        memoryBlockConstructor.newInstance(1024 * 1024L);

    // Simulate data buffered before split or routing aborts. clear() is the last chance to return
    // this accounting to the shared LOAD memory block, and it stays safe to call again.
    final long cachedMemorySize = 128L;
    final MemoryBoundedBuffer memoryBoundedBuffer = new MemoryBoundedBuffer(memoryBlock);
    memoryBoundedBuffer.add(cachedMemorySize);
    memoryBoundedBuffer.clear();
    memoryBoundedBuffer.clear();

    final Method getMemoryUsageMethod =
        LoadTsFileDataCacheMemoryBlock.class.getDeclaredMethod("getMemoryUsageInBytes");
    getMemoryUsageMethod.setAccessible(true);
    Assert.assertEquals(0L, getMemoryUsageMethod.invoke(memoryBlock));
  }
}
