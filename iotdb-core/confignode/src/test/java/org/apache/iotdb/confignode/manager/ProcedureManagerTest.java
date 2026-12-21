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

package org.apache.iotdb.confignode.manager;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.pipe.config.constant.PipeRPCMessageConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.schema.table.TreeViewSchema;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.confignode.conf.ConfigNodeConfig;
import org.apache.iotdb.confignode.conf.ConfigNodeDescriptor;
import org.apache.iotdb.confignode.manager.load.LoadManager;
import org.apache.iotdb.confignode.persistence.ProcedureInfo;
import org.apache.iotdb.confignode.procedure.Procedure;
import org.apache.iotdb.confignode.procedure.ProcedureExecutor;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;
import org.apache.iotdb.confignode.procedure.env.RemoveDataNodeHandler;
import org.apache.iotdb.confignode.procedure.exception.ProcedureException;
import org.apache.iotdb.confignode.procedure.impl.node.RemoveDataNodesProcedure;
import org.apache.iotdb.confignode.procedure.impl.pipe.task.CreatePipeProcedureV2;
import org.apache.iotdb.confignode.procedure.impl.region.RegionMigrateProcedure;
import org.apache.iotdb.confignode.procedure.impl.region.RegionMigrationPlan;
import org.apache.iotdb.confignode.procedure.impl.schema.table.DropTableProcedure;
import org.apache.iotdb.confignode.procedure.scheduler.RateLimitedProcedureScheduler;
import org.apache.iotdb.confignode.procedure.state.ProcedureState;
import org.apache.iotdb.confignode.rpc.thrift.TAlterOrDropTableReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreatePipeReq;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.iotdb.db.service.RegionMigrateService.isFailed;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

public class ProcedureManagerTest {

  private static ProcedureManager PROCEDURE_MANAGER;

  private static RemoveDataNodeHandler REMOVE_DATA_NODE_HANDLER;

  private static LoadManager LOAD_MANAGER;

  private static ProcedureExecutor<ConfigNodeProcedureEnv> ORIGINAL_PROCEDURE_EXECUTOR;

  private static ProcedureExecutor<ConfigNodeProcedureEnv> PROCEDURE_EXECUTOR;

  private static final ConcurrentHashMap<Long, Procedure<ConfigNodeProcedureEnv>> procedureMap =
      new ConcurrentHashMap<>();

  private final TConsensusGroupId consensusGroupId =
      new TConsensusGroupId(TConsensusGroupType.DataRegion, 1);

  private final TDataNodeLocation removeDataNodeLocationA =
      new TDataNodeLocation(
          10,
          new TEndPoint("127.0.0.1", 6667),
          new TEndPoint("127.0.0.1", 6668),
          new TEndPoint("127.0.0.1", 6669),
          new TEndPoint("127.0.0.1", 6670),
          new TEndPoint("127.0.0.1", 6671));

  private final TDataNodeLocation removeDataNodeLocationB =
      new TDataNodeLocation(
          11,
          new TEndPoint("127.0.0.1", 6677),
          new TEndPoint("127.0.0.1", 6678),
          new TEndPoint("127.0.0.1", 6679),
          new TEndPoint("127.0.0.1", 6680),
          new TEndPoint("127.0.0.1", 6681));

  private final TDataNodeLocation toDataNodeLocation =
      new TDataNodeLocation(
          12,
          new TEndPoint("127.0.0.1", 6687),
          new TEndPoint("127.0.0.1", 6688),
          new TEndPoint("127.0.0.1", 6689),
          new TEndPoint("127.0.0.1", 6690),
          new TEndPoint("127.0.0.1", 6691));

  private final TDataNodeLocation coordinatorDataNodeLocation =
      new TDataNodeLocation(
          13,
          new TEndPoint("127.0.0.1", 6697),
          new TEndPoint("127.0.0.1", 6698),
          new TEndPoint("127.0.0.1", 6699),
          new TEndPoint("127.0.0.1", 6700),
          new TEndPoint("127.0.0.1", 6701));

  private final List<TDataNodeLocation> removedDataNodes =
      new ArrayList<>(Arrays.asList(removeDataNodeLocationA, removeDataNodeLocationB));

  @BeforeClass
  public static void setUp() throws IOException {
    IManager CONFIG_MANAGER = new ConfigManager();
    IManager CONFIG_MANAGER_SPY = spy(CONFIG_MANAGER);
    ProcedureManager procedureManager = CONFIG_MANAGER.getProcedureManager();
    PROCEDURE_MANAGER = spy(procedureManager);

    ORIGINAL_PROCEDURE_EXECUTOR = PROCEDURE_MANAGER.getExecutor();
    PROCEDURE_EXECUTOR = spy(ORIGINAL_PROCEDURE_EXECUTOR);

    ConfigNodeProcedureEnv env = PROCEDURE_MANAGER.getEnv();
    ConfigNodeProcedureEnv ENV = spy(env);

    RemoveDataNodeHandler removeDataNodeHandler = ENV.getRemoveDataNodeHandler();
    REMOVE_DATA_NODE_HANDLER = spy(removeDataNodeHandler);

    LoadManager loadManager = CONFIG_MANAGER.getLoadManager();
    LOAD_MANAGER = spy(loadManager);

    when(PROCEDURE_MANAGER.getExecutor()).thenReturn(PROCEDURE_EXECUTOR);
    when(PROCEDURE_EXECUTOR.getProcedures()).thenReturn(procedureMap);
    when(PROCEDURE_MANAGER.getEnv()).thenReturn(ENV);
    when(ENV.getRemoveDataNodeHandler()).thenReturn(REMOVE_DATA_NODE_HANDLER);
    // Inject the LoadManager spy into the call chain used by checkRemoveDataNodes, so that the
    // node-status stubs below take effect on the production path
    when(PROCEDURE_MANAGER.getConfigManager()).thenReturn(CONFIG_MANAGER_SPY);
    when(CONFIG_MANAGER_SPY.getLoadManager()).thenReturn(LOAD_MANAGER);
  }

  @Test
  public void testCheckRemoveDataNodeWithAnotherRemoveProcedure() {
    Map<Integer, NodeStatus> nodeStatusMap = new HashMap<>();
    nodeStatusMap.put(10, NodeStatus.Running);
    RemoveDataNodesProcedure anotherRemoveProcedure =
        new RemoveDataNodesProcedure(removedDataNodes, nodeStatusMap);
    procedureMap.put(0L, anotherRemoveProcedure);

    TSStatus status = PROCEDURE_MANAGER.checkRemoveDataNodes(removedDataNodes);
    Assert.assertTrue(isFailed(status));
  }

  @Test
  public void testPreSubmissionFailureWithNoProcedureIdIsReportedImmediately() {
    final Procedure<ConfigNodeProcedureEnv> procedure = mock(Procedure.class);
    when(procedure.getProcId()).thenReturn(Procedure.NO_PROC_ID);
    when(procedure.isFinished()).thenReturn(false);
    when(procedure.isFailed()).thenReturn(true);
    when(procedure.getException()).thenReturn(new ProcedureException("conflict"));

    Assert.assertEquals(
        TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode(),
        PROCEDURE_MANAGER.waitingProcedureFinished(procedure, 0).getCode());
  }

  @Test
  public void testPipeCreateTimeoutBeforeSubmissionIsReportedAsNotSubmitted() {
    final ProcedureManager.PipeOperationSubmissionResult result =
        PROCEDURE_MANAGER.createPipeWithSubmissionResult(
            new TCreatePipeReq("pipe", new HashMap<>()), System.nanoTime() - 1);

    Assert.assertFalse(result.submitted());
    Assert.assertEquals(
        TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode(), result.status().getCode());
    Assert.assertArrayEquals(
        new byte[] {PipeRPCMessageConstant.PIPE_OPERATION_NOT_SUBMITTED},
        result.status().getResponseData());
  }

  @Test
  public void testPipeSuccessWaitsForDurableCompletion() throws Exception {
    assertPipeOperationWaitsForDurableCompletion(false);
  }

  @Test
  public void testPipeFailureWaitsForDurableRollback() throws Exception {
    assertPipeOperationWaitsForDurableCompletion(true);
  }

  private void assertPipeOperationWaitsForDurableCompletion(final boolean fail) throws Exception {
    final ProcedureExecutor<ConfigNodeProcedureEnv> executor = mock(ProcedureExecutor.class);
    final AtomicBoolean durablyCompleted = new AtomicBoolean();
    final CountDownLatch completionCheckStarted = new CountDownLatch(1);
    final TestCreatePipeProcedureV2 procedure =
        new TestCreatePipeProcedureV2(new TCreatePipeReq("pipe", new HashMap<>()));
    final ProcedureManager manager =
        new ProcedureManager(mock(ConfigManager.class), mock(ProcedureInfo.class));
    manager.setExecutor(executor);

    doReturn(true).when(executor).isRunning();
    doReturn(new RateLimitedProcedureScheduler(1, 0)).when(executor).getPipeOperationScheduler();
    doAnswer(
            invocation -> {
              completionCheckStarted.countDown();
              return durablyCompleted.get();
            })
        .when(executor)
        .isCompleted(1L);
    doAnswer(
            invocation -> {
              procedure.setProcId(1L);
              if (fail) {
                procedure.markFailed();
              } else {
                procedure.markSuccessful();
              }
              return 1L;
            })
        .when(executor)
        .submitProcedureAndPersist(procedure);

    final ExecutorService waiter = Executors.newSingleThreadExecutor();
    try {
      final Future<ProcedureManager.PipeOperationSubmissionResult> resultFuture =
          waiter.submit(
              () ->
                  manager.submitPipeOperationAndWaitWithSubmissionResult(
                      procedure, System.nanoTime() + TimeUnit.SECONDS.toNanos(5)));

      Assert.assertTrue(completionCheckStarted.await(1, TimeUnit.SECONDS));
      Assert.assertFalse(resultFuture.isDone());

      durablyCompleted.set(true);
      final ProcedureManager.PipeOperationSubmissionResult result =
          resultFuture.get(2, TimeUnit.SECONDS);
      Assert.assertTrue(result.submitted());
      Assert.assertEquals(
          fail
              ? TSStatusCode.PIPE_ERROR.getStatusCode()
              : TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          result.status().getCode());
    } finally {
      durablyCompleted.set(true);
      waiter.shutdownNow();
    }
  }

  @Test
  public void testSyncSchemaDeletionWaitOption() {
    final ConfigNodeConfig configNodeConfig = ConfigNodeDescriptor.getInstance().getConf();
    final boolean originalValue = configNodeConfig.isEnableSyncSchemaDeletion();
    final Procedure<?> procedure = mock(Procedure.class);
    final TSStatus asynchronousStatus = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    final TSStatus completedStatus =
        new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()).setMessage("completed");

    try {
      doReturn(completedStatus)
          .when(PROCEDURE_MANAGER)
          .waitingProcedureFinished(procedure, Long.MAX_VALUE);
      configNodeConfig.setEnableSyncSchemaDeletion(true);
      Assert.assertSame(
          completedStatus,
          PROCEDURE_MANAGER.waitForSchemaDeletionIfEnabled(procedure, asynchronousStatus));

      configNodeConfig.setEnableSyncSchemaDeletion(false);
      Assert.assertSame(
          asynchronousStatus,
          PROCEDURE_MANAGER.waitForSchemaDeletionIfEnabled(procedure, asynchronousStatus));
    } finally {
      configNodeConfig.setEnableSyncSchemaDeletion(originalValue);
    }
  }

  @Test
  public void testSyncDropTableKeepsProcedureReferenceDuringEviction() {
    final ConfigNodeConfig configNodeConfig = ConfigNodeDescriptor.getInstance().getConf();
    final boolean originalValue = configNodeConfig.isEnableSyncSchemaDeletion();
    final ProcedureExecutor<ConfigNodeProcedureEnv> procedureExecutor =
        PROCEDURE_MANAGER.getExecutor();
    final long procedureId = 9001L;
    final DropTableProcedure procedure =
        new DropTableProcedure("root.db", "table", "retry-after-eviction", false);
    procedure.setProcId(procedureId);
    procedureMap.put(procedureId, procedure);

    final TSStatus failureStatus =
        new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode()).setMessage("failed");
    final AtomicBoolean evictDuringSnapshot = new AtomicBoolean(true);
    try {
      PROCEDURE_MANAGER.setExecutor(procedureExecutor);
      configNodeConfig.setEnableSyncSchemaDeletion(true);
      doReturn(true).when(procedureExecutor).isRunning();
      doAnswer(
              invocation -> {
                if (evictDuringSnapshot.compareAndSet(true, false)) {
                  procedureMap.remove(procedureId);
                }
                return invocation.callRealMethod();
              })
          .when(procedureExecutor)
          .getCompletedProcedures();
      doReturn(failureStatus)
          .when(PROCEDURE_MANAGER)
          .waitingProcedureFinished(procedure, Long.MAX_VALUE);

      final TAlterOrDropTableReq request =
          new TAlterOrDropTableReq()
              .setDatabase("root.db")
              .setTableName("table")
              .setQueryId("retry-after-eviction");

      Assert.assertSame(failureStatus, PROCEDURE_MANAGER.dropTable(request));
    } finally {
      configNodeConfig.setEnableSyncSchemaDeletion(originalValue);
      procedureMap.remove(procedureId);
      PROCEDURE_MANAGER.setExecutor(ORIGINAL_PROCEDURE_EXECUTOR);
      doCallRealMethod().when(procedureExecutor).isRunning();
      doCallRealMethod().when(procedureExecutor).getCompletedProcedures();
    }
  }

  @Test
  public void testCheckRemoveDataNodeWithConflictRegionMigrateProcedure() {
    RegionMigrateProcedure regionMigrateProcedure =
        new RegionMigrateProcedure(
            consensusGroupId,
            removeDataNodeLocationA,
            removeDataNodeLocationB,
            coordinatorDataNodeLocation,
            coordinatorDataNodeLocation);
    procedureMap.put(0L, regionMigrateProcedure);

    Set<TConsensusGroupId> set = new HashSet<>();
    set.add(consensusGroupId);
    when(REMOVE_DATA_NODE_HANDLER.getRemovedDataNodesRegionSet(removedDataNodes)).thenReturn(set);

    TSStatus status = PROCEDURE_MANAGER.checkRemoveDataNodes(removedDataNodes);
    Assert.assertTrue(isFailed(status));
  }

  @Test
  public void testCheckRemoveDataNodeWithRegionMigrateProcedureConflictsWithEachOther() {
    RegionMigrationPlan regionMigrationPlanA =
        new RegionMigrationPlan(consensusGroupId, removeDataNodeLocationA);
    regionMigrationPlanA.setToDataNode(toDataNodeLocation);
    RegionMigrationPlan regionMigrationPlanB =
        new RegionMigrationPlan(consensusGroupId, removeDataNodeLocationB);
    regionMigrationPlanB.setToDataNode(toDataNodeLocation);

    List<RegionMigrationPlan> regionMigrationPlans =
        new ArrayList<>(Arrays.asList(regionMigrationPlanA, regionMigrationPlanB));
    when(REMOVE_DATA_NODE_HANDLER.getRegionMigrationPlans(removedDataNodes))
        .thenReturn(regionMigrationPlans);

    TSStatus status = PROCEDURE_MANAGER.checkRemoveDataNodes(removedDataNodes);
    Assert.assertTrue(isFailed(status));
  }

  @Test
  public void testCheckRemoveDataNodeWithAnotherUnknownDataNode() {
    Set<TDataNodeLocation> relatedDataNodes = new HashSet<>();
    relatedDataNodes.add(removeDataNodeLocationA);
    relatedDataNodes.add(coordinatorDataNodeLocation);

    when(REMOVE_DATA_NODE_HANDLER.getRelatedDataNodeLocations(removeDataNodeLocationA))
        .thenReturn(relatedDataNodes);

    when(LOAD_MANAGER.getNodeStatus(removeDataNodeLocationA.getDataNodeId()))
        .thenReturn(NodeStatus.Running);
    when(LOAD_MANAGER.getNodeStatus(coordinatorDataNodeLocation.getDataNodeId()))
        .thenReturn(NodeStatus.Unknown);

    TSStatus status = PROCEDURE_MANAGER.checkRemoveDataNodes(removedDataNodes);
    Assert.assertTrue(isFailed(status));
    Assert.assertTrue(status.getMessage().contains("unknown"));
  }

  @Test
  public void testCheckRemoveDataNodeWithAnotherStoppedDataNode() {
    Set<TDataNodeLocation> relatedDataNodes = new HashSet<>();
    relatedDataNodes.add(removeDataNodeLocationA);
    relatedDataNodes.add(coordinatorDataNodeLocation);

    when(REMOVE_DATA_NODE_HANDLER.getRelatedDataNodeLocations(removeDataNodeLocationA))
        .thenReturn(relatedDataNodes);

    when(LOAD_MANAGER.getNodeStatus(removeDataNodeLocationA.getDataNodeId()))
        .thenReturn(NodeStatus.Running);
    when(LOAD_MANAGER.getNodeStatus(coordinatorDataNodeLocation.getDataNodeId()))
        .thenReturn(NodeStatus.Stopped);

    TSStatus status = PROCEDURE_MANAGER.checkRemoveDataNodes(removedDataNodes);
    Assert.assertTrue(isFailed(status));
    Assert.assertTrue(status.getMessage().contains("stopped"));
  }

  @Test
  public void testInjectTreeViewSourceAttributes() {
    final Map<String, String> topicAttributes = new HashMap<>();
    final TsTable treeViewTable = new TsTable("tree_view");
    treeViewTable.addProp(TreeViewSchema.TREE_PATH_PATTERN, "root.sg.**");

    ProcedureManager.injectTreeViewSourceAttributes(topicAttributes, treeViewTable);

    Assert.assertEquals(
        Boolean.TRUE.toString(), topicAttributes.get(PipeSourceConstant.SOURCE_CAPTURE_TREE_KEY));
    Assert.assertEquals(
        Boolean.FALSE.toString(), topicAttributes.get(PipeSourceConstant.SOURCE_CAPTURE_TABLE_KEY));
    Assert.assertEquals(
        "root.sg.**", topicAttributes.get(PipeSourceConstant.SOURCE_PATTERN_INCLUSION_KEY));
  }

  @Test
  public void testInjectTreeViewSourceAttributesPreservesUserTreePattern() {
    final Map<String, String> topicAttributes = new HashMap<>();
    topicAttributes.put(PipeSourceConstant.SOURCE_PATTERN_KEY, "root.custom.**");
    final TsTable treeViewTable = new TsTable("tree_view");
    treeViewTable.addProp(TreeViewSchema.TREE_PATH_PATTERN, "root.sg.**");

    ProcedureManager.injectTreeViewSourceAttributes(topicAttributes, treeViewTable);

    Assert.assertEquals(
        Boolean.TRUE.toString(), topicAttributes.get(PipeSourceConstant.SOURCE_CAPTURE_TREE_KEY));
    Assert.assertEquals(
        Boolean.FALSE.toString(), topicAttributes.get(PipeSourceConstant.SOURCE_CAPTURE_TABLE_KEY));
    Assert.assertEquals(
        "root.custom.**", topicAttributes.get(PipeSourceConstant.SOURCE_PATTERN_KEY));
    Assert.assertFalse(
        topicAttributes.containsKey(PipeSourceConstant.SOURCE_PATTERN_INCLUSION_KEY));
  }

  private static class TestCreatePipeProcedureV2 extends CreatePipeProcedureV2 {

    private TestCreatePipeProcedureV2(final TCreatePipeReq req) throws Exception {
      super(req);
    }

    private void markSuccessful() {
      setState(ProcedureState.SUCCESS);
    }

    private void markFailed() {
      setFailure(new ProcedureException("pipe operation failed"));
    }
  }
}
