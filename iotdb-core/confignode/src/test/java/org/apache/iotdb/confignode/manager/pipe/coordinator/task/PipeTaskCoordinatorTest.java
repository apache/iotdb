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

package org.apache.iotdb.confignode.manager.pipe.coordinator.task;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.config.constant.PipeRPCMessageConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.confignode.conf.ConfigNodeDescriptor;
import org.apache.iotdb.confignode.consensus.request.write.pipe.task.CreatePipePlanV2;
import org.apache.iotdb.confignode.consensus.request.write.pipe.task.DropPipePlanV2;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.ProcedureManager;
import org.apache.iotdb.confignode.persistence.pipe.PipeTaskInfo;
import org.apache.iotdb.confignode.rpc.thrift.TAlterPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreatePipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TDropPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TStartPipeReq;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@RunWith(Parameterized.class)
public class PipeTaskCoordinatorTest {
  @Parameterized.Parameters(name = "{0}, tableModel={1}")
  public static Collection<Object[]> parameters() {
    final Collection<Object[]> cases = new ArrayList<>();
    for (String protocol :
        new String[] {
          ConsensusFactory.RATIS_CONSENSUS,
          ConsensusFactory.IOT_CONSENSUS,
          ConsensusFactory.IOT_CONSENSUS_V2,
          ConsensusFactory.SIMPLE_CONSENSUS
        }) {
      cases.add(new Object[] {protocol, false});
      cases.add(new Object[] {protocol, true});
    }
    return cases;
  }

  private final String protocol;
  private final boolean isTableModel;
  private String originalProtocol;
  private final ConfigManager configManager = mock(ConfigManager.class);
  private final PipeTaskInfo pipeTaskInfo =
      new PipeTaskInfo() {
        @Override
        public PipeMeta getPipeMetaByPipeName(String name, boolean tableModel) {
          // Schedule a real metadata removal just before lookup, after the RPC's earlier checks.
          Assert.assertTrue(isPipeExisted(name, tableModel));
          Assert.assertEquals(
              TSStatusCode.SUCCESS_STATUS.getStatusCode(),
              dropPipe(new DropPipePlanV2(name, tableModel)).getCode());
          return super.getPipeMetaByPipeName(name, tableModel);
        }
      };
  private final PipeTaskCoordinator coordinator =
      new PipeTaskCoordinator(configManager, pipeTaskInfo);

  public PipeTaskCoordinatorTest(String protocol, boolean isTableModel) {
    this.protocol = protocol;
    this.isTableModel = isTableModel;
  }

  @Before
  public void setUp() {
    originalProtocol =
        ConfigNodeDescriptor.getInstance().getConf().getDataRegionConsensusProtocolClass();
    ConfigNodeDescriptor.getInstance().getConf().setDataRegionConsensusProtocolClass(protocol);
    final Map<String, String> source =
        new HashMap<>(
            Map.of(
                "inclusion",
                "data.insert",
                SystemConstant.SQL_DIALECT_KEY,
                isTableModel
                    ? SystemConstant.SQL_DIALECT_TABLE_VALUE
                    : SystemConstant.SQL_DIALECT_TREE_VALUE));
    pipeTaskInfo.createPipe(
        new CreatePipePlanV2(
            new PipeStaticMeta("p", 1L, source, new HashMap<>(), new HashMap<>()),
            new PipeRuntimeMeta()));
    Assert.assertTrue(pipeTaskInfo.isPipeExisted("p", isTableModel));
  }

  @After
  public void tearDown() {
    ConfigNodeDescriptor.getInstance()
        .getConf()
        .setDataRegionConsensusProtocolClass(originalProtocol);
  }

  @Test
  public void testAlterHandlesConcurrentDrop() {
    Assert.assertEquals(
        TSStatusCode.PIPE_NOT_EXIST_ERROR.getStatusCode(),
        coordinator.alterPipe(alterRequest(false)).getCode());
    verifyNoMoreInteractions(configManager);
    Assert.assertFalse(pipeTaskInfo.isPipeExisted("p", isTableModel));
  }

  @Test
  public void testAlterIfExistsHandlesConcurrentDrop() {
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        coordinator.alterPipe(alterRequest(true)).getCode());
    verifyNoMoreInteractions(configManager);
    Assert.assertFalse(pipeTaskInfo.isPipeExisted("p", isTableModel));
  }

  @Test
  public void testStartHandlesConcurrentDrop() {
    Assert.assertEquals(
        TSStatusCode.PIPE_NOT_EXIST_ERROR.getStatusCode(),
        coordinator
            .startPipe(new TStartPipeReq().setPipeName("p").setIsTableModel(isTableModel))
            .getCode());
    verifyNoMoreInteractions(configManager);
    Assert.assertFalse(pipeTaskInfo.isPipeExisted("p", isTableModel));
  }

  @Test
  public void testCleanupDropUsesAsyncSubmissionOnlyWhenRequested() {
    final ProcedureManager manager = mock(ProcedureManager.class);
    when(configManager.getProcedureManager()).thenReturn(manager);
    final TSStatus failure = new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode());
    final TSStatus success = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    when(manager.dropPipeAsync("p", isTableModel)).thenReturn(failure);
    when(manager.dropPipe("p", isTableModel)).thenReturn(success);
    final TDropPipeReq request =
        new TDropPipeReq("p").setIfExistsCondition(true).setIsTableModel(isTableModel);

    Assert.assertSame(success, coordinator.dropPipe(request));
    Assert.assertSame(failure, coordinator.dropPipe(request.setAsyncCleanup(true)));
    verify(manager).dropPipe("p", isTableModel);
    verify(manager).dropPipeAsync("p", isTableModel);
    verifyNoMoreInteractions(manager);
  }

  @Test
  public void testAsyncCleanupFollowsCreateBeforeMetadataIsVisible() {
    final ProcedureManager manager = mock(ProcedureManager.class);
    when(configManager.getProcedureManager()).thenReturn(manager);
    final TSStatus success = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    when(manager.dropPipeAsync("queued", isTableModel)).thenReturn(success);
    final TDropPipeReq request =
        new TDropPipeReq("queued").setIfExistsCondition(true).setIsTableModel(isTableModel);
    Assert.assertEquals(success.getCode(), coordinator.dropPipe(request).getCode());
    verifyNoMoreInteractions(manager);
    Assert.assertSame(success, coordinator.dropPipe(request.setAsyncCleanup(true)));
    verify(manager).dropPipeAsync("queued", isTableModel);
  }

  @Test
  public void testDoubleLivingFirstCreateTimeoutBeforeSubmissionStops() {
    final ProcedureManager manager = mock(ProcedureManager.class);
    when(configManager.getProcedureManager()).thenReturn(manager);
    final TSStatus timeout = new TSStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode());
    when(manager.createPipeWithSubmissionResult(any(TCreatePipeReq.class), anyLong()))
        .thenReturn(new ProcedureManager.PipeOperationSubmissionResult(timeout, false));
    Assert.assertSame(timeout, coordinator.createPipe(doubleLivingRequest()));
    verify(manager).createPipeWithSubmissionResult(any(TCreatePipeReq.class), anyLong());
    verifyNoMoreInteractions(manager);
  }

  @Test
  public void testDoubleLivingQueuedFirstCreateCleansUpIfSecondMissesDeadline() {
    final ProcedureManager manager = mock(ProcedureManager.class);
    when(configManager.getProcedureManager()).thenReturn(manager);
    final TSStatus timeout = new TSStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode());
    final TSStatus notSubmitted =
        timeout
            .deepCopy()
            .setResponseData(new byte[] {PipeRPCMessageConstant.PIPE_OPERATION_NOT_SUBMITTED});
    when(manager.createPipeWithSubmissionResult(any(TCreatePipeReq.class), anyLong()))
        .thenReturn(
            new ProcedureManager.PipeOperationSubmissionResult(timeout, true),
            new ProcedureManager.PipeOperationSubmissionResult(notSubmitted, false));
    Assert.assertSame(notSubmitted, coordinator.createPipe(doubleLivingRequest()));
    verifySharedCreateDeadline(manager);
    verify(manager).dropPipeAsync("dual", isTableModel);
    verifyNoMoreInteractions(manager);
  }

  @Test
  public void testDoubleLivingQueuedFirstCreateKeepsTimeoutWhenSecondSucceeds() {
    final ProcedureManager manager = mock(ProcedureManager.class);
    when(configManager.getProcedureManager()).thenReturn(manager);
    final TSStatus timeout = new TSStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode());
    final TSStatus success = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    when(manager.createPipeWithSubmissionResult(any(TCreatePipeReq.class), anyLong()))
        .thenReturn(
            new ProcedureManager.PipeOperationSubmissionResult(timeout, true),
            new ProcedureManager.PipeOperationSubmissionResult(success, true));
    Assert.assertSame(timeout, coordinator.createPipe(doubleLivingRequest()));
    verifySharedCreateDeadline(manager);
    verifyNoMoreInteractions(manager);
  }

  private long verifySharedCreateDeadline(ProcedureManager manager) {
    final ArgumentCaptor<Long> deadlines = ArgumentCaptor.forClass(Long.class);
    final ArgumentCaptor<TCreatePipeReq> requests = ArgumentCaptor.forClass(TCreatePipeReq.class);
    verify(manager, times(2))
        .createPipeWithSubmissionResult(requests.capture(), deadlines.capture());
    Assert.assertEquals(deadlines.getAllValues().get(0), deadlines.getAllValues().get(1));
    Assert.assertEquals(
        isTableModel
            ? SystemConstant.SQL_DIALECT_TABLE_VALUE
            : SystemConstant.SQL_DIALECT_TREE_VALUE,
        requests
            .getAllValues()
            .get(0)
            .getExtractorAttributes()
            .get(SystemConstant.SQL_DIALECT_KEY));
    Assert.assertEquals(
        isTableModel
            ? SystemConstant.SQL_DIALECT_TREE_VALUE
            : SystemConstant.SQL_DIALECT_TABLE_VALUE,
        requests
            .getAllValues()
            .get(1)
            .getExtractorAttributes()
            .get(SystemConstant.SQL_DIALECT_KEY));
    return deadlines.getValue();
  }

  @Test
  public void testDoubleLivingCleanupSharesCreateDeadline() {
    assertDoubleLivingCleanup(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()), false);
  }

  @Test
  public void testDoubleLivingCleanupRetriesOnlyUnsubmittedDrops() {
    assertDoubleLivingCleanup(
        new TSStatus(TSStatusCode.WRITE_PROCESS_REJECT.getStatusCode()), true);
    assertDoubleLivingCleanup(
        new TSStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode())
            .setResponseData(new byte[] {PipeRPCMessageConstant.PIPE_OPERATION_NOT_SUBMITTED}),
        true);
    assertDoubleLivingCleanup(
        new TSStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode()), false);
    assertDoubleLivingCleanup(new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode()), false);
  }

  private void assertDoubleLivingCleanup(TSStatus cleanupStatus, boolean expectAsync) {
    final ProcedureManager manager = mock(ProcedureManager.class);
    when(configManager.getProcedureManager()).thenReturn(manager);
    final TSStatus success = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    final TSStatus failure = new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode());
    when(manager.createPipeWithSubmissionResult(any(TCreatePipeReq.class), anyLong()))
        .thenReturn(
            new ProcedureManager.PipeOperationSubmissionResult(success, true),
            new ProcedureManager.PipeOperationSubmissionResult(failure, true));
    when(manager.dropPipe(anyString(), anyBoolean(), anyLong())).thenReturn(cleanupStatus);
    when(manager.dropPipeAsync("dual", isTableModel)).thenReturn(success);

    Assert.assertSame(failure, coordinator.createPipe(doubleLivingRequest()));
    final long deadline = verifySharedCreateDeadline(manager);
    verify(manager).dropPipe("dual", isTableModel, deadline);
    if (expectAsync) {
      verify(manager).dropPipeAsync("dual", isTableModel);
    } else {
      verify(manager, never()).dropPipeAsync(anyString(), anyBoolean());
    }
  }

  @Test
  public void testDoubleLivingNotSubmittedCreateSchedulesAsyncCleanup() {
    final ProcedureManager manager = mock(ProcedureManager.class);
    when(configManager.getProcedureManager()).thenReturn(manager);
    final TSStatus success = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    final TSStatus timeout = new TSStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode());
    when(manager.createPipeWithSubmissionResult(any(TCreatePipeReq.class), anyLong()))
        .thenReturn(
            new ProcedureManager.PipeOperationSubmissionResult(success, true),
            new ProcedureManager.PipeOperationSubmissionResult(timeout, false));

    Assert.assertSame(timeout, coordinator.createPipe(doubleLivingRequest()));
    verify(manager).dropPipeAsync("dual", isTableModel);
    verify(manager, never()).dropPipe(anyString(), anyBoolean(), anyLong());
  }

  @Test
  public void testDoubleLivingSubmittedTimeoutKeepsQueuedCreate() {
    final ProcedureManager manager = mock(ProcedureManager.class);
    when(configManager.getProcedureManager()).thenReturn(manager);
    final TSStatus success = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    final TSStatus timeout = new TSStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode());
    when(manager.createPipeWithSubmissionResult(any(TCreatePipeReq.class), anyLong()))
        .thenReturn(
            new ProcedureManager.PipeOperationSubmissionResult(success, true),
            new ProcedureManager.PipeOperationSubmissionResult(timeout, true));

    Assert.assertSame(timeout, coordinator.createPipe(doubleLivingRequest()));
    verify(manager, never()).dropPipeAsync(anyString(), anyBoolean());
    verify(manager, never()).dropPipe(anyString(), anyBoolean(), anyLong());
  }

  private TCreatePipeReq doubleLivingRequest() {
    return new TCreatePipeReq("dual", new HashMap<>())
        .setExtractorAttributes(
            Map.of(
                "inclusion",
                "schema",
                PipeSourceConstant.SOURCE_DOUBLE_LIVING_KEY,
                "true",
                PipeSourceConstant.SOURCE_FORWARDING_PIPE_REQUESTS_KEY,
                "false",
                SystemConstant.SQL_DIALECT_KEY,
                isTableModel
                    ? SystemConstant.SQL_DIALECT_TABLE_VALUE
                    : SystemConstant.SQL_DIALECT_TREE_VALUE));
  }

  private TAlterPipeReq alterRequest(boolean ifExists) {
    return new TAlterPipeReq("p", new HashMap<>(), new HashMap<>(), false, false)
        .setExtractorAttributes(new HashMap<>(Map.of("inclusion", "schema")))
        .setIsReplaceAllExtractorAttributes(false)
        .setIfExistsCondition(ifExists)
        .setIsTableModel(isTableModel);
  }
}
