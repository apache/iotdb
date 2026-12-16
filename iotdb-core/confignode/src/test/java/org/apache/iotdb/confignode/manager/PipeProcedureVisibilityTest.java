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

import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.confignode.consensus.request.read.pipe.task.ShowPipePlanV2;
import org.apache.iotdb.confignode.consensus.response.pipe.task.PipeTableResp;
import org.apache.iotdb.confignode.manager.consensus.ConsensusManager;
import org.apache.iotdb.confignode.persistence.ProcedureInfo;
import org.apache.iotdb.confignode.persistence.pipe.PipeTaskInfo;
import org.apache.iotdb.confignode.procedure.ProcedureExecutor;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;
import org.apache.iotdb.confignode.procedure.exception.ProcedureException;
import org.apache.iotdb.confignode.procedure.impl.pipe.task.CreatePipeProcedureV2;
import org.apache.iotdb.confignode.procedure.impl.pipe.task.DropPipeProcedureV2;
import org.apache.iotdb.confignode.procedure.state.ProcedureState;
import org.apache.iotdb.confignode.rpc.thrift.TCreatePipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TPipeProcedureInfo;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeProceduresReq;
import org.apache.iotdb.rpc.RpcUtils;

import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class PipeProcedureVisibilityTest {
  private final List<PipeMeta> pipes = new ArrayList<>();
  private final ProcedureExecutor<ConfigNodeProcedureEnv> executor = mock(ProcedureExecutor.class);
  private ProcedureManager manager;

  @Before
  public void setUp() throws Exception {
    final ConfigManager config = mock(ConfigManager.class);
    final ConsensusManager consensus = mock(ConsensusManager.class);
    when(config.getConsensusManager()).thenReturn(consensus);
    when(consensus.read(any(ShowPipePlanV2.class)))
        .thenReturn(
            new PipeTableResp(RpcUtils.SUCCESS_STATUS, pipes) {
              @Override
              public boolean isVisible4User(final String userName, final PipeStaticMeta meta) {
                return userName.equals(
                    meta.getSourceParameters().getString(PipeSourceConstant.SOURCE_IOTDB_USER_KEY));
              }

              @Override
              public boolean isVisible4User(final String userName, final TCreatePipeReq request) {
                return userName.equals(
                    request.getExtractorAttributes().get(PipeSourceConstant.SOURCE_IOTDB_USER_KEY));
              }
            });
    manager = new ProcedureManager(config, mock(ProcedureInfo.class));
    when(executor.getProcedures()).thenReturn(new ConcurrentHashMap<>());
    manager.setExecutor(executor);
  }

  @Test
  public void testQueuedCreateUsesRequestVisibilityBeforePersistence() {
    final CreatePipeProcedureV2 queued = new CreatePipeProcedureV2(request("alice"));
    queued.setProcId(1L);
    queued.markAsClientOperation();
    executor.getProcedures().put(1L, queued);
    final CreatePipeProcedureV2 internal = new CreatePipeProcedureV2(request("alice"));
    internal.setProcId(2L);
    executor.getProcedures().put(2L, internal);

    final List<TPipeProcedureInfo> visible = show("alice", true);
    Assert.assertEquals(1, visible.size());
    Assert.assertEquals(1L, visible.get(0).getProcedureId());
    Assert.assertEquals("QUEUED", visible.get(0).getState());
    Assert.assertEquals("WAITING_FOR_PROCEDURE_WORKER", visible.get(0).getProgress());
    Assert.assertTrue(show("bob", true).isEmpty());
    Assert.assertTrue(show("alice", false).isEmpty());

    pipes.add(
        new PipeMeta(
            new CreatePipeProcedureV2(request("bob")).getPipeStaticMetaForVisibility(),
            new PipeRuntimeMeta()));
    Assert.assertTrue(show("alice", true).isEmpty());
  }

  @Test
  public void testFailedCreateRemainsVisibleOnlyToAuthorizedUser() {
    assertRolledBackCreateVisibility(false, "validation failed");
  }

  @Test
  public void testRolledBackCreateRemainsVisibleAfterPersistedMetadataIsRemoved() {
    assertRolledBackCreateVisibility(true, "DataNode operation failed");
  }

  @Test
  public void testFailedCreateWithDuplicateNormalizedAttributesRemainsQueryable() {
    final CreatePipeProcedureV2 failed =
        new CreatePipeProcedureV2(
            request("alice").setConnectorAttributes(Map.of("sink", "a", "SINK", "a"))) {
          {
            setFailure(new ProcedureException("duplicate normalized sink attributes"));
            setState(ProcedureState.ROLLEDBACK);
          }
        };
    failed.setProcId(5L);
    failed.markAsClientOperation();
    when(executor.getCompletedProcedures()).thenReturn(List.of(failed));
    when(executor.isCompleted(5L)).thenReturn(true);

    final List<TPipeProcedureInfo> visible = show("alice", true);
    Assert.assertEquals(1, visible.size());
    Assert.assertEquals(5L, visible.get(0).getProcedureId());
    Assert.assertEquals("ROLLEDBACK", visible.get(0).getState());
    Assert.assertEquals("duplicate normalized sink attributes", visible.get(0).getErrorMessage());
    Assert.assertTrue(show("bob", true).isEmpty());
    Assert.assertTrue(show("alice", false).isEmpty());
  }

  private void assertRolledBackCreateVisibility(boolean persisted, String error) {
    final CreatePipeProcedureV2 failed =
        new CreatePipeProcedureV2(request("alice")) {
          {
            if (persisted) {
              markPipeMetaPersisted();
            }
            setFailure(new ProcedureException(error));
            setState(ProcedureState.ROLLEDBACK);
          }
        };
    failed.setProcId(3L);
    failed.markAsClientOperation();
    when(executor.getCompletedProcedures()).thenReturn(List.of(failed));
    when(executor.isCompleted(3L)).thenReturn(true);
    final List<TPipeProcedureInfo> visible = show("alice", true);
    Assert.assertEquals(1, visible.size());
    Assert.assertEquals(3L, visible.get(0).getProcedureId());
    Assert.assertEquals("ROLLEDBACK", visible.get(0).getState());
    Assert.assertEquals(error, visible.get(0).getErrorMessage());
    Assert.assertTrue(show("bob", true).isEmpty());
    Assert.assertTrue(show("alice", false).isEmpty());
  }

  @Test
  public void testRetainedDropUsesOriginalVisibilityAfterRemovalAndRecreation() {
    final PipeTaskInfo info = mock(PipeTaskInfo.class);
    when(info.getPipeMetaByPipeName("p", true))
        .thenReturn(
            new PipeMeta(
                new CreatePipeProcedureV2(request("alice")).getPipeStaticMetaForVisibility(),
                new PipeRuntimeMeta()));
    final DropPipeProcedureV2 drop =
        new DropPipeProcedureV2("p", true, new AtomicReference<>(info)) {
          {
            setState(ProcedureState.SUCCESS);
          }
        };
    drop.setProcId(4L);
    drop.markAsClientOperation();
    drop.executeFromCalculateInfoForTask(mock(ConfigNodeProcedureEnv.class));
    when(executor.getCompletedProcedures()).thenReturn(List.of(drop));
    when(executor.isCompleted(4L)).thenReturn(true);

    final List<TPipeProcedureInfo> visible = show("alice", true);
    Assert.assertEquals(1, visible.size());
    Assert.assertEquals(4L, visible.get(0).getProcedureId());
    Assert.assertEquals("DROP_PIPE", visible.get(0).getOperation());
    Assert.assertEquals("SUCCESS", visible.get(0).getState());
    Assert.assertEquals("SUCCESS", visible.get(0).getProgress());
    Assert.assertTrue(show("bob", true).isEmpty());
    Assert.assertTrue(show("alice", false).isEmpty());

    pipes.add(
        new PipeMeta(
            new CreatePipeProcedureV2(request("bob")).getPipeStaticMetaForVisibility(),
            new PipeRuntimeMeta()));
    Assert.assertTrue(show("alice", true).isEmpty());
    Assert.assertTrue(show("bob", true).isEmpty());
  }

  private static TCreatePipeReq request(final String user) {
    return new TCreatePipeReq("p", new HashMap<>())
        .setExtractorAttributes(
            Map.of(
                PipeSourceConstant.SOURCE_IOTDB_USER_KEY,
                user,
                SystemConstant.SQL_DIALECT_KEY,
                SystemConstant.SQL_DIALECT_TABLE_VALUE));
  }

  private List<TPipeProcedureInfo> show(final String user, final boolean tableModel) {
    return manager
        .getPipeProcedures(new TShowPipeProceduresReq(user).setIsTableModel(tableModel))
        .getPipeProcedureInfoList();
  }
}
