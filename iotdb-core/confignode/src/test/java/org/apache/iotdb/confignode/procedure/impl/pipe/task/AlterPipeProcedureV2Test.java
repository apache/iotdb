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

package org.apache.iotdb.confignode.procedure.impl.pipe.task;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.PermissionManager;
import org.apache.iotdb.confignode.manager.pipe.coordinator.PipeManager;
import org.apache.iotdb.confignode.manager.pipe.coordinator.plugin.PipePluginCoordinator;
import org.apache.iotdb.confignode.persistence.pipe.PipePluginInfo;
import org.apache.iotdb.confignode.persistence.pipe.PipeTaskInfo;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;
import org.apache.iotdb.confignode.procedure.store.ProcedureFactory;
import org.apache.iotdb.confignode.procedure.store.ProcedureType;
import org.apache.iotdb.confignode.rpc.thrift.TAlterPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TPermissionInfoResp;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.utils.PublicBAOS;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.DataOutputStream;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class AlterPipeProcedureV2Test {
  @Test
  public void testExplicitSourcePasswordIsCheckedOnAlter() {
    final ConfigNodeProcedureEnv env = Mockito.mock(ConfigNodeProcedureEnv.class);
    final ConfigManager configManager = Mockito.mock(ConfigManager.class);
    final PermissionManager permissionManager = Mockito.mock(PermissionManager.class);
    Mockito.when(env.getConfigManager()).thenReturn(configManager);
    Mockito.when(configManager.getPermissionManager()).thenReturn(permissionManager);
    Mockito.when(permissionManager.login("sourceUser", "raw-password", true))
        .thenReturn(
            new TPermissionInfoResp()
                .setStatus(new TSStatus(TSStatusCode.WRONG_LOGIN_PASSWORD.getStatusCode())));
    Mockito.when(permissionManager.login4Pipe("sourceUser", "raw-password"))
        .thenReturn("hashed-password");

    final Map<String, String> sourceAttributes = new HashMap<>();
    sourceAttributes.put(PipeSourceConstant.SOURCE_KEY, "iotdb-source");
    sourceAttributes.put(PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY, "sourceUser");
    sourceAttributes.put(PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY, "raw-password");
    sourceAttributes.put(
        SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY, Boolean.FALSE.toString());

    AlterPipeProcedureV2.checkAndEnrichSourceAuthentication(env, sourceAttributes);

    assertEquals(
        "hashed-password", sourceAttributes.get(PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY));
    Mockito.verify(permissionManager).login("sourceUser", "raw-password", true);
    Mockito.verify(permissionManager).login4Pipe("sourceUser", "raw-password");
  }

  @Test
  public void testValidateNormalizesReplaceAllAttributesBeforePluginExistence() throws Exception {
    final Map<String, String> extractorAttributes = Map.of(PipeSourceConstant.SOURCE_KEY, " ");
    final Map<String, String> processorAttributes = Map.of(" PROCESSOR ", " ");
    final Map<String, String> connectorAttributes = Map.of(PipeSinkConstant.CONNECTOR_KEY, " ");
    final TAlterPipeReq request =
        new TAlterPipeReq("normalizedPipe", processorAttributes, connectorAttributes, true, true)
            .setExtractorAttributes(extractorAttributes)
            .setIsReplaceAllExtractorAttributes(true);

    final PipeTaskInfo taskInfo = Mockito.mock(PipeTaskInfo.class);
    Mockito.when(taskInfo.checkAndUpdateRequestBeforeAlterPipe(request)).thenReturn(true);
    final TestableAlterPipeProcedureV2 procedure =
        new TestableAlterPipeProcedureV2(request, taskInfo);

    final ConfigNodeProcedureEnv env = Mockito.mock(ConfigNodeProcedureEnv.class);
    final ConfigManager configManager = Mockito.mock(ConfigManager.class);
    final PipeManager pipeManager = Mockito.mock(PipeManager.class);
    final PipePluginCoordinator pipePluginCoordinator = Mockito.mock(PipePluginCoordinator.class);
    final PipePluginInfo pipePluginInfo = Mockito.mock(PipePluginInfo.class);
    Mockito.when(env.getConfigManager()).thenReturn(configManager);
    Mockito.when(configManager.getPipeManager()).thenReturn(pipeManager);
    Mockito.when(pipeManager.getPipePluginCoordinator()).thenReturn(pipePluginCoordinator);
    Mockito.when(pipePluginCoordinator.getPipePluginInfo()).thenReturn(pipePluginInfo);

    assertTrue(procedure.executeFromValidateTask(env));

    assertEquals(Collections.emptyMap(), request.getExtractorAttributes());
    assertEquals(Collections.emptyMap(), request.getProcessorAttributes());
    assertEquals(Collections.emptyMap(), request.getConnectorAttributes());
    Mockito.verify(pipePluginInfo)
        .checkPipePluginExistence(
            Mockito.eq(Collections.emptyMap()),
            Mockito.eq(Collections.emptyMap()),
            Mockito.eq(Collections.emptyMap()));
  }

  @Test
  public void serializeDeserializeTest() {
    PublicBAOS byteArrayOutputStream = new PublicBAOS();
    DataOutputStream outputStream = new DataOutputStream(byteArrayOutputStream);

    Map<String, String> extractorAttributes = new HashMap<>();
    Map<String, String> processorAttributes = new HashMap<>();
    Map<String, String> connectorAttributes = new HashMap<>();

    processorAttributes.put("processor", "do-nothing-processor");
    connectorAttributes.put("connector", "iotdb-thrift-connector");
    connectorAttributes.put("host", "127.0.0.1");
    connectorAttributes.put("port", "6667");

    TAlterPipeReq req =
        new TAlterPipeReq("testPipe", processorAttributes, connectorAttributes, false, true);
    req.setExtractorAttributes(extractorAttributes);
    req.setIsReplaceAllExtractorAttributes(false);
    AlterPipeProcedureV2 proc =
        new AlterPipeProcedureV2(req, ProcedureType.ALTER_PIPE_PROCEDURE_V2);

    try {
      proc.serialize(outputStream);
      ByteBuffer buffer =
          ByteBuffer.wrap(byteArrayOutputStream.getBuf(), 0, byteArrayOutputStream.size());
      AlterPipeProcedureV2 proc2 =
          (AlterPipeProcedureV2) ProcedureFactory.getInstance().create(buffer);

      assertEquals(proc, proc2);
    } catch (Exception e) {
      fail();
    }
  }

  private static class TestableAlterPipeProcedureV2 extends AlterPipeProcedureV2 {
    private TestableAlterPipeProcedureV2(
        final TAlterPipeReq alterPipeRequest, final PipeTaskInfo pipeTaskInfo) throws Exception {
      super(alterPipeRequest);
      this.pipeTaskInfo = new AtomicReference<>(pipeTaskInfo);
    }
  }
}
