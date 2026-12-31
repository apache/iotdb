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
import org.apache.iotdb.commons.pipe.agent.plugin.PipePluginAgent;
import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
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
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.utils.PublicBAOS;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.DataOutputStream;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class AlterPipeProcedureV2Test {
  @Test
  public void testReplaceRejectsUnknownProcessorWithPaddedSelector() throws Exception {
    final TAlterPipeReq request =
        new TAlterPipeReq(
                "testPipe",
                Map.of(" PROCESSOR ", "missing-processor"),
                new HashMap<>(),
                true,
                false)
            .setExtractorAttributes(new HashMap<>());
    final TestableAlterPipeProcedureV2 procedure =
        new TestableAlterPipeProcedureV2(request, Mockito.mock(PipeTaskInfo.class));
    final ConfigNodeProcedureEnv env =
        Mockito.mock(ConfigNodeProcedureEnv.class, Mockito.RETURNS_DEEP_STUBS);
    Mockito.when(
            env.getConfigManager().getPipeManager().getPipePluginCoordinator().getPipePluginInfo())
        .thenReturn(new PipePluginInfo());

    final PipeException error =
        assertThrows(PipeException.class, () -> procedure.executeFromValidateTask(env));
    assertTrue(error.getMessage().contains("missing-processor"));
  }

  @Test
  public void testValidateAuthenticatesNormalizedSourceAndSinkKeys() throws Exception {
    final Map<String, String> sourceAttributes = new HashMap<>();
    sourceAttributes.put(" SOURCE ", BuiltinPipePlugin.IOTDB_SOURCE.getPipePluginName());
    sourceAttributes.put(" SOURCE.USERNAME ", "source-user");
    sourceAttributes.put(" SOURCE.PASSWORD ", "source-password");
    final Map<String, String> sinkAttributes = new HashMap<>();
    sinkAttributes.put(" CONNECTOR ", BuiltinPipePlugin.WRITE_BACK_CONNECTOR.getPipePluginName());
    sinkAttributes.put(" CONNECTOR.USERNAME ", "sink-user");
    sinkAttributes.put(" CONNECTOR.PASSWORD ", "sink-password");
    assertValidateAuthenticates(sourceAttributes, sinkAttributes);
  }

  @Test
  public void testValidateAuthenticatesUnprefixedSourceAndSinkKeys() throws Exception {
    final Map<String, String> sourceAttributes = new HashMap<>();
    sourceAttributes.put(" SOURCE ", BuiltinPipePlugin.IOTDB_SOURCE.getPipePluginName());
    sourceAttributes.put(" USERNAME ", "source-user");
    sourceAttributes.put(" PASSWORD ", "source-password");
    final Map<String, String> sinkAttributes = new HashMap<>();
    sinkAttributes.put(" CONNECTOR ", BuiltinPipePlugin.WRITE_BACK_CONNECTOR.getPipePluginName());
    sinkAttributes.put(" USERNAME ", "sink-user");
    sinkAttributes.put(" PASSWORD ", "sink-password");
    assertValidateAuthenticates(sourceAttributes, sinkAttributes);
  }

  @Test
  public void testValidateAuthenticatesNormalizedSourceAndSinkKeysInReplaceMode() throws Exception {
    final Map<String, String> sourceAttributes = new HashMap<>();
    sourceAttributes.put(" SOURCE ", BuiltinPipePlugin.IOTDB_SOURCE.getPipePluginName());
    sourceAttributes.put(" SOURCE.USERNAME ", "source-user");
    sourceAttributes.put(" SOURCE.PASSWORD ", "source-password");
    final Map<String, String> sinkAttributes = new HashMap<>();
    sinkAttributes.put(" CONNECTOR ", BuiltinPipePlugin.WRITE_BACK_CONNECTOR.getPipePluginName());
    sinkAttributes.put(" CONNECTOR.USERNAME ", "sink-user");
    sinkAttributes.put(" CONNECTOR.PASSWORD ", "sink-password");
    assertValidateAuthenticates(sourceAttributes, sinkAttributes, true);
  }

  private void assertValidateAuthenticates(
      final Map<String, String> sourceAttributes, final Map<String, String> sinkAttributes)
      throws Exception {
    assertValidateAuthenticates(sourceAttributes, sinkAttributes, false);
  }

  private void assertValidateAuthenticates(
      final Map<String, String> sourceAttributes,
      final Map<String, String> sinkAttributes,
      final boolean replaceAllAttributes)
      throws Exception {
    final TAlterPipeReq request =
        new TAlterPipeReq("authPipe", new HashMap<>(), sinkAttributes, false, true)
            .setExtractorAttributes(sourceAttributes);
    request.setIsReplaceAllExtractorAttributes(replaceAllAttributes);
    request.setIsReplaceAllConnectorAttributes(replaceAllAttributes);

    final PipeTaskInfo taskInfo = Mockito.mock(PipeTaskInfo.class);
    if (!replaceAllAttributes) {
      Mockito.doAnswer(
              invocation -> {
                final TAlterPipeReq alterPipeRequest = invocation.getArgument(0);
                alterPipeRequest.setExtractorAttributes(
                    PipePluginAgent.normalizeSourceParameters(
                            new PipeParameters(alterPipeRequest.getExtractorAttributes()))
                        .getAttribute());
                alterPipeRequest.setConnectorAttributes(
                    PipePluginAgent.normalizeSinkParameters(
                            new PipeParameters(alterPipeRequest.getConnectorAttributes()))
                        .getAttribute());
                return null;
              })
          .when(taskInfo)
          .checkAndUpdateRequestBeforeAlterPipe(Mockito.any(TAlterPipeReq.class));
    }
    final TestableAlterPipeProcedureV2 procedure =
        new TestableAlterPipeProcedureV2(request, taskInfo);

    final ConfigNodeProcedureEnv env = Mockito.mock(ConfigNodeProcedureEnv.class);
    final ConfigManager configManager = Mockito.mock(ConfigManager.class);
    final PipeManager pipeManager = Mockito.mock(PipeManager.class);
    final PipePluginCoordinator pipePluginCoordinator = Mockito.mock(PipePluginCoordinator.class);
    final PipePluginInfo pipePluginInfo = Mockito.mock(PipePluginInfo.class);
    final PermissionManager permissionManager = Mockito.mock(PermissionManager.class);
    Mockito.when(env.getConfigManager()).thenReturn(configManager);
    Mockito.when(configManager.getPipeManager()).thenReturn(pipeManager);
    Mockito.when(pipeManager.getPipePluginCoordinator()).thenReturn(pipePluginCoordinator);
    Mockito.when(pipePluginCoordinator.getPipePluginInfo()).thenReturn(pipePluginInfo);
    Mockito.when(configManager.getPermissionManager()).thenReturn(permissionManager);

    final TPermissionInfoResp loginResp = new TPermissionInfoResp();
    loginResp.setStatus(new TSStatus(TSStatusCode.WRONG_LOGIN_PASSWORD.getStatusCode()));
    Mockito.when(permissionManager.login("source-user", "source-password", true))
        .thenReturn(loginResp);
    Mockito.when(permissionManager.login4Pipe("source-user", "source-password"))
        .thenReturn("hashed-source-password");
    Mockito.when(permissionManager.login4Pipe("sink-user", "sink-password"))
        .thenReturn("hashed-sink-password");

    assertTrue(procedure.executeFromValidateTask(env));

    Mockito.verify(permissionManager).login4Pipe("source-user", "source-password");
    Mockito.verify(permissionManager).login4Pipe("sink-user", "sink-password");
    assertEquals(
        "hashed-source-password",
        request.getExtractorAttributes().get(PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY));
    assertEquals(
        "hashed-sink-password",
        new PipeParameters(request.getConnectorAttributes())
            .getStringByKeys(
                PipeSinkConstant.CONNECTOR_IOTDB_PASSWORD_KEY,
                PipeSinkConstant.SINK_IOTDB_PASSWORD_KEY));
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
    req.setIsTableModel(true);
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
