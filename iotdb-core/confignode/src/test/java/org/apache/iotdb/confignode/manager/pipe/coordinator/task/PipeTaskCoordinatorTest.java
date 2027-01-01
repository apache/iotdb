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

import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.confignode.conf.ConfigNodeDescriptor;
import org.apache.iotdb.confignode.consensus.request.write.pipe.task.CreatePipePlanV2;
import org.apache.iotdb.confignode.consensus.request.write.pipe.task.DropPipePlanV2;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.persistence.pipe.PipeTaskInfo;
import org.apache.iotdb.confignode.rpc.thrift.TAlterPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TStartPipeReq;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoMoreInteractions;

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

  private PipeTaskInfo createPipeTaskInfo(final Map<String, String> source) {
    final PipeTaskInfo info = new PipeTaskInfo();
    source.put("inclusion", "schema");
    source.put(
        SystemConstant.SQL_DIALECT_KEY,
        isTableModel
            ? SystemConstant.SQL_DIALECT_TABLE_VALUE
            : SystemConstant.SQL_DIALECT_TREE_VALUE);
    info.createPipe(
        new CreatePipePlanV2(
            new PipeStaticMeta("p", 1L, source, new HashMap<>(), new HashMap<>()),
            new PipeRuntimeMeta()));
    return info;
  }

  private Map<String, String> injectedSource() {
    return new HashMap<>(
        Map.of(
            PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY, "pipeCreator",
            PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY, "hashed-password",
            PipeSourceConstant.SOURCE_IOTDB_USER_ID, "10000",
            PipeSourceConstant.SOURCE_IOTDB_CLI_HOSTNAME, "creator-host",
            SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY, Boolean.TRUE.toString()));
  }

  @Test
  public void testConnectorOnlyAlterKeepsInjectedSourceForCreatorAndAdmin() {
    final Map<String, String> source = injectedSource();
    final PipeTaskInfo info = createPipeTaskInfo(source);
    for (final boolean admin : new boolean[] {false, true}) {
      final TAlterPipeReq request =
          alterRequest(false)
              .setExtractorAttributes(new HashMap<>())
              .setConnectorAttributes(new HashMap<>(Map.of("connector.ip", "localhost")))
              .setAlteringUserId(admin ? 0L : 10000L)
              .setAlteringUserName(admin ? "root" : "pipeCreator");

      Assert.assertTrue(
          PipeTaskCoordinator.prepareSourceAuthenticationForAlter(
              new PipeParameters(source), request));
      Assert.assertTrue(request.getExtractorAttributes().isEmpty());
      info.checkAndUpdateRequestBeforeAlterPipe(request);
      Assert.assertEquals(source, request.getExtractorAttributes());
    }
  }

  @Test
  public void testAlterRejectsAnotherUserKeepingInjectedSource() {
    final PipeTaskCoordinator current =
        new PipeTaskCoordinator(configManager, createPipeTaskInfo(injectedSource()));
    final TAlterPipeReq request =
        alterRequest(false)
            .setExtractorAttributes(new HashMap<>())
            .setConnectorAttributes(new HashMap<>(Map.of("connector.ip", "localhost")))
            .setAlteringUserId(10001L)
            .setAlteringUserName("pipeOperator");

    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(), current.alterPipe(request).getCode());
    request.putToExtractorAttributes(PipeSourceConstant.SOURCE_PATH_KEY, "root.sg.**");
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(), current.alterPipe(request).getCode());
    verifyNoMoreInteractions(configManager);
  }

  @Test
  public void testAlterAllowsExplicitSourceCredentialsInsteadOfInjectedIdentity() {
    final Map<String, String> updates =
        Map.of(
            PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY, "pipeOperator",
            PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY, "new-password",
            SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY, Boolean.FALSE.toString());
    final TAlterPipeReq request =
        alterRequest(false)
            .setExtractorAttributes(new HashMap<>(updates))
            .setAlteringUserId(10001L)
            .setAlteringUserName("pipeOperator");
    Assert.assertTrue(
        PipeTaskCoordinator.prepareSourceAuthenticationForAlter(
            new PipeParameters(injectedSource()), request));
    Assert.assertEquals(updates, request.getExtractorAttributes());
  }

  @Test
  public void testAlterKeepsExplicitSourceAuthenticationOnPartialUpdate() {
    final Map<String, String> currentSourceAttributes =
        new HashMap<>(
            Map.of(
                PipeSourceConstant.SOURCE_IOTDB_USER_KEY, "pipeReader",
                PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY, "pipeReader",
                PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY, "hashed-password",
                SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY, Boolean.FALSE.toString()));
    final Map<String, String> updatedSourceAttributes = new HashMap<>();
    updatedSourceAttributes.put(PipeSourceConstant.SOURCE_PATH_KEY, "root.sg.**");
    updatedSourceAttributes.put(PipeSourceConstant.SOURCE_IOTDB_USER_KEY, "pipeOperator");
    updatedSourceAttributes.put(PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY, "pipeOperator");
    updatedSourceAttributes.put(PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY, "");
    updatedSourceAttributes.put(PipeSourceConstant.SOURCE_IOTDB_USER_ID, "10001");
    updatedSourceAttributes.put(PipeSourceConstant.SOURCE_IOTDB_CLI_HOSTNAME, "operator-host");
    updatedSourceAttributes.put(
        SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY, Boolean.TRUE.toString());
    final TAlterPipeReq request =
        alterRequest(false)
            .setExtractorAttributes(updatedSourceAttributes)
            .setAlteringUserId(10001L)
            .setAlteringUserName("pipeOperator")
            .setAlteringCliHostname("operator-host");

    Assert.assertTrue(
        PipeTaskCoordinator.prepareSourceAuthenticationForAlter(
            new PipeParameters(currentSourceAttributes), request));
    Assert.assertEquals(
        Map.of(PipeSourceConstant.SOURCE_PATH_KEY, "root.sg.**"), request.getExtractorAttributes());

    createPipeTaskInfo(currentSourceAttributes).checkAndUpdateRequestBeforeAlterPipe(request);

    Assert.assertEquals(
        "pipeReader",
        request.getExtractorAttributes().get(PipeSourceConstant.SOURCE_IOTDB_USER_KEY));
    Assert.assertEquals(
        "hashed-password",
        request.getExtractorAttributes().get(PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY));
    Assert.assertEquals(
        Boolean.FALSE.toString(),
        request.getExtractorAttributes().get(SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY));
    Assert.assertEquals(
        "root.sg.**", request.getExtractorAttributes().get(PipeSourceConstant.SOURCE_PATH_KEY));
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

  private TAlterPipeReq alterRequest(boolean ifExists) {
    return new TAlterPipeReq("p", new HashMap<>(), new HashMap<>(), false, false)
        .setExtractorAttributes(new HashMap<>(Map.of("inclusion", "schema")))
        .setIsReplaceAllExtractorAttributes(false)
        .setIfExistsCondition(ifExists)
        .setIsTableModel(isTableModel);
  }
}
