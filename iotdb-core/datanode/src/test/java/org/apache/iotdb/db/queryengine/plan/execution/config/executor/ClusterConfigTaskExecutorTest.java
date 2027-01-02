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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.db.queryengine.plan.execution.config.executor;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.consensus.ConfigRegionId;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.pipe.agent.plugin.PipePluginAgent;
import org.apache.iotdb.commons.pipe.agent.task.PipeTaskAgent;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.confignode.rpc.thrift.TDeleteTimeSeriesProcedureInfo;
import org.apache.iotdb.confignode.rpc.thrift.TShowDeleteTimeSeriesProceduresResp;
import org.apache.iotdb.db.protocol.client.ConfigNodeClient;
import org.apache.iotdb.db.protocol.client.ConfigNodeInfo;
import org.apache.iotdb.db.queryengine.plan.execution.config.ConfigTaskResult;
import org.apache.iotdb.db.queryengine.plan.statement.StatementType;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.pipe.CreatePipeStatement;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ClusterConfigTaskExecutorTest {

  @Test
  public void testShowDeleteTimeSeriesProgressFiltersByProcedureId() throws Exception {
    final ConfigNodeClient client = mock(ConfigNodeClient.class);
    final IClientManager<ConfigRegionId, ConfigNodeClient> clientManager =
        mockConfigNodeClientManager(client);
    when(client.showDeleteTimeSeriesProcedures())
        .thenReturn(
            new TShowDeleteTimeSeriesProceduresResp(
                    new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
                .setProcedureInfoList(
                    List.of(
                        new TDeleteTimeSeriesProcedureInfo(
                            1, "first", "root.sg.d.s1", "RUNNING", "DELETE"),
                        new TDeleteTimeSeriesProcedureInfo(
                            2, "second", "root.sg.d.s2", "RUNNING", "DELETE"))));

    final ConfigTaskResult result =
        new ClusterConfigTaskExecutor(clientManager).showDeleteTimeSeriesProgress(2L).get();

    assertEquals(1, result.getResultSet().getPositionCount());
    assertEquals(2L, result.getResultSet().getColumn(0).getLong(0));
  }

  @Test
  public void testShowDeleteTimeSeriesProgressWithoutFilterReturnsAllProcedures() throws Exception {
    final ConfigNodeClient client = mock(ConfigNodeClient.class);
    final IClientManager<ConfigRegionId, ConfigNodeClient> clientManager =
        mockConfigNodeClientManager(client);
    when(client.showDeleteTimeSeriesProcedures())
        .thenReturn(
            new TShowDeleteTimeSeriesProceduresResp(
                    new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
                .setProcedureInfoList(
                    List.of(
                        new TDeleteTimeSeriesProcedureInfo(
                            1, "first", "root.sg.d.s1", "RUNNING", "DELETE"),
                        new TDeleteTimeSeriesProcedureInfo(
                            2, "second", "root.sg.d.s2", "RUNNING", "DELETE"))));

    final ConfigTaskResult result =
        new ClusterConfigTaskExecutor(clientManager).showDeleteTimeSeriesProgress(null).get();

    assertEquals(2, result.getResultSet().getPositionCount());
  }

  @Test
  public void testCreatePipeDuplicateNormalizedSourceKeysReturnPipeError() {
    final CreatePipeStatement statement = new CreatePipeStatement(StatementType.CREATE_PIPE);
    statement.setPipeName("test_pipe");
    statement.setSourceAttributes(
        Map.of(
            "extractor", "iotdb-extractor",
            "extractor.path", "root.sg.**",
            " Extractor.Path ", "root.other.**"));

    final ExecutionException exception =
        assertThrows(
            ExecutionException.class,
            () -> ClusterConfigTaskExecutor.getInstance().createPipe(statement).get());

    assertTrue(exception.getCause() instanceof IoTDBException);
    assertEquals(
        TSStatusCode.PIPE_ERROR.getStatusCode(),
        ((IoTDBException) exception.getCause()).getErrorCode());
  }

  @Test
  public void testCreateRealtimeSourceParametersMergesEquivalentSourceAliases() {
    final Map<String, String> sourceAttributes = new HashMap<>();
    sourceAttributes.put("mode.snapshot", "false");
    sourceAttributes.put(PipeSourceConstant.EXTRACTOR_MODE_SNAPSHOT_KEY, "false");
    sourceAttributes.put(PipeSourceConstant.SOURCE_MODE_SNAPSHOT_KEY, "false");
    sourceAttributes.put("connector.mode.snapshot", "connector-custom");
    sourceAttributes.put("processor.mode.snapshot", "processor-custom");
    sourceAttributes.put("sink.mode.snapshot", "sink-custom");
    sourceAttributes.put("opcua.mode.snapshot", "opcua-custom");
    final PipeParameters sourcePipeParameters =
        PipePluginAgent.normalizeSourceParameters(new PipeParameters(sourceAttributes));

    final PipeParameters mergedSourceParameters =
        ClusterConfigTaskExecutor.mergeSourceParameterAliases(sourcePipeParameters);
    final PipeParameters realtimeSourceParameters =
        ClusterConfigTaskExecutor.createRealtimeSourceParameters(mergedSourceParameters);

    assertEquals("false", realtimeSourceParameters.getString("mode.snapshot"));
    assertEquals(
        "true",
        realtimeSourceParameters.getString(PipeSourceConstant.EXTRACTOR_REALTIME_ENABLE_KEY));
    assertEquals(
        "false",
        realtimeSourceParameters.getString(PipeSourceConstant.EXTRACTOR_HISTORY_ENABLE_KEY));
    assertEquals(
        "connector-custom", realtimeSourceParameters.getAttribute().get("connector.mode.snapshot"));
    assertEquals(
        "processor-custom", realtimeSourceParameters.getAttribute().get("processor.mode.snapshot"));
    assertEquals("sink-custom", realtimeSourceParameters.getAttribute().get("sink.mode.snapshot"));
    assertEquals(
        "opcua-custom", realtimeSourceParameters.getAttribute().get("opcua.mode.snapshot"));
    assertEquals("false", sourcePipeParameters.getString("mode.snapshot"));
    assertEquals(5, mergedSourceParameters.getAttribute().size());
  }

  @Test
  public void testMergeSourceParameterAliasesPreservesCaseSensitiveCustomAttributes()
      throws Exception {
    final Map<String, String> sourceAttributes = new HashMap<>();
    sourceAttributes.put(PipeSourceConstant.EXTRACTOR_KEY, "custom-source");
    sourceAttributes.put("MyKey", "original");
    sourceAttributes.put("extractor.MyKey", "extractor-alias");
    sourceAttributes.put("source.MyKey", "source-alias");
    sourceAttributes.put("mykey", "lowercase");

    final PipeParameters mergedSourceParameters =
        ClusterConfigTaskExecutor.mergeSourceParameterAliases(
            PipePluginAgent.normalizeSourceParameters(new PipeParameters(sourceAttributes)));
    final PipeParameters realtimeSourceParameters =
        ClusterConfigTaskExecutor.createRealtimeSourceParameters(mergedSourceParameters);
    final PipeParameters historySourceParameters =
        ClusterConfigTaskExecutor.createHistorySourceParameters(mergedSourceParameters);

    assertEquals(3, mergedSourceParameters.getAttribute().size());
    assertEquals(
        "custom-source", mergedSourceParameters.getString(PipeSourceConstant.EXTRACTOR_KEY));
    assertEquals("original", mergedSourceParameters.getAttribute().get("MyKey"));
    assertEquals("original", mergedSourceParameters.getString("MyKey"));
    assertEquals("lowercase", mergedSourceParameters.getString("mykey"));
    assertEquals("original", realtimeSourceParameters.getString("MyKey"));
    assertEquals("lowercase", realtimeSourceParameters.getString("mykey"));
    assertEquals("original", historySourceParameters.getString("MyKey"));
    assertEquals("lowercase", historySourceParameters.getString("mykey"));
  }

  @Test
  public void testMergeSourceParameterAliasesBeforeSnapshotModeSplitDecision() {
    final Map<String, String> sourceAttributes = new HashMap<>();
    sourceAttributes.put(PipeSourceConstant.EXTRACTOR_MODE_SNAPSHOT_KEY, "false");
    sourceAttributes.put("mode.snapshot", "true");
    sourceAttributes.put(PipeSourceConstant.EXTRACTOR_HISTORY_ENABLE_KEY, "true");
    sourceAttributes.put(PipeSourceConstant.EXTRACTOR_REALTIME_ENABLE_KEY, "true");
    final PipeParameters sourcePipeParameters =
        PipePluginAgent.normalizeSourceParameters(new PipeParameters(sourceAttributes));

    final PipeParameters mergedSourceParameters =
        ClusterConfigTaskExecutor.mergeSourceParameterAliases(sourcePipeParameters);

    assertFalse(PipeTaskAgent.isSnapshotMode(sourcePipeParameters));
    assertTrue(PipeTaskAgent.isSnapshotMode(mergedSourceParameters));
    assertTrue(
        PipeTaskAgent.isSnapshotMode(new PipeParameters(mergedSourceParameters.getAttribute())));
  }

  @Test
  public void testCreateHistorySourceParametersRemovesModeSnapshotSynonyms() throws Exception {
    final Map<String, String> sourceAttributes = new HashMap<>();
    sourceAttributes.put("mode.snapshot", "false");
    sourceAttributes.put(PipeSourceConstant.EXTRACTOR_MODE_SNAPSHOT_KEY, "false");
    sourceAttributes.put(PipeSourceConstant.SOURCE_MODE_SNAPSHOT_KEY, "false");
    sourceAttributes.put("connector.mode.snapshot", "connector-custom");
    sourceAttributes.put("processor.mode.snapshot", "processor-custom");
    sourceAttributes.put("sink.mode.snapshot", "sink-custom");
    sourceAttributes.put("opcua.mode.snapshot", "opcua-custom");
    final PipeParameters sourcePipeParameters =
        PipePluginAgent.normalizeSourceParameters(new PipeParameters(sourceAttributes));

    final PipeParameters historySourceParameters =
        ClusterConfigTaskExecutor.createHistorySourceParameters(
            ClusterConfigTaskExecutor.mergeSourceParameterAliases(sourcePipeParameters));

    assertFalse(
        historySourceParameters.hasAnyAttributes(
            PipeSourceConstant.EXTRACTOR_MODE_SNAPSHOT_KEY,
            PipeSourceConstant.SOURCE_MODE_SNAPSHOT_KEY));
    assertFalse(
        historySourceParameters.getAttribute().keySet().stream()
            .anyMatch(
                key ->
                    "mode.snapshot".equalsIgnoreCase(key)
                        || PipeSourceConstant.EXTRACTOR_MODE_SNAPSHOT_KEY.equalsIgnoreCase(key)
                        || PipeSourceConstant.SOURCE_MODE_SNAPSHOT_KEY.equalsIgnoreCase(key)));
    assertEquals(
        PipeSourceConstant.EXTRACTOR_MODE_SNAPSHOT_VALUE,
        historySourceParameters.getString(PipeSourceConstant.EXTRACTOR_MODE_KEY));
    assertEquals(
        "connector-custom", historySourceParameters.getAttribute().get("connector.mode.snapshot"));
    assertEquals(
        "processor-custom", historySourceParameters.getAttribute().get("processor.mode.snapshot"));
    assertEquals("sink-custom", historySourceParameters.getAttribute().get("sink.mode.snapshot"));
    assertEquals("opcua-custom", historySourceParameters.getAttribute().get("opcua.mode.snapshot"));
    assertFalse(historySourceParameters.getAttribute().containsKey("mode.snapshot"));
    assertEquals("false", sourcePipeParameters.getString("mode.snapshot"));
    assertEquals(
        "false", sourcePipeParameters.getString(PipeSourceConstant.EXTRACTOR_MODE_SNAPSHOT_KEY));
    assertEquals(
        "false", sourcePipeParameters.getString(PipeSourceConstant.SOURCE_MODE_SNAPSHOT_KEY));
  }

  @Test
  public void testCreateHistorySourceParametersPreservesAllScopedAttributes() throws Exception {
    final Map<String, String> sourceAttributes = new HashMap<>();
    sourceAttributes.put("connector.mode", "connector-mode");
    sourceAttributes.put("sink.mode", "sink-mode");
    sourceAttributes.put("connector.timeout", "connector-timeout");
    sourceAttributes.put("processor.timeout", "processor-timeout");

    final PipeParameters historySourceParameters =
        ClusterConfigTaskExecutor.createHistorySourceParameters(
            ClusterConfigTaskExecutor.mergeSourceParameterAliases(
                new PipeParameters(sourceAttributes)));

    assertEquals("connector-mode", historySourceParameters.getAttribute().get("connector.mode"));
    assertEquals("sink-mode", historySourceParameters.getAttribute().get("sink.mode"));
    assertEquals(
        "connector-timeout", historySourceParameters.getAttribute().get("connector.timeout"));
    assertEquals(
        "processor-timeout", historySourceParameters.getAttribute().get("processor.timeout"));
  }

  @Test
  public void testCreateHistorySourceParametersPreservesSingleScopedAttribute() throws Exception {
    final Map<String, String> sourceAttributes = new HashMap<>();
    sourceAttributes.put("connector.timeout", "connector-timeout");

    final PipeParameters historySourceParameters =
        ClusterConfigTaskExecutor.createHistorySourceParameters(
            ClusterConfigTaskExecutor.mergeSourceParameterAliases(
                new PipeParameters(sourceAttributes)));

    assertEquals(
        "connector-timeout", historySourceParameters.getAttribute().get("connector.timeout"));
  }

  @SuppressWarnings("unchecked")
  private static IClientManager<ConfigRegionId, ConfigNodeClient> mockConfigNodeClientManager(
      final ConfigNodeClient client) throws Exception {
    final IClientManager<ConfigRegionId, ConfigNodeClient> clientManager =
        mock(IClientManager.class);
    when(clientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)).thenReturn(client);
    return clientManager;
  }
}
