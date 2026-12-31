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
import org.apache.iotdb.commons.schema.table.AlterOrDropTableOperationType;
import org.apache.iotdb.commons.schema.table.column.FieldColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnSchemaUtil;
import org.apache.iotdb.confignode.rpc.thrift.TAlterOrDropTableReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowVariablesResp;
import org.apache.iotdb.db.protocol.client.ConfigNodeClient;
import org.apache.iotdb.db.protocol.client.ConfigNodeInfo;
import org.apache.iotdb.db.queryengine.plan.execution.config.ConfigTaskResult;
import org.apache.iotdb.db.queryengine.plan.statement.StatementType;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.pipe.CreatePipeStatement;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.thrift.TException;
import org.apache.tsfile.enums.TSDataType;
import org.junit.Test;
import org.mockito.Mockito;
import org.powermock.reflect.Whitebox;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class ClusterConfigTaskExecutorTest {

  @Test
  public void testShowVariablesPreservesRpcFailure() throws Exception {
    final ConfigNodeClient client = Mockito.mock(ConfigNodeClient.class);
    final TException failure = new TException("RPC failed");
    Mockito.when(client.showVariables()).thenThrow(failure);

    assertSame(failure, showVariablesFailure(client));
  }

  @Test
  public void testShowVariablesPreservesConfigNodeStatus() throws Exception {
    final ConfigNodeClient client = Mockito.mock(ConfigNodeClient.class);
    final TSStatus status =
        new TSStatus(TSStatusCode.CONSENSUS_NOT_INITIALIZED.getStatusCode())
            .setMessage("Consensus is not initialized");
    Mockito.when(client.showVariables()).thenReturn(new TShowVariablesResp(status));

    assertSame(status, ((IoTDBException) showVariablesFailure(client)).getStatus());
  }

  private static Throwable showVariablesFailure(ConfigNodeClient client) throws Exception {
    final IClientManager<ConfigRegionId, ConfigNodeClient> manager =
        Mockito.mock(IClientManager.class);
    Mockito.when(manager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)).thenReturn(client);
    return assertThrows(
            ExecutionException.class,
            () -> ClusterConfigTaskExecutor.showClusterParameters(manager).get(5, TimeUnit.SECONDS))
        .getCause();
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

  @Test
  public void testAlterTableAddColumnSendsExistenceFlagsExplicitly() throws Exception {
    final ConfigNodeClient client = Mockito.mock(ConfigNodeClient.class);
    final List<TAlterOrDropTableReq> capturedRequests = new ArrayList<>();
    Mockito.when(client.alterOrDropTable(Mockito.any(TAlterOrDropTableReq.class)))
        .thenAnswer(
            invocation -> {
              capturedRequests.add(invocation.getArgument(0));
              return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
            });

    final ClusterConfigTaskExecutor executor = ClusterConfigTaskExecutor.getInstance();
    final Method addColumnSend =
        ClusterConfigTaskExecutor.class.getDeclaredMethod(
            "sendAlterReq2ConfigNode",
            String.class,
            String.class,
            String.class,
            AlterOrDropTableOperationType.class,
            byte[].class,
            boolean.class,
            boolean.class,
            boolean.class,
            ConfigNodeClient.class);
    addColumnSend.setAccessible(true);
    final Method legacySend =
        ClusterConfigTaskExecutor.class.getDeclaredMethod(
            "sendAlterReq2ConfigNode",
            String.class,
            String.class,
            String.class,
            AlterOrDropTableOperationType.class,
            byte[].class,
            boolean.class,
            ConfigNodeClient.class);
    legacySend.setAccessible(true);

    TSStatus status =
        (TSStatus)
            addColumnSend.invoke(
                executor,
                "db",
                "table",
                "query-1",
                AlterOrDropTableOperationType.ADD_COLUMN,
                new byte[0],
                false,
                true,
                false,
                client);
    assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
    TAlterOrDropTableReq explicitFlags = capturedRequests.get(0);
    assertTrue(explicitFlags.isSetTableIfExists());
    assertTrue(explicitFlags.isTableIfExists());
    assertTrue(explicitFlags.isSetColumnIfNotExists());
    assertFalse(explicitFlags.isColumnIfNotExists());

    status =
        (TSStatus)
            addColumnSend.invoke(
                executor,
                "db",
                "table",
                "query-2",
                AlterOrDropTableOperationType.ADD_COLUMN,
                new byte[0],
                false,
                false,
                true,
                client);
    assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
    TAlterOrDropTableReq columnFlagOnly = capturedRequests.get(1);
    assertTrue(columnFlagOnly.isSetTableIfExists());
    assertFalse(columnFlagOnly.isTableIfExists());
    assertTrue(columnFlagOnly.isSetColumnIfNotExists());
    assertTrue(columnFlagOnly.isColumnIfNotExists());

    status =
        (TSStatus)
            addColumnSend.invoke(
                executor,
                "db",
                "table",
                "query-3",
                AlterOrDropTableOperationType.ADD_COLUMN,
                new byte[0],
                false,
                false,
                false,
                client);
    assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
    TAlterOrDropTableReq explicitFalseFlags = capturedRequests.get(2);
    assertTrue(explicitFalseFlags.isSetTableIfExists());
    assertFalse(explicitFalseFlags.isTableIfExists());
    assertTrue(explicitFalseFlags.isSetColumnIfNotExists());
    assertFalse(explicitFalseFlags.isColumnIfNotExists());

    status =
        (TSStatus)
            legacySend.invoke(
                executor,
                "db",
                "table",
                "query-4",
                AlterOrDropTableOperationType.DROP_COLUMN,
                new byte[0],
                false,
                client);
    assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
    TAlterOrDropTableReq defaultRequest = capturedRequests.get(3);
    assertFalse(defaultRequest.isSetTableIfExists());
    assertFalse(defaultRequest.isSetColumnIfNotExists());
  }

  @Test
  public void testAlterTableAddColumnPublicEntryForwardsExistenceFlags() throws Exception {
    final IClientManager<ConfigRegionId, ConfigNodeClient> originalClientManager =
        Whitebox.getInternalState(ClusterConfigTaskExecutor.class, "CONFIG_NODE_CLIENT_MANAGER");
    final IClientManager<ConfigRegionId, ConfigNodeClient> clientManager =
        Mockito.mock(IClientManager.class);
    final ConfigNodeClient client = Mockito.mock(ConfigNodeClient.class);
    Mockito.when(clientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)).thenReturn(client);

    final List<TAlterOrDropTableReq> capturedRequests = new ArrayList<>();
    Mockito.when(client.alterOrDropTable(Mockito.any(TAlterOrDropTableReq.class)))
        .thenAnswer(
            invocation -> {
              capturedRequests.add(invocation.getArgument(0));
              return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
            });

    Whitebox.setInternalState(
        ClusterConfigTaskExecutor.class, "CONFIG_NODE_CLIENT_MANAGER", clientManager);
    try {
      final ClusterConfigTaskExecutor executor = ClusterConfigTaskExecutor.getInstance();
      final List<TsTableColumnSchema> columnSchemas =
          Collections.singletonList(new FieldColumnSchema("s1", TSDataType.INT32));
      final boolean[][] existenceFlags = {
        {false, false}, {true, false}, {false, true}, {true, true}
      };

      for (int i = 0; i < existenceFlags.length; i++) {
        final boolean tableIfExists = existenceFlags[i][0];
        final boolean columnIfNotExists = existenceFlags[i][1];
        final String queryId = "query-" + tableIfExists + "-" + columnIfNotExists;

        final ConfigTaskResult result =
            executor
                .alterTableAddColumn(
                    "db", "table", columnSchemas, queryId, tableIfExists, columnIfNotExists, false)
                .get();
        assertEquals(TSStatusCode.SUCCESS_STATUS, result.getStatusCode());

        final TAlterOrDropTableReq request = capturedRequests.get(i);
        assertEquals("db", request.getDatabase());
        assertEquals("table", request.getTableName());
        assertEquals(queryId, request.getQueryId());
        assertEquals(
            AlterOrDropTableOperationType.ADD_COLUMN.getTypeValue(), request.getOperationType());
        assertTrue(request.isSetIsView());
        assertFalse(request.isIsView());
        assertTrue(request.isSetTableIfExists());
        assertEquals(tableIfExists, request.isTableIfExists());
        assertTrue(request.isSetColumnIfNotExists());
        assertEquals(columnIfNotExists, request.isColumnIfNotExists());
        assertArrayEquals(
            TsTableColumnSchemaUtil.serialize(columnSchemas), request.getUpdateInfo());
      }
      assertEquals(existenceFlags.length, capturedRequests.size());
    } finally {
      Whitebox.setInternalState(
          ClusterConfigTaskExecutor.class, "CONFIG_NODE_CLIENT_MANAGER", originalClientManager);
    }
  }
}
