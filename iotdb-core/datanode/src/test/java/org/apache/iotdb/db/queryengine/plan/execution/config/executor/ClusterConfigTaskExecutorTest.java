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
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.pipe.agent.plugin.PipePluginAgent;
import org.apache.iotdb.commons.pipe.agent.task.PipeTaskAgent;
import org.apache.iotdb.commons.pipe.config.constant.PipeRPCMessageConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.confignode.rpc.thrift.TCreatePipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TDropPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeInfo;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeResp;
import org.apache.iotdb.db.protocol.client.ConfigNodeClient;
import org.apache.iotdb.db.queryengine.plan.statement.StatementType;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.pipe.CreatePipeStatement;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.thrift.TException;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ClusterConfigTaskExecutorTest {

  @Test
  public void testFullSyncQueuedRealtimeStillSubmitsHistoryAndPreservesTimeout() throws Exception {
    final TSStatus timeout =
        new TSStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode()).setMessage("queued");
    for (final TSStatus history :
        List.of(
            new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
            new TSStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode()))) {
      final ConfigNodeClient client = mock(ConfigNodeClient.class);
      when(client.createPipe(any(TCreatePipeReq.class))).thenReturn(timeout, history);
      assertSame(
          history.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode() ? timeout : history,
          createFullSync(client, false, false, false));
      final ArgumentCaptor<TCreatePipeReq> requests = ArgumentCaptor.forClass(TCreatePipeReq.class);
      verify(client, times(2)).createPipe(requests.capture());
      assertEquals("p_realtime", requests.getAllValues().get(0).getPipeName());
      assertEquals("p_history", requests.getAllValues().get(1).getPipeName());
      verify(client, never()).dropPipeExtended(any(TDropPipeReq.class));
    }
  }

  @Test
  public void testFullSyncUnsubmittedRealtimeSkipsHistory() throws Exception {
    for (final TSStatus failure :
        List.of(
            new TSStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode())
                .setResponseData(new byte[] {PipeRPCMessageConstant.PIPE_OPERATION_NOT_SUBMITTED}),
            new TSStatus(TSStatusCode.WRITE_PROCESS_REJECT.getStatusCode()))) {
      final ConfigNodeClient client = mock(ConfigNodeClient.class);
      when(client.createPipe(any(TCreatePipeReq.class))).thenReturn(failure);
      assertSame(failure, createFullSync(client, false, false, false));
      verify(client).createPipe(any(TCreatePipeReq.class));
      verify(client, never()).dropPipeExtended(any(TDropPipeReq.class));
    }
  }

  @Test
  public void testFullSyncRejectedHistoryCleansUpOnlyNewQueuedRealtimeModel() throws Exception {
    final ConfigNodeClient client = mock(ConfigNodeClient.class);
    final TSStatus rejected = new TSStatus(TSStatusCode.WRITE_PROCESS_REJECT.getStatusCode());
    when(client.createPipe(any(TCreatePipeReq.class)))
        .thenReturn(new TSStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode()), rejected);
    when(client.dropPipeExtended(any(TDropPipeReq.class)))
        .thenReturn(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    assertSame(rejected, createFullSync(client, true, true, true));
    final ArgumentCaptor<TDropPipeReq> cleanup = ArgumentCaptor.forClass(TDropPipeReq.class);
    verify(client).dropPipeExtended(cleanup.capture());
    assertEquals(
        new TDropPipeReq("p_realtime")
            .setIfExistsCondition(true)
            .setIsTableModel(true)
            .setAsyncCleanup(true),
        cleanup.getValue());
  }

  @Test
  public void testFullSyncHistoryTimeoutBeforeSubmissionCleansUpNewRealtimePipe() throws Exception {
    final ConfigNodeClient client = mock(ConfigNodeClient.class);
    when(client.dropPipeExtended(any(TDropPipeReq.class))).thenThrow(new TException("unavailable"));
    final TSStatus timeout =
        new TSStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode())
            .setResponseData(new byte[] {PipeRPCMessageConstant.PIPE_OPERATION_NOT_SUBMITTED});
    assertHistoryFailure(client, timeout, false, false, false);
    verify(client)
        .dropPipeExtended(
            new TDropPipeReq("p_realtime")
                .setIfExistsCondition(true)
                .setIsTableModel(false)
                .setAsyncCleanup(true));
  }

  @Test
  public void testFullSyncHistoryTimeoutPreservesExistingRealtimeModel() throws Exception {
    final ConfigNodeClient client = mock(ConfigNodeClient.class);
    when(client.dropPipeExtended(any(TDropPipeReq.class)))
        .thenReturn(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    final TSStatus timeout =
        new TSStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode())
            .setResponseData(new byte[] {PipeRPCMessageConstant.PIPE_OPERATION_NOT_SUBMITTED});
    assertHistoryFailure(client, timeout, true, true, true);
    verify(client)
        .dropPipeExtended(
            new TDropPipeReq("p_realtime")
                .setIfExistsCondition(true)
                .setIsTableModel(true)
                .setAsyncCleanup(true));
    verify(client, never())
        .dropPipeExtended(
            new TDropPipeReq("p_realtime")
                .setIfExistsCondition(true)
                .setIsTableModel(false)
                .setAsyncCleanup(true));
  }

  @Test
  public void testFullSyncHistoryTimeoutWithoutSubmissionEvidenceKeepsRealtime() throws Exception {
    for (final byte[] data : new byte[][] {null, {1}, {0, 1}}) {
      final ConfigNodeClient client = mock(ConfigNodeClient.class);
      final TSStatus timeout = new TSStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode());
      if (data != null) {
        timeout.setResponseData(data);
      }
      assertHistoryFailure(client, timeout, false, false, false);
      verify(client, never()).dropPipeExtended(any(TDropPipeReq.class));
    }
  }

  @Test
  public void testFullSyncHistoryFailureStillUsesSynchronousCleanup() throws Exception {
    final ConfigNodeClient client = mock(ConfigNodeClient.class);
    when(client.dropPipeExtended(any(TDropPipeReq.class)))
        .thenReturn(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    assertHistoryFailure(
        client, new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode()), true, false, false);
    verify(client)
        .dropPipeExtended(
            new TDropPipeReq("p_realtime").setIfExistsCondition(true).setIsTableModel(true));
  }

  private static void assertHistoryFailure(
      ConfigNodeClient client,
      TSStatus failure,
      boolean table,
      boolean doubleLiving,
      boolean existingTree)
      throws Exception {
    when(client.createPipe(any(TCreatePipeReq.class)))
        .thenReturn(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()), failure);
    assertSame(failure, createFullSync(client, table, doubleLiving, existingTree));
  }

  private static TSStatus createFullSync(
      ConfigNodeClient client, boolean table, boolean doubleLiving, boolean existingTree)
      throws Exception {
    final TSStatus success = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    when(client.showPipe(any(TShowPipeReq.class)))
        .thenAnswer(
            invocation -> {
              final TShowPipeReq request = invocation.getArgument(0);
              final TShowPipeResp response = new TShowPipeResp(success);
              if (existingTree && !request.isTableModel) {
                response.setPipeInfoList(List.of(new TShowPipeInfo().setId("p_realtime")));
              }
              return response;
            });
    final CreatePipeStatement statement = mock(CreatePipeStatement.class);
    when(statement.getPipeName()).thenReturn("p");
    final Map<String, String> source = new HashMap<>();
    source.put("inclusion", "data.insert");
    source.put(
        SystemConstant.SQL_DIALECT_KEY,
        table ? SystemConstant.SQL_DIALECT_TABLE_VALUE : SystemConstant.SQL_DIALECT_TREE_VALUE);
    source.put(PipeSourceConstant.SOURCE_DOUBLE_LIVING_KEY, Boolean.toString(doubleLiving));
    final boolean original =
        CommonDescriptor.getInstance().getConfig().getPipeAutoSplitFullEnabled();
    try {
      CommonDescriptor.getInstance().getConfig().setPipeAutoSplitFullEnabled(true);
      return ClusterConfigTaskExecutor.getInstance()
          .createPipeInternal(
              client, statement, new PipeParameters(source), new PipeParameters(new HashMap<>()));
    } finally {
      CommonDescriptor.getInstance().getConfig().setPipeAutoSplitFullEnabled(original);
    }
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
}
