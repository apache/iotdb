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

package org.apache.iotdb.pipe.it.single;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.common.rpc.thrift.TSetConfigurationReq;
import org.apache.iotdb.commons.client.sync.SyncConfigNodeIServiceClient;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.schema.column.ColumnHeaderConstant;
import org.apache.iotdb.confignode.i18n.ConfigNodeMessages;
import org.apache.iotdb.confignode.i18n.ManagerMessages;
import org.apache.iotdb.confignode.i18n.ProcedureMessages;
import org.apache.iotdb.confignode.rpc.thrift.TAlterPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreatePipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeResp;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.node.ConfigNodeWrapper;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.ClusterIT;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.itbase.runtime.ClusterTestConnection;
import org.apache.iotdb.jdbc.IoTDBConnection;
import org.apache.iotdb.rpc.TSStatusCode;

import org.awaitility.Awaitility;
import org.junit.Assert;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.ExternalResource;
import org.junit.runner.RunWith;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.Collections;
import java.util.HashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

@RunWith(IoTDBTestRunner.class)
@Category({ClusterIT.class})
public class IoTDBPipeOperationDiagnosticsIT {

  private static final String PIPE_NAME = "pipe_operation_diagnostics";
  private static final String RECOVER_PIPE_NAME = "pipe_drop_recover";
  private static final String QUEUED_PIPE_NAME = "pipe_operation_queued";
  private static final String REJECTED_PIPE_NAME = "pipe_operation_rejected";
  private static final int RPC_TIMEOUT_MS = 3000;

  @ClassRule
  public static final ExternalResource CLUSTER =
      new ExternalResource() {
        @Override
        protected void before() {
          EnvFactory.getEnv()
              .getConfig()
              .getCommonConfig()
              .setAutoCreateSchemaEnabled(true)
              .setDnConnectionTimeoutMs(RPC_TIMEOUT_MS)
              .setPipeMetaSyncerSyncIntervalMinutes(1)
              .setPipeMemoryManagementEnabled(false)
              .setIsPipeEnableMemoryCheck(false)
              .setPipeAutoSplitFullEnabled(false);
          EnvFactory.getEnv()
              .getConfig()
              .getDataNodeConfig()
              .setConnectionTimeoutInMS(RPC_TIMEOUT_MS);
          EnvFactory.getEnv().initClusterEnvironment(1, 2);
        }

        @Override
        protected void after() {
          EnvFactory.getEnv().cleanClusterEnvironment();
        }
      };

  @Test
  public void testShowPipeProceduresTreeModelColumnNames() throws Exception {
    try (final Connection connection =
            EnvFactory.getEnv()
                .getConnection(
                    EnvFactory.getEnv().getDataNodeWrapper(0),
                    SessionConfig.DEFAULT_USER,
                    SessionConfig.DEFAULT_PASSWORD,
                    BaseEnv.TREE_SQL_DIALECT);
        final Statement statement = connection.createStatement();
        final ResultSet resultSet = statement.executeQuery("SHOW PIPE PROCEDURES")) {
      final ResultSetMetaData metadata = resultSet.getMetaData();
      Assert.assertEquals(6, metadata.getColumnCount());
      Assert.assertEquals("ProcedureId", metadata.getColumnLabel(2));
      Assert.assertEquals(Types.BIGINT, metadata.getColumnType(2));
    }
  }

  @Test
  public void testDropPipeExposesPreDeleteAndRejectsConcurrentOperations() throws Exception {
    final DataNodeWrapper unavailableDataNode = EnvFactory.getEnv().getDataNodeWrapper(1);
    final ConfigNodeWrapper configNode = EnvFactory.getEnv().getConfigNodeWrapper(0);
    createPipe(PIPE_NAME);
    createPipe(QUEUED_PIPE_NAME);
    final long dropId;
    Assert.assertEquals(
        ProcedureMessages
            .MESSAGE_TRY_TO_START_A_RUNNING_PIPE_OR_STOP_A_STOPPED_PIPE_DO_NOTHING_EB6A38D3,
        executePipeStatement("START PIPE " + PIPE_NAME));

    unavailableDataNode.stopForcibly();
    try (BlackholeServer ignored =
        new BlackholeServer(
            unavailableDataNode.getInternalAddress(), unavailableDataNode.getInternalPort())) {
      configNode.stopForcibly();
      configNode.clearLogContent();
      configNode.start();
      awaitLeader();
      awaitPipeLeaderChange(configNode, PIPE_NAME);
      try (final SyncConfigNodeIServiceClient client = getLeaderClient()) {
        final int acceptedConnectionCountBeforeDrop = ignored.getAcceptedConnectionCount();
        final String dropMessage = executePipeStatement("DROP PIPE " + PIPE_NAME);
        dropId =
            assertPipeProcedureProgress(PIPE_NAME, "DROP_PIPE", "RUNNING", "OPERATE_ON_DATA_NODES");
        assertPipeSubmissionMessage(dropMessage, PIPE_NAME, dropId);
        Assert.assertTrue(ignored.getAcceptedConnectionCount() > acceptedConnectionCountBeforeDrop);
        assertPipeState(client, PIPE_NAME, "PRE_DELETE");

        assertPipeBeingDropped(
            client.alterPipe(newAlterPipeRequest(PIPE_NAME)),
            String.format(
                ConfigNodeMessages
                    .EXCEPTION_FAILED_TO_ALTER_PIPE_ARG_THE_PIPE_IS_BEING_DROPPED_919F1E2B,
                PIPE_NAME));
        assertPipeBeingDropped(
            client.startPipe(PIPE_NAME),
            String.format(
                ConfigNodeMessages
                    .EXCEPTION_FAILED_TO_START_PIPE_ARG_THE_PIPE_IS_BEING_DROPPED_B41F4638,
                PIPE_NAME));
        assertPipeBeingDropped(
            client.stopPipe(PIPE_NAME),
            String.format(
                ConfigNodeMessages
                    .EXCEPTION_FAILED_TO_STOP_PIPE_ARG_THE_PIPE_IS_BEING_DROPPED_37AFB22B,
                PIPE_NAME));
        setQueueCapacity(1);
        final SQLException queued =
            Assert.assertThrows(
                SQLException.class, () -> executePipeStatement("STOP PIPE " + QUEUED_PIPE_NAME));
        Assert.assertEquals(
            TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode(), queued.getErrorCode());
        final long queuedId =
            assertPipeProcedureProgress(
                QUEUED_PIPE_NAME, "STOP_PIPE", "QUEUED", "WAITING_FOR_PROCEDURE_WORKER");
        Assert.assertTrue(
            queued.getMessage(),
            queued
                .getMessage()
                .contains(
                    String.format(
                        ManagerMessages
                            .MESSAGE_PIPE_OPERATION_ARG_TIMED_OUT_PROCEDUREID_ARG_IT_IS_WAITING_IN_THE_PIPE_OPERATION_QUEUE_QUERY_SHOW_PIPE_PROCEDURES_TREE_MODEL_OR_INFORMATION_SCHEMA_PIPE_PROCEDURES_TABLE_MODEL_TO_CHECK_PROGRESS_F1CD852B,
                        "STOP_PIPE",
                        queuedId)));
        final SQLException rejected =
            Assert.assertThrows(
                SQLException.class,
                () ->
                    executePipeStatement(
                        "CREATE PIPE "
                            + REJECTED_PIPE_NAME
                            + " WITH SINK ('sink'='do-nothing-sink')"));
        Assert.assertEquals(
            TSStatusCode.WRITE_PROCESS_REJECT.getStatusCode(), rejected.getErrorCode());
        Assert.assertTrue(
            rejected.getMessage(),
            rejected
                .getMessage()
                .contains(
                    String.format(
                        ManagerMessages
                            .MESSAGE_THE_ASYNCHRONOUS_PIPE_OPERATION_QUEUE_IS_FULL_ARG_WAITING_PROCEDURES_RETRY_LATER_BAB7D2CD,
                        1)));
      }
    } finally {
      if (!configNode.isAlive()) {
        configNode.start();
      }
      restartDataNode(unavailableDataNode);
      setQueueCapacity(1024);
    }

    awaitPipeAbsent(PIPE_NAME);
    Awaitility.await()
        .atMost(10, TimeUnit.SECONDS)
        .untilAsserted(
            () ->
                Assert.assertEquals(
                    dropId,
                    assertPipeProcedureProgress(PIPE_NAME, "DROP_PIPE", "SUCCESS", "SUCCESS")));
    awaitPipeState(QUEUED_PIPE_NAME, "STOPPED");
    executePipeStatement("DROP PIPE " + QUEUED_PIPE_NAME);
    awaitPipeAbsent(QUEUED_PIPE_NAME);
  }

  @Test
  public void testDropPipeProcedureRecoversWithPreDelete() throws Exception {
    final DataNodeWrapper unavailableDataNode = EnvFactory.getEnv().getDataNodeWrapper(1);
    final ConfigNodeWrapper configNode = EnvFactory.getEnv().getConfigNodeWrapper(0);
    createPipe(RECOVER_PIPE_NAME);

    unavailableDataNode.stopForcibly();
    try {
      try (BlackholeServer ignored =
          new BlackholeServer(
              unavailableDataNode.getInternalAddress(), unavailableDataNode.getInternalPort())) {
        configNode.stopForcibly();
        configNode.clearLogContent();
        configNode.start();
        awaitLeader();
        awaitPipeLeaderChange(configNode, RECOVER_PIPE_NAME);
        try (final SyncConfigNodeIServiceClient client = getLeaderClient()) {
          final TSStatus dropStatus = client.dropPipe(RECOVER_PIPE_NAME);
          final long dropId =
              assertPipeProcedureProgress(
                  RECOVER_PIPE_NAME, "DROP_PIPE", "RUNNING", "OPERATE_ON_DATA_NODES");
          Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), dropStatus.getCode());
          assertPipeSubmissionMessage(dropStatus.getMessage(), RECOVER_PIPE_NAME, dropId);
          assertPipeState(client, RECOVER_PIPE_NAME, "PRE_DELETE");
        }

        configNode.stopForcibly();
        configNode.start();
        awaitLeader();
        try (final SyncConfigNodeIServiceClient recoveredClient = getLeaderClient()) {
          assertPipeState(recoveredClient, RECOVER_PIPE_NAME, "PRE_DELETE");
          assertPipeBeingDropped(
              recoveredClient.alterPipe(newAlterPipeRequest(RECOVER_PIPE_NAME)),
              String.format(
                  ConfigNodeMessages
                      .EXCEPTION_FAILED_TO_ALTER_PIPE_ARG_THE_PIPE_IS_BEING_DROPPED_919F1E2B,
                  RECOVER_PIPE_NAME));
          assertPipeBeingDropped(
              recoveredClient.startPipe(RECOVER_PIPE_NAME),
              String.format(
                  ConfigNodeMessages
                      .EXCEPTION_FAILED_TO_START_PIPE_ARG_THE_PIPE_IS_BEING_DROPPED_B41F4638,
                  RECOVER_PIPE_NAME));
          assertPipeBeingDropped(
              recoveredClient.stopPipe(RECOVER_PIPE_NAME),
              String.format(
                  ConfigNodeMessages
                      .EXCEPTION_FAILED_TO_STOP_PIPE_ARG_THE_PIPE_IS_BEING_DROPPED_37AFB22B,
                  RECOVER_PIPE_NAME));
        }
      }
    } finally {
      if (!configNode.isAlive()) {
        configNode.start();
      }
      restartDataNode(unavailableDataNode);
    }

    awaitPipeAbsent(RECOVER_PIPE_NAME);
  }

  private void createPipe(final String pipeName) throws Exception {
    final HashMap<String, String> sinkAttributes = new HashMap<>();
    sinkAttributes.put("sink", "write-back-sink");
    try (final SyncConfigNodeIServiceClient client = getLeaderClient()) {
      final TSStatus status =
          client.createPipe(
              new TCreatePipeReq(pipeName, sinkAttributes)
                  .setExtractorAttributes(new HashMap<>())
                  .setProcessorAttributes(new HashMap<>()));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
    }
  }

  private static SyncConfigNodeIServiceClient getLeaderClient() throws Exception {
    return (SyncConfigNodeIServiceClient) EnvFactory.getEnv().getLeaderConfigNodeConnection();
  }

  private static TAlterPipeReq newAlterPipeRequest(final String pipeName) {
    return new TAlterPipeReq()
        .setPipeName(pipeName)
        .setExtractorAttributes(new HashMap<>())
        .setIsReplaceAllExtractorAttributes(false)
        .setProcessorAttributes(new HashMap<>())
        .setIsReplaceAllProcessorAttributes(false)
        .setConnectorAttributes(new HashMap<>())
        .setIsReplaceAllConnectorAttributes(false);
  }

  private static String executePipeStatement(final String sql) throws Exception {
    try (final Connection connection =
            EnvFactory.getEnv()
                .getWriteOnlyConnectionWithSpecifiedDataNode(
                    EnvFactory.getEnv().getDataNodeWrapper(0), BaseEnv.TREE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      Assert.assertFalse(statement.execute(sql));
      final IoTDBConnection jdbcConnection =
          ((ClusterTestConnection) connection)
              .writeConnection
              .getUnderlyingConnection()
              .unwrap(IoTDBConnection.class);
      return jdbcConnection.getLastStatementMessage();
    }
  }

  private static void assertPipeSubmissionMessage(
      final String message, final String pipeName, final long procedureId) {
    Assert.assertEquals(
        String.format(
            ManagerMessages
                .MESSAGE_PIPE_OPERATION_ARG_FOR_PIPE_ARG_HAS_BEEN_PERSISTED_BY_CONFIGNODE_DATANODES_ARE_APPLYING_IT_QUERY_SHOW_PIPE_PROCEDURES_TREE_MODEL_OR_INFORMATION_SCHEMA_PIPE_PROCEDURES_TABLE_MODEL_FOR_PROGRESS_PROCEDUREID_ARG_2BC116B9,
            "DROP_PIPE",
            pipeName,
            procedureId),
        message);
  }

  private static void setQueueCapacity(final int capacity) throws Exception {
    try (final SyncConfigNodeIServiceClient client = getLeaderClient()) {
      final TSStatus status =
          client.setConfiguration(
              new TSetConfigurationReq()
                  .setNodeId(client.showCluster().getConfigNodeList().get(0).getConfigNodeId())
                  .setConfigs(
                      Collections.singletonMap(
                          "pipe_operation_queue_capacity", String.valueOf(capacity))));
      Assert.assertEquals(
          status.getMessage(), TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
    }
  }

  private static long assertPipeProcedureProgress(
      final String pipeName, final String operation, final String state, final String progress)
      throws SQLException {
    try (final Connection connection =
            EnvFactory.getEnv()
                .getConnection(
                    EnvFactory.getEnv().getDataNodeWrapper(0),
                    SessionConfig.DEFAULT_USER,
                    SessionConfig.DEFAULT_PASSWORD,
                    BaseEnv.TREE_SQL_DIALECT);
        final Statement statement = connection.createStatement();
        final ResultSet resultSet = statement.executeQuery("SHOW PIPE PROCEDURES")) {
      Long procedureId = null;
      while (resultSet.next()) {
        if (pipeName.equals(resultSet.getString(ColumnHeaderConstant.PIPE_NAME))
            && operation.equals(resultSet.getString(ColumnHeaderConstant.OPERATION))) {
          Assert.assertNull(pipeName + " " + operation, procedureId);
          procedureId = resultSet.getLong("ProcedureId");
          Assert.assertFalse(resultSet.wasNull());
          Assert.assertEquals(state, resultSet.getString("State"));
          Assert.assertEquals(progress, resultSet.getString("Progress"));
        }
      }
      Assert.assertNotNull(pipeName + " " + operation, procedureId);
      return procedureId;
    }
  }

  private static void assertPipeBeingDropped(final TSStatus status, final String expectedMessage) {
    Assert.assertEquals(TSStatusCode.PIPE_ERROR.getStatusCode(), status.getCode());
    Assert.assertEquals(expectedMessage, status.getMessage());
  }

  private static void assertPipeState(
      final SyncConfigNodeIServiceClient client, final String pipeName, final String expectedState)
      throws Exception {
    final TShowPipeResp response =
        client.showPipe(new TShowPipeReq().setUserName(SessionConfig.DEFAULT_USER));
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(), response.getStatus().getCode());
    Assert.assertTrue(
        response.getPipeInfoList().stream()
            .anyMatch(
                pipeInfo ->
                    pipeName.equals(pipeInfo.getId())
                        && expectedState.equals(pipeInfo.getState())));
  }

  private static void awaitPipeAbsent(final String pipeName) {
    Awaitility.await()
        .pollInterval(1, TimeUnit.SECONDS)
        .atMost(1, TimeUnit.MINUTES)
        .until(
            () -> {
              try (final SyncConfigNodeIServiceClient client = getLeaderClientStatic()) {
                final TShowPipeResp response =
                    client.showPipe(new TShowPipeReq().setUserName(SessionConfig.DEFAULT_USER));
                if (response.getStatus().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
                  return false;
                }
                return response.getPipeInfoList().stream()
                    .noneMatch(pipeInfo -> pipeName.equals(pipeInfo.getId()));
              } catch (final Exception e) {
                return false;
              }
            });
  }

  private static void awaitPipeState(final String pipeName, final String expectedState) {
    Awaitility.await()
        .pollInterval(100, TimeUnit.MILLISECONDS)
        .atMost(1, TimeUnit.MINUTES)
        .until(
            () -> {
              try (final SyncConfigNodeIServiceClient client = getLeaderClientStatic()) {
                final TShowPipeResp response =
                    client.showPipe(new TShowPipeReq().setUserName(SessionConfig.DEFAULT_USER));
                return response.getStatus().getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
                    && response.getPipeInfoList().stream()
                        .anyMatch(
                            pipeInfo ->
                                pipeName.equals(pipeInfo.getId())
                                    && expectedState.equals(pipeInfo.getState()));
              } catch (final Exception e) {
                return false;
              }
            });
  }

  private static SyncConfigNodeIServiceClient getLeaderClientStatic() throws Exception {
    return (SyncConfigNodeIServiceClient) EnvFactory.getEnv().getLeaderConfigNodeConnection();
  }

  private static void awaitLeader() {
    Awaitility.await()
        .pollInterval(1, TimeUnit.SECONDS)
        .atMost(45, TimeUnit.SECONDS)
        .until(
            () -> {
              try (final SyncConfigNodeIServiceClient ignored = getLeaderClientStatic()) {
                return true;
              } catch (final Exception e) {
                return false;
              }
            });
  }

  private static void restartDataNode(final DataNodeWrapper dataNodeWrapper) {
    if (!dataNodeWrapper.isAlive()) {
      dataNodeWrapper.start();
    }
    EnvFactory.getEnv()
        .ensureNodeStatus(
            Collections.singletonList(dataNodeWrapper),
            Collections.singletonList(NodeStatus.Running));
  }

  private static void awaitPipeLeaderChange(
      final ConfigNodeWrapper configNode, final String pipeName) {
    // Leader readiness does not mean its asynchronous Pipe leader-change procedure has finished.
    // Wait until that procedure starts pushing metadata, then use START on the already RUNNING
    // pipe as an idempotent lock barrier. Otherwise DROP may time out waiting for the coordinator
    // lock instead of reaching the DataNode operation that this test intends to block.
    Awaitility.await()
        .pollInterval(100, TimeUnit.MILLISECONDS)
        .atMost(45, TimeUnit.SECONDS)
        .until(
            () ->
                configNode.logContains(
                    ProcedureMessages
                        .PIPEHANDLELEADERCHANGEPROCEDURE_EXECUTEFROMHANDLEONDATANODES));
    Awaitility.await()
        .pollInterval(100, TimeUnit.MILLISECONDS)
        .atMost(45, TimeUnit.SECONDS)
        .untilAsserted(
            () -> {
              try (final SyncConfigNodeIServiceClient client = getLeaderClientStatic()) {
                final TSStatus status = client.startPipe(pipeName);
                Assert.assertEquals(
                    status.getMessage(),
                    TSStatusCode.SUCCESS_STATUS.getStatusCode(),
                    status.getCode());
              }
            });
  }

  private static final class BlackholeServer implements AutoCloseable {
    private final ServerSocket serverSocket;
    private final CopyOnWriteArrayList<Socket> acceptedSockets = new CopyOnWriteArrayList<>();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicInteger acceptedConnectionCount = new AtomicInteger();
    private final AtomicReference<IOException> acceptFailure = new AtomicReference<>();
    private final Thread acceptThread;

    private BlackholeServer(final String address, final int port) throws Exception {
      serverSocket = bind(address, port);
      acceptThread =
          new Thread(
              () -> {
                while (!closed.get()) {
                  try {
                    final Socket socket = serverSocket.accept();
                    acceptedSockets.add(socket);
                    acceptedConnectionCount.incrementAndGet();
                  } catch (final IOException e) {
                    if (!closed.get()) {
                      acceptFailure.set(e);
                    }
                    return;
                  }
                }
              },
              "iotdb-pipe-blackhole-" + port);
      acceptThread.setDaemon(true);
      acceptThread.start();
    }

    private static ServerSocket bind(final String address, final int port)
        throws IOException, InterruptedException {
      IOException lastException = null;
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (System.nanoTime() < deadline) {
        final ServerSocket candidate = new ServerSocket();
        try {
          candidate.setReuseAddress(true);
          candidate.bind(new InetSocketAddress(address, port));
          return candidate;
        } catch (final IOException e) {
          lastException = e;
          candidate.close();
          TimeUnit.MILLISECONDS.sleep(100);
        }
      }
      throw lastException;
    }

    private int getAcceptedConnectionCount() {
      Assert.assertNull(acceptFailure.get());
      return acceptedConnectionCount.get();
    }

    @Override
    public void close() {
      if (!closed.compareAndSet(false, true)) {
        return;
      }
      try {
        serverSocket.close();
      } catch (final IOException ignored) {
        // The socket is already being closed.
      }
      for (final Socket socket : acceptedSockets) {
        try {
          socket.close();
        } catch (final IOException ignored) {
          // The socket is already being closed.
        }
      }
      try {
        acceptThread.join(TimeUnit.SECONDS.toMillis(1));
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
