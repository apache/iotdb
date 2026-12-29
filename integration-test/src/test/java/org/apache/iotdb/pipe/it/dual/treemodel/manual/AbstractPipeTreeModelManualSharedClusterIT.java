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

package org.apache.iotdb.pipe.it.dual.treemodel.manual;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TPipeHeartbeatResp;
import org.apache.iotdb.commons.client.ClientPoolFactory;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.sync.SyncConfigNodeIServiceClient;
import org.apache.iotdb.commons.client.sync.SyncDataNodeInternalServiceClient;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStatus;
import org.apache.iotdb.confignode.rpc.thrift.TDropPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeInfo;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeResp;
import org.apache.iotdb.db.it.utils.TestUtils;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.it.env.MultiEnvFactory;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.mpp.rpc.thrift.TPipeHeartbeatReq;
import org.apache.iotdb.rpc.TSStatusCode;

import org.awaitility.Awaitility;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.rules.ExternalResource;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** Shares fixed-topology clusters and resets tree data and authorization state between methods. */
public abstract class AbstractPipeTreeModelManualSharedClusterIT
    extends AbstractPipeDualTreeModelManualIT {

  private static BaseEnv sharedSender;
  private static BaseEnv sharedReceiver;
  private static CompletableFuture<Void> startup;

  @ClassRule
  public static final ExternalResource CLUSTERS =
      new ExternalResource() {
        @Override
        protected void after() {
          // Release both clusters even if startup or the first cleanup fails.
          try {
            if (sharedSender != null) {
              sharedSender.cleanClusterEnvironment();
            }
          } finally {
            try {
              if (sharedReceiver != null) {
                sharedReceiver.cleanClusterEnvironment();
              }
            } finally {
              sharedSender = null;
              sharedReceiver = null;
              startup = null;
            }
          }
        }
      };

  @Override
  @Before
  public void setUp() {
    if (sharedSender == null) {
      MultiEnvFactory.createEnv(2);
      sharedSender = MultiEnvFactory.getEnv(0);
      sharedReceiver = MultiEnvFactory.getEnv(1);
      senderEnv = sharedSender;
      receiverEnv = sharedReceiver;
      setupConfig();
      // Keep the future so failed starts cannot be mistaken for a usable shared environment.
      startup = initializeClusters();
    }
    senderEnv = sharedSender;
    receiverEnv = sharedReceiver;
    startup.join();
  }

  protected CompletableFuture<Void> initializeClusters() {
    return CompletableFuture.allOf(
        CompletableFuture.runAsync(senderEnv::initClusterEnvironment),
        CompletableFuture.runAsync(receiverEnv::initClusterEnvironment));
  }

  @Override
  protected void cleanEnvironment() {
    if (startup == null || startup.isCompletedExceptionally()) {
      return;
    }
    try {
      // Stop replication on both sides before dropping data or users; a live pipe can recreate
      // them.
      dropUserPipes(senderEnv);
      dropUserPipes(receiverEnv);
      waitForUserPipesAbsent(senderEnv);
      waitForUserPipesAbsent(receiverEnv);
      deleteTreeDatabases(senderEnv);
      deleteTreeDatabases(receiverEnv);
      deleteSchemaTemplates(senderEnv);
      deleteSchemaTemplates(receiverEnv);
      deleteUsersAndRoles(senderEnv);
      deleteUsersAndRoles(receiverEnv);
    } catch (Exception e) {
      throw new AssertionError("Failed to reset shared tree pipe test clusters", e);
    }
  }

  private static void dropUserPipes(final BaseEnv env) throws Exception {
    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) env.getLeaderConfigNodeConnection()) {
      final TShowPipeResp response =
          client.showPipe(
              new TShowPipeReq().setIsTableModel(false).setUserName(SessionConfig.DEFAULT_USER));
      assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), response.getStatus().getCode());
      for (final TShowPipeInfo pipe : response.getPipeInfoList()) {
        if (!pipe.getId().startsWith(PipeStaticMeta.SYSTEM_PIPE_PREFIX)) {
          assertEquals(
              TSStatusCode.SUCCESS_STATUS.getStatusCode(),
              client
                  .dropPipeExtended(new TDropPipeReq(pipe.getId()).setIsTableModel(false))
                  .getCode());
        }
      }
    }
  }

  private static void waitForUserPipesAbsent(final BaseEnv env) throws Exception {
    Awaitility.await()
        .alias("user tree pipes stopped")
        .pollInSameThread()
        .pollDelay(0, TimeUnit.MILLISECONDS)
        .pollInterval(500, TimeUnit.MILLISECONDS)
        .atMost(120, TimeUnit.SECONDS)
        .untilAsserted(
            () -> {
              try (final SyncConfigNodeIServiceClient client =
                  (SyncConfigNodeIServiceClient) env.getLeaderConfigNodeConnection()) {
                final TShowPipeResp response =
                    client.showPipe(
                        new TShowPipeReq()
                            .setIsTableModel(false)
                            .setUserName(SessionConfig.DEFAULT_USER));
                assertEquals(
                    TSStatusCode.SUCCESS_STATUS.getStatusCode(), response.getStatus().getCode());
                final List<String> userPipeIds =
                    response.getPipeInfoList().stream()
                        .map(TShowPipeInfo::getId)
                        .filter(id -> !id.startsWith(PipeStaticMeta.SYSTEM_PIPE_PREFIX))
                        .toList();
                assertTrue("User pipes are still present: " + userPipeIds, userPipeIds.isEmpty());
              }
            });
  }

  private static void deleteTreeDatabases(final BaseEnv env) throws SQLException {
    try (final Connection connection = env.getConnection();
        final Statement statement = connection.createStatement()) {
      TestUtils.cleanUserDatabases(statement, false);
      TestUtils.waitForUserDatabaseRegionsAbsent(statement, false);
    }
  }

  protected void awaitPipeRunning(final String pipeName, final DataNodeWrapper dataNodeWrapper)
      throws Exception {
    final IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> dataNodeClientManager =
        new IClientManager.Factory<TEndPoint, SyncDataNodeInternalServiceClient>()
            .createClientManager(
                new ClientPoolFactory.SyncDataNodeInternalServiceClientPoolFactory());
    try {
      Awaitility.await()
          .alias(
              "Pipe " + pipeName + " running on DataNode " + dataNodeWrapper.getIpAndPortString())
          .pollInSameThread()
          .pollDelay(0, TimeUnit.MILLISECONDS)
          .pollInterval(500, TimeUnit.MILLISECONDS)
          .atMost(120, TimeUnit.SECONDS)
          .ignoreExceptions()
          .until(
              () -> {
                final TPipeHeartbeatResp response =
                    getDataNodePipeHeartbeat(dataNodeClientManager, dataNodeWrapper, 0L);
                for (final ByteBuffer binary : response.getPipeMetaList()) {
                  final PipeMeta pipeMeta = PipeMeta.deserialize4Coordinator(binary);
                  if (pipeName.equals(pipeMeta.getStaticMeta().getPipeName())) {
                    return PipeStatus.RUNNING.equals(pipeMeta.getRuntimeMeta().getStatus().get());
                  }
                }
                return false;
              });
    } finally {
      dataNodeClientManager.close();
    }
  }

  private static TPipeHeartbeatResp getDataNodePipeHeartbeat(
      final IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> dataNodeClientManager,
      final DataNodeWrapper dataNodeWrapper,
      final long heartbeatId)
      throws Exception {
    final TEndPoint endpoint =
        new TEndPoint(dataNodeWrapper.getInternalAddress(), dataNodeWrapper.getInternalPort());
    try (final SyncDataNodeInternalServiceClient client =
        dataNodeClientManager.borrowClient(endpoint)) {
      return client.pipeHeartbeat(new TPipeHeartbeatReq(heartbeatId));
    }
  }

  private static void deleteUsersAndRoles(final BaseEnv env) throws SQLException {
    // Authorization survives database deletion. Dropping test users/roles clears grants, membership
    // and login locks while retaining the administrator required by the next method.
    try (final Connection connection = env.getConnection();
        final Statement statement = connection.createStatement()) {
      for (final String type : new String[] {"user", "role"}) {
        final List<String> names = new ArrayList<>();
        try (final ResultSet result = statement.executeQuery("list " + type)) {
          while (result.next()) {
            final String name = result.getString("user".equals(type) ? "User" : "Role");
            if (!"user".equals(type) || !SessionConfig.DEFAULT_USER.equals(name)) {
              names.add(name);
            }
          }
        }
        for (final String name : names) {
          statement.execute("drop " + type + " `" + name.replace("`", "``") + "`");
        }
      }
    }
  }

  private static void deleteSchemaTemplates(final BaseEnv env) throws SQLException {
    try (final Connection connection = env.getConnection();
        final Statement statement = connection.createStatement()) {
      final List<String> templates = new ArrayList<>();
      try (final ResultSet result = statement.executeQuery("show schema templates")) {
        while (result.next()) {
          templates.add(result.getString(1));
        }
      }
      for (final String template : templates) {
        statement.execute("drop schema template `" + template.replace("`", "``") + "`");
      }
    }
  }
}
