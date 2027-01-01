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

import org.apache.iotdb.commons.client.property.ThriftClientProperty;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.pipe.sink.client.IoTDBSyncClient;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferHandshakeConstant;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferDataNodeHandshakeV2Req;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferPlanNodeReq;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalDeleteDataNode;
import org.apache.iotdb.db.storageengine.dataregion.modification.DeletionPredicate;
import org.apache.iotdb.db.storageengine.dataregion.modification.TableDeletionEntry;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;
import org.apache.iotdb.service.rpc.thrift.TSCloseSessionReq;
import org.apache.iotdb.service.rpc.thrift.TSOpenSessionReq;
import org.apache.iotdb.service.rpc.thrift.TSOpenSessionResp;
import org.apache.iotdb.service.rpc.thrift.TSProtocolVersion;

import org.apache.tsfile.read.common.TimeRange;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class})
public class IoTDBPipeReceiverTableDeletePrivilegeIT {

  private static final String DATABASE = "pipe_delete_priv_db";
  private static final String GRANTED_TABLE = "mine";
  private static final String VICTIM_TABLE = "victim";
  private static final String LIMITED_USER = "pipe_delete_limited_user";
  private static final String PASSWORD = "StrngPsWd@623451";
  private static final String SENDER_CLUSTER_ID =
      "IT_PIPE_RECEIVER_TABLE_DELETE_" + UUID.randomUUID();

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setDatanodeMemoryProportion("3:3:1:1:1:0")
        .setPipeMemoryManagementEnabled(false)
        .setIsPipeEnableMemoryCheck(false)
        .setPipeAutoSplitFullEnabled(false)
        .setEnforceStrongPassword(false);
    EnvFactory.getEnv().initClusterEnvironment();

    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE " + DATABASE);
      statement.execute("USE " + DATABASE);
      for (final String table : new String[] {GRANTED_TABLE, VICTIM_TABLE}) {
        statement.execute("CREATE TABLE " + table + " (device_id STRING TAG, value DOUBLE FIELD)");
        statement.execute(
            "INSERT INTO " + table + " (time, device_id, value) VALUES (1, 'd1', 1.0)");
      }
      statement.execute("CREATE USER " + LIMITED_USER + " '" + PASSWORD + "'");
      statement.execute("GRANT DELETE ON TABLE " + GRANTED_TABLE + " TO USER " + LIMITED_USER);
    }
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void testDeletePlanRequiresPrivilegesOnEveryTable() throws Exception {
    final RelationalDeleteDataNode controlPlan =
        new RelationalDeleteDataNode(
            new PlanNodeId("pipe_delete_control"),
            Arrays.asList(createDeletionEntry(GRANTED_TABLE)),
            DATABASE);
    final TPipeTransferResp controlResponse = sendPlan(controlPlan);
    Assert.assertEquals(
        "A delete plan targeting the granted table should be accepted: "
            + controlResponse.getStatus(),
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        controlResponse.getStatus().getCode());

    final RelationalDeleteDataNode mixedPlan =
        new RelationalDeleteDataNode(
            new PlanNodeId("pipe_delete_mixed"),
            Arrays.asList(createDeletionEntry(GRANTED_TABLE), createDeletionEntry(VICTIM_TABLE)),
            DATABASE);
    final TPipeTransferResp mixedResponse = sendPlan(mixedPlan);
    Assert.assertEquals(
        "A delete plan must be rejected when any listed table is unauthorized: "
            + mixedResponse.getStatus(),
        TSStatusCode.PIPE_TRANSFER_EXECUTE_STATEMENT_ERROR.getStatusCode(),
        mixedResponse.getStatus().getCode());
    Assert.assertEquals(1, countRows(VICTIM_TABLE));

    try (final Connection connection =
            EnvFactory.getEnv().getConnection(LIMITED_USER, PASSWORD, BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE);
      Assert.assertThrows(
          SQLException.class,
          () -> statement.execute("DELETE FROM " + VICTIM_TABLE + " WHERE time <= 10"));
    }
    Assert.assertEquals(1, countRows(VICTIM_TABLE));
  }

  private static TableDeletionEntry createDeletionEntry(final String table) {
    return new TableDeletionEntry(new DeletionPredicate(table), new TimeRange(0, 10));
  }

  private static TPipeTransferResp sendPlan(final RelationalDeleteDataNode node) throws Exception {
    final DataNodeWrapper dataNode = EnvFactory.getEnv().getDataNodeWrapper(0);
    try (final IoTDBSyncClient client =
        new IoTDBSyncClient(
            new ThriftClientProperty.Builder().build(),
            dataNode.getIp(),
            dataNode.getPort(),
            false,
            null,
            null)) {
      final TSOpenSessionResp openSessionResponse = client.openSession(buildOpenSessionReq());
      Assert.assertEquals(
          "Failed to open the session of " + LIMITED_USER + ": " + openSessionResponse.getStatus(),
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          openSessionResponse.getStatus().getCode());
      try {
        final TPipeTransferResp handshakeResponse = client.pipeTransfer(buildHandshakeReq());
        Assert.assertEquals(
            "DataNode handshake failed: " + handshakeResponse.getStatus(),
            TSStatusCode.SUCCESS_STATUS.getStatusCode(),
            handshakeResponse.getStatus().getCode());
        return client.pipeTransfer(PipeTransferPlanNodeReq.toTPipeTransferReq(node));
      } finally {
        client.closeSession(new TSCloseSessionReq(openSessionResponse.getSessionId()));
      }
    }
  }

  private static TSOpenSessionReq buildOpenSessionReq() {
    final TSOpenSessionReq request = new TSOpenSessionReq();
    request.setClient_protocol(TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3);
    request.setUsername(LIMITED_USER);
    request.setPassword(PASSWORD);
    request.setZoneId(ZoneId.systemDefault().toString());
    request.putToConfiguration("version", IoTDBConstant.ClientVersion.V_1_0.toString());
    request.putToConfiguration("sql_dialect", "tree");
    return request;
  }

  private static TPipeTransferReq buildHandshakeReq() throws Exception {
    final Map<String, String> params = new HashMap<>();
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_CLUSTER_ID, SENDER_CLUSTER_ID);
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_TIME_PRECISION,
        CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_USERNAME, LIMITED_USER);
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_PASSWORD, PASSWORD);
    return PipeTransferDataNodeHandshakeV2Req.toTPipeTransferReq(params);
  }

  private static long countRows(final String table) throws Exception {
    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE);
      try (final ResultSet resultSet = statement.executeQuery("SELECT count(*) FROM " + table)) {
        Assert.assertTrue("Expected a count row for table " + table, resultSet.next());
        return resultSet.getLong(1);
      }
    }
  }
}
