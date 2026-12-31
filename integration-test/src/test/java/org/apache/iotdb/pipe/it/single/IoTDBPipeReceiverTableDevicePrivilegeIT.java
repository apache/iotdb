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
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.CreateOrUpdateTableDeviceNode;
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

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.utils.Binary;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.ZoneId;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class})
public class IoTDBPipeReceiverTableDevicePrivilegeIT {

  private static final String DATABASE = "pipe_device_attr_priv_db";
  private static final String TABLE = "pipe_device_attr_priv_table";
  private static final String DEVICE = "d1";
  private static final String ATTRIBUTE = "label";
  private static final String NO_PRIVILEGE_USER = "pipe_device_no_insert_user";
  private static final String INSERT_USER = "pipe_device_insert_user";
  private static final String PASSWORD = "StrngPsWd@623451";
  private static final String SENDER_CLUSTER_ID =
      "IT_PIPE_RECEIVER_TABLE_DEVICE_ATTR_" + UUID.randomUUID();

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setAutoCreateSchemaEnabled(true)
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
      statement.execute(
          "CREATE TABLE "
              + TABLE
              + " (device_id STRING TAG, "
              + ATTRIBUTE
              + " STRING ATTRIBUTE, value DOUBLE FIELD)");
      statement.execute(
          "INSERT INTO "
              + TABLE
              + " (time, device_id, "
              + ATTRIBUTE
              + ", value) VALUES (1, '"
              + DEVICE
              + "', 'before', 1.0)");
      statement.execute("CREATE USER " + NO_PRIVILEGE_USER + " '" + PASSWORD + "'");
      statement.execute("CREATE USER " + INSERT_USER + " '" + PASSWORD + "'");
      statement.execute("GRANT INSERT ON TABLE " + TABLE + " TO USER " + INSERT_USER);
    }
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void testCreateOrUpdateDeviceRequiresInsertPrivilege() throws Exception {
    final TPipeTransferResp deniedResponse =
        sendPlan(createCreateOrUpdateDeviceNode(DEVICE, "denied"), NO_PRIVILEGE_USER);
    Assert.assertEquals(
        "A table device update must require INSERT privilege: " + deniedResponse.getStatus(),
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        deniedResponse.getStatus().getCode());
    Assert.assertEquals("before", readAttribute(DEVICE));

    final TPipeTransferResp allowedResponse =
        sendPlan(createCreateOrUpdateDeviceNode(DEVICE, "changed"), INSERT_USER);
    Assert.assertEquals(
        "A user with INSERT privilege should be allowed to update the device: "
            + allowedResponse.getStatus(),
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        allowedResponse.getStatus().getCode());
    Assert.assertEquals("changed", readAttribute(DEVICE));
  }

  private static CreateOrUpdateTableDeviceNode createCreateOrUpdateDeviceNode(
      final String device, final String attributeValue) {
    return new CreateOrUpdateTableDeviceNode(
        new PlanNodeId("pipe_device_attribute"),
        DATABASE,
        TABLE,
        Collections.singletonList(new Object[] {device}),
        Collections.singletonList(ATTRIBUTE),
        Collections.singletonList(
            new Object[] {new Binary(attributeValue, TSFileConfig.STRING_CHARSET)}));
  }

  private static TPipeTransferResp sendPlan(
      final CreateOrUpdateTableDeviceNode node, final String user) throws Exception {
    final DataNodeWrapper dataNode = EnvFactory.getEnv().getDataNodeWrapper(0);
    try (final IoTDBSyncClient client =
        new IoTDBSyncClient(
            new ThriftClientProperty.Builder().build(),
            dataNode.getIp(),
            dataNode.getPort(),
            false,
            null,
            null)) {
      final TSOpenSessionResp openSessionResponse = client.openSession(buildOpenSessionReq(user));
      Assert.assertEquals(
          "Failed to open the session of " + user + ": " + openSessionResponse.getStatus(),
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          openSessionResponse.getStatus().getCode());
      try {
        final TPipeTransferResp handshakeResponse = client.pipeTransfer(buildHandshakeReq(user));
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

  private static TSOpenSessionReq buildOpenSessionReq(final String user) {
    final TSOpenSessionReq request = new TSOpenSessionReq();
    request.setClient_protocol(TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3);
    request.setUsername(user);
    request.setPassword(PASSWORD);
    request.setZoneId(ZoneId.systemDefault().toString());
    request.putToConfiguration("version", IoTDBConstant.ClientVersion.V_1_0.toString());
    request.putToConfiguration("sql_dialect", "tree");
    return request;
  }

  private static TPipeTransferReq buildHandshakeReq(final String user) throws Exception {
    final Map<String, String> params = new HashMap<>();
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_CLUSTER_ID, SENDER_CLUSTER_ID);
    params.put(
        PipeTransferHandshakeConstant.HANDSHAKE_KEY_TIME_PRECISION,
        CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_USERNAME, user);
    params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_PASSWORD, PASSWORD);
    return PipeTransferDataNodeHandshakeV2Req.toTPipeTransferReq(params);
  }

  private static String readAttribute(final String device) throws Exception {
    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE);
      try (final ResultSet resultSet =
          statement.executeQuery(
              "SELECT " + ATTRIBUTE + " FROM " + TABLE + " WHERE device_id = '" + device + "'")) {
        Assert.assertTrue("Expected a device row for " + device, resultSet.next());
        return resultSet.getString(1);
      }
    }
  }
}
