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
 * distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.pipe.it.single;

import org.apache.iotdb.commons.client.property.ThriftClientProperty;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.pipe.sink.client.IoTDBSyncClient;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferHandshakeConstant;
import org.apache.iotdb.confignode.consensus.request.ConfigPhysicalPlan;
import org.apache.iotdb.confignode.consensus.request.write.database.DeleteDatabasePlan;
import org.apache.iotdb.confignode.consensus.request.write.table.CommitDeleteTablePlan;
import org.apache.iotdb.confignode.manager.pipe.sink.payload.PipeTransferConfigNodeHandshakeV2Req;
import org.apache.iotdb.confignode.manager.pipe.sink.payload.PipeTransferConfigPlanReq;
import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class})
public class IoTDBPipeReceiverTableConfigPrivilegeIT {

  private static final String USER = "pipe_config_delete_user";
  private static final String PASSWORD = "PipeConfig!Delete2026";
  private static final String DATABASE_TO_DROP = "pipe_config_delete_priv_database";
  private static final String DATABASE_WITH_TABLE = "pipe_config_delete_priv_table_database";
  private static final String TABLE_TO_DROP = "table_to_drop";

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv().getConfig().getCommonConfig().setEnforceStrongPassword(false);
    EnvFactory.getEnv().initClusterEnvironment();

    try (final ITableSession session = EnvFactory.getEnv().getTableSessionConnection()) {
      session.executeNonQueryStatement("CREATE DATABASE " + DATABASE_TO_DROP);
      session.executeNonQueryStatement("CREATE DATABASE " + DATABASE_WITH_TABLE);
      session.executeNonQueryStatement("USE " + DATABASE_WITH_TABLE);
      session.executeNonQueryStatement(
          "CREATE TABLE " + TABLE_TO_DROP + " (device_id STRING TAG, value DOUBLE FIELD)");
      session.executeNonQueryStatement("CREATE USER " + USER + " '" + PASSWORD + "'");
      session.executeNonQueryStatement(
          "GRANT DELETE ON DATABASE " + DATABASE_TO_DROP + " TO USER " + USER);
      session.executeNonQueryStatement(
          "GRANT DELETE ON TABLE " + TABLE_TO_DROP + " TO USER " + USER);
    }
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void testDeletePrivilegeCannotDropDatabaseOrTableThroughPipe() throws Exception {
    final TPipeTransferResp deleteDatabaseResponse =
        sendConfigPlan(new DeleteDatabasePlan(DATABASE_TO_DROP));
    Assert.assertEquals(
        "A database deletion plan must require DROP privilege: "
            + deleteDatabaseResponse.getStatus(),
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        deleteDatabaseResponse.getStatus().getCode());

    final TPipeTransferResp deleteTableResponse =
        sendConfigPlan(new CommitDeleteTablePlan(DATABASE_WITH_TABLE, TABLE_TO_DROP));
    Assert.assertEquals(
        "A table deletion plan must require DROP privilege: " + deleteTableResponse.getStatus(),
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        deleteTableResponse.getStatus().getCode());

    Assert.assertTrue(databaseExists(DATABASE_TO_DROP));
    Assert.assertTrue(tableExists(DATABASE_WITH_TABLE, TABLE_TO_DROP));
  }

  private static TPipeTransferResp sendConfigPlan(final ConfigPhysicalPlan plan) throws Exception {
    final DataNodeWrapper dataNode = EnvFactory.getEnv().getDataNodeWrapper(0);
    try (final IoTDBSyncClient client =
        new IoTDBSyncClient(
            new ThriftClientProperty.Builder().build(),
            dataNode.getIp(),
            dataNode.getPort(),
            false,
            null,
            null)) {
      final Map<String, String> params = new HashMap<>();
      params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_CLUSTER_ID, "IT_CONFIG_PLAN_AUTH");
      params.put(
          PipeTransferHandshakeConstant.HANDSHAKE_KEY_TIME_PRECISION,
          CommonDescriptor.getInstance().getConfig().getTimestampPrecision());
      params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_USERNAME, USER);
      params.put(PipeTransferHandshakeConstant.HANDSHAKE_KEY_PASSWORD, PASSWORD);
      params.put(
          PipeTransferHandshakeConstant.HANDSHAKE_KEY_PIPE_NAME,
          "config_plan_auth_" + UUID.randomUUID());
      params.put(
          PipeTransferHandshakeConstant.HANDSHAKE_KEY_PIPE_CREATION_TIME,
          Long.toString(System.currentTimeMillis()));

      final TPipeTransferResp handshakeResponse =
          client.pipeTransfer(PipeTransferConfigNodeHandshakeV2Req.toTPipeTransferReq(params));
      Assert.assertEquals(
          "ConfigNode handshake failed: " + handshakeResponse.getStatus(),
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          handshakeResponse.getStatus().getCode());
      return client.pipeTransfer(PipeTransferConfigPlanReq.toTPipeTransferReq(plan));
    }
  }

  private static boolean databaseExists(final String database) throws Exception {
    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement();
        final ResultSet resultSet = statement.executeQuery("SHOW DATABASES")) {
      while (resultSet.next()) {
        if (database.equalsIgnoreCase(resultSet.getString(1))) {
          return true;
        }
      }
    }
    return false;
  }

  private static boolean tableExists(final String database, final String table) throws Exception {
    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      statement.execute("USE " + database);
      try (final ResultSet resultSet = statement.executeQuery("SHOW TABLES")) {
        while (resultSet.next()) {
          if (table.equalsIgnoreCase(resultSet.getString(1))) {
            return true;
          }
        }
      }
    }
    return false;
  }
}
