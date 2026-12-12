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

package org.apache.iotdb.confignode.it.database;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.common.rpc.thrift.TSetTTLReq;
import org.apache.iotdb.commons.client.sync.SyncConfigNodeIServiceClient;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.confignode.rpc.thrift.TCountDatabaseResp;
import org.apache.iotdb.confignode.rpc.thrift.TDatabaseSchema;
import org.apache.iotdb.confignode.rpc.thrift.TDatabaseSchemaResp;
import org.apache.iotdb.confignode.rpc.thrift.TDeleteDatabasesReq;
import org.apache.iotdb.confignode.rpc.thrift.TGetDatabaseReq;
import org.apache.iotdb.confignode.rpc.thrift.TSetDataReplicationFactorReq;
import org.apache.iotdb.confignode.rpc.thrift.TSetSchemaReplicationFactorReq;
import org.apache.iotdb.confignode.rpc.thrift.TSetTimePartitionIntervalReq;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.ClusterIT;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.apache.iotdb.commons.schema.SchemaConstant.ALL_MATCH_SCOPE_BINARY;

@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class, ClusterIT.class})
public class IoTDBDatabaseSetAndDeleteIT {

  // Each scenario owns a separate database prefix so the cluster can be reused across methods.
  @BeforeClass
  public static void setUp() throws Exception {
    // Init 1C1D environment
    EnvFactory.getEnv().initClusterEnvironment(1, 1);
  }

  @AfterClass
  public static void tearDown() {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  // Exact and wildcard lookups return default/custom settings; duplicate registration fails and
  // later queries reflect replication-factor and partition-interval updates.
  @Test
  public void testSetAndQueryDatabase() throws Exception {
    TSStatus status;
    final String database0 = "root.query0";
    final String database1 = "root.query1";

    try (SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) EnvFactory.getEnv().getLeaderConfigNodeConnection()) {
      // set Database0 by default values
      TDatabaseSchema databaseSchema0 = new TDatabaseSchema(database0);
      status = client.setDatabase(databaseSchema0);
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());

      // set Database1 by specific values
      TDatabaseSchema databaseSchema1 =
          new TDatabaseSchema(database1)
              .setSchemaReplicationFactor(5)
              .setDataReplicationFactor(5)
              .setTimePartitionInterval(2048L);
      status = client.setDatabase(databaseSchema1);
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());

      // test count all Databases
      TCountDatabaseResp countResp =
          client.countMatchedDatabases(
              new TGetDatabaseReq(Arrays.asList("root", "query*"), ALL_MATCH_SCOPE_BINARY));
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), countResp.getStatus().getCode());
      Assert.assertEquals(2, countResp.getCount());

      // test count one Database
      countResp =
          client.countMatchedDatabases(
              new TGetDatabaseReq(Arrays.asList("root", "query0"), ALL_MATCH_SCOPE_BINARY));
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), countResp.getStatus().getCode());
      Assert.assertEquals(1, countResp.getCount());

      // test query all DatabaseSchemas
      TDatabaseSchemaResp getResp =
          client.getMatchedDatabaseSchemas(
              new TGetDatabaseReq(Arrays.asList("root", "query*"), ALL_MATCH_SCOPE_BINARY));
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), getResp.getStatus().getCode());
      Map<String, TDatabaseSchema> schemaMap = getResp.getDatabaseSchemaMap();
      Assert.assertEquals(2, schemaMap.size());
      TDatabaseSchema databaseSchema = schemaMap.get(database0);
      Assert.assertNotNull(databaseSchema);
      Assert.assertEquals(database0, databaseSchema.getName());
      Assert.assertEquals(1, databaseSchema.getSchemaReplicationFactor());
      Assert.assertEquals(1, databaseSchema.getDataReplicationFactor());
      Assert.assertEquals(604800000, databaseSchema.getTimePartitionInterval());
      databaseSchema = schemaMap.get(database1);
      Assert.assertNotNull(databaseSchema);
      Assert.assertEquals(database1, databaseSchema.getName());
      Assert.assertEquals(5, databaseSchema.getSchemaReplicationFactor());
      Assert.assertEquals(5, databaseSchema.getDataReplicationFactor());
      Assert.assertEquals(2048L, databaseSchema.getTimePartitionInterval());

      // test fail by re-register
      status = client.setDatabase(databaseSchema0);
      Assert.assertEquals(TSStatusCode.DATABASE_ALREADY_EXISTS.getStatusCode(), status.getCode());

      // test Database setter interfaces
      PartialPath patternPath = new PartialPath(database1);
      status =
          client.setTTL(
              new TSetTTLReq(Arrays.asList(patternPath.getNodes()), Long.MAX_VALUE, false));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      status = client.setSchemaReplicationFactor(new TSetSchemaReplicationFactorReq(database1, 1));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      status = client.setDataReplicationFactor(new TSetDataReplicationFactorReq(database1, 1));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      status =
          client.setTimePartitionInterval(new TSetTimePartitionIntervalReq(database1, 604800L));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());

      // test setter results
      getResp =
          client.getMatchedDatabaseSchemas(
              new TGetDatabaseReq(Arrays.asList("root", "query1"), ALL_MATCH_SCOPE_BINARY));
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), getResp.getStatus().getCode());
      schemaMap = getResp.getDatabaseSchemaMap();
      Assert.assertEquals(1, schemaMap.size());
      databaseSchema = schemaMap.get(database1);
      Assert.assertNotNull(databaseSchema);
      Assert.assertEquals(database1, databaseSchema.getName());
      Assert.assertEquals(1, databaseSchema.getSchemaReplicationFactor());
      Assert.assertEquals(1, databaseSchema.getDataReplicationFactor());
      Assert.assertEquals(604800, databaseSchema.getTimePartitionInterval());
    }
  }

  // Delete two registered databases and verify that no schema remains under their database prefix.
  @Test
  public void testDeleteDatabase() throws Exception {
    TSStatus status;
    final String database0 = "root.delete0";
    final String database1 = "root.delete1";

    try (SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) EnvFactory.getEnv().getLeaderConfigNodeConnection()) {
      TDatabaseSchema databaseSchema0 = new TDatabaseSchema(database0);
      // set Database0 by default values
      status = client.setDatabase(databaseSchema0);
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      // set Database1 by specific values
      TDatabaseSchema databaseSchema1 = new TDatabaseSchema(database1);
      status = client.setDatabase(databaseSchema1);
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      TDeleteDatabasesReq deleteDatabasesReq = new TDeleteDatabasesReq();
      List<String> databases = Arrays.asList(database0, database1);
      deleteDatabasesReq.setPrefixPathList(databases);
      TSStatus deleteSgStatus = client.deleteDatabases(deleteDatabasesReq);
      TDatabaseSchemaResp root =
          client.getMatchedDatabaseSchemas(
              new TGetDatabaseReq(Arrays.asList("root", "delete*"), ALL_MATCH_SCOPE_BINARY));
      Assert.assertTrue(root.getDatabaseSchemaMap().isEmpty());
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), deleteSgStatus.getCode());
    }
  }
}
