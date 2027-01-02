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

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.sync.SyncConfigNodeIServiceClient;
import org.apache.iotdb.commons.schema.column.ColumnHeaderConstant;
import org.apache.iotdb.confignode.rpc.thrift.TCreatePipeReq;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.db.it.utils.TestUtils;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.MultiClusterIT2DualTreeManual;
import org.apache.iotdb.rpc.TSStatusCode;

import org.awaitility.Awaitility;
import org.junit.Assert;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.fail;

@RunWith(IoTDBTestRunner.class)
@Category({MultiClusterIT2DualTreeManual.class})
public class IoTDBPipePermissionIT extends AbstractPipeTreeModelManualSharedClusterIT {
  @Override
  protected void setupConfig() {
    super.setupConfig();
    senderEnv
        .getConfig()
        .getCommonConfig()
        .setAutoCreateSchemaEnabled(false)
        .setDatanodeMemoryProportion("3:3:1:1:1:0")
        .setDefaultSchemaRegionGroupNumPerDatabase(1)
        .setTimestampPrecision("ms")
        .setConfigNodeConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS)
        .setSchemaRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS)
        .setDnConnectionTimeoutMs(600000)
        .setPipeMemoryManagementEnabled(false)
        .setIsPipeEnableMemoryCheck(false)
        .setPipeAutoSplitFullEnabled(false);
    senderEnv.getConfig().getDataNodeConfig().setDataNodeMemoryProportion("3:3:1:1:3:0");
    receiverEnv
        .getConfig()
        .getCommonConfig()
        .setAutoCreateSchemaEnabled(false)
        .setDatanodeMemoryProportion("3:3:1:1:1:0")
        .setTimestampPrecision("ms")
        .setConfigNodeConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS)
        .setSchemaRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS)
        .setDataRegionConsensusProtocolClass(ConsensusFactory.IOT_CONSENSUS)
        .setSchemaReplicationFactor(3)
        .setDataReplicationFactor(2)
        .setDnConnectionTimeoutMs(600000)
        .setPipeMemoryManagementEnabled(false)
        .setIsPipeEnableMemoryCheck(false)
        .setPipeAutoSplitFullEnabled(false);
  }

  @Override
  protected CompletableFuture<Void> initializeClusters() {
    return CompletableFuture.allOf(
        CompletableFuture.runAsync(senderEnv::initClusterEnvironment),
        CompletableFuture.runAsync(() -> receiverEnv.initClusterEnvironment(3, 3)));
  }

  // Both thrift sinks must authenticate as the receiver user and replicate schema, rows and users.
  @Test
  public void testWithSyncAndAsyncSink() throws Exception {
    TestUtils.executeNonQueries(
        receiverEnv,
        Arrays.asList(
            "create user `thulab` 'IoTDB!Test2024'",
            "create role `admin`",
            "grant role `admin` to `thulab`",
            "grant WRITE, READ, SYSTEM, SECURITY on root.** to role `admin`"),
        null);

    testWithSink("iotdb-thrift-sync-sink", "sync");
    testWithSink("iotdb-thrift-async-sink", "async");
  }

  private void testWithSink(final String sink, final String suffix) throws Exception {
    final String sourceUser = "user_" + suffix;
    final String pipeName = "testPipe_" + suffix;
    final String device = "root.ln." + suffix + ".wt01";

    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);
    final String receiverIp = receiverDataNode.getIp();
    final int receiverPort = receiverDataNode.getPort();

    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "create user " + sourceUser + " 'IoTDB!Test2024'",
              "create timeseries " + device + ".temperature with datatype=INT64,encoding=PLAIN",
              "create timeseries " + device + ".status with datatype=BOOLEAN,encoding=PLAIN",
              "insert into "
                  + device
                  + "(time, temperature, status) values (1800000000000, 23, true)"),
          null);
      awaitUntilFlush(senderEnv);

      final Map<String, String> sourceAttributes = new HashMap<>();
      final Map<String, String> processorAttributes = new HashMap<>();
      final Map<String, String> sinkAttributes = new HashMap<>();

      sourceAttributes.put("source.inclusion", "all");
      sourceAttributes.put("user", SessionConfig.DEFAULT_USER);

      sinkAttributes.put("sink", sink);
      sinkAttributes.put("sink.ip", receiverIp);
      sinkAttributes.put("sink.port", Integer.toString(receiverPort));
      sinkAttributes.put("sink.username", "thulab");
      sinkAttributes.put("sink.password", "IoTDB!Test2024");

      final TSStatus status =
          client.createPipe(
              new TCreatePipeReq(pipeName, sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));

      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe(pipeName).getCode());

      assertUserEventuallyExists(sourceUser);
      final Set<String> expectedResSet = new HashSet<>();
      expectedResSet.add(
          device + ".temperature,null,root.ln,INT64,PLAIN,LZ4,null,null,null,null,BASE,");
      expectedResSet.add(
          device + ".status,null,root.ln,BOOLEAN,PLAIN,LZ4,null,null,null,null,BASE,");
      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "show timeseries " + device + ".**",
          "Timeseries,Alias,Database,DataType,Encoding,Compression,Tags,Attributes,Deadband,DeadbandParameters,ViewType,",
          expectedResSet);
      expectedResSet.clear();

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select * from " + device,
          "Time," + device + ".temperature," + device + ".status,",
          Collections.singleton("1800000000000,23,true,"));

      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.dropPipe(pipeName).getCode());
    }
  }

  private void assertUserEventuallyExists(final String username) {
    Awaitility.await()
        .atMost(1, TimeUnit.MINUTES)
        .pollInterval(1, TimeUnit.SECONDS)
        .untilAsserted(
            () -> {
              try (final Connection connection = receiverEnv.getConnection();
                  final Statement statement = connection.createStatement();
                  final ResultSet resultSet = statement.executeQuery("list user")) {
                boolean found = false;
                while (resultSet.next()) {
                  if (username.equals(resultSet.getString(ColumnHeaderConstant.USER))) {
                    found = true;
                    break;
                  }
                }
                Assert.assertTrue(found);
              }
            });
  }

  // A receiver user with read-only privileges must receive neither source users nor timeseries.
  @Test
  public void testNoPermission() throws Exception {
    TestUtils.executeNonQueries(
        receiverEnv,
        Arrays.asList(
            "create user `thulab` 'IoTDB!Test2024'",
            "create role `admin`",
            "grant role `admin` to `thulab`",
            "grant READ on root.ln.** to role `admin`"),
        null);

    // User IDs keep increasing after users are dropped in a reused cluster. Verify the initial
    // names, then retain their actual IDs to detect any unauthorized user replication.
    final Set<String> expectedUserRows = new HashSet<>();
    final Set<String> expectedUserNames = new HashSet<>();
    try (final Connection connection = receiverEnv.getConnection();
        final Statement statement = connection.createStatement();
        final ResultSet result = statement.executeQuery("list user")) {
      while (result.next()) {
        final String username = result.getString("User");
        expectedUserNames.add(username);
        expectedUserRows.add(result.getString("UserId") + "," + username + ",");
      }
    }
    Assert.assertEquals(
        new HashSet<>(Arrays.asList(SessionConfig.DEFAULT_USER, "thulab")), expectedUserNames);

    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);
    final String receiverIp = receiverDataNode.getIp();
    final int receiverPort = receiverDataNode.getPort();

    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "create user someUser 'IoTDB!Test2024'",
              "create timeseries root.noPermission.wf02.wt01.status with datatype=BOOLEAN,encoding=PLAIN"),
          null);

      final Map<String, String> sourceAttributes = new HashMap<>();
      final Map<String, String> processorAttributes = new HashMap<>();
      final Map<String, String> sinkAttributes = new HashMap<>();

      sourceAttributes.put("source.inclusion", "all");
      sourceAttributes.put("user", SessionConfig.DEFAULT_USER);

      sinkAttributes.put("sink", "iotdb-thrift-async-sink");
      sinkAttributes.put("sink.ip", receiverIp);
      sinkAttributes.put("sink.port", Integer.toString(receiverPort));
      sinkAttributes.put("sink.username", "thulab");
      sinkAttributes.put("sink.password", "IoTDB!Test2024");

      final TSStatus status =
          client.createPipe(
              new TCreatePipeReq("testPipe", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));

      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe("testPipe").getCode());

      TestUtils.assertDataAlwaysOnEnv(
          receiverEnv,
          "show timeseries",
          "Timeseries,Alias,Database,DataType,Encoding,Compression,Tags,Attributes,Deadband,DeadbandParameters,ViewType,",
          Collections.emptySet());
      TestUtils.assertDataAlwaysOnEnv(
          receiverEnv,
          "list user",
          ColumnHeaderConstant.USER_ID + "," + ColumnHeaderConstant.USER + ",",
          expectedUserRows);
    }
  }

  // Granting source READ must unblock aligned rows; the two-stage processor uses that source user.
  @Test
  public void testSourcePermissionForDataAndTwoStageProcessor() throws Exception {
    try (final Connection connection = senderEnv.getConnection();
        final Statement statement = connection.createStatement()) {
      TestUtils.executeNonQuery(senderEnv, "create user `thulab` 'passwD@123456'", connection);
      TestUtils.executeNonQueries(
          senderEnv, Collections.singletonList("grant READ on root.** to user thulab"));

      statement.execute(
          String.format(
              "create pipe a2b"
                  + " with source ("
                  + "'user'='thulab'"
                  + ", 'password'='passwD@123456')"
                  + " with sink ("
                  + "'node-urls'='%s')",
              receiverEnv.getDataNodeWrapperList().get(0).getIpAndPortString()));

      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "create aligned timeSeries root.vehicle.plane(temperature DOUBLE, pressure INT32)"));
      TestUtils.executeNonQueries(
          receiverEnv,
          Arrays.asList(
              "create aligned timeSeries root.vehicle.plane(temperature DOUBLE, pressure INT32)"));

      TestUtils.executeNonQueries(senderEnv, Collections.singletonList("start pipe a2b"));

      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "insert into root.vehicle.plane(temperature, pressure) values (36.5, 1103)"));

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(pressure) from root.vehicle.plane",
          "count(root.vehicle.plane.pressure),",
          Collections.singleton("1,"));
    }

    testCountPointProcessorUsesSourceCredentials();
  }

  private void testCountPointProcessorUsesSourceCredentials() throws Exception {
    final String sourceDevice = "root.twostage_source.d1";
    final String processorOutputSeries = "root.twostage_source.result.point_count";
    // The processor uses the configured output series as the tablet device and its measurement
    // node as the tablet measurement.
    final String outputDevice = processorOutputSeries;
    final String outputSeries = outputDevice + ".point_count";

    TestUtils.executeNonQueries(
        senderEnv,
        Arrays.asList(
            "CREATE DATABASE root.twostage_source",
            "CREATE TIMESERIES " + sourceDevice + ".s1 WITH DATATYPE=INT32,ENCODING=RLE"),
        null);
    TestUtils.executeNonQueries(
        receiverEnv,
        Arrays.asList(
            "CREATE DATABASE root.twostage_source",
            "CREATE TIMESERIES " + outputSeries + " WITH DATATYPE=INT64,ENCODING=RLE",
            "INSERT INTO " + outputDevice + "(time,point_count) VALUES (0,0)"),
        null);

    final Map<String, String> sourceAttributes = new HashMap<>();
    sourceAttributes.put("source.path", sourceDevice + ".s1");
    sourceAttributes.put("source.watermark.interval-ms", "500");
    sourceAttributes.put("user", "thulab");
    sourceAttributes.put("password", "passwD@123456");

    final Map<String, String> processorAttributes = new HashMap<>();
    processorAttributes.put("processor", "count-point-processor");
    processorAttributes.put("processor.output.series", processorOutputSeries);

    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);
    final Map<String, String> sinkAttributes = new HashMap<>();
    sinkAttributes.put("sink", "iotdb-thrift-sink");
    sinkAttributes.put("sink.batch.enable", "false");
    sinkAttributes.put("sink.ip", receiverDataNode.getIp());
    sinkAttributes.put("sink.port", Integer.toString(receiverDataNode.getPort()));
    sinkAttributes.put("sink.user", SessionConfig.DEFAULT_USER);
    sinkAttributes.put("sink.password", SessionConfig.DEFAULT_PASSWORD);

    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      final TSStatus createStatus =
          client.createPipe(
              new TCreatePipeReq("countPointPipe", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), createStatus.getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client.startPipe("countPointPipe").getCode());
    }

    TestUtils.executeNonQueries(
        senderEnv,
        Collections.singletonList(
            "INSERT INTO " + sourceDevice + "(time,s1) VALUES (1,1),(2,2),(3,3)"),
        null);

    TestUtils.assertDataEventuallyOnEnv(
        receiverEnv,
        "SELECT MAX_VALUE(point_count) FROM " + outputDevice,
        "MAX_VALUE(" + outputSeries + "),",
        Collections.singleton("3,"));
  }

  // Missing/wrong source credentials fail; schema and rows stay filtered until grants permit them.
  @Test
  public void testSourcePermission() {
    TestUtils.executeNonQuery(senderEnv, "create user `thulab` 'passwD@123456'", null);

    // Shall fail if username is specified without password
    try (final Connection connection = senderEnv.getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute(
          String.format(
              "create pipe a2b"
                  + " with source ("
                  + "'user'='thulab')"
                  + " with sink ("
                  + "'node-urls'='%s')",
              receiverEnv.getDataNodeWrapperList().get(0).getIpAndPortString()));
      fail("When the 'user' or 'username' is specified, password must be specified too.");
    } catch (final SQLException e) {
      Assert.assertEquals(
          "701: Failed to create pipe a2b, in iotdb-source, password must be set when the username is specified.",
          e.getMessage());
    }

    // Shall fail if password is wrong
    try (final Connection connection = senderEnv.getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute(
          String.format(
              "create pipe a2b"
                  + " with source ("
                  + "'user'='thulab'"
                  + ", 'password'='hack')"
                  + " with sink ("
                  + "'node-urls'='%s')",
              receiverEnv.getDataNodeWrapperList().get(0).getIpAndPortString()));
      fail("Shall fail if password is wrong.");
    } catch (final SQLException e) {
      Assert.assertEquals("801: Failed to check password for pipe a2b.", e.getMessage());
    }

    // Use current session, user is root
    try (final Connection connection = senderEnv.getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute(
          String.format(
              "create pipe a2b"
                  + " with source ("
                  + "'inclusion'='all')"
                  + " with sink ("
                  + "'node-urls'='%s')",
              receiverEnv.getDataNodeWrapperList().get(0).getIpAndPortString()));
    } catch (final SQLException e) {
      e.printStackTrace();
      fail("Create pipe without user shall succeed if use the current session");
    }

    // Alter to another user, shall fail because of lack of password
    try (final Connection connection = senderEnv.getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute("alter pipe a2b modify source ('username'='thulab')");
      fail("Alter pipe shall fail if only user is specified");
    } catch (final SQLException e) {
      Assert.assertEquals(
          "1107: Failed to alter pipe a2b, in iotdb-source, password must be set when the username is specified.",
          e.getMessage());
    }

    // Successfully alter
    try (final Connection connection = senderEnv.getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute(
          "alter pipe a2b modify source ('username'='thulab', 'password'='passwD@123456')");
    } catch (final SQLException e) {
      e.printStackTrace();
      fail("Alter pipe shall not fail if user and password are specified");
    }

    TestUtils.executeNonQuery(senderEnv, "create database root.test");

    // root.test / root.db shall not be transferred
    TestUtils.assertDataAlwaysOnEnv(
        receiverEnv, "count databases", "count,", Collections.singleton("0,"));

    // Test snapshot filter
    TestUtils.executeNonQueries(
        senderEnv,
        Arrays.asList(
            "create database root.db", "create timeSeries root.db.device.measurement int32"),
        null);

    // Write some aligned historical data
    TestUtils.executeNonQueries(
        senderEnv,
        Arrays.asList(
            "create aligned timeSeries root.vehicle.plane(temperature DOUBLE, pressure INT32)",
            "insert into root.vehicle.plane(temperature, pressure) values (36.5, 1103)"));

    // Transfer snapshot
    try (final Connection connection = senderEnv.getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute("drop pipe a2b");
      statement.execute(
          String.format(
              "create pipe a2b"
                  + " with source ("
                  + "'inclusion'='all', "
                  + "'username'='thulab', "
                  + "'password'='passwD@123456')"
                  + " with sink ("
                  + "'node-urls'='%s')",
              receiverEnv.getDataNodeWrapperList().get(0).getIpAndPortString()));
    } catch (final SQLException e) {
      e.printStackTrace();
      fail("Shall not fail if user and password are specified");
    }

    TestUtils.executeNonQuery(receiverEnv, "create database root.db");

    // root.db.device.measurement shall not be transferred
    TestUtils.assertDataAlwaysOnEnv(
        receiverEnv,
        "count timeSeries root.db.**",
        "count(timeseries),",
        Collections.singleton("0,"));

    // GRANT privileges ON prefixPath (COMMA prefixPath)* TO USER userName=usernameWithRoot
    // (grantOpt)?
    // Grant some privilege
    TestUtils.executeNonQuery(senderEnv, "grant SYSTEM on root.** to user thulab");

    TestUtils.executeNonQuery(senderEnv, "create database root.test1");

    // Shall be transferred
    // The root.test may or may not be transferred due to delayed start of the config source
    TestUtils.assertDataEventuallyOnEnv(
        receiverEnv, "count databases root.test1", "count,", Collections.singleton("1,"));

    // Write some data
    TestUtils.executeNonQueries(
        senderEnv,
        Arrays.asList(
            "create timeSeries root.vehicle.car.temperature DOUBLE",
            "insert into root.vehicle.car(temperature) values (36.5)"));

    // Exception, skip
    TestUtils.assertDataAlwaysOnEnv(
        receiverEnv, "count timeSeries", "count(timeseries),", Collections.singleton("0,"));

    // Provide time series
    TestUtils.executeNonQuery(receiverEnv, "create timeSeries root.vehicle.car.temperature DOUBLE");

    // Exception, skip
    TestUtils.assertDataAlwaysOnEnv(
        receiverEnv,
        "select count(temperature) from root.vehicle.car",
        "count(root.vehicle.car.temperature),",
        Collections.singleton("0,"));

    // Without the series schema, the query has only a Time column and no rows.
    TestUtils.assertDataAlwaysOnEnv(
        receiverEnv,
        "select count(temperature) from root.vehicle.plane",
        "Time,",
        Collections.emptySet());

    // Alter pipe, throw exception if no privileges
    try (final Connection connection = senderEnv.getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute("alter pipe a2b modify source ('skipif'='')");
    } catch (final SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }

    // Write some data
    TestUtils.executeNonQueries(
        senderEnv,
        Arrays.asList(
            "create timeSeries root.vehicle.car.pressure DOUBLE",
            "insert into root.vehicle.car(pressure) values (36.5)"));

    // Exception, block here
    TestUtils.assertDataAlwaysOnEnv(
        receiverEnv,
        "select count(pressure) from root.vehicle.car",
        "Time,",
        Collections.emptySet());

    // Grant SELECT privilege
    TestUtils.executeNonQueries(
        senderEnv, Arrays.asList("grant READ on root.** to user thulab", "start pipe a2b"));

    // Will finally pass
    TestUtils.assertDataEventuallyOnEnv(
        receiverEnv,
        "select count(pressure) from root.vehicle.car",
        "count(root.vehicle.car.pressure),",
        Collections.singleton("1,"));

    // The shared-cluster teardown drops databases after this test. Wait for the other schema events
    // from this pipe too, so cleanup cannot race with their receiver-side SchemaRegion creation.
    TestUtils.assertDataEventuallyOnEnv(
        receiverEnv,
        "count timeSeries root.db.**",
        "count(timeseries),",
        Collections.singleton("1,"));
    TestUtils.assertDataEventuallyOnEnv(
        receiverEnv,
        "count timeSeries root.vehicle.**",
        "count(timeseries),",
        Collections.singleton("4,"));

    // test showing pipe
    // Create another pipe, user is root
    try (final Connection connection = senderEnv.getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute(
          String.format(
              "create pipe a2c"
                  + " with source ("
                  + "'inclusion'='all',"
                  + "'capture.tree'='true',"
                  + "'capture.table'='true')"
                  + " with sink ("
                  + "'node-urls'='%s')",
              receiverEnv.getDataNodeWrapperList().get(0).getIpAndPortString()));
    } catch (final SQLException e) {
      e.printStackTrace();
      fail("Create pipe without user shall succeed if use the current session");
    }

    TestUtils.executeNonQuery(senderEnv, "revoke SYSTEM on root.** from user thulab");

    // A user shall only see its own pipe
    try (final Connection connection = senderEnv.getConnection("thulab", "passwD@123456");
        final Statement statement = connection.createStatement()) {
      // Will not throw any exception
      final ResultSet resultSet = statement.executeQuery("show pipes");
      Assert.assertTrue(resultSet.next());
      Assert.assertFalse(resultSet.next());
    } catch (Exception e) {
      fail(e.getMessage());
    }
  }

  // Wrong passwords fail creation. After each sender restart, correcting the source password
  // or restoring the user's password must resume replication of all three rows.
  @Test
  public void testIllegalPassword() throws Exception {
    TestUtils.executeNonQueries(
        senderEnv,
        Arrays.asList(
            "create user `thulab` 'ST@ongpasswd123456'",
            "create role `admin`",
            "grant role `admin` to `thulab`",
            "grant WRITE, READ, SYSTEM, SECURITY on root.** to role `admin`"),
        null);

    TestUtils.executeNonQuery(
        senderEnv,
        "create aligned timeSeries root.vehicle.plane(temperature DOUBLE, pressure INT32)");
    TestUtils.executeNonQuery(
        receiverEnv,
        "create aligned timeSeries root.vehicle.plane(temperature DOUBLE, pressure INT32)");

    try (final Connection connection = senderEnv.getConnection();
        final Statement statement = connection.createStatement()) {
      try {
        statement.execute(
            String.format(
                "create pipe a2b"
                    + " with source ("
                    + "'user'='thulab'"
                    + ", 'password'='passwd')"
                    + " with sink ("
                    + "'node-urls'='%s')",
                receiverEnv.getDataNodeWrapperList().get(0).getIpAndPortString()));
        fail();
      } catch (final Exception e) {
        Assert.assertEquals("801: Failed to check password for pipe a2b.", e.getMessage());
      }

      try {
        statement.execute(
            "create pipe a2b ('sink'='write-back-sink', 'user'='thulab', 'password'='passwd')");
        fail();
      } catch (final Exception e) {
        Assert.assertEquals("801: Failed to check password for pipe a2b.", e.getMessage());
      }

      statement.execute(
          String.format(
              "create pipe a2b"
                  + " with source ("
                  + "'user'='thulab'"
                  + ", 'password'='ST@ongpasswd123456')"
                  + " with sink ("
                  + "'node-urls'='%s')",
              receiverEnv.getDataNodeWrapperList().get(0).getIpAndPortString()));

      TestUtils.executeNonQuery(
          senderEnv, "insert into root.vehicle.plane(temperature, pressure) values (36.5, 1103)");

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(pressure) from root.vehicle.plane",
          "count(root.vehicle.plane.pressure),",
          Collections.singleton("1,"));

      statement.execute("alter user thulab set password 'newST@ongPassword1'");
    }

    // Close clients before restarting so the shared cluster does not retain stale connections.
    // Restart failures must fail the test, otherwise recovery coverage would silently be skipped.
    TestUtils.restartCluster(senderEnv);

    try (final Connection connection = senderEnv.getConnection();
        final Statement statement = connection.createStatement()) {
      TestUtils.executeNonQuery(
          senderEnv, "insert into root.vehicle.plane(temperature, pressure) values (36.5, 1103)");

      TestUtils.assertDataAlwaysOnEnv(
          receiverEnv,
          "select count(pressure) from root.vehicle.plane",
          "count(root.vehicle.plane.pressure),",
          Collections.singleton("1,"));

      // After restart, the pipe keeps retrying with the stale password and may trigger login lock.
      statement.execute("alter user thulab account unlock");

      try {
        statement.execute("alter pipe a2b modify source ('password'='fake')");
        fail();
      } catch (final SQLException e) {
        Assert.assertEquals("801: Failed to check password for pipe a2b.", e.getMessage());
      }

      statement.execute("alter user thulab account unlock");
      statement.execute("alter pipe a2b modify source ('password'='newST@ongPassword1')");

      // Test empty alter
      statement.execute("alter pipe a2b");

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(pressure) from root.vehicle.plane",
          "count(root.vehicle.plane.pressure),",
          Collections.singleton("2,"));

      statement.execute("alter user thulab set password 'anotherST@ongPassword1'");
    }

    TestUtils.restartCluster(senderEnv);

    try (final Connection connection = senderEnv.getConnection();
        final Statement statement = connection.createStatement()) {
      TestUtils.executeNonQuery(
          senderEnv, "insert into root.vehicle.plane(temperature, pressure) values (36.5, 1103)");
      statement.execute("alter user thulab account unlock");
      statement.execute("alter user thulab set password 'newST@ongPassword1'");
      statement.execute("alter pipe a2b");

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(pressure) from root.vehicle.plane",
          "count(root.vehicle.plane.pressure),",
          Collections.singleton("3,"));
    }
  }
}
