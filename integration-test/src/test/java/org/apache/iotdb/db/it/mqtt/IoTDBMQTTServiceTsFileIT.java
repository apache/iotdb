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

package org.apache.iotdb.db.it.mqtt;

import org.apache.iotdb.commons.auth.entity.PrivilegeType;
import org.apache.iotdb.isession.ISession;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.service.rpc.thrift.TSConnectionType;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.record.datapoint.DoubleDataPoint;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.awaitility.Awaitility;
import org.fusesource.mqtt.client.BlockingConnection;
import org.fusesource.mqtt.client.MQTT;
import org.fusesource.mqtt.client.QoS;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.apache.iotdb.db.it.utils.TestUtils.createUser;
import static org.apache.iotdb.db.it.utils.TestUtils.grantUserSeriesPrivilege;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * Integration tests for the TsFile topic of the MQTT service: complete TsFiles published on {@code
 * mqtt_tsfile_topic_prefix} are handed to active loading and loaded as the publishing user, while
 * other topics still go to the JSON formatter.
 */
@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class})
public class IoTDBMQTTServiceTsFileIT {

  private static final String USER = System.getProperty("RemoteUser", SessionConfig.DEFAULT_USER);
  private static final String PASSWORD =
      System.getProperty("RemotePassword", SessionConfig.DEFAULT_PASSWORD);
  private static final String NO_PRIVILEGE_USER = "tsfnoperm";
  private static final String NO_PRIVILEGE_PASSWORD = "test123123456";
  private static final String WRITE_USER = "tsfwriter";
  private static final String WRITE_PASSWORD = "test123123456";

  @BeforeClass
  public static void beforeClass() throws Exception {
    BaseEnv baseEnv = EnvFactory.getEnv();
    baseEnv.getConfig().getCommonConfig().setEnforceStrongPassword(false);
    baseEnv.getConfig().getDataNodeConfig().setEnableMQTTService(true);
    baseEnv.getConfig().getDataNodeConfig().setMqttPayloadFormatter("json");
    baseEnv.getConfig().getDataNodeConfig().setMqttTsFileTopicPrefix("tsfile");
    baseEnv.getConfig().getDataNodeConfig().setMqttHandlerPoolSize(1);
    baseEnv.getConfig().getDataNodeConfig().setLoadActiveListeningCheckIntervalSeconds(1);
    baseEnv.initClusterEnvironment();
    createUser(NO_PRIVILEGE_USER, NO_PRIVILEGE_PASSWORD);
    createUser(WRITE_USER, WRITE_PASSWORD);
    // Loading creates the time series of the file, so the user needs WRITE_SCHEMA besides
    // WRITE_DATA.
    for (String path : new String[] {"root.plcw.**", "root.plcx.**"}) {
      grantUserSeriesPrivilege(WRITE_USER, PrivilegeType.WRITE_DATA, path);
      grantUserSeriesPrivilege(WRITE_USER, PrivilegeType.WRITE_SCHEMA, path);
    }
  }

  @AfterClass
  public static void afterClass() {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  /** A TsFile on the TsFile topic is loaded and returns exactly its three samples. */
  @Test
  public void tsFileMessageIsLoaded() throws Exception {
    BlockingConnection connection = connect(USER, PASSWORD);
    try {
      connection.publish(
          "tsfile/root.plc.it1/k", singleSeriesTsFile("root.plc.it1"), QoS.AT_LEAST_ONCE, false);
      awaitRows("root.plc.it1", 3);
      assertSamples("root.plc.it1");
    } finally {
      connection.disconnect();
    }
  }

  /** The same message delivered twice (QoS 1 redelivery) leaves the data unchanged. */
  @Test
  public void duplicateMessageLeavesDataUnchanged() throws Exception {
    BlockingConnection connection = connect(USER, PASSWORD);
    try {
      long failedBefore = countTsFiles("ext/load/failed");
      byte[] payload = singleSeriesTsFile("root.plc.it2", 0, 3);
      // The first delivery is loaded on its own: its three samples become visible.
      connection.publish("tsfile/root.plc.it2/k", payload, QoS.AT_LEAST_ONCE, false);
      awaitRows("root.plc.it2", 3);
      assertSamples("root.plc.it2", 3);
      // The duplicate, then a marker with only the fourth sample, handed over after the duplicate
      // (one handler thread). Once the marker is loaded, the pending directory is empty and
      // nothing failed, the duplicate left the three samples unchanged.
      connection.publish("tsfile/root.plc.it2/k", payload, QoS.AT_LEAST_ONCE, false);
      connection.publish(
          "tsfile/root.plc.it2/k",
          singleSeriesTsFile("root.plc.it2", 3, 1),
          QoS.AT_LEAST_ONCE,
          false);
      awaitRows("root.plc.it2", 4);
      awaitNoTsFiles("ext/load/pending");
      assertEquals(failedBefore, countTsFiles("ext/load/failed"));
      assertSamples("root.plc.it2", 4);
    } finally {
      connection.disconnect();
    }
  }

  /** A user with WRITE_DATA and WRITE_SCHEMA on an existing database loads into it. */
  @Test
  public void writeDataUserLoadsIntoExistingDatabase() throws Exception {
    try (ISession session = EnvFactory.getEnv().getSessionConnection()) {
      session.executeNonQueryStatement("create database root.plcw");
    }
    BlockingConnection connection = connect(WRITE_USER, WRITE_PASSWORD);
    try {
      connection.publish(
          "tsfile/root.plcw.it6/k", singleSeriesTsFile("root.plcw.it6"), QoS.AT_LEAST_ONCE, false);
      awaitRows("root.plcw.it6", 3);
      assertSamples("root.plcw.it6");
    } finally {
      connection.disconnect();
    }
  }

  /**
   * A user with WRITE_DATA and WRITE_SCHEMA but no privilege to create databases cannot load into a
   * missing database: nothing is loaded and the file ends in the fail directory (the database must
   * exist, or the user needs the privilege to create it).
   */
  @Test
  public void writeDataUserCannotCreateMissingDatabase() throws Exception {
    long failedBefore = countTsFiles("ext/load/failed");
    BlockingConnection connection = connect(WRITE_USER, WRITE_PASSWORD);
    try {
      connection.publish(
          "tsfile/root.plcx.it7/k", singleSeriesTsFile("root.plcx.it7"), QoS.AT_LEAST_ONCE, false);
      Awaitility.await()
          .atMost(2, TimeUnit.MINUTES)
          .pollInterval(200, TimeUnit.MILLISECONDS)
          .until(() -> countTsFiles("ext/load/failed") > failedBefore);
    } finally {
      connection.disconnect();
    }
    try (ISession session = EnvFactory.getEnv().getSessionConnection();
        SessionDataSet dataSet = session.executeQueryStatement("count timeseries root.plcx.**")) {
      assertEquals(0L, dataSet.next().getFields().get(0).getLongV());
    }
  }

  /** A user without write privilege loads nothing; the file ends in the fail directory. */
  @Test
  public void userWithoutPrivilegeLoadsNothing() throws Exception {
    long failedBefore = countTsFiles("ext/load/failed");
    BlockingConnection connection = connect(NO_PRIVILEGE_USER, NO_PRIVILEGE_PASSWORD);
    try {
      connection.publish(
          "tsfile/root.plc.it3/k", singleSeriesTsFile("root.plc.it3"), QoS.AT_LEAST_ONCE, false);
      Awaitility.await()
          .atMost(2, TimeUnit.MINUTES)
          .pollInterval(200, TimeUnit.MILLISECONDS)
          .until(() -> countTsFiles("ext/load/failed") > failedBefore);
      awaitNoTsFiles("ext/load/pending");
    } finally {
      connection.disconnect();
    }
    try (ISession session = EnvFactory.getEnv().getSessionConnection();
        SessionDataSet dataSet =
            session.executeQueryStatement("count timeseries root.plc.it3.**")) {
      assertEquals(0L, dataSet.next().getFields().get(0).getLongV());
    }
  }

  /** With the prefix set, a JSON message on another topic is still inserted. */
  @Test
  public void jsonStillWorksBesideTsFilePrefix() throws Exception {
    BlockingConnection connection = connect(USER, PASSWORD);
    try {
      String payload =
          "{\"device\":\"root.sg.it4\",\"timestamp\":1,\"measurements\":[\"s1\"],\"values\":[1.5]}";
      connection.publish(
          "json/x", payload.getBytes(StandardCharsets.UTF_8), QoS.AT_LEAST_ONCE, false);
      Awaitility.await()
          .atMost(2, TimeUnit.MINUTES)
          .pollInterval(200, TimeUnit.MILLISECONDS)
          .until(() -> rowCount("select s1 from root.sg.it4") == 1);
    } finally {
      connection.disconnect();
    }
  }

  /** Garbage on the TsFile topic is dropped and the connection stays usable. */
  @Test
  public void garbageOnTsFileTopicIsDropped() throws Exception {
    BlockingConnection connection = connect(USER, PASSWORD);
    try {
      connection.publish(
          "tsfile/x", "not a tsfile".getBytes(StandardCharsets.UTF_8), QoS.AT_LEAST_ONCE, false);
      connection.publish(
          "tsfile/root.plc.it5/k", singleSeriesTsFile("root.plc.it5"), QoS.AT_LEAST_ONCE, false);
      awaitRows("root.plc.it5", 3);
      assertSamples("root.plc.it5");
    } finally {
      connection.disconnect();
    }
  }

  // --- helpers ---

  private static BlockingConnection connect(String user, String password) throws Exception {
    DataNodeWrapper dataNode = EnvFactory.getEnv().getDataNodeWrapper(0);
    MQTT mqtt = new MQTT();
    mqtt.setHost(System.getProperty("RemoteIp", dataNode.getIp()), dataNode.getMqttPort());
    mqtt.setUserName(user);
    mqtt.setPassword(password);
    mqtt.setConnectAttemptsMax(3);
    mqtt.setReconnectDelay(1000);
    String clientId = "tsf-" + UUID.randomUUID().toString().substring(0, 16);
    mqtt.setClientId(clientId);
    BlockingConnection connection = mqtt.blockingConnection();
    connection.connect();
    // CONNACK can arrive before the CONNECT interceptor registers the IoTDB session.
    try (ISession session =
        EnvFactory.getEnv().getSessionConnection(List.of(dataNode.getIpAndPortString()))) {
      Awaitility.await()
          .atMost(1, TimeUnit.MINUTES)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(
              () ->
                  session.fetchAllConnections().getConnectionInfoList().stream()
                      .anyMatch(
                          info ->
                              info.getType() == TSConnectionType.MQTT_BASED
                                  && clientId.equals(info.getConnectionId())));
    }
    return connection;
  }

  /** One device, one DOUBLE measurement k, three samples: the shape a PLC writer produces. */
  private static byte[] singleSeriesTsFile(String device) throws Exception {
    return singleSeriesTsFile(device, 0, 3);
  }

  /**
   * {@code samples} samples starting with sample {@code first}; sample i is at 1000 + 100 * i with
   * value i + 1.0.
   */
  private static byte[] singleSeriesTsFile(String device, int first, int samples) throws Exception {
    File file = Files.createTempFile("mqtt-tsfile-it", ".tsfile").toFile();
    Files.delete(file.toPath());
    try {
      try (TsFileWriter writer = new TsFileWriter(file)) {
        writer.registerTimeseries(
            device, new MeasurementSchema("k", TSDataType.DOUBLE, TSEncoding.GORILLA));
        for (int i = first; i < first + samples; i++) {
          TSRecord record = new TSRecord(device, 1000L + 100L * i);
          record.addTuple(new DoubleDataPoint("k", i + 1.0));
          writer.writeRecord(record);
        }
      }
      return Files.readAllBytes(file.toPath());
    } finally {
      Files.deleteIfExists(file.toPath());
    }
  }

  private static void awaitRows(String device, int rows) {
    Awaitility.await()
        .atMost(2, TimeUnit.MINUTES)
        .pollInterval(200, TimeUnit.MILLISECONDS)
        .ignoreExceptions()
        .until(() -> rowCount("select k from " + device) == rows);
  }

  private static int rowCount(String sql) throws Exception {
    try (ISession session = EnvFactory.getEnv().getSessionConnection();
        SessionDataSet dataSet = session.executeQueryStatement(sql)) {
      int count = 0;
      while (dataSet.hasNext()) {
        dataSet.next();
        count++;
      }
      return count;
    }
  }

  private static void assertSamples(String device) throws Exception {
    assertSamples(device, 3);
  }

  private static void assertSamples(String device, int samples) throws Exception {
    try (ISession session = EnvFactory.getEnv().getSessionConnection();
        SessionDataSet dataSet = session.executeQueryStatement("select k from " + device)) {
      List<RowRecord> rows = new ArrayList<>();
      while (dataSet.hasNext()) {
        rows.add(dataSet.next());
      }
      assertEquals(samples, rows.size());
      for (int i = 0; i < samples; i++) {
        assertEquals(1000L + 100L * i, rows.get(i).getTimestamp());
        assertEquals(i + 1.0, rows.get(i).getFields().get(0).getDoubleV(), 0.0);
      }
      assertFalse(dataSet.hasNext());
    }
  }

  private static void awaitNoTsFiles(String relativeDir) {
    Awaitility.await()
        .atMost(2, TimeUnit.MINUTES)
        .pollInterval(200, TimeUnit.MILLISECONDS)
        .until(() -> countTsFiles(relativeDir) == 0);
  }

  private static long countTsFiles(String relativeDir) throws Exception {
    File dir = new File(EnvFactory.getEnv().getDataNodeWrapper(0).getNodePath(), relativeDir);
    if (!dir.exists()) {
      return 0;
    }
    try (Stream<Path> files = Files.walk(dir.toPath())) {
      return files.filter(p -> p.toString().endsWith(".tsfile")).count();
    }
  }
}
