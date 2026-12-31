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

import org.apache.iotdb.isession.ISession;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.ClusterIT;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.service.rpc.thrift.TSConnectionInfo;
import org.apache.iotdb.service.rpc.thrift.TSConnectionType;

import org.apache.tsfile.read.common.Field;
import org.apache.tsfile.read.common.RowRecord;
import org.awaitility.Awaitility;
import org.fusesource.mqtt.client.BlockingConnection;
import org.fusesource.mqtt.client.MQTT;
import org.fusesource.mqtt.client.QoS;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Integration tests for MQTT service with JSON payload formatter. JSON formatter supports tree
 * model data insertion.
 *
 * <p>Each test owns distinct device paths and only queries those paths. Retain data until class
 * cleanup to avoid racing asynchronous MQTT writes with database deletion between methods.
 */
@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class, ClusterIT.class})
public class IoTDBMQTTServiceJsonIT {

  private BlockingConnection connection;
  private static final String USER = System.getProperty("RemoteUser", SessionConfig.DEFAULT_USER);
  private static final String PASSWORD =
      System.getProperty("RemotePassword", SessionConfig.DEFAULT_PASSWORD);
  public static final String FORMATTER = "json";

  @BeforeClass
  public static void beforeClass() throws Exception {
    BaseEnv baseEnv = EnvFactory.getEnv();
    baseEnv.getConfig().getDataNodeConfig().setEnableMQTTService(true);
    baseEnv.getConfig().getDataNodeConfig().setMqttPayloadFormatter(FORMATTER);
    baseEnv.initClusterEnvironment();
  }

  @AfterClass
  public static void afterClass() {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Before
  public void setUp() throws Exception {
    // A delayed disconnect must not remove the next test's broker session. Keep IDs within the
    // 23-character MQTT 3.1 limit.
    connection = createMqtt(newClientId(), USER, PASSWORD).blockingConnection();
    connection.connect();
  }

  private MQTT createMqtt(String clientId, String user, String password) throws Exception {
    DataNodeWrapper dataNodeWrapper = EnvFactory.getEnv().getDataNodeWrapper(0);
    MQTT mqtt = new MQTT();
    mqtt.setHost(
        System.getProperty("RemoteIp", dataNodeWrapper.getIp()), dataNodeWrapper.getMqttPort());
    mqtt.setUserName(user);
    mqtt.setPassword(password);
    mqtt.setConnectAttemptsMax(3);
    mqtt.setReconnectDelay(1000);
    mqtt.setClientId(clientId);
    return mqtt;
  }

  private static String newClientId() {
    return "client-" + UUID.randomUUID().toString().substring(0, 16);
  }

  private static byte[] createMqtt5ConnectWithInvalidWill(
      String clientId, String username, String password) {
    ByteArrayOutputStream body = new ByteArrayOutputStream();
    writeUtf8(body, "MQTT");
    body.write(5);
    body.write(0xC6); // Clean start, Will, username, and password.
    body.write(0);
    body.write(60);
    body.write(0); // No CONNECT properties.

    writeUtf8(body, clientId);
    body.write(2); // Will properties length.
    body.write(1); // Payload Format Indicator.
    body.write(1); // UTF-8 payload.
    writeUtf8(body, "will/test");
    body.write(0);
    body.write(1);
    body.write(0xFF); // Invalid UTF-8 for the declared payload format.
    writeUtf8(body, username);
    writeBinary(body, password.getBytes(StandardCharsets.UTF_8));

    byte[] variableHeaderAndPayload = body.toByteArray();
    ByteArrayOutputStream packet = new ByteArrayOutputStream();
    packet.write(0x10); // CONNECT packet.
    writeVariableByteInteger(packet, variableHeaderAndPayload.length);
    packet.writeBytes(variableHeaderAndPayload);
    return packet.toByteArray();
  }

  private static void writeUtf8(ByteArrayOutputStream output, String value) {
    writeBinary(output, value.getBytes(StandardCharsets.UTF_8));
  }

  private static void writeBinary(ByteArrayOutputStream output, byte[] value) {
    output.write((value.length >>> 8) & 0xFF);
    output.write(value.length & 0xFF);
    output.writeBytes(value);
  }

  private static void writeVariableByteInteger(ByteArrayOutputStream output, int value) {
    do {
      int digit = value % 128;
      value /= 128;
      if (value > 0) {
        digit |= 0x80;
      }
      output.write(digit);
    } while (value > 0);
  }

  private static int readVariableByteInteger(InputStream input) throws Exception {
    int value = 0;
    int multiplier = 1;
    int digit;
    do {
      digit = input.read();
      if (digit < 0) {
        throw new IllegalStateException("MQTT packet ended before its remaining length was read");
      }
      value += (digit & 0x7F) * multiplier;
      multiplier *= 128;
    } while ((digit & 0x80) != 0);
    return value;
  }

  private static ISession openSessionOnMqttNode() throws Exception {
    DataNodeWrapper dataNodeWrapper = EnvFactory.getEnv().getDataNodeWrapper(0);
    return EnvFactory.getEnv().getSessionConnection(List.of(dataNodeWrapper.getIpAndPortString()));
  }

  private static TSConnectionInfo findMqttConnection(ISession session, String clientId)
      throws Exception {
    return findMqttConnection(session, clientId, null);
  }

  private static TSConnectionInfo findMqttConnection(ISession session, String clientId, String user)
      throws Exception {
    for (TSConnectionInfo info : session.fetchAllConnections().getConnectionInfoList()) {
      if (info.getType() == TSConnectionType.MQTT_BASED
          && clientId.equals(info.getConnectionId())
          && (user == null || user.equals(info.getUserName()))) {
        return info;
      }
    }
    return null;
  }

  private static int countMqttConnections(ISession session, String clientId) throws Exception {
    int count = 0;
    for (TSConnectionInfo info : session.fetchAllConnections().getConnectionInfoList()) {
      if (info.getType() == TSConnectionType.MQTT_BASED
          && clientId.equals(info.getConnectionId())) {
        count++;
      }
    }
    return count;
  }

  private static long countRows(ISession session, String sql) throws Exception {
    try (final SessionDataSet dataSet = session.executeQueryStatement(sql)) {
      long count = 0;
      while (dataSet.hasNext()) {
        dataSet.next();
        count++;
      }
      return count;
    } catch (StatementExecutionException e) {
      if (e.getMessage() != null && e.getMessage().contains("does not exist")) {
        return 0;
      }
      throw e;
    }
  }

  private static boolean hasPoint(ISession session, String sql) throws Exception {
    try (final SessionDataSet dataSet = session.executeQueryStatement(sql)) {
      return dataSet.hasNext();
    } catch (StatementExecutionException e) {
      if (e.getMessage() != null && e.getMessage().contains("does not exist")) {
        return false;
      }
      throw e;
    }
  }

  @After
  public void tearDown() throws Exception {
    if (connection != null && connection.isConnected()) {
      connection.disconnect();
    }
  }

  /**
   * Publish one JSON message for d1 at time 1 with s1=1.5 and s2=2.5; wait for both measurements
   * and verify the returned row contains both values.
   */
  @Test
  public void testSingleJsonMessage() throws Exception {
    try (final ISession session = EnvFactory.getEnv().getSessionConnection()) {
      String payload =
          "{"
              + "\"device\":\"root.sg.d1\","
              + "\"timestamp\":1,"
              + "\"measurements\":[\"s1\",\"s2\"],"
              + "\"values\":[1.5,2.5]"
              + "}";

      connection.publish("root.sg.d1", payload.getBytes(), QoS.AT_LEAST_ONCE, false);
      Awaitility.await()
          .atMost(3, TimeUnit.MINUTES)
          .pollDelay(0, TimeUnit.MILLISECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(
              () -> {
                try (final SessionDataSet dataSet =
                    session.executeQueryStatement("select s1, s2 from root.sg.d1 where time = 1")) {
                  if (!dataSet.hasNext()) {
                    return false;
                  }
                  RowRecord row = dataSet.next();
                  List<Field> fields = row.getFields();
                  if (fields.size() != 2) {
                    return false;
                  }
                  if (Math.abs(fields.get(0).getDoubleV() - 1.5) > 0.001
                      || Math.abs(fields.get(1).getDoubleV() - 2.5) > 0.001) {
                    return false;
                  }
                  return true;
                } catch (StatementExecutionException e) {
                  if (e.getMessage() != null && e.getMessage().contains("does not exist")) {
                    return false;
                  } else {
                    throw e;
                  }
                }
              });
      try (final SessionDataSet dataSet =
          session.executeQueryStatement("select s1, s2 from root.sg.d1 where time = 1")) {
        assertTrue(dataSet.hasNext());
        List<Field> fields = dataSet.next().getFields();
        assertEquals(2, fields.size());
        assertEquals(1.5, fields.get(0).getDoubleV(), 0.001);
        assertEquals(2.5, fields.get(1).getDoubleV(), 0.001);
      }
    }
  }

  /**
   * Publish one batch JSON message for d2 with timestamps 1, 2, and 3 and two measurements; verify
   * all three s1 points become visible without republishing the batch during polling.
   */
  @Test
  public void testBatchJsonMessage() throws Exception {
    try (final ISession session = EnvFactory.getEnv().getSessionConnection()) {
      String payload =
          "{"
              + "\"device\":\"root.sg.d2\","
              + "\"timestamps\":[1,2,3],"
              + "\"measurements\":[\"s1\",\"s2\"],"
              + "\"values\":[[1.0,2.0],[3.0,4.0],[5.0,6.0]]"
              + "}";

      connection.publish("root.sg.d2", payload.getBytes(), QoS.AT_LEAST_ONCE, false);
      Awaitility.await()
          .atMost(3, TimeUnit.MINUTES)
          .pollDelay(0, TimeUnit.MILLISECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(
              () -> {
                try (final SessionDataSet dataSet =
                    session.executeQueryStatement("select count(s1) from root.sg.d2")) {
                  if (!dataSet.hasNext()) {
                    return false;
                  }
                  RowRecord row = dataSet.next();
                  long count = row.getFields().get(0).getLongV();
                  // Retry when data not visible yet (count 0) or incomplete
                  if (count != 3) {
                    return false;
                  }
                  return true;
                } catch (StatementExecutionException e) {
                  if (e.getMessage() != null && e.getMessage().contains("does not exist")) {
                    return false;
                  } else {
                    throw e;
                  }
                }
              });
      // Assert after await so failure message is clear on timeout
      try (final SessionDataSet dataSet =
          session.executeQueryStatement("select count(s1) from root.sg.d2")) {
        assertTrue(dataSet.hasNext());
        assertEquals(3, dataSet.next().getFields().get(0).getLongV());
      }
    }
  }

  /**
   * Publish one JSON array containing d3 values 10, 20, and 30 at three timestamps; wait for all
   * three rows and verify their sum is 60.
   */
  @Test
  public void testJsonArray() throws Exception {
    try (final ISession session = EnvFactory.getEnv().getSessionConnection()) {
      String payload =
          "["
              + "{\"device\":\"root.sg.d3\",\"timestamp\":1,\"measurements\":[\"s1\"],\"values\":[10.0]},"
              + "{\"device\":\"root.sg.d3\",\"timestamp\":2,\"measurements\":[\"s1\"],\"values\":[20.0]},"
              + "{\"device\":\"root.sg.d3\",\"timestamp\":3,\"measurements\":[\"s1\"],\"values\":[30.0]}"
              + "]";

      connection.publish("root.sg.d3", payload.getBytes(), QoS.AT_LEAST_ONCE, false);
      Awaitility.await()
          .atMost(3, TimeUnit.MINUTES)
          .pollDelay(0, TimeUnit.MILLISECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(
              () -> {
                try (final SessionDataSet dataSet =
                    session.executeQueryStatement("select s1 from root.sg.d3")) {
                  int count = 0;
                  double sum = 0;
                  while (dataSet.hasNext()) {
                    RowRecord row = dataSet.next();
                    sum += row.getFields().get(0).getDoubleV();
                    count++;
                  }
                  if (count != 3) {
                    return false;
                  }
                  // sum should be 10 + 20 + 30 = 60
                  if (Math.abs(sum - 60.0) > 0.001) {
                    return false;
                  }
                  return true;
                } catch (StatementExecutionException e) {
                  if (e.getMessage() != null && e.getMessage().contains("does not exist")) {
                    return false;
                  } else {
                    throw e;
                  }
                }
              });
      try (final SessionDataSet dataSet =
          session.executeQueryStatement("select s1 from root.sg.d3")) {
        int count = 0;
        double sum = 0;
        while (dataSet.hasNext()) {
          sum += dataSet.next().getFields().get(0).getDoubleV();
          count++;
        }
        assertEquals(3, count);
        assertEquals(60.0, sum, 0.001);
      }
    }
  }

  /**
   * Publish one explicitly typed JSON row for d4 at time 1; verify INT32 100, FLOAT 3.14, BOOLEAN
   * true, and TEXT hello are readable with the corresponding typed field accessors.
   */
  @Test
  public void testJsonWithDataTypes() throws Exception {
    try (final ISession session = EnvFactory.getEnv().getSessionConnection()) {
      String payload =
          "{"
              + "\"device\":\"root.sg.d4\","
              + "\"timestamp\":1,"
              + "\"measurements\":[\"intVal\",\"floatVal\",\"boolVal\",\"textVal\"],"
              + "\"values\":[100,3.14,true,\"hello\"],"
              + "\"datatypes\":[\"INT32\",\"FLOAT\",\"BOOLEAN\",\"TEXT\"]"
              + "}";

      connection.publish("root.sg.d4", payload.getBytes(), QoS.AT_LEAST_ONCE, false);
      Awaitility.await()
          .atMost(3, TimeUnit.MINUTES)
          .pollDelay(0, TimeUnit.MILLISECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(
              () -> {
                try (final SessionDataSet dataSet =
                    session.executeQueryStatement(
                        "select intVal, floatVal, boolVal, textVal from root.sg.d4 where time = 1")) {
                  if (!dataSet.hasNext()) {
                    return false;
                  }
                  List<Field> fields = dataSet.next().getFields();
                  if (fields.size() != 4) {
                    return false;
                  }
                  if (fields.get(0).getIntV() != 100
                      || Math.abs(fields.get(1).getFloatV() - 3.14f) > 0.01
                      || !fields.get(2).getBoolV()
                      || !"hello".equals(fields.get(3).getStringValue())) {
                    return false;
                  }
                  return true;
                } catch (StatementExecutionException e) {
                  if (e.getMessage() != null && e.getMessage().contains("does not exist")) {
                    return false;
                  } else {
                    throw e;
                  }
                }
              });
      try (final SessionDataSet dataSet =
          session.executeQueryStatement(
              "select intVal, floatVal, boolVal, textVal from root.sg.d4 where time = 1")) {
        assertTrue(dataSet.hasNext());
        List<Field> fields = dataSet.next().getFields();
        assertEquals(4, fields.size());
        assertEquals(100, fields.get(0).getIntV());
        assertEquals(3.14f, fields.get(1).getFloatV(), 0.01);
        assertTrue(fields.get(2).getBoolV());
        assertEquals("hello", fields.get(3).getStringValue());
      }
    }
  }

  /**
   * Publish one JSON array for device1, device2, and device3 at time 1; wait for each device and
   * verify their respective temperatures are 25.5, 26.5, and 27.5.
   */
  @Test
  public void testMultipleDevicesJsonArray() throws Exception {
    try (final ISession session = EnvFactory.getEnv().getSessionConnection()) {
      String payload =
          "["
              + "{\"device\":\"root.sg.device1\",\"timestamp\":1,\"measurements\":[\"temp\"],\"values\":[25.5]},"
              + "{\"device\":\"root.sg.device2\",\"timestamp\":1,\"measurements\":[\"temp\"],\"values\":[26.5]},"
              + "{\"device\":\"root.sg.device3\",\"timestamp\":1,\"measurements\":[\"temp\"],\"values\":[27.5]}"
              + "]";

      connection.publish("root.sg", payload.getBytes(), QoS.AT_LEAST_ONCE, false);
      Awaitility.await()
          .atMost(3, TimeUnit.MINUTES)
          .pollDelay(0, TimeUnit.MILLISECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(
              () -> {
                try {
                  // Check device1
                  try (final SessionDataSet dataSet1 =
                      session.executeQueryStatement(
                          "select temp from root.sg.device1 where time = 1")) {
                    if (!dataSet1.hasNext()) {
                      return false;
                    }
                    if (Math.abs(dataSet1.next().getFields().get(0).getDoubleV() - 25.5) > 0.001) {
                      return false;
                    }
                  }
                  // Check device2
                  try (final SessionDataSet dataSet2 =
                      session.executeQueryStatement(
                          "select temp from root.sg.device2 where time = 1")) {
                    if (!dataSet2.hasNext()) {
                      return false;
                    }
                    if (Math.abs(dataSet2.next().getFields().get(0).getDoubleV() - 26.5) > 0.001) {
                      return false;
                    }
                  }
                  // Check device3
                  try (final SessionDataSet dataSet3 =
                      session.executeQueryStatement(
                          "select temp from root.sg.device3 where time = 1")) {
                    if (!dataSet3.hasNext()) {
                      return false;
                    }
                    if (Math.abs(dataSet3.next().getFields().get(0).getDoubleV() - 27.5) > 0.001) {
                      return false;
                    }
                  }
                  return true;
                } catch (StatementExecutionException e) {
                  if (e.getMessage() != null && e.getMessage().contains("does not exist")) {
                    return false;
                  } else {
                    throw e;
                  }
                }
              });
      try (final SessionDataSet dataSet1 =
          session.executeQueryStatement("select temp from root.sg.device1 where time = 1")) {
        assertTrue(dataSet1.hasNext());
        assertEquals(25.5, dataSet1.next().getFields().get(0).getDoubleV(), 0.001);
      }
      try (final SessionDataSet dataSet2 =
          session.executeQueryStatement("select temp from root.sg.device2 where time = 1")) {
        assertTrue(dataSet2.hasNext());
        assertEquals(26.5, dataSet2.next().getFields().get(0).getDoubleV(), 0.001);
      }
      try (final SessionDataSet dataSet3 =
          session.executeQueryStatement("select temp from root.sg.device3 where time = 1")) {
        assertTrue(dataSet3.hasNext());
        assertEquals(27.5, dataSet3.next().getFields().get(0).getDoubleV(), 0.001);
      }
    }
  }

  /**
   * Publish one d5 batch with five timestamps from 100 to 500 and varying temperature/humidity
   * pairs; verify five rows, two fields per row, and the original temperature and humidity ranges.
   */
  @Test
  public void testBatchJsonWithVariousValues() throws Exception {
    try (final ISession session = EnvFactory.getEnv().getSessionConnection()) {
      String payload =
          "{"
              + "\"device\":\"root.sg.d5\","
              + "\"timestamps\":[100,200,300,400,500],"
              + "\"measurements\":[\"temperature\",\"humidity\"],"
              + "\"values\":[[20.1,60.0],[21.2,61.5],[22.3,62.0],[23.4,63.5],[24.5,64.0]]"
              + "}";

      connection.publish("root.sg.d5", payload.getBytes(), QoS.AT_LEAST_ONCE, false);
      Awaitility.await()
          .atMost(3, TimeUnit.MINUTES)
          .pollDelay(0, TimeUnit.MILLISECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(
              () -> {
                try (final SessionDataSet dataSet =
                    session.executeQueryStatement("select temperature, humidity from root.sg.d5")) {
                  int count = 0;
                  while (dataSet.hasNext()) {
                    RowRecord row = dataSet.next();
                    List<Field> fields = row.getFields();
                    if (fields.size() != 2) {
                      return false;
                    }
                    double temp = fields.get(0).getDoubleV();
                    double humidity = fields.get(1).getDoubleV();
                    if (temp < 20.0 || temp > 25.0 || humidity < 60.0 || humidity > 65.0) {
                      return false;
                    }
                    count++;
                  }
                  return count == 5;
                } catch (StatementExecutionException e) {
                  if (e.getMessage() != null && e.getMessage().contains("does not exist")) {
                    return false;
                  } else {
                    throw e;
                  }
                }
              });
      try (final SessionDataSet dataSet =
          session.executeQueryStatement("select temperature, humidity from root.sg.d5")) {
        int count = 0;
        while (dataSet.hasNext()) {
          RowRecord row = dataSet.next();
          List<Field> fields = row.getFields();
          assertEquals(2, fields.size());
          double temp = fields.get(0).getDoubleV();
          double humidity = fields.get(1).getDoubleV();
          assertTrue(temp >= 20.0 && temp <= 25.0);
          assertTrue(humidity >= 60.0 && humidity <= 65.0);
          count++;
        }
        assertEquals(5, count);
      }
    }
  }

  /**
   * Publish one array containing illegal measurement a.b at time 1 followed by valid at time 2;
   * after valid becomes visible, verify only one timeseries exists and the illegal path is absent.
   */
  @Test
  public void testIllegalMeasurementIsRejected() throws Exception {
    try (final ISession session = EnvFactory.getEnv().getSessionConnection()) {
      String payload =
          "["
              + "{\"device\":\"root.sg.invalid\",\"timestamp\":1,\"measurements\":[\"a.b\"],\"values\":[1]},"
              + "{\"device\":\"root.sg.invalid\",\"timestamp\":2,\"measurements\":[\"valid\"],\"values\":[2]}"
              + "]";

      connection.publish("root.sg.invalid", payload.getBytes(), QoS.AT_LEAST_ONCE, false);
      Awaitility.await()
          .atMost(3, TimeUnit.MINUTES)
          .pollDelay(0, TimeUnit.MILLISECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(
              () -> {
                try (final SessionDataSet dataSet =
                    session.executeQueryStatement(
                        "select valid from root.sg.invalid where time = 2")) {
                  return dataSet.hasNext();
                } catch (StatementExecutionException e) {
                  if (e.getMessage() != null && e.getMessage().contains("does not exist")) {
                    return false;
                  }
                  throw e;
                }
              });

      int timeseriesCount = 0;
      try (final SessionDataSet dataSet =
          session.executeQueryStatement("show timeseries root.sg.invalid.**")) {
        while (dataSet.hasNext()) {
          dataSet.next();
          timeseriesCount++;
        }
      }
      assertEquals(1, timeseriesCount);
      assertFalse(session.checkTimeseriesExists("root.sg.invalid.a.b"));
    }
  }

  /**
   * Connect and publish with QoS 1 right after CONNACK without waiting for the broker session to
   * appear in the connection list; the published message must be written with the new session.
   */
  @Test
  public void testPublishImmediatelyAfterConnect() throws Exception {
    BlockingConnection immediateConnection =
        createMqtt(newClientId(), USER, PASSWORD).blockingConnection();
    try (final ISession session = EnvFactory.getEnv().getSessionConnection()) {
      String payload =
          "{"
              + "\"device\":\"root.sg.immediate\","
              + "\"timestamp\":1,"
              + "\"measurements\":[\"s1\"],"
              + "\"values\":[42.5]"
              + "}";

      immediateConnection.connect();
      immediateConnection.publish(
          "root.sg.immediate", payload.getBytes(), QoS.AT_LEAST_ONCE, false);
      Awaitility.await()
          .atMost(3, TimeUnit.MINUTES)
          .pollDelay(0, TimeUnit.MILLISECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(
              () -> {
                try (final SessionDataSet dataSet =
                    session.executeQueryStatement(
                        "select s1 from root.sg.immediate where time = 1")) {
                  return dataSet.hasNext()
                      && Math.abs(dataSet.next().getFields().get(0).getDoubleV() - 42.5) < 0.001;
                } catch (StatementExecutionException e) {
                  if (e.getMessage() != null && e.getMessage().contains("does not exist")) {
                    return false;
                  } else {
                    throw e;
                  }
                }
              });
      try (final SessionDataSet dataSet =
          session.executeQueryStatement("select s1 from root.sg.immediate where time = 1")) {
        assertTrue(dataSet.hasNext());
        assertEquals(42.5, dataSet.next().getFields().get(0).getDoubleV(), 0.001);
      }
    } finally {
      if (immediateConnection.isConnected()) {
        immediateConnection.disconnect();
      }
    }
  }

  /**
   * Lose a connection without sending DISCONNECT; the MQTT session must be closed instead of
   * staying registered forever.
   */
  @Test
  public void testSessionClosedWhenConnectionLost() throws Exception {
    String clientId = newClientId();
    BlockingConnection lostConnection = createMqtt(clientId, USER, PASSWORD).blockingConnection();
    lostConnection.connect();
    try (final ISession session = openSessionOnMqttNode()) {
      Awaitility.await("MQTT session " + clientId + " registered")
          .atMost(1, TimeUnit.MINUTES)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> findMqttConnection(session, clientId) != null);

      // Close the transport without a DISCONNECT packet, as when a device loses its network.
      lostConnection.kill();

      Awaitility.await("MQTT session " + clientId + " released after connection loss")
          .atMost(1, TimeUnit.MINUTES)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> findMqttConnection(session, clientId) == null);
    } finally {
      if (lostConnection.isConnected()) {
        lostConnection.disconnect();
      }
    }
  }

  /**
   * Reconnect with the same client ID as another user after the first connection is lost. The new
   * connection must use the new login's credentials, and the late cleanup of the old connection
   * must not remove the new session.
   */
  @Test
  public void testReconnectAfterConnectionLostUsesNewLogin() throws Exception {
    String clientId = newClientId();
    String username = "mqttu" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
    String password = "MqttReconnect!2026";
    BlockingConnection firstConnection = createMqtt(clientId, USER, PASSWORD).blockingConnection();
    BlockingConnection secondConnection = null;
    ISession adminSession = EnvFactory.getEnv().getSessionConnection();
    try {
      adminSession.executeNonQueryStatement("CREATE USER " + username + " '" + password + "'");
      firstConnection.connect();
      StringBuilder queuedPayload = new StringBuilder("[");
      for (int timestamp = 1; timestamp <= 200; timestamp++) {
        if (timestamp > 1) {
          queuedPayload.append(',');
        }
        queuedPayload
            .append("{\"device\":\"root.sg.reconnect\",\"timestamp\":")
            .append(timestamp)
            .append(",\"measurements\":[\"s1\"],\"values\":[")
            .append(timestamp)
            .append("]}");
      }
      queuedPayload.append(']');
      firstConnection.publish(
          "root.sg.reconnect", queuedPayload.toString().getBytes(), QoS.AT_LEAST_ONCE, false);

      // The QoS 1 publish has reached Moquette, but its asynchronous IoTDB callback can still be
      // queued when the connection is lost and the same client ID authenticates again.
      firstConnection.kill();

      secondConnection = createMqtt(clientId, username, password).blockingConnection();
      secondConnection.connect();
      try (final ISession session = openSessionOnMqttNode()) {
        Awaitility.await("MQTT session " + clientId + " uses the new login " + username)
            .atMost(1, TimeUnit.MINUTES)
            .pollInterval(100, TimeUnit.MILLISECONDS)
            .until(() -> findMqttConnection(session, clientId, username) != null);

        Awaitility.await("queued messages keep the old connection's login")
            .atMost(3, TimeUnit.MINUTES)
            .pollInterval(100, TimeUnit.MILLISECONDS)
            .until(() -> countRows(session, "select s1 from root.sg.reconnect") == 200);

        String secondPayload =
            "{"
                + "\"device\":\"root.sg.reconnect\","
                + "\"timestamp\":201,"
                + "\"measurements\":[\"s1\"],"
                + "\"values\":[201.0]"
                + "}";
        secondConnection.publish(
            "root.sg.reconnect", secondPayload.getBytes(), QoS.AT_LEAST_ONCE, false);

        // The new user has no write permission, so the final point must not be written. The
        // session must survive cleanup of the old generation, while all queued root writes remain.
        Awaitility.await(
                "session uses the new login and the new user's permissions throughout cleanup")
            .during(2, TimeUnit.SECONDS)
            .atMost(3, TimeUnit.SECONDS)
            .pollInterval(100, TimeUnit.MILLISECONDS)
            .until(
                () -> {
                  TSConnectionInfo info = findMqttConnection(session, clientId, username);
                  return info != null
                      && username.equals(info.getUserName())
                      && countRows(session, "select s1 from root.sg.reconnect") == 200
                      && !hasPoint(session, "select s1 from root.sg.reconnect where time = 201");
                });
      }
    } finally {
      if (firstConnection.isConnected()) {
        firstConnection.disconnect();
      }
      if (secondConnection != null && secondConnection.isConnected()) {
        secondConnection.disconnect();
      }
      try {
        adminSession.executeNonQueryStatement("DROP USER " + username);
      } catch (Exception ignored) {
        // Best-effort cleanup of the test user.
      }
      adminSession.close();
    }
  }

  /**
   * Reconnect a lost client using the same username and client ID. The late loss callback must
   * retire the old session generation and leave the replacement registered after its grace period.
   */
  @Test
  public void testSameUserReconnectKeepsNewSessionGeneration() throws Exception {
    String clientId = newClientId();
    BlockingConnection firstConnection = createMqtt(clientId, USER, PASSWORD).blockingConnection();
    BlockingConnection secondConnection = null;
    try (final ISession session = openSessionOnMqttNode()) {
      firstConnection.connect();
      Awaitility.await("first MQTT session " + clientId)
          .atMost(1, TimeUnit.MINUTES)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> countMqttConnections(session, clientId) == 1);
      TSConnectionInfo firstSession = findMqttConnection(session, clientId);
      long firstLoginTime = firstSession.getLogInTime();

      firstConnection.kill();
      secondConnection = createMqtt(clientId, USER, PASSWORD).blockingConnection();
      secondConnection.connect();
      String payload =
          "{"
              + "\"device\":\"root.sg.same_user_reconnect\","
              + "\"timestamp\":1,"
              + "\"measurements\":[\"s1\"],"
              + "\"values\":[7.0]"
              + "}";
      secondConnection.publish(
          "root.sg.same_user_reconnect", payload.getBytes(), QoS.AT_LEAST_ONCE, false);

      Awaitility.await("replacement session remains after old-generation cleanup")
          .during(2, TimeUnit.SECONDS)
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(
              () -> {
                TSConnectionInfo info = findMqttConnection(session, clientId);
                return countMqttConnections(session, clientId) == 1
                    && info != null
                    && info.getLogInTime() > firstLoginTime
                    && hasPoint(
                        session, "select s1 from root.sg.same_user_reconnect where time = 1");
              });
    } finally {
      if (firstConnection.isConnected()) {
        firstConnection.disconnect();
      }
      if (secondConnection != null && secondConnection.isConnected()) {
        secondConnection.disconnect();
      }
    }
  }

  /**
   * Take over an online client with the same client ID and username. The broker closes the old
   * connection; its disconnect/loss callbacks must retire only the old generation and the
   * replacement session must survive cleanup and keep publishing.
   */
  @Test
  public void testSameUserOnlineTakeoverKeepsReplacementSession() throws Exception {
    checkSameUserOnlineReconnect(true, "root.sg.online_takeover");
  }

  @Test
  public void testPersistentReconnectKeepsReplacementSession() throws Exception {
    checkSameUserOnlineReconnect(false, "root.sg.persistent_reconnect");
  }

  private void checkSameUserOnlineReconnect(boolean cleanSession, String device) throws Exception {
    String clientId = newClientId();
    // The Fuse MQTT client reconnects automatically on transport loss. Two clients sharing the
    // same ID would continually kick each other off and reconnect; disable reconnect attempts so
    // the old connection stays closed after the broker's online takeover.
    MQTT firstClient = createMqtt(clientId, USER, PASSWORD);
    firstClient.setCleanSession(cleanSession);
    firstClient.setReconnectAttemptsMax(0);
    BlockingConnection firstConnection = firstClient.blockingConnection();
    BlockingConnection secondConnection = null;
    try (final ISession session = openSessionOnMqttNode()) {
      firstConnection.connect();
      Awaitility.await("first MQTT session " + clientId)
          .atMost(1, TimeUnit.MINUTES)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> countMqttConnections(session, clientId) == 1);
      TSConnectionInfo firstSession = findMqttConnection(session, clientId);
      long firstLoginTime = firstSession.getLogInTime();

      MQTT secondClient = createMqtt(clientId, USER, PASSWORD);
      secondClient.setCleanSession(cleanSession);
      secondClient.setReconnectAttemptsMax(0);
      secondConnection = secondClient.blockingConnection();
      secondConnection.connect();
      Awaitility.await("replacement session after online takeover")
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .untilAsserted(
              () -> {
                assertEquals(1, countMqttConnections(session, clientId));
                TSConnectionInfo info = findMqttConnection(session, clientId);
                assertTrue(info != null && info.getLogInTime() > firstLoginTime);
              });

      // Wait past the disconnect cleanup grace period and make sure the old connection's
      // callbacks did not retire the replacement session.
      Awaitility.await("replacement session survives old connection cleanup")
          .during(2, TimeUnit.SECONDS)
          .atMost(3, TimeUnit.SECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(
              () -> {
                TSConnectionInfo info = findMqttConnection(session, clientId);
                return countMqttConnections(session, clientId) == 1
                    && info != null
                    && info.getLogInTime() > firstLoginTime;
              });

      String payload =
          "{"
              + "\"device\":\""
              + device
              + "\","
              + "\"timestamp\":1,"
              + "\"measurements\":[\"s1\"],"
              + "\"values\":[11.0]"
              + "}";
      secondConnection.publish(
          device, payload.getBytes(StandardCharsets.UTF_8), QoS.AT_LEAST_ONCE, false);
      Awaitility.await("the replacement MQTT connection still publishes successfully")
          .atMost(1, TimeUnit.MINUTES)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> hasPoint(session, "select s1 from " + device + " where time = 1"));
    } finally {
      if (firstConnection.isConnected()) {
        firstConnection.disconnect();
      }
      if (secondConnection != null && secondConnection.isConnected()) {
        secondConnection.disconnect();
      }
    }
  }

  /** A connection rejected after authentication must release its pre-CONNACK IoTDB session. */
  @Test
  public void testSessionReleasedWhenConnectIsRejectedAfterAuthentication() throws Exception {
    String clientId = newClientId();
    DataNodeWrapper dataNodeWrapper = EnvFactory.getEnv().getDataNodeWrapper(0);
    try (final ISession session = openSessionOnMqttNode();
        Socket socket = new Socket()) {
      socket.connect(
          new InetSocketAddress(
              System.getProperty("RemoteIp", dataNodeWrapper.getIp()),
              dataNodeWrapper.getMqttPort()),
          10000);
      socket.setSoTimeout(10000);
      socket.getOutputStream().write(createMqtt5ConnectWithInvalidWill(clientId, USER, PASSWORD));
      socket.getOutputStream().flush();

      InputStream input = socket.getInputStream();
      assertEquals(0x20, input.read()); // CONNACK packet.
      int remainingLength = readVariableByteInteger(input);
      byte[] connAck = input.readNBytes(remainingLength);
      assertEquals(remainingLength, connAck.length);
      assertTrue(connAck.length >= 3);
      assertEquals(0x99, connAck[1] & 0xFF); // Payload format invalid.

      Awaitility.await("the authenticated MQTT session is registered before CONNECT is rejected")
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(
              () -> {
                TSConnectionInfo info = findMqttConnection(session, clientId);
                return info != null && USER.equals(info.getUserName());
              });

      Awaitility.await("the session from the incomplete MQTT connection is released")
          .atMost(45, TimeUnit.SECONDS)
          .pollInterval(200, TimeUnit.MILLISECONDS)
          .until(() -> findMqttConnection(session, clientId) == null);
    }
  }

  /** A rejected reconnect must release only its generation and preserve the established session. */
  @Test
  public void testRejectedReconnectKeepsEstablishedSession() throws Exception {
    String clientId = newClientId();
    DataNodeWrapper dataNodeWrapper = EnvFactory.getEnv().getDataNodeWrapper(0);
    BlockingConnection establishedConnection =
        createMqtt(clientId, USER, PASSWORD).blockingConnection();
    try (final ISession session = openSessionOnMqttNode();
        Socket socket = new Socket()) {
      establishedConnection.connect();
      Awaitility.await("the established MQTT session is registered")
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> countMqttConnections(session, clientId) == 1);

      socket.connect(
          new InetSocketAddress(
              System.getProperty("RemoteIp", dataNodeWrapper.getIp()),
              dataNodeWrapper.getMqttPort()),
          10000);
      socket.setSoTimeout(10000);
      socket.getOutputStream().write(createMqtt5ConnectWithInvalidWill(clientId, USER, PASSWORD));
      socket.getOutputStream().flush();

      InputStream input = socket.getInputStream();
      assertEquals(0x20, input.read()); // CONNACK packet.
      int remainingLength = readVariableByteInteger(input);
      byte[] connAck = input.readNBytes(remainingLength);
      assertEquals(remainingLength, connAck.length);
      assertTrue(connAck.length >= 3);
      assertEquals(0x99, connAck[1] & 0xFF); // Payload format invalid.

      Awaitility.await("the rejected reconnect has registered its IoTDB session")
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> countMqttConnections(session, clientId) == 2);

      Awaitility.await("the rejected reconnect generation is released")
          .atMost(45, TimeUnit.SECONDS)
          .pollInterval(200, TimeUnit.MILLISECONDS)
          .until(() -> countMqttConnections(session, clientId) == 1);

      String device = "root.sg.rejected_reconnect";
      String payload =
          "{"
              + "\"device\":\""
              + device
              + "\","
              + "\"timestamp\":1,"
              + "\"measurements\":[\"s1\"],"
              + "\"values\":[9.0]"
              + "}";
      establishedConnection.publish(
          device, payload.getBytes(StandardCharsets.UTF_8), QoS.AT_LEAST_ONCE, false);
      Awaitility.await("the established MQTT connection still publishes successfully")
          .atMost(1, TimeUnit.MINUTES)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> hasPoint(session, "select s1 from " + device + " where time = 1"));
    } finally {
      if (establishedConnection.isConnected()) {
        establishedConnection.disconnect();
      }
    }
  }
}
