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
package org.apache.iotdb.db.it.mqtt;

import org.apache.iotdb.isession.ISession;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.ClusterIT;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.service.rpc.thrift.TSConnectionInfo;
import org.apache.iotdb.service.rpc.thrift.TSConnectionType;

import org.awaitility.Awaitility;
import org.fusesource.mqtt.client.BlockingConnection;
import org.fusesource.mqtt.client.MQTT;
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
import static org.junit.Assert.assertTrue;

@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class, ClusterIT.class})
public class IoTDBMQTTMaxConnectionIT {

  private static final String USER = System.getProperty("RemoteUser", SessionConfig.DEFAULT_USER);
  private static final String PASSWORD =
      System.getProperty("RemotePassword", SessionConfig.DEFAULT_PASSWORD);

  @BeforeClass
  public static void beforeClass() throws Exception {
    BaseEnv baseEnv = EnvFactory.getEnv();
    baseEnv.getConfig().getDataNodeConfig().setEnableMQTTService(true);
    baseEnv.getConfig().getDataNodeConfig().setMqttPayloadFormatter("json");
    baseEnv.getConfig().getDataNodeConfig().setMqttMaxConnection(1);
    baseEnv.initClusterEnvironment();
  }

  @AfterClass
  public static void afterClass() {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Before
  public void setUp() throws Exception {
    // All tests share the cluster with a limit of one connection. Wait until the previous test's
    // disconnects have released their slots and sessions so the tests stay order-independent.
    try (ISession session = openSessionOnMqttNode()) {
      Awaitility.await("previous MQTT connections are released")
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> countMqttConnections(session) == 0);
    }
  }

  @Test
  public void testConnectionBeyondConfiguredLimitIsRejected() throws Exception {
    BlockingConnection connection = createConnection(newClientId());
    try (ISession session = openSessionOnMqttNode()) {
      connection.connect();
      Awaitility.await("the first MQTT connection is registered")
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> countMqttConnections(session) == 1);

      assertEquals(4, connectAndReadReturnCode(newClientId()));
      assertTrue(connection.isConnected());
      assertEquals(1, countMqttConnections(session));
    } finally {
      if (connection.isConnected()) {
        connection.disconnect();
      }
    }
  }

  @Test
  public void testConnectionSlotIsAvailableAfterDisconnect() throws Exception {
    BlockingConnection firstConnection = createConnection(newClientId());
    BlockingConnection replacementConnection = createConnection(newClientId());
    try (ISession session = openSessionOnMqttNode()) {
      firstConnection.connect();
      Awaitility.await("the first MQTT connection is registered")
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> countMqttConnections(session) == 1);

      assertEquals(4, connectAndReadReturnCode(newClientId()));
      firstConnection.disconnect();
      Awaitility.await("the disconnected MQTT connection is released")
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> countMqttConnections(session) == 0);

      replacementConnection.connect();
      Awaitility.await("the replacement MQTT connection is registered")
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> countMqttConnections(session) == 1);
    } finally {
      if (firstConnection.isConnected()) {
        firstConnection.disconnect();
      }
      if (replacementConnection.isConnected()) {
        replacementConnection.disconnect();
      }
    }
  }

  @Test
  public void testConnectionSlotIsAvailableAfterConnectionLost() throws Exception {
    try (ISession session = openSessionOnMqttNode()) {
      // The raw client closes its socket after CONNACK without sending DISCONNECT.
      assertEquals(0, connectAndReadReturnCode(newClientId()));
      Awaitility.await("the lost MQTT connection is released")
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> countMqttConnections(session) == 0);

      BlockingConnection replacementConnection = createConnection(newClientId());
      try {
        replacementConnection.connect();
        Awaitility.await("the replacement MQTT connection is registered")
            .atMost(10, TimeUnit.SECONDS)
            .pollInterval(100, TimeUnit.MILLISECONDS)
            .until(() -> countMqttConnections(session) == 1);
      } finally {
        if (replacementConnection.isConnected()) {
          replacementConnection.disconnect();
        }
      }
    }
  }

  @Test
  public void testSameClientIdCanTakeOverSlotAtMaximum() throws Exception {
    String clientId = newClientId();
    BlockingConnection firstConnection = createConnection(clientId);
    BlockingConnection replacementConnection = createConnection(clientId);
    try (ISession session = openSessionOnMqttNode()) {
      firstConnection.connect();
      Awaitility.await("the first MQTT connection is registered")
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> countMqttConnections(session) == 1);
      long firstLoginTime = findMqttConnection(session, clientId).getLogInTime();

      replacementConnection.connect();
      Awaitility.await("the replacement MQTT connection takes over its existing slot")
          .atMost(10, TimeUnit.SECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .untilAsserted(
              () -> {
                TSConnectionInfo info = findMqttConnection(session, clientId);
                assertEquals(1, countMqttConnections(session));
                assertTrue(info != null && info.getLogInTime() > firstLoginTime);
              });

      // Moquette's IAuthenticator returns only a boolean, so it maps authentication and capacity
      // rejections to the same MQTT 3.1.1 CONNACK code. The server log identifies capacity rejects.
      assertEquals(4, connectAndReadReturnCode(newClientId()));
      assertTrue(replacementConnection.isConnected());
    } finally {
      if (firstConnection.isConnected()) {
        firstConnection.disconnect();
      }
      if (replacementConnection.isConnected()) {
        replacementConnection.disconnect();
      }
    }
  }

  @Test
  public void testDifferentUserCannotTakeOverClientIdAtMaximum() throws Exception {
    String clientId = newClientId();
    String otherUser = "mqttu" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
    String otherPassword = "MqttTakeover!2026";
    BlockingConnection establishedConnection = createConnection(clientId);
    try (ISession adminSession = EnvFactory.getEnv().getSessionConnection()) {
      adminSession.executeNonQueryStatement(
          "CREATE USER " + otherUser + " '" + otherPassword + "'");
      try (ISession session = openSessionOnMqttNode()) {
        establishedConnection.connect();
        Awaitility.await("the first MQTT connection is registered")
            .atMost(10, TimeUnit.SECONDS)
            .pollInterval(100, TimeUnit.MILLISECONDS)
            .until(() -> countMqttConnections(session) == 1);
        TSConnectionInfo firstSession = findMqttConnection(session, clientId);
        long firstLoginTime = firstSession.getLogInTime();

        assertEquals(4, connectAndReadReturnCode(clientId, otherUser, otherPassword));

        Awaitility.await("the rejected different-user login leaves the original session active")
            .atMost(10, TimeUnit.SECONDS)
            .pollInterval(100, TimeUnit.MILLISECONDS)
            .untilAsserted(
                () -> {
                  TSConnectionInfo info = findMqttConnection(session, clientId);
                  assertEquals(1, countMqttConnections(session));
                  assertTrue(
                      info != null
                          && USER.equals(info.getUserName())
                          && info.getLogInTime() == firstLoginTime);
                  assertTrue(establishedConnection.isConnected());
                });

        establishedConnection.disconnect();
        Awaitility.await("the original MQTT connection is released")
            .atMost(10, TimeUnit.SECONDS)
            .pollInterval(100, TimeUnit.MILLISECONDS)
            .until(() -> countMqttConnections(session) == 0);

        // CONNACK 0x04 also covers invalid credentials. Retry the same login with a free slot.
        assertEquals(0, connectAndReadReturnCode(clientId, otherUser, otherPassword));
      }
    } finally {
      if (establishedConnection.isConnected()) {
        establishedConnection.disconnect();
      }
      try (ISession adminSession = EnvFactory.getEnv().getSessionConnection()) {
        adminSession.executeNonQueryStatement("DROP USER " + otherUser);
      } catch (Exception ignored) {
        // Best-effort cleanup of the test user.
      }
    }
  }

  private static TSConnectionInfo findMqttConnection(ISession session, String clientId)
      throws Exception {
    for (TSConnectionInfo info : session.fetchAllConnections().getConnectionInfoList()) {
      if (info.getType() == TSConnectionType.MQTT_BASED
          && clientId.equals(info.getConnectionId())) {
        return info;
      }
    }
    return null;
  }

  private static BlockingConnection createConnection(String clientId) throws Exception {
    DataNodeWrapper dataNodeWrapper = EnvFactory.getEnv().getDataNodeWrapper(0);
    MQTT mqtt = new MQTT();
    mqtt.setHost(
        System.getProperty("RemoteIp", dataNodeWrapper.getIp()), dataNodeWrapper.getMqttPort());
    mqtt.setUserName(USER);
    mqtt.setPassword(PASSWORD);
    mqtt.setConnectAttemptsMax(3);
    mqtt.setReconnectAttemptsMax(0);
    mqtt.setClientId(clientId);
    return mqtt.blockingConnection();
  }

  private static String newClientId() {
    return "client-" + UUID.randomUUID().toString().substring(0, 16);
  }

  private static ISession openSessionOnMqttNode() throws Exception {
    DataNodeWrapper dataNodeWrapper = EnvFactory.getEnv().getDataNodeWrapper(0);
    return EnvFactory.getEnv().getSessionConnection(List.of(dataNodeWrapper.getIpAndPortString()));
  }

  private static int countMqttConnections(ISession session) throws Exception {
    int count = 0;
    for (TSConnectionInfo info : session.fetchAllConnections().getConnectionInfoList()) {
      if (info.getType() == TSConnectionType.MQTT_BASED) {
        count++;
      }
    }
    return count;
  }

  private static int connectAndReadReturnCode(String clientId) throws Exception {
    return connectAndReadReturnCode(clientId, USER, PASSWORD);
  }

  private static int connectAndReadReturnCode(String clientId, String username, String password)
      throws Exception {
    DataNodeWrapper dataNodeWrapper = EnvFactory.getEnv().getDataNodeWrapper(0);
    try (Socket socket = new Socket()) {
      socket.connect(
          new InetSocketAddress(
              System.getProperty("RemoteIp", dataNodeWrapper.getIp()),
              dataNodeWrapper.getMqttPort()),
          10000);
      socket.setSoTimeout(10000);
      socket.getOutputStream().write(createMqttConnect(clientId, username, password));
      socket.getOutputStream().flush();

      InputStream input = socket.getInputStream();
      assertEquals(0x20, input.read());
      int remainingLength = readVariableByteInteger(input);
      byte[] connAck = input.readNBytes(remainingLength);
      assertEquals(remainingLength, connAck.length);
      assertEquals(2, connAck.length);
      return connAck[1] & 0xFF;
    }
  }

  private static byte[] createMqttConnect(String clientId, String username, String password) {
    ByteArrayOutputStream body = new ByteArrayOutputStream();
    writeUtf8(body, "MQTT");
    body.write(4);
    body.write(0xC2);
    body.write(0);
    body.write(60);
    writeUtf8(body, clientId);
    writeUtf8(body, username);
    writeBinary(body, password.getBytes(StandardCharsets.UTF_8));

    byte[] variableHeaderAndPayload = body.toByteArray();
    ByteArrayOutputStream packet = new ByteArrayOutputStream();
    packet.write(0x10);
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
}
