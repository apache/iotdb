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

package org.apache.iotdb.mqtt;

import org.apache.iotdb.commons.conf.IoTDBConstant.ClientVersion;
import org.apache.iotdb.commons.queryengine.common.SqlDialect;
import org.apache.iotdb.db.protocol.basic.BasicOpenSessionResp;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.protocol.session.MqttClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TSProtocolVersion;

import org.junit.After;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class MqttSessionRegistryTest {

  private static final String CLIENT_ID = "client";
  private static final String USER = "user";
  private static final String OTHER_USER = "other-user";
  private static final String PASSWORD = "password";

  private SessionManager sessionManager;
  private MqttSessionRegistry registry;

  private void mockSuccessfulLogin() {
    sessionManager = mock(SessionManager.class);
    when(sessionManager.login(
            any(IClientSession.class),
            anyString(),
            anyString(),
            anyString(),
            eq(TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3),
            eq(ClientVersion.V_1_0),
            any(SqlDialect.class)))
        .thenAnswer(
            invocation -> {
              IClientSession session = invocation.getArgument(0);
              session.setUsername(invocation.getArgument(1));
              session.setLogin(true);
              BasicOpenSessionResp response = new BasicOpenSessionResp();
              response.setCode(TSStatusCode.SUCCESS_STATUS.getStatusCode());
              return response;
            });
  }

  private MqttSessionRegistry createRegistry() {
    return new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 0L);
  }

  private MqttSessionRegistry createRegistry(
      AtomicBoolean clientConnected, long cleanupDelayMillis, long connectTimeoutMillis) {
    return new MqttSessionRegistry(
        sessionManager,
        SqlDialect.TREE,
        ignored -> clientConnected.get() ? "connected" : null,
        queryId -> {},
        cleanupDelayMillis,
        connectTimeoutMillis);
  }

  @After
  public void tearDown() {
    if (registry != null) {
      registry.shutdown();
    }
  }

  @Test
  public void loginLogsInAndRegistersSession() {
    mockSuccessfulLogin();
    registry = createRegistry();

    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));

    MqttClientSession session = registry.getSession(CLIENT_ID);
    assertNotNull(session);
    assertEquals(USER, session.getUsername());
    verify(sessionManager, times(1))
        .login(
            any(IClientSession.class),
            eq(USER),
            eq(PASSWORD),
            anyString(),
            eq(TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3),
            eq(ClientVersion.V_1_0),
            eq(SqlDialect.TREE));
    verify(sessionManager, times(1)).registerSessionForMqtt(session);
  }

  @Test
  public void loginCreatesSeparateConnectionGenerations() {
    mockSuccessfulLogin();
    registry = createRegistry();

    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, OTHER_USER, PASSWORD));
    MqttClientSession secondSession = registry.getSession(CLIENT_ID);

    assertNotSame(firstSession, secondSession);
    assertEquals(OTHER_USER, secondSession.getUsername());
    verify(sessionManager, times(2)).registerSessionForMqtt(any(IClientSession.class));
    assertSame(firstSession, registry.getSession(CLIENT_ID, USER));
    assertSame(secondSession, registry.getSession(CLIENT_ID, OTHER_USER));
    verify(sessionManager, never()).removeCurrSessionForMqtt(firstSession);
    verify(sessionManager, never()).closeSession(eq(firstSession), any(LongConsumer.class));
    verify(sessionManager, never()).removeCurrSessionForMqtt(secondSession);
    verify(sessionManager, never()).closeSession(eq(secondSession), any(LongConsumer.class));
  }

  @Test
  public void loginFailureDoesNotRegisterSession() {
    sessionManager = mock(SessionManager.class);
    BasicOpenSessionResp response = new BasicOpenSessionResp();
    response.setCode(TSStatusCode.USER_LOGIN_LOCKED.getStatusCode());
    when(sessionManager.login(
            any(IClientSession.class),
            anyString(),
            anyString(),
            anyString(),
            any(TSProtocolVersion.class),
            any(ClientVersion.class),
            any(SqlDialect.class)))
        .thenReturn(response);
    registry = createRegistry();

    assertFalse(registry.login(CLIENT_ID, USER, PASSWORD));
    assertNull(registry.getSession(CLIENT_ID));
    verify(sessionManager, never()).registerSessionForMqtt(any());
  }

  @Test
  public void loginFailureKeepsExistingSession() {
    mockSuccessfulLogin();
    BasicOpenSessionResp failure = new BasicOpenSessionResp();
    failure.setCode(TSStatusCode.USER_LOGIN_LOCKED.getStatusCode());
    when(sessionManager.login(
            any(IClientSession.class),
            eq(OTHER_USER),
            anyString(),
            anyString(),
            any(TSProtocolVersion.class),
            any(ClientVersion.class),
            any(SqlDialect.class)))
        .thenReturn(failure);
    registry = createRegistry();

    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession session = registry.getSession(CLIENT_ID);
    assertFalse(registry.login(CLIENT_ID, OTHER_USER, PASSWORD));

    assertSame(session, registry.getSession(CLIENT_ID));
    verify(sessionManager, never()).removeCurrSessionForMqtt(any());
    verify(sessionManager, never()).closeSession(any(), any(LongConsumer.class));
  }

  @Test
  public void logoutClosesDisconnectedSession() {
    mockSuccessfulLogin();
    registry = createRegistry();
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession session = registry.getSession(CLIENT_ID);

    registry.logout(CLIENT_ID, USER);

    verify(sessionManager, timeout(2000)).removeCurrSessionForMqtt(session);
    verify(sessionManager, timeout(2000)).closeSession(eq(session), any(LongConsumer.class));
    assertNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void logoutIgnoresNotificationOfAnotherUser() throws Exception {
    mockSuccessfulLogin();
    registry = createRegistry();
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));

    // A late connection-lost notification of an earlier connection with another user.
    registry.logout(CLIENT_ID, OTHER_USER);

    Thread.sleep(100);
    verify(sessionManager, never()).removeCurrSessionForMqtt(any());
    verify(sessionManager, never()).closeSession(any(), any(LongConsumer.class));
    assertNotNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void queuedPublishAfterDisconnectKeepsItsOriginalLoginDuringGracePeriod() {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 200L);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession oldSession = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, OTHER_USER, PASSWORD));
    MqttClientSession newSession = registry.getSession(CLIENT_ID);

    registry.logout(CLIENT_ID, USER);

    // A queued callback still carries the old username after the disconnect callback runs.
    assertSame(oldSession, registry.getSession(CLIENT_ID, USER));
    assertSame(newSession, registry.getSession(CLIENT_ID, OTHER_USER));
    verify(sessionManager, timeout(2000)).closeSession(eq(oldSession), any(LongConsumer.class));
    assertNull(registry.getSession(CLIENT_ID, USER));
    assertSame(newSession, registry.getSession(CLIENT_ID, OTHER_USER));
    verify(sessionManager, never()).closeSession(eq(newSession), any(LongConsumer.class));
  }

  @Test
  public void delayedLogoutClosesOldGenerationWhenUsernameIsUnchanged() {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 200L);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession secondSession = registry.getSession(CLIENT_ID);

    // New publishes use the replacement generation, while the old connection's delayed
    // notification still retires the oldest generation for the shared username.
    assertSame(secondSession, registry.getSession(CLIENT_ID, USER));

    registry.logout(CLIENT_ID, USER);

    verify(sessionManager, timeout(2000)).removeCurrSessionForMqtt(firstSession);
    verify(sessionManager, timeout(2000)).closeSession(eq(firstSession), any(LongConsumer.class));
    assertSame(secondSession, registry.getSession(CLIENT_ID));
    assertSame(secondSession, registry.getSession(CLIENT_ID, USER));
    verify(sessionManager, never()).removeCurrSessionForMqtt(secondSession);
    verify(sessionManager, never()).closeSession(eq(secondSession), any(LongConsumer.class));
  }

  @Test
  public void cleanupOfOldGenerationPreservesReplacementConnectedDuringGracePeriod() {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 200L);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);

    registry.logout(CLIENT_ID, USER);
    // A replacement session is created before the old generation is cleaned up.
    assertTrue(registry.login(CLIENT_ID, OTHER_USER, PASSWORD));
    MqttClientSession secondSession = registry.getSession(CLIENT_ID);

    verify(sessionManager, timeout(2000)).removeCurrSessionForMqtt(firstSession);
    assertSame(secondSession, registry.getSession(CLIENT_ID));
    assertSame(secondSession, registry.getSession(CLIENT_ID, OTHER_USER));
  }

  @Test
  public void delayedCleanupDoesNotCloseReplacedSession() throws Exception {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 200L);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);

    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession secondSession = registry.getSession(CLIENT_ID);
    registry.logout(CLIENT_ID, USER);

    assertNotSame(firstSession, secondSession);
    Thread.sleep(400);
    verify(sessionManager, times(1)).closeSession(eq(firstSession), any(LongConsumer.class));
    verify(sessionManager, never()).closeSession(eq(secondSession), any(LongConsumer.class));
    assertSame(secondSession, registry.getSession(CLIENT_ID));
  }

  @Test
  public void cleanDisconnectAndConnectionLostCloseSessionOnce() {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 200L);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    registry.connectionEstablished(CLIENT_ID, USER);
    MqttClientSession session = registry.getSession(CLIENT_ID);

    // Moquette emits both notifications for the same channel on a clean disconnect.
    registry.logout(CLIENT_ID, USER);
    registry.connectionLost(CLIENT_ID, USER);

    verify(sessionManager, timeout(2000)).closeSession(eq(session), any(LongConsumer.class));
    verify(sessionManager, times(1)).removeCurrSessionForMqtt(session);
    verify(sessionManager, times(1)).closeSession(eq(session), any(LongConsumer.class));
    assertNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void duplicateConnectionLostAfterReconnectKeepsReplacementSessionForPublish() {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 500L);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    registry.connectionEstablished(CLIENT_ID, USER);
    MqttClientSession oldSession = registry.getSession(CLIENT_ID);

    // Clean disconnect notification of the old channel is processed first.
    registry.logout(CLIENT_ID, USER);

    // The client reconnects with the same identity before its second notification arrives.
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    registry.connectionEstablished(CLIENT_ID, USER);
    MqttClientSession replacementSession = registry.getSession(CLIENT_ID);
    assertNotSame(oldSession, replacementSession);

    // Moquette also reports the old channel as connection lost; it must not retire the
    // replacement generation.
    registry.connectionLost(CLIENT_ID, USER);

    verify(sessionManager, timeout(3000)).closeSession(eq(oldSession), any(LongConsumer.class));
    verify(sessionManager, times(1)).removeCurrSessionForMqtt(oldSession);
    verify(sessionManager, never()).removeCurrSessionForMqtt(replacementSession);
    verify(sessionManager, never()).closeSession(eq(replacementSession), any(LongConsumer.class));

    // A QoS 1 publish after the grace period still resolves the replacement session.
    assertSame(replacementSession, registry.getSession(CLIENT_ID));
    assertSame(replacementSession, registry.getSession(CLIENT_ID, USER));
  }

  @Test
  public void connectionLostBeforeCleanDisconnectAfterReconnectKeepsReplacementSession()
      throws Exception {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 500L);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    registry.connectionEstablished(CLIENT_ID, USER);
    MqttClientSession oldSession = registry.getSession(CLIENT_ID);

    registry.connectionLost(CLIENT_ID, USER);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    registry.connectionEstablished(CLIENT_ID, USER);
    MqttClientSession replacementSession = registry.getSession(CLIENT_ID);

    // The paired clean disconnect callback of the old channel is still a no-op.
    registry.logout(CLIENT_ID, USER);

    verify(sessionManager, timeout(3000)).closeSession(eq(oldSession), any(LongConsumer.class));
    verify(sessionManager, times(1)).closeSession(eq(oldSession), any(LongConsumer.class));
    verify(sessionManager, never()).closeSession(eq(replacementSession), any(LongConsumer.class));
    assertSame(replacementSession, registry.getSession(CLIENT_ID, USER));
  }

  @Test
  public void delayedConnectNotificationsActivateTheirOriginatingGenerations() {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 500L);
    byte[] firstToken = new byte[] {1};
    byte[] secondToken = new byte[] {2};
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD, firstToken));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD, secondToken));
    MqttClientSession secondSession = registry.getSession(CLIENT_ID);
    assertNotSame(firstSession, secondSession);

    // Both logins completed before the first CONNECT callback; callbacks arrive in FIFO order with
    // the first connection's loss callback between them.
    registry.connectionEstablished(CLIENT_ID, USER, firstToken);
    registry.connectionLost(CLIENT_ID, USER);
    registry.connectionEstablished(CLIENT_ID, USER, secondToken);

    verify(sessionManager, timeout(3000)).closeSession(eq(firstSession), any(LongConsumer.class));
    verify(sessionManager, never()).closeSession(eq(secondSession), any(LongConsumer.class));
    assertSame(secondSession, registry.getSession(CLIENT_ID));
    assertSame(secondSession, registry.getSession(CLIENT_ID, USER));
  }

  @Test
  public void delayedSuccessfulReconnectSurvivesConnectCompletionTimeout() throws Exception {
    mockSuccessfulLogin();
    AtomicReference<String> connectedConnectionId = new AtomicReference<>("connection-1");
    registry =
        new MqttSessionRegistry(
            sessionManager,
            SqlDialect.TREE,
            clientId -> connectedConnectionId.get(),
            queryId -> {},
            20L,
            50L);
    byte[] firstToken = new byte[] {1};
    byte[] secondToken = new byte[] {2};
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD, firstToken));
    MqttClientSession oldSession = registry.getSession(CLIENT_ID);
    registry.connectionEstablished(CLIENT_ID, USER, firstToken);

    // The old connection is gone and the replacement received CONNACK, but both its CONNECT
    // callback and the old connection's loss callback are delayed past the completion timeout.
    connectedConnectionId.set("connection-2");
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD, secondToken));
    MqttClientSession replacementSession = registry.getSession(CLIENT_ID);
    assertNotSame(oldSession, replacementSession);

    Thread.sleep(150L);
    verify(sessionManager, never()).closeSession(eq(replacementSession), any(LongConsumer.class));
    verify(sessionManager, never()).closeSession(eq(oldSession), any(LongConsumer.class));

    // The delayed loss callback retires the old generation, and the delayed CONNECT callback of
    // the replacement activates its own generation.
    registry.connectionLost(CLIENT_ID, USER);
    registry.connectionEstablished(CLIENT_ID, USER, secondToken);

    verify(sessionManager, timeout(3000)).closeSession(eq(oldSession), any(LongConsumer.class));
    Thread.sleep(100L);
    verify(sessionManager, never()).closeSession(eq(replacementSession), any(LongConsumer.class));
    assertSame(replacementSession, registry.getSession(CLIENT_ID));
    assertSame(replacementSession, registry.getSession(CLIENT_ID, USER));
  }

  @Test
  public void incompleteConnectClosesItsSessionAfterTimeout() {
    mockSuccessfulLogin();
    registry = createRegistry(new AtomicBoolean(false), 20L, 50L);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession session = registry.getSession(CLIENT_ID);

    verify(sessionManager, timeout(2000)).closeSession(eq(session), any(LongConsumer.class));
    assertNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void completedConnectKeepsItsSessionAfterTimeout() throws Exception {
    mockSuccessfulLogin();
    registry = createRegistry(new AtomicBoolean(false), 20L, 50L);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession session = registry.getSession(CLIENT_ID);
    registry.connectionEstablished(CLIENT_ID, USER);

    Thread.sleep(120L);
    verify(sessionManager, never()).closeSession(eq(session), any(LongConsumer.class));
    assertSame(session, registry.getSession(CLIENT_ID));
  }

  @Test
  public void incompleteConnectWaitsWhileBrokerReportsClientConnected() throws Exception {
    mockSuccessfulLogin();
    AtomicBoolean clientConnected = new AtomicBoolean(true);
    registry = createRegistry(clientConnected, 20L, 50L);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession session = registry.getSession(CLIENT_ID);

    Thread.sleep(120L);
    verify(sessionManager, never()).closeSession(eq(session), any(LongConsumer.class));

    clientConnected.set(false);
    verify(sessionManager, timeout(2000)).closeSession(eq(session), any(LongConsumer.class));
    assertNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void incompleteReconnectClosesPendingSessionWhenPreviousConnectionRemainsActive() {
    mockSuccessfulLogin();
    registry = createRegistry(new AtomicBoolean(true), 20L, 50L);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession establishedSession = registry.getSession(CLIENT_ID);
    registry.connectionEstablished(CLIENT_ID, USER);

    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession incompleteSession = registry.getSession(CLIENT_ID);

    verify(sessionManager, timeout(2000))
        .closeSession(eq(incompleteSession), any(LongConsumer.class));
    assertSame(establishedSession, registry.getSession(CLIENT_ID));
    verify(sessionManager, never()).closeSession(eq(establishedSession), any(LongConsumer.class));
  }

  @Test
  public void retryAfterIncompleteConnectKeepsReplacementGeneration() {
    mockSuccessfulLogin();
    registry = createRegistry(new AtomicBoolean(true), 20L, 50L);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession incompleteSession = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession replacementSession = registry.getSession(CLIENT_ID);
    registry.connectionEstablished(CLIENT_ID, USER);

    assertNotSame(incompleteSession, replacementSession);
    verify(sessionManager, timeout(2000))
        .closeSession(eq(incompleteSession), any(LongConsumer.class));
    verify(sessionManager, never()).closeSession(eq(replacementSession), any(LongConsumer.class));
    assertSame(replacementSession, registry.getSession(CLIENT_ID));
    assertSame(replacementSession, registry.getSession(CLIENT_ID, USER));
  }

  @Test
  public void shutdownClosesRemainingSessions() {
    mockSuccessfulLogin();
    registry = createRegistry();
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    ArgumentCaptor<IClientSession> sessionCaptor = ArgumentCaptor.forClass(IClientSession.class);

    registry.shutdown();

    verify(sessionManager).removeCurrSessionForMqtt(any());
    verify(sessionManager).closeSession(sessionCaptor.capture(), any(LongConsumer.class));
    assertTrue(sessionCaptor.getValue() instanceof MqttClientSession);
    assertNull(registry.getSession(CLIENT_ID));
  }
}
