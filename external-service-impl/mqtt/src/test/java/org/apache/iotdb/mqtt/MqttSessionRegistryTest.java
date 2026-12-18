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
    return new MqttSessionRegistry(
        sessionManager, SqlDialect.TREE, queryId -> {}, 0L);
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
    registry.connected(CLIENT_ID, USER);
    assertTrue(registry.login(CLIENT_ID, OTHER_USER, PASSWORD));
    MqttClientSession secondSession = registry.getSession(CLIENT_ID);

    assertNotSame(firstSession, secondSession);
    assertEquals(OTHER_USER, secondSession.getUsername());
    verify(sessionManager, times(2)).registerSessionForMqtt(any(IClientSession.class));
    assertSame(firstSession, registry.getSession(CLIENT_ID, USER));
    assertNull(registry.getSession(CLIENT_ID, OTHER_USER));
    registry.connected(CLIENT_ID, OTHER_USER);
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
    registry.connected(CLIENT_ID, USER);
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
    registry.connected(CLIENT_ID, USER);

    // A late connection-lost notification of an earlier connection with another user.
    registry.logout(CLIENT_ID, OTHER_USER);

    Thread.sleep(100);
    verify(sessionManager, never()).removeCurrSessionForMqtt(any());
    verify(sessionManager, never()).closeSession(any(), any(LongConsumer.class));
    assertNotNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void delayedLogoutClosesOldGenerationWhenUsernameIsUnchanged() {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 200L);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);
    registry.connected(CLIENT_ID, USER);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession secondSession = registry.getSession(CLIENT_ID);

    // A publish already queued from the old connection runs before the replacement's CONNECT
    // callback and therefore keeps the old generation.
    assertSame(firstSession, registry.getSession(CLIENT_ID, USER));
    registry.connected(CLIENT_ID, USER);
    assertSame(secondSession, registry.getSession(CLIENT_ID, USER));

    // The old connection's notification arrives after its replacement is active.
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
    registry =
        new MqttSessionRegistry(
            sessionManager, SqlDialect.TREE, queryId -> {}, 200L);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);
    registry.connected(CLIENT_ID, USER);

    registry.logout(CLIENT_ID, USER);
    // A replacement session is created and its CONNECT callback runs before cleanup.
    assertTrue(registry.login(CLIENT_ID, OTHER_USER, PASSWORD));
    MqttClientSession secondSession = registry.getSession(CLIENT_ID);
    registry.connected(CLIENT_ID, OTHER_USER);

    verify(sessionManager, timeout(2000)).removeCurrSessionForMqtt(firstSession);
    assertSame(secondSession, registry.getSession(CLIENT_ID));
    assertSame(secondSession, registry.getSession(CLIENT_ID, OTHER_USER));
  }

  @Test
  public void delayedCleanupDoesNotCloseReplacedSession() throws Exception {
    mockSuccessfulLogin();
    registry =
        new MqttSessionRegistry(
            sessionManager, SqlDialect.TREE, queryId -> {}, 200L);
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);
    registry.connected(CLIENT_ID, USER);

    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    MqttClientSession secondSession = registry.getSession(CLIENT_ID);
    registry.connected(CLIENT_ID, USER);
    registry.logout(CLIENT_ID, USER);

    assertNotSame(firstSession, secondSession);
    Thread.sleep(400);
    verify(sessionManager, times(1)).closeSession(eq(firstSession), any(LongConsumer.class));
    verify(sessionManager, never()).closeSession(eq(secondSession), any(LongConsumer.class));
    assertSame(secondSession, registry.getSession(CLIENT_ID));
  }

  @Test
  public void shutdownClosesRemainingSessions() {
    mockSuccessfulLogin();
    registry = createRegistry();
    assertTrue(registry.login(CLIENT_ID, USER, PASSWORD));
    registry.connected(CLIENT_ID, USER);
    ArgumentCaptor<IClientSession> sessionCaptor = ArgumentCaptor.forClass(IClientSession.class);

    registry.shutdown();

    verify(sessionManager).removeCurrSessionForMqtt(any());
    verify(sessionManager).closeSession(sessionCaptor.capture(), any(LongConsumer.class));
    assertTrue(sessionCaptor.getValue() instanceof MqttClientSession);
    assertNull(registry.getSession(CLIENT_ID));
  }
}
