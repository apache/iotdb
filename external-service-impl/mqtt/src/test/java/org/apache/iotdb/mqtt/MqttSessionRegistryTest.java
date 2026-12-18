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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongConsumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class MqttSessionRegistryTest {

  private static final String CLIENT_ID = "client";
  private static final String USER = "user";
  private static final String PASSWORD = "password";

  private SessionManager sessionManager;
  private MqttSessionRegistry registry;

  private void mockSuccessfulLogin(String username) {
    sessionManager = mock(SessionManager.class);
    when(sessionManager.login(
            any(IClientSession.class),
            eq(username),
            anyString(),
            anyString(),
            eq(TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3),
            eq(ClientVersion.V_1_0),
            any(SqlDialect.class)))
        .thenAnswer(
            invocation -> {
              IClientSession session = invocation.getArgument(0);
              session.setUsername(username);
              session.setLogin(true);
              BasicOpenSessionResp response = new BasicOpenSessionResp();
              response.setCode(TSStatusCode.SUCCESS_STATUS.getStatusCode());
              return response;
            });
  }

  private MqttSessionRegistry createRegistry(AtomicBoolean clientConnected) {
    return new MqttSessionRegistry(
        sessionManager, SqlDialect.TREE, clientId -> clientConnected.get(), queryId -> {}, 0L);
  }

  private MqttSessionRegistry createRegistry(
      AtomicBoolean clientConnected, long cleanupDelayMillis, long connectCompletionTimeoutMillis) {
    return new MqttSessionRegistry(
        sessionManager,
        SqlDialect.TREE,
        clientId -> clientConnected.get(),
        queryId -> {},
        cleanupDelayMillis,
        connectCompletionTimeoutMillis);
  }

  @After
  public void tearDown() {
    if (registry != null) {
      registry.shutdown();
    }
  }

  @Test
  public void loginIfAbsentLogsInAndRegistersSessionOnce() {
    mockSuccessfulLogin(USER);
    registry = createRegistry(new AtomicBoolean(false));

    assertTrue(registry.loginIfAbsent(CLIENT_ID, USER, PASSWORD));
    assertTrue(registry.loginIfAbsent(CLIENT_ID, USER, PASSWORD));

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
    registry = createRegistry(new AtomicBoolean(false));

    assertFalse(registry.loginIfAbsent(CLIENT_ID, USER, PASSWORD));
    assertNull(registry.getSession(CLIENT_ID));
    verify(sessionManager, never()).registerSessionForMqtt(any());
  }

  @Test
  public void logoutClosesDisconnectedSession() {
    mockSuccessfulLogin(USER);
    registry = createRegistry(new AtomicBoolean(false));
    assertTrue(registry.loginIfAbsent(CLIENT_ID, USER, PASSWORD));
    registry.connectionEstablished(CLIENT_ID, USER);
    MqttClientSession session = registry.getSession(CLIENT_ID);

    registry.logout(CLIENT_ID, USER);

    verify(sessionManager, timeout(2000)).removeCurrSessionForMqtt(session);
    verify(sessionManager, timeout(2000)).closeSession(eq(session), any(LongConsumer.class));
    assertNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void logoutIgnoresNotificationOfAnotherUser() throws Exception {
    mockSuccessfulLogin(USER);
    registry = createRegistry(new AtomicBoolean(false));
    assertTrue(registry.loginIfAbsent(CLIENT_ID, USER, PASSWORD));

    registry.logout(CLIENT_ID, "other-user");

    Thread.sleep(100);
    verify(sessionManager, never()).removeCurrSessionForMqtt(any());
    verify(sessionManager, never()).closeSession(any(), any(LongConsumer.class));
    assertNotNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void logoutKeepsSessionWhileClientIsConnected() throws Exception {
    mockSuccessfulLogin(USER);
    AtomicBoolean clientConnected = new AtomicBoolean(true);
    registry = createRegistry(clientConnected);
    assertTrue(registry.loginIfAbsent(CLIENT_ID, USER, PASSWORD));
    registry.connectionEstablished(CLIENT_ID, USER);

    registry.logout(CLIENT_ID, USER);

    verify(sessionManager, after(200).never()).removeCurrSessionForMqtt(any());
    assertNotNull(registry.getSession(CLIENT_ID));

    clientConnected.set(false);
    registry.logout(CLIENT_ID, USER);
    verify(sessionManager, timeout(2000)).removeCurrSessionForMqtt(any());
    assertNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void cleanupIsCancelledWhenClientConnectsDuringGracePeriod() {
    mockSuccessfulLogin(USER);
    AtomicBoolean clientConnected = new AtomicBoolean(false);
    registry = createRegistry(clientConnected, 200L, 30000L);
    assertTrue(registry.loginIfAbsent(CLIENT_ID, USER, PASSWORD));
    registry.connectionEstablished(CLIENT_ID, USER);

    registry.logout(CLIENT_ID, USER);
    // A newer connection completes its handshake before the grace period expires.
    clientConnected.set(true);

    verify(sessionManager, after(500).never()).removeCurrSessionForMqtt(any());
    assertNotNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void shutdownClosesRemainingSessions() {
    mockSuccessfulLogin(USER);
    registry = createRegistry(new AtomicBoolean(false));
    assertTrue(registry.loginIfAbsent(CLIENT_ID, USER, PASSWORD));
    ArgumentCaptor<IClientSession> sessionCaptor = ArgumentCaptor.forClass(IClientSession.class);

    registry.shutdown();

    verify(sessionManager).removeCurrSessionForMqtt(any());
    verify(sessionManager).closeSession(sessionCaptor.capture(), any(LongConsumer.class));
    assertTrue(sessionCaptor.getValue() instanceof MqttClientSession);
    assertNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void incompleteConnectClosesItsSessionAfterTimeout() {
    mockSuccessfulLogin(USER);
    registry = createRegistry(new AtomicBoolean(false), 0L, 100L);

    assertTrue(registry.loginIfAbsent(CLIENT_ID, USER, PASSWORD));
    MqttClientSession session = registry.getSession(CLIENT_ID);

    verify(sessionManager, timeout(2000)).removeCurrSessionForMqtt(session);
    verify(sessionManager, timeout(2000)).closeSession(eq(session), any(LongConsumer.class));
    assertNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void completedConnectKeepsItsSessionAfterTimeout() {
    mockSuccessfulLogin(USER);
    registry = createRegistry(new AtomicBoolean(false), 0L, 100L);

    assertTrue(registry.loginIfAbsent(CLIENT_ID, USER, PASSWORD));
    MqttClientSession session = registry.getSession(CLIENT_ID);
    registry.connectionEstablished(CLIENT_ID, USER);

    verify(sessionManager, after(300).never()).removeCurrSessionForMqtt(any());
    assertEquals(session, registry.getSession(CLIENT_ID));
  }

  @Test
  public void incompleteConnectIsClosedAfterConnectedSocketDisconnects() {
    mockSuccessfulLogin(USER);
    AtomicBoolean clientConnected = new AtomicBoolean(true);
    CountDownLatch connectivityChecks = new CountDownLatch(2);
    CountDownLatch disconnectedCheck = new CountDownLatch(1);
    registry =
        new MqttSessionRegistry(
            sessionManager,
            SqlDialect.TREE,
            clientId -> {
              boolean connected = clientConnected.get();
              if (connected) {
                connectivityChecks.countDown();
              } else {
                disconnectedCheck.countDown();
              }
              return connected;
            },
            queryId -> {},
            100L,
            100L);

    assertTrue(registry.loginIfAbsent(CLIENT_ID, USER, PASSWORD));
    MqttClientSession session = registry.getSession(CLIENT_ID);

    try {
      assertTrue(connectivityChecks.await(2, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
    clientConnected.set(false);
    try {
      assertTrue(disconnectedCheck.await(2, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }

    verify(sessionManager, timeout(2000)).removeCurrSessionForMqtt(session);
    verify(sessionManager, timeout(2000)).closeSession(eq(session), any(LongConsumer.class));
    assertNull(registry.getSession(CLIENT_ID));
  }
}
