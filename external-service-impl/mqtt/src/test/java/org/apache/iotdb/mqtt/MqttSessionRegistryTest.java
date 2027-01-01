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

import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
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
  private static final String SECOND_CLIENT_ID = "second-client";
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
      AtomicReference<String> brokerToken, long cleanupDelayMillis, long connectTimeoutMillis) {
    return new MqttSessionRegistry(
        sessionManager,
        SqlDialect.TREE,
        clientId -> brokerToken.get(),
        queryId -> {},
        cleanupDelayMillis,
        connectTimeoutMillis);
  }

  private MqttSessionRegistry createRegistry(int maxConnection) {
    return createRegistry(maxConnection, 0L);
  }

  private MqttSessionRegistry createRegistry(int maxConnection, long cleanupDelayMillis) {
    return new MqttSessionRegistry(
        sessionManager,
        SqlDialect.TREE,
        null,
        queryId -> {},
        cleanupDelayMillis,
        MqttSessionRegistry.DEFAULT_CONNECT_COMPLETION_TIMEOUT_MILLIS,
        maxConnection);
  }

  /** Simulates the fresh username String Netty decodes for every CONNECT. */
  private static String newConnectionToken(String username) {
    return new String(username);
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
    String token = newConnectionToken(USER);

    assertTrue(registry.login(CLIENT_ID, token, PASSWORD));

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
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(OTHER_USER);

    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, secondToken, PASSWORD));
    MqttClientSession secondSession = registry.getSession(CLIENT_ID);

    assertNotSame(firstSession, secondSession);
    assertEquals(OTHER_USER, secondSession.getUsername());
    verify(sessionManager, times(2)).registerSessionForMqtt(any(IClientSession.class));
    assertSame(firstSession, registry.getSession(CLIENT_ID, firstToken));
    assertSame(secondSession, registry.getSession(CLIENT_ID, secondToken));
    verify(sessionManager, never()).removeCurrSessionForMqtt(firstSession);
    verify(sessionManager, never()).closeSession(eq(firstSession), any(LongConsumer.class));
    verify(sessionManager, never()).removeCurrSessionForMqtt(secondSession);
    verify(sessionManager, never()).closeSession(eq(secondSession), any(LongConsumer.class));
  }

  @Test
  public void maxConnectionLimitReleasesSlotOnDisconnectBeforeSessionCleanup() {
    mockSuccessfulLogin();
    registry = createRegistry(1, 500L);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(OTHER_USER);

    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);
    assertFalse(registry.login(SECOND_CLIENT_ID, secondToken, PASSWORD));
    // A rejected login must not create an IoTDB session or disturb the existing connection.
    verify(sessionManager, times(1)).registerSessionForMqtt(any());
    assertSame(firstSession, registry.getSession(CLIENT_ID));

    registry.logout(CLIENT_ID, firstToken);
    assertTrue(registry.login(SECOND_CLIENT_ID, secondToken, PASSWORD));
    verify(sessionManager, timeout(2000)).closeSession(eq(firstSession), any(LongConsumer.class));

    assertSame(secondToken, registry.getSession(SECOND_CLIENT_ID, secondToken).getUsername());
  }

  @Test
  public void sameClientIdCanTakeOverConnectionSlotAtMaximum() {
    mockSuccessfulLogin();
    registry = createRegistry(1, 500L);
    String firstToken = newConnectionToken(USER);
    String replacementToken = newConnectionToken(USER);

    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID, firstToken);
    assertTrue(registry.login(CLIENT_ID, replacementToken, PASSWORD));
    MqttClientSession replacementSession = registry.getSession(CLIENT_ID, replacementToken);
    assertNotSame(firstSession, replacementSession);

    assertFalse(registry.login("other-client", newConnectionToken(USER), PASSWORD));
    registry.logout(CLIENT_ID, firstToken);
    assertFalse(registry.login("other-client", newConnectionToken(USER), PASSWORD));
    registry.logout(CLIENT_ID, replacementToken);
    assertTrue(registry.login("other-client", newConnectionToken(USER), PASSWORD));
  }

  @Test
  public void sameClientIdCannotTakeOverConnectionSlotForDifferentUserAtMaximum() {
    mockSuccessfulLogin();
    registry = createRegistry(1, 500L);
    String firstToken = newConnectionToken(USER);
    String otherUserToken = newConnectionToken(OTHER_USER);

    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID, firstToken);
    assertFalse(registry.login(CLIENT_ID, otherUserToken, PASSWORD));

    assertSame(firstSession, registry.getSession(CLIENT_ID));
    assertNull(registry.getSession(CLIENT_ID, otherUserToken));
    verify(sessionManager, never()).closeSession(any(), any(LongConsumer.class));

    registry.logout(CLIENT_ID, firstToken);
    assertTrue(registry.login(CLIENT_ID, otherUserToken, PASSWORD));
    assertEquals(OTHER_USER, registry.getSession(CLIENT_ID, otherUserToken).getUsername());
  }

  @Test
  public void concurrentSameClientTakeoversKeepConnectionCountConsistent() throws Exception {
    mockSuccessfulLogin();
    registry = createRegistry(1);
    ExecutorService executor = Executors.newFixedThreadPool(8);
    CountDownLatch start = new CountDownLatch(1);
    List<String> tokens = new ArrayList<>();
    List<Future<Boolean>> logins = new ArrayList<>();
    try {
      for (int i = 0; i < 8; i++) {
        String token = newConnectionToken(USER);
        tokens.add(token);
        logins.add(
            executor.submit(
                () -> {
                  start.await();
                  return registry.login(CLIENT_ID, token, PASSWORD);
                }));
      }
      start.countDown();
      for (Future<Boolean> login : logins) {
        assertTrue(login.get(10, TimeUnit.SECONDS));
      }

      assertFalse(registry.login("other-client", newConnectionToken(USER), PASSWORD));
      for (int i = 0; i < tokens.size() - 1; i++) {
        registry.logout(CLIENT_ID, tokens.get(i));
      }
      assertFalse(registry.login("other-client", newConnectionToken(USER), PASSWORD));
      registry.logout(CLIENT_ID, tokens.get(tokens.size() - 1));
      assertTrue(registry.login("other-client", newConnectionToken(USER), PASSWORD));
    } finally {
      executor.shutdownNow();
    }
  }

  @Test(timeout = 20_000)
  public void overlappingLoginSharesReservedSlotWhileFirstLoginIsInProgress() throws Exception {
    sessionManager = mock(SessionManager.class);
    CountDownLatch firstLoginEntered = new CountDownLatch(1);
    CountDownLatch releaseFirstLogin = new CountDownLatch(1);
    AtomicInteger loginCalls = new AtomicInteger();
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
              if (loginCalls.getAndIncrement() == 0) {
                firstLoginEntered.countDown();
                assertTrue(releaseFirstLogin.await(10, TimeUnit.SECONDS));
              }
              BasicOpenSessionResp response = new BasicOpenSessionResp();
              response.setCode(TSStatusCode.SUCCESS_STATUS.getStatusCode());
              return response;
            });
    registry = createRegistry(1);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(USER);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<Boolean> firstLogin =
          executor.submit(() -> registry.login(CLIENT_ID, firstToken, PASSWORD));
      assertTrue(firstLoginEntered.await(10, TimeUnit.SECONDS));
      // While the first login is blocked inside SessionManager.login, an overlapping login for
      // the same client ID and user must neither wait for it nor need another connection slot.
      assertTrue(registry.login(CLIENT_ID, secondToken, PASSWORD));
      assertNotNull(registry.getSession(CLIENT_ID, secondToken));

      releaseFirstLogin.countDown();
      assertTrue(firstLogin.get(10, TimeUnit.SECONDS));
      assertNotNull(registry.getSession(CLIENT_ID, firstToken));

      // Both generations share the single slot: it stays taken until both are disconnected.
      assertFalse(registry.login(SECOND_CLIENT_ID, newConnectionToken(OTHER_USER), PASSWORD));
      registry.logout(CLIENT_ID, firstToken);
      assertFalse(registry.login(SECOND_CLIENT_ID, newConnectionToken(OTHER_USER), PASSWORD));
      registry.logout(CLIENT_ID, secondToken);
      assertTrue(registry.login(SECOND_CLIENT_ID, newConnectionToken(OTHER_USER), PASSWORD));
    } finally {
      releaseFirstLogin.countDown();
      executor.shutdownNow();
    }
  }

  @Test(timeout = 20_000)
  public void failedOverlappingLoginReleasesOnlyItsSharedSlotReference() throws Exception {
    sessionManager = mock(SessionManager.class);
    CountDownLatch firstLoginEntered = new CountDownLatch(1);
    CountDownLatch releaseFirstLogin = new CountDownLatch(1);
    AtomicInteger loginCalls = new AtomicInteger();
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
              BasicOpenSessionResp response = new BasicOpenSessionResp();
              int call = loginCalls.getAndIncrement();
              if (call == 0) {
                IClientSession session = invocation.getArgument(0);
                session.setUsername(invocation.getArgument(1));
                session.setLogin(true);
                firstLoginEntered.countDown();
                assertTrue(releaseFirstLogin.await(10, TimeUnit.SECONDS));
                response.setCode(TSStatusCode.SUCCESS_STATUS.getStatusCode());
              } else if (call == 1) {
                response.setCode(TSStatusCode.USER_LOGIN_LOCKED.getStatusCode());
              } else {
                IClientSession session = invocation.getArgument(0);
                session.setUsername(invocation.getArgument(1));
                session.setLogin(true);
                response.setCode(TSStatusCode.SUCCESS_STATUS.getStatusCode());
              }
              return response;
            });
    registry = createRegistry(1);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(USER);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<Boolean> firstLogin =
          executor.submit(() -> registry.login(CLIENT_ID, firstToken, PASSWORD));
      assertTrue(firstLoginEntered.await(10, TimeUnit.SECONDS));
      assertFalse(registry.login(CLIENT_ID, secondToken, PASSWORD));
      assertNull(registry.getSession(CLIENT_ID, secondToken));

      releaseFirstLogin.countDown();
      assertTrue(firstLogin.get(10, TimeUnit.SECONDS));
      // The failed login released only its own reference; the first login still holds the slot.
      assertNotNull(registry.getSession(CLIENT_ID, firstToken));
      assertFalse(registry.login(SECOND_CLIENT_ID, newConnectionToken(OTHER_USER), PASSWORD));
      registry.logout(CLIENT_ID, firstToken);
      assertTrue(registry.login(SECOND_CLIENT_ID, newConnectionToken(OTHER_USER), PASSWORD));
    } finally {
      releaseFirstLogin.countDown();
      executor.shutdownNow();
    }
  }

  @Test(timeout = 20_000)
  public void overlappingLoginForDifferentUserDoesNotShareReservedSlot() throws Exception {
    sessionManager = mock(SessionManager.class);
    CountDownLatch firstLoginEntered = new CountDownLatch(1);
    CountDownLatch releaseFirstLogin = new CountDownLatch(1);
    when(sessionManager.login(
            any(IClientSession.class),
            eq(USER),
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
              firstLoginEntered.countDown();
              assertTrue(releaseFirstLogin.await(10, TimeUnit.SECONDS));
              BasicOpenSessionResp response = new BasicOpenSessionResp();
              response.setCode(TSStatusCode.SUCCESS_STATUS.getStatusCode());
              return response;
            });
    registry = createRegistry(1);
    String firstToken = newConnectionToken(USER);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<Boolean> firstLogin =
          executor.submit(() -> registry.login(CLIENT_ID, firstToken, PASSWORD));
      assertTrue(firstLoginEntered.await(10, TimeUnit.SECONDS));
      // The in-flight USER login owns the only slot; another user for the same client ID must not
      // share its reservation and is rejected without starting another login.
      assertFalse(registry.login(CLIENT_ID, newConnectionToken(OTHER_USER), PASSWORD));
      verify(sessionManager, never())
          .login(
              any(IClientSession.class),
              eq(OTHER_USER),
              anyString(),
              anyString(),
              any(TSProtocolVersion.class),
              any(ClientVersion.class),
              any(SqlDialect.class));

      releaseFirstLogin.countDown();
      assertTrue(firstLogin.get(10, TimeUnit.SECONDS));
      assertNotNull(registry.getSession(CLIENT_ID, firstToken));
    } finally {
      releaseFirstLogin.countDown();
      executor.shutdownNow();
    }
  }

  @Test(timeout = 20_000)
  public void shutdownDuringLoginReleasesReservationAndClosesCreatedSession() throws Exception {
    sessionManager = mock(SessionManager.class);
    CountDownLatch loginEntered = new CountDownLatch(1);
    CountDownLatch releaseLogin = new CountDownLatch(1);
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
              loginEntered.countDown();
              assertTrue(releaseLogin.await(10, TimeUnit.SECONDS));
              BasicOpenSessionResp response = new BasicOpenSessionResp();
              response.setCode(TSStatusCode.SUCCESS_STATUS.getStatusCode());
              return response;
            });
    registry = createRegistry(1);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<Boolean> login =
          executor.submit(() -> registry.login(CLIENT_ID, newConnectionToken(USER), PASSWORD));
      assertTrue(loginEntered.await(10, TimeUnit.SECONDS));
      registry.shutdown();
      releaseLogin.countDown();
      assertFalse(login.get(10, TimeUnit.SECONDS));
      verify(sessionManager, timeout(2000)).closeSession(any(), any(LongConsumer.class));
    } finally {
      releaseLogin.countDown();
      executor.shutdownNow();
    }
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
    registry = createRegistry(1);

    assertFalse(registry.login(CLIENT_ID, newConnectionToken(USER), PASSWORD));
    assertFalse(registry.login(CLIENT_ID, newConnectionToken(USER), PASSWORD));
    assertNull(registry.getSession(CLIENT_ID));
    verify(sessionManager, never()).registerSessionForMqtt(any());
    verify(sessionManager, times(2))
        .login(
            any(IClientSession.class),
            eq(USER),
            eq(PASSWORD),
            anyString(),
            eq(TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3),
            eq(ClientVersion.V_1_0),
            eq(SqlDialect.TREE));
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
    // Leave room for the second login so that it exercises the failed-session-login path instead
    // of being rejected by the connection limit for a different user.
    registry = createRegistry(2);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(USER);

    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    MqttClientSession session = registry.getSession(CLIENT_ID);
    assertFalse(registry.login(CLIENT_ID, newConnectionToken(OTHER_USER), PASSWORD));

    assertSame(session, registry.getSession(CLIENT_ID));
    // The failed login must release the slot it acquired, so a second client still fits.
    assertTrue(registry.login(SECOND_CLIENT_ID, secondToken, PASSWORD));
    verify(sessionManager, times(1))
        .login(
            any(IClientSession.class),
            eq(OTHER_USER),
            eq(PASSWORD),
            anyString(),
            any(TSProtocolVersion.class),
            any(ClientVersion.class),
            any(SqlDialect.class));
    verify(sessionManager, never()).removeCurrSessionForMqtt(any());
    verify(sessionManager, never()).closeSession(any(), any(LongConsumer.class));
  }

  @Test
  public void connectionLostReleasesConnectionSlot() {
    mockSuccessfulLogin();
    registry = createRegistry(1, 500L);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(OTHER_USER);

    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    assertFalse(registry.login(SECOND_CLIENT_ID, secondToken, PASSWORD));

    registry.connectionLost(CLIENT_ID, firstToken);
    assertTrue(registry.login(SECOND_CLIENT_ID, secondToken, PASSWORD));
  }

  @Test
  public void incompleteConnectReleasesConnectionSlotAfterTimeout() {
    mockSuccessfulLogin();
    registry =
        new MqttSessionRegistry(
            sessionManager, SqlDialect.TREE, clientId -> null, queryId -> {}, 20L, 50L, 1);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(OTHER_USER);

    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);
    assertFalse(registry.login(SECOND_CLIENT_ID, secondToken, PASSWORD));

    verify(sessionManager, timeout(2000)).closeSession(eq(firstSession), any(LongConsumer.class));
    assertTrue(registry.login(SECOND_CLIENT_ID, secondToken, PASSWORD));
  }

  @Test
  public void replacedConnectionReleasesConnectionSlotWithoutLossCallback() {
    mockSuccessfulLogin();
    AtomicReference<String> brokerToken = new AtomicReference<>();
    registry =
        new MqttSessionRegistry(
            sessionManager,
            SqlDialect.TREE,
            clientId -> brokerToken.get(),
            queryId -> {},
            20L,
            30000L,
            1);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(USER);
    String otherClientToken = newConnectionToken(OTHER_USER);

    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    brokerToken.set(firstToken);
    registry.connectionEstablished(CLIENT_ID, firstToken);
    MqttClientSession firstSession = registry.getSession(CLIENT_ID, firstToken);

    // The same client ID and user reconnects while the broker omits the old loss callback.
    assertTrue(registry.login(CLIENT_ID, secondToken, PASSWORD));
    brokerToken.set(secondToken);
    registry.connectionEstablished(CLIENT_ID, secondToken);

    verify(sessionManager, timeout(2000)).closeSession(eq(firstSession), any(LongConsumer.class));
    // The replacement still holds the shared slot.
    assertFalse(registry.login(SECOND_CLIENT_ID, otherClientToken, PASSWORD));
    registry.logout(CLIENT_ID, secondToken);
    assertTrue(registry.login(SECOND_CLIENT_ID, otherClientToken, PASSWORD));
  }

  @Test
  public void logoutClosesDisconnectedSession() {
    mockSuccessfulLogin();
    registry = createRegistry();
    String token = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, token, PASSWORD));
    MqttClientSession session = registry.getSession(CLIENT_ID);

    registry.logout(CLIENT_ID, token);

    verify(sessionManager, timeout(2000)).removeCurrSessionForMqtt(session);
    verify(sessionManager, timeout(2000)).closeSession(eq(session), any(LongConsumer.class));
    assertNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void logoutIgnoresNotificationOfAnotherUser() throws Exception {
    mockSuccessfulLogin();
    registry = createRegistry();
    String token = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, token, PASSWORD));

    // A late connection-lost notification of an earlier connection with another user.
    registry.logout(CLIENT_ID, newConnectionToken(OTHER_USER));

    Thread.sleep(100);
    verify(sessionManager, never()).removeCurrSessionForMqtt(any());
    verify(sessionManager, never()).closeSession(any(), any(LongConsumer.class));
    assertNotNull(registry.getSession(CLIENT_ID));
    assertSame(registry.getSession(CLIENT_ID), registry.getSession(CLIENT_ID, token));
  }

  @Test
  public void queuedPublishAfterDisconnectKeepsItsOriginalLoginDuringGracePeriod() {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 200L);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(OTHER_USER);
    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    MqttClientSession oldSession = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, secondToken, PASSWORD));
    MqttClientSession newSession = registry.getSession(CLIENT_ID);

    registry.logout(CLIENT_ID, firstToken);

    // A queued callback still carries the old connection's username reference after logout.
    assertSame(oldSession, registry.getSession(CLIENT_ID, firstToken));
    assertSame(newSession, registry.getSession(CLIENT_ID, secondToken));
    verify(sessionManager, timeout(2000)).closeSession(eq(oldSession), any(LongConsumer.class));
    assertNull(registry.getSession(CLIENT_ID, firstToken));
    assertSame(newSession, registry.getSession(CLIENT_ID, secondToken));
    verify(sessionManager, never()).closeSession(eq(newSession), any(LongConsumer.class));
  }

  @Test
  public void delayedLogoutClosesOldGenerationWhenUsernameIsUnchanged() {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 200L);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, secondToken, PASSWORD));
    MqttClientSession secondSession = registry.getSession(CLIENT_ID);

    // Even with identical username text, the reference identifies the old connection.
    assertSame(secondSession, registry.getSession(CLIENT_ID, secondToken));

    registry.logout(CLIENT_ID, firstToken);

    verify(sessionManager, timeout(2000)).removeCurrSessionForMqtt(firstSession);
    verify(sessionManager, timeout(2000)).closeSession(eq(firstSession), any(LongConsumer.class));
    assertSame(secondSession, registry.getSession(CLIENT_ID));
    assertSame(secondSession, registry.getSession(CLIENT_ID, secondToken));
    verify(sessionManager, never()).removeCurrSessionForMqtt(secondSession);
    verify(sessionManager, never()).closeSession(eq(secondSession), any(LongConsumer.class));
  }

  @Test
  public void cleanupOfOldGenerationPreservesReplacementConnectedDuringGracePeriod() {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 200L);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(OTHER_USER);
    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);

    registry.logout(CLIENT_ID, firstToken);
    // A replacement session is created before the old generation is cleaned up.
    assertTrue(registry.login(CLIENT_ID, secondToken, PASSWORD));
    MqttClientSession secondSession = registry.getSession(CLIENT_ID);

    verify(sessionManager, timeout(2000)).removeCurrSessionForMqtt(firstSession);
    assertSame(secondSession, registry.getSession(CLIENT_ID));
    assertSame(secondSession, registry.getSession(CLIENT_ID, secondToken));
  }

  @Test
  public void delayedCleanupDoesNotCloseReplacedSession() throws Exception {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 200L);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);

    assertTrue(registry.login(CLIENT_ID, secondToken, PASSWORD));
    MqttClientSession secondSession = registry.getSession(CLIENT_ID);
    registry.logout(CLIENT_ID, firstToken);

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
    String token = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, token, PASSWORD));
    registry.connectionEstablished(CLIENT_ID, token);
    MqttClientSession session = registry.getSession(CLIENT_ID);

    // Moquette emits both notifications for the same channel on a clean disconnect.
    registry.logout(CLIENT_ID, token);
    registry.connectionLost(CLIENT_ID, token);

    verify(sessionManager, timeout(2000)).closeSession(eq(session), any(LongConsumer.class));
    verify(sessionManager, times(1)).removeCurrSessionForMqtt(session);
    verify(sessionManager, times(1)).closeSession(eq(session), any(LongConsumer.class));
    assertNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void lateConnectionLostAfterRetiredGenerationRemovedKeepsReplacementSession()
      throws Exception {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 100L);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    registry.connectionEstablished(CLIENT_ID, firstToken);
    MqttClientSession oldSession = registry.getSession(CLIENT_ID);

    // The clean disconnect callback retires the old generation and cleanup removes it.
    registry.logout(CLIENT_ID, firstToken);
    verify(sessionManager, timeout(2000)).closeSession(eq(oldSession), any(LongConsumer.class));

    assertTrue(registry.login(CLIENT_ID, secondToken, PASSWORD));
    registry.connectionEstablished(CLIENT_ID, secondToken);
    MqttClientSession replacementSession = registry.getSession(CLIENT_ID);
    assertNotSame(oldSession, replacementSession);

    // Moquette's paired loss notification for the old channel arrives after its generation was
    // removed; it must be ignored instead of retiring the replacement generation.
    registry.connectionLost(CLIENT_ID, firstToken);
    Thread.sleep(200L);

    verify(sessionManager, times(1)).closeSession(eq(oldSession), any(LongConsumer.class));
    verify(sessionManager, never()).closeSession(eq(replacementSession), any(LongConsumer.class));
    assertSame(replacementSession, registry.getSession(CLIENT_ID));
    assertSame(replacementSession, registry.getSession(CLIENT_ID, secondToken));
  }

  @Test
  public void duplicateConnectionLostAfterReconnectKeepsReplacementSessionForPublish() {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 500L);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    registry.connectionEstablished(CLIENT_ID, firstToken);
    MqttClientSession oldSession = registry.getSession(CLIENT_ID);

    // Clean disconnect notification of the old channel is processed first.
    registry.logout(CLIENT_ID, firstToken);

    // The client reconnects with the same identity before its second notification arrives.
    assertTrue(registry.login(CLIENT_ID, secondToken, PASSWORD));
    registry.connectionEstablished(CLIENT_ID, secondToken);
    MqttClientSession replacementSession = registry.getSession(CLIENT_ID);
    assertNotSame(oldSession, replacementSession);

    // Moquette also reports the old channel as connection lost; it must not retire the
    // replacement generation.
    registry.connectionLost(CLIENT_ID, firstToken);

    verify(sessionManager, timeout(3000)).closeSession(eq(oldSession), any(LongConsumer.class));
    verify(sessionManager, times(1)).removeCurrSessionForMqtt(oldSession);
    verify(sessionManager, never()).removeCurrSessionForMqtt(replacementSession);
    verify(sessionManager, never()).closeSession(eq(replacementSession), any(LongConsumer.class));

    // A QoS 1 publish after the grace period still resolves the replacement session.
    assertSame(replacementSession, registry.getSession(CLIENT_ID));
    assertSame(replacementSession, registry.getSession(CLIENT_ID, secondToken));
  }

  @Test
  public void connectionLostBeforeCleanDisconnectAfterReconnectKeepsReplacementSession()
      throws Exception {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 500L);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    registry.connectionEstablished(CLIENT_ID, firstToken);
    MqttClientSession oldSession = registry.getSession(CLIENT_ID);

    registry.connectionLost(CLIENT_ID, firstToken);
    assertTrue(registry.login(CLIENT_ID, secondToken, PASSWORD));
    registry.connectionEstablished(CLIENT_ID, secondToken);
    MqttClientSession replacementSession = registry.getSession(CLIENT_ID);

    // The paired clean disconnect callback of the old channel is still a no-op.
    registry.logout(CLIENT_ID, firstToken);

    verify(sessionManager, timeout(3000)).closeSession(eq(oldSession), any(LongConsumer.class));
    verify(sessionManager, times(1)).closeSession(eq(oldSession), any(LongConsumer.class));
    verify(sessionManager, never()).closeSession(eq(replacementSession), any(LongConsumer.class));
    assertSame(replacementSession, registry.getSession(CLIENT_ID, secondToken));
  }

  @Test
  public void delayedConnectNotificationsActivateTheirOriginatingGenerations() {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 500L);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, secondToken, PASSWORD));
    MqttClientSession secondSession = registry.getSession(CLIENT_ID);
    assertNotSame(firstSession, secondSession);

    // Both logins completed before the first CONNECT callback; callbacks arrive in FIFO order with
    // the first connection's loss callback between them.
    registry.connectionEstablished(CLIENT_ID, firstToken);
    registry.connectionLost(CLIENT_ID, firstToken);
    registry.connectionEstablished(CLIENT_ID, secondToken);

    verify(sessionManager, timeout(3000)).closeSession(eq(firstSession), any(LongConsumer.class));
    verify(sessionManager, never()).closeSession(eq(secondSession), any(LongConsumer.class));
    assertSame(secondSession, registry.getSession(CLIENT_ID));
    assertSame(secondSession, registry.getSession(CLIENT_ID, secondToken));
  }

  @Test
  public void connectionLostBeforeDelayedConnectKeepsReplacementSession() {
    mockSuccessfulLogin();
    registry = new MqttSessionRegistry(sessionManager, SqlDialect.TREE, queryId -> {}, 200L);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, secondToken, PASSWORD));
    MqttClientSession secondSession = registry.getSession(CLIENT_ID);

    // CONNECT 2 activates session 2, then LOST 1 retires pending session 1, then delayed CONNECT 1
    // arrives for the already retired session 1.
    registry.connectionEstablished(CLIENT_ID, secondToken);
    registry.connectionLost(CLIENT_ID, firstToken);
    registry.connectionEstablished(CLIENT_ID, firstToken);

    verify(sessionManager, timeout(2000)).closeSession(eq(firstSession), any(LongConsumer.class));
    verify(sessionManager, never()).closeSession(eq(secondSession), any(LongConsumer.class));
    assertSame(secondSession, registry.getSession(CLIENT_ID));
    assertSame(secondSession, registry.getSession(CLIENT_ID, secondToken));
  }

  @Test
  public void delayedSuccessfulReconnectSurvivesConnectCompletionTimeout() throws Exception {
    mockSuccessfulLogin();
    AtomicReference<String> brokerToken = new AtomicReference<>();
    registry =
        new MqttSessionRegistry(
            sessionManager,
            SqlDialect.TREE,
            clientId -> brokerToken.get(),
            queryId -> {},
            20L,
            50L);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    MqttClientSession oldSession = registry.getSession(CLIENT_ID);
    brokerToken.set(firstToken);
    registry.connectionEstablished(CLIENT_ID, firstToken);

    // The replacement authenticates while the old connection is still the broker's connection.
    assertTrue(registry.login(CLIENT_ID, secondToken, PASSWORD));
    MqttClientSession replacementSession = registry.getSession(CLIENT_ID);
    assertNotSame(oldSession, replacementSession);

    // The replacement now owns a new broker connection, but both its CONNECT callback and the old
    // connection's loss callback are delayed past the completion timeout.
    brokerToken.set(secondToken);
    Thread.sleep(150L);
    verify(sessionManager, never()).closeSession(eq(replacementSession), any(LongConsumer.class));
    verify(sessionManager, never()).closeSession(eq(oldSession), any(LongConsumer.class));

    // The delayed loss callback retires the old generation, and the delayed CONNECT callback of
    // the replacement activates its own generation.
    registry.connectionLost(CLIENT_ID, firstToken);
    registry.connectionEstablished(CLIENT_ID, secondToken);

    verify(sessionManager, timeout(3000)).closeSession(eq(oldSession), any(LongConsumer.class));
    Thread.sleep(100L);
    verify(sessionManager, never()).closeSession(eq(replacementSession), any(LongConsumer.class));
    assertSame(replacementSession, registry.getSession(CLIENT_ID));
    assertSame(replacementSession, registry.getSession(CLIENT_ID, secondToken));
  }

  @Test
  public void delayedConnectOfFirstConnectionPreservesReplacementToken() throws Exception {
    mockSuccessfulLogin();
    AtomicReference<String> brokerToken = new AtomicReference<>();
    registry =
        new MqttSessionRegistry(
            sessionManager,
            SqlDialect.TREE,
            clientId -> brokerToken.get(),
            queryId -> {},
            20L,
            50L);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    MqttClientSession firstSession = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, secondToken, PASSWORD));
    MqttClientSession secondSession = registry.getSession(CLIENT_ID);
    assertNotSame(firstSession, secondSession);

    // Both handshakes finish, so the broker now has connection 2, before the first CONNECT
    // callback is processed.
    brokerToken.set(secondToken);
    registry.connectionEstablished(CLIENT_ID, firstToken);
    Thread.sleep(150L);

    // PUBLISH 1 can be queued after CONNECT 1 and before both LOST 1 and CONNECT 2.
    // Its login must survive even when earlier work takes longer than the grace period.
    assertSame(firstSession, registry.getSession(CLIENT_ID, firstToken));

    // A delayed CONNECT 1 must not retire connection 2, even when both logins have the same user.
    verify(sessionManager, never()).closeSession(eq(secondSession), any(LongConsumer.class));

    registry.connectionLost(CLIENT_ID, firstToken);
    registry.connectionEstablished(CLIENT_ID, secondToken);
    verify(sessionManager, timeout(3000)).closeSession(eq(firstSession), any(LongConsumer.class));
    verify(sessionManager, never()).closeSession(eq(secondSession), any(LongConsumer.class));
    assertSame(secondSession, registry.getSession(CLIENT_ID));
  }

  @Test
  public void bothConnectionsCanBeOfflineBeforeTheFirstConnectIsDispatched() throws Exception {
    mockSuccessfulLogin();
    registry = createRegistry(new AtomicReference<>(), 20L, 30000L);
    String first = newConnectionToken(USER);
    String second = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, first, PASSWORD));
    MqttClientSession old = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, second, PASSWORD));
    MqttClientSession replacement = registry.getSession(CLIENT_ID);

    // A single interceptor worker drains CONNECT, PUBLISH, DISCONNECT for each login.
    registry.connectionEstablished(CLIENT_ID, first);
    Thread.sleep(150L);
    assertSame(old, registry.getSession(CLIENT_ID, first));
    registry.logout(CLIENT_ID, first);
    registry.connectionEstablished(CLIENT_ID, second);
    Thread.sleep(150L);
    assertSame(replacement, registry.getSession(CLIENT_ID, second));
    registry.logout(CLIENT_ID, second);
    verify(sessionManager, timeout(3000)).closeSession(eq(old), any(LongConsumer.class));
    verify(sessionManager, timeout(3000)).closeSession(eq(replacement), any(LongConsumer.class));
  }

  @Test
  public void offlineDelayedConnectIsEventuallyReleasedWithoutALossCallback() {
    mockSuccessfulLogin();
    registry = createRegistry(new AtomicReference<>(), 20L, 500L);
    String first = newConnectionToken(USER);
    String second = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, first, PASSWORD));
    MqttClientSession old = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, second, PASSWORD));
    registry.connectionLost(CLIENT_ID, second);
    registry.connectionEstablished(CLIENT_ID, first);
    verify(sessionManager, timeout(3000)).closeSession(eq(old), any(LongConsumer.class));
    assertNull(registry.getSession(CLIENT_ID, first));
  }

  @Test
  public void incompleteConnectClosesItsSessionAfterTimeout() {
    mockSuccessfulLogin();
    registry = createRegistry(new AtomicReference<>(), 20L, 50L);
    assertTrue(registry.login(CLIENT_ID, newConnectionToken(USER), PASSWORD));
    MqttClientSession session = registry.getSession(CLIENT_ID);

    verify(sessionManager, timeout(2000)).closeSession(eq(session), any(LongConsumer.class));
    assertNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void incompleteOverlappingLoginIsReleasedWhenOnlyTheFirstLoginConnects() {
    mockSuccessfulLogin();
    AtomicReference<String> brokerToken = new AtomicReference<>();
    registry = createRegistry(brokerToken, 20L, 250L);
    String first = newConnectionToken(USER);
    String second = newConnectionToken(USER);

    // Both authentications finish before the broker installs the first connection.
    assertTrue(registry.login(CLIENT_ID, first, PASSWORD));
    MqttClientSession established = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, second, PASSWORD));
    MqttClientSession incomplete = registry.getSession(CLIENT_ID);
    assertNotSame(established, incomplete);

    // Only the first handshake completes. The second never receives a terminal callback.
    brokerToken.set(first);
    registry.connectionEstablished(CLIENT_ID, first);

    verify(sessionManager, timeout(3000)).closeSession(eq(incomplete), any(LongConsumer.class));
    assertSame(established, registry.getSession(CLIENT_ID, first));
    assertNull(registry.getSession(CLIENT_ID, second));
    verify(sessionManager, never()).closeSession(eq(established), any(LongConsumer.class));
  }

  @Test
  public void retriesCleanupAfterTransientConnectionLookupFailure() {
    mockSuccessfulLogin();
    AtomicBoolean failFirstCheck = new AtomicBoolean(true);
    registry =
        new MqttSessionRegistry(
            sessionManager,
            SqlDialect.TREE,
            clientId -> {
              if (failFirstCheck.compareAndSet(true, false)) {
                throw new IllegalStateException(new ClosedChannelException());
              }
              return null;
            },
            queryId -> {},
            20L,
            50L);

    String token = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, token, PASSWORD));
    MqttClientSession session = registry.getSession(CLIENT_ID);
    assertNotNull(session);
    verify(sessionManager, timeout(3000)).closeSession(eq(session), any(LongConsumer.class));
    assertFalse(failFirstCheck.get());
    assertNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void completedConnectKeepsItsSessionAfterTimeout() throws Exception {
    mockSuccessfulLogin();
    registry = createRegistry(new AtomicReference<>(), 20L, 50L);
    String token = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, token, PASSWORD));
    MqttClientSession session = registry.getSession(CLIENT_ID);
    registry.connectionEstablished(CLIENT_ID, token);

    Thread.sleep(120L);
    verify(sessionManager, never()).closeSession(eq(session), any(LongConsumer.class));
    assertSame(session, registry.getSession(CLIENT_ID));
  }

  @Test
  public void incompleteConnectWaitsWhileBrokerReportsClientConnected() throws Exception {
    mockSuccessfulLogin();
    AtomicReference<String> brokerToken = new AtomicReference<>();
    registry = createRegistry(brokerToken, 20L, 50L);
    String token = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, token, PASSWORD));
    MqttClientSession session = registry.getSession(CLIENT_ID);

    // The broker owns this token but its CONNECT callback may still be queued.
    brokerToken.set(token);
    Thread.sleep(120L);
    verify(sessionManager, never()).closeSession(eq(session), any(LongConsumer.class));

    brokerToken.set(null);
    verify(sessionManager, timeout(2000)).closeSession(eq(session), any(LongConsumer.class));
    assertNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void incompleteReconnectClosesPendingSessionWhenPreviousConnectionRemainsActive() {
    mockSuccessfulLogin();
    AtomicReference<String> brokerToken = new AtomicReference<>();
    registry = createRegistry(brokerToken, 20L, 50L);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    MqttClientSession establishedSession = registry.getSession(CLIENT_ID);
    brokerToken.set(firstToken);
    registry.connectionEstablished(CLIENT_ID, firstToken);

    assertTrue(registry.login(CLIENT_ID, secondToken, PASSWORD));
    MqttClientSession incompleteSession = registry.getSession(CLIENT_ID);

    verify(sessionManager, timeout(2000))
        .closeSession(eq(incompleteSession), any(LongConsumer.class));
    assertSame(establishedSession, registry.getSession(CLIENT_ID));
    verify(sessionManager, never()).closeSession(eq(establishedSession), any(LongConsumer.class));
  }

  @Test
  public void retryAfterIncompleteConnectKeepsReplacementGeneration() {
    mockSuccessfulLogin();
    AtomicReference<String> brokerToken = new AtomicReference<>();
    registry = createRegistry(brokerToken, 20L, 50L);
    String firstToken = newConnectionToken(USER);
    String secondToken = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, firstToken, PASSWORD));
    MqttClientSession incompleteSession = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, secondToken, PASSWORD));
    MqttClientSession replacementSession = registry.getSession(CLIENT_ID);
    brokerToken.set(secondToken);
    registry.connectionEstablished(CLIENT_ID, secondToken);

    assertNotSame(incompleteSession, replacementSession);
    verify(sessionManager, timeout(2000))
        .closeSession(eq(incompleteSession), any(LongConsumer.class));
    verify(sessionManager, never()).closeSession(eq(replacementSession), any(LongConsumer.class));
    assertSame(replacementSession, registry.getSession(CLIENT_ID));
    assertSame(replacementSession, registry.getSession(CLIENT_ID, secondToken));
  }

  @Test
  public void persistentReconnectClosesPreviousLoginEvenWithoutLossCallback() {
    mockSuccessfulLogin();
    AtomicReference<String> owner = new AtomicReference<>();
    registry = createRegistry(owner, 250L, 30000L);
    String first = newConnectionToken(USER);
    String second = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, first, PASSWORD));
    owner.set(first);
    registry.connectionEstablished(CLIENT_ID, first);
    MqttClientSession old = registry.getSession(CLIENT_ID);

    assertTrue(registry.login(CLIENT_ID, second, PASSWORD));
    MqttClientSession current = registry.getSession(CLIENT_ID);
    owner.set(second);
    registry.connectionEstablished(CLIENT_ID, second);
    // A publish already queued on the first connection still gets the original login.
    assertSame(old, registry.getSession(CLIENT_ID, first));
    verify(sessionManager, timeout(3000)).closeSession(eq(old), any(LongConsumer.class));
    assertNull(registry.getSession(CLIENT_ID, first));
    assertSame(current, registry.getSession(CLIENT_ID, second));
    verify(sessionManager, never()).closeSession(eq(current), any(LongConsumer.class));
  }

  @Test
  public void delayedOldConnectAfterReplacementKeepsTheCurrentBinding() {
    mockSuccessfulLogin();
    AtomicReference<String> owner = new AtomicReference<>();
    registry = createRegistry(owner, 20L, 30000L);
    String first = newConnectionToken(USER);
    String second = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, first, PASSWORD));
    MqttClientSession old = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, second, PASSWORD));
    MqttClientSession current = registry.getSession(CLIENT_ID);
    owner.set(second);
    registry.connectionEstablished(CLIENT_ID, second);
    registry.connectionEstablished(CLIENT_ID, first);

    verify(sessionManager, timeout(3000)).closeSession(eq(old), any(LongConsumer.class));
    assertSame(current, registry.getSession(CLIENT_ID, second));
    verify(sessionManager, never()).closeSession(eq(current), any(LongConsumer.class));
  }

  @Test
  public void confirmedBindingSurvivesReverseHandshakeOrder() {
    mockSuccessfulLogin();
    AtomicReference<String> owner = new AtomicReference<>();
    registry = createRegistry(owner, 20L, 30000L);
    String first = newConnectionToken(USER);
    String second = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, first, PASSWORD));
    MqttClientSession current = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, second, PASSWORD));
    MqttClientSession old = registry.getSession(CLIENT_ID);

    owner.set(second);
    registry.connectionEstablished(CLIENT_ID, second);
    owner.set(first);
    registry.connectionEstablished(CLIENT_ID, first);
    verify(sessionManager, timeout(3000)).closeSession(eq(old), any(LongConsumer.class));
    assertSame(current, registry.getSession(CLIENT_ID, first));
    verify(sessionManager, never()).closeSession(eq(current), any(LongConsumer.class));
  }

  @Test
  public void replacementCanDisconnectBeforeItsConnectNotification() {
    mockSuccessfulLogin();
    AtomicReference<String> owner = new AtomicReference<>();
    registry = createRegistry(owner, 20L, 30000L);
    String first = newConnectionToken(USER);
    String second = newConnectionToken(USER);
    assertTrue(registry.login(CLIENT_ID, first, PASSWORD));
    owner.set(first);
    registry.connectionEstablished(CLIENT_ID, first);
    MqttClientSession old = registry.getSession(CLIENT_ID);
    assertTrue(registry.login(CLIENT_ID, second, PASSWORD));
    MqttClientSession replacement = registry.getSession(CLIENT_ID);
    owner.set(null);
    registry.connectionLost(CLIENT_ID, second);
    verify(sessionManager, timeout(3000)).closeSession(eq(replacement), any(LongConsumer.class));
    verify(sessionManager, timeout(3000)).closeSession(eq(old), any(LongConsumer.class));
    registry.connectionEstablished(CLIENT_ID, second);
    assertNull(registry.getSession(CLIENT_ID));
  }

  @Test
  public void shutdownClosesRemainingSessions() {
    mockSuccessfulLogin();
    registry = createRegistry();
    assertTrue(registry.login(CLIENT_ID, newConnectionToken(USER), PASSWORD));
    ArgumentCaptor<IClientSession> sessionCaptor = ArgumentCaptor.forClass(IClientSession.class);

    registry.shutdown();

    verify(sessionManager).removeCurrSessionForMqtt(any());
    verify(sessionManager).closeSession(sessionCaptor.capture(), any(LongConsumer.class));
    assertTrue(sessionCaptor.getValue() instanceof MqttClientSession);
    assertNull(registry.getSession(CLIENT_ID));
  }
}
