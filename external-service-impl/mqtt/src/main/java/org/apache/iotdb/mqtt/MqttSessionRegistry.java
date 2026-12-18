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
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.protocol.basic.BasicOpenSessionResp;
import org.apache.iotdb.db.protocol.session.MqttClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.mqtt.i18n.MqttMessages;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TSProtocolVersion;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;
import java.util.function.Predicate;

/**
 * Registry of the IoTDB sessions used to execute MQTT publishes.
 *
 * <p>Moquette notifies interceptors asynchronously on its own thread pool, while its authenticator
 * is called synchronously before CONNACK is sent. The session is therefore created and logged in
 * during authentication so that it exists before a client can publish. The asynchronous connect
 * notification confirms successful handshakes, while a timeout releases sessions for connections
 * that do not complete.
 *
 * <p>Disconnect notifications can be delivered after a newer connection with the same client ID has
 * already authenticated. A notification is therefore ignored when it belongs to a different user,
 * when the client is still connected to the broker, or when it refers to a session that has already
 * been replaced.
 */
public final class MqttSessionRegistry {

  private static final Logger LOG = LoggerFactory.getLogger(MqttSessionRegistry.class);

  /**
   * Grace period before closing a disconnected session. A newer connection with the same client ID
   * may still be completing its CONNECT handshake when the notification of the old connection is
   * processed on the interceptor pool; the session is re-checked after this delay.
   */
  static final long DEFAULT_CLEANUP_DELAY_MILLIS = 1000L;

  /** Maximum time to wait for Moquette's asynchronous connect notification after authentication. */
  static final long DEFAULT_CONNECT_COMPLETION_TIMEOUT_MILLIS = 30000L;

  private final SessionManager sessionManager;
  private final SqlDialect sqlDialect;
  private final Predicate<String> isClientConnected;
  private final LongConsumer queryCleanup;
  private final long cleanupDelayMillis;
  private final long connectCompletionTimeoutMillis;
  private final ScheduledExecutorService cleanupExecutor;
  private final ConcurrentHashMap<String, MqttClientSession> clientIdToSessionMap =
      new ConcurrentHashMap<>();
  private final Set<MqttClientSession> pendingConnections = ConcurrentHashMap.newKeySet();

  public MqttSessionRegistry(IoTDBConfig config, Predicate<String> isClientConnected) {
    this(
        SessionManager.getInstance(),
        resolveSqlDialect(config),
        isClientConnected,
        queryId -> Coordinator.getInstance().cleanupQueryExecution(queryId),
        DEFAULT_CLEANUP_DELAY_MILLIS,
        DEFAULT_CONNECT_COMPLETION_TIMEOUT_MILLIS);
  }

  MqttSessionRegistry(
      SessionManager sessionManager,
      SqlDialect sqlDialect,
      Predicate<String> isClientConnected,
      LongConsumer queryCleanup,
      long cleanupDelayMillis) {
    this(
        sessionManager,
        sqlDialect,
        isClientConnected,
        queryCleanup,
        cleanupDelayMillis,
        DEFAULT_CONNECT_COMPLETION_TIMEOUT_MILLIS);
  }

  MqttSessionRegistry(
      SessionManager sessionManager,
      SqlDialect sqlDialect,
      Predicate<String> isClientConnected,
      LongConsumer queryCleanup,
      long cleanupDelayMillis,
      long connectCompletionTimeoutMillis) {
    this.sessionManager = sessionManager;
    this.sqlDialect = sqlDialect;
    this.isClientConnected = isClientConnected;
    this.queryCleanup = queryCleanup;
    this.cleanupDelayMillis = cleanupDelayMillis;
    this.connectCompletionTimeoutMillis = connectCompletionTimeoutMillis;
    this.cleanupExecutor =
        Executors.newSingleThreadScheduledExecutor(
            runnable -> {
              Thread thread = new Thread(runnable, "iotdb-mqtt-session-cleanup");
              thread.setDaemon(true);
              return thread;
            });
  }

  private static SqlDialect resolveSqlDialect(IoTDBConfig config) {
    PayloadFormatter formatter =
        PayloadFormatManager.getPayloadFormat(config.getMqttPayloadFormatter());
    return PayloadFormatter.TABLE_TYPE.equals(formatter.getType())
        ? SqlDialect.TABLE
        : SqlDialect.TREE;
  }

  /** Returns the session of the given MQTT client, or null if the client has no session. */
  public MqttClientSession getSession(String clientId) {
    return clientId == null ? null : clientIdToSessionMap.get(clientId);
  }

  /**
   * Logs in and registers a session for the client if it does not have one yet.
   *
   * <p>Called synchronously from {@link BrokerAuthenticator#checkValid(String, String, byte[])}
   * after the credentials were validated.
   *
   * @return true if the client has a session after this call, false if the login failed
   */
  public boolean loginIfAbsent(String clientId, String username, String password) {
    if (clientIdToSessionMap.containsKey(clientId)) {
      return true;
    }
    MqttClientSession session = createAndLoginSession(clientId, username, password);
    if (session == null) {
      return false;
    }
    MqttClientSession previous = clientIdToSessionMap.putIfAbsent(clientId, session);
    if (previous != null) {
      // A concurrent connection registered the session for this client ID first.
      closeSession(session);
      return true;
    }
    pendingConnections.add(session);
    try {
      cleanupExecutor.schedule(
          () -> cleanupIncompleteConnection(clientId, session),
          connectCompletionTimeoutMillis,
          TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      pendingConnections.remove(session);
      if (clientIdToSessionMap.remove(clientId, session)) {
        closeSession(session);
      }
      return false;
    }
    return true;
  }

  /** Marks the session as belonging to a connection that completed its CONNECT handshake. */
  public void connectionEstablished(String clientId, String username) {
    MqttClientSession session = getSession(clientId);
    if (session != null && username != null && username.equals(session.getUsername())) {
      pendingConnections.remove(session);
    }
  }

  private void cleanupIncompleteConnection(String clientId, MqttClientSession session) {
    if (clientIdToSessionMap.get(clientId) != session || !pendingConnections.contains(session)) {
      return;
    }
    if (isClientConnected.test(clientId)) {
      // The asynchronous connect notification may still be queued on Moquette's interceptor pool.
      scheduleIncompleteConnectionCheck(clientId, session);
      return;
    }
    if (pendingConnections.remove(session) && clientIdToSessionMap.remove(clientId, session)) {
      closeSession(session);
    }
  }

  /**
   * Releases the session of a client whose connection ended.
   *
   * <p>The notification is ignored if the current session belongs to another user or if a client
   * with the same client ID is still connected to the broker. Otherwise the session is closed after
   * a short grace period unless it is still in use by then.
   */
  public void logout(String clientId, String username) {
    if (clientId == null) {
      return;
    }
    MqttClientSession session = clientIdToSessionMap.get(clientId);
    if (session == null) {
      return;
    }
    if (username != null && !username.equals(session.getUsername())) {
      // A late notification of an earlier connection that used another user.
      return;
    }
    if (isClientConnected.test(clientId)) {
      // A newer connection with the same client ID is already connected.
      return;
    }
    try {
      cleanupExecutor.schedule(
          () -> cleanupIfDisconnected(clientId, session),
          cleanupDelayMillis,
          TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      // The registry is shutting down; its sessions are closed by shutdown().
    }
  }

  private void cleanupIfDisconnected(String clientId, MqttClientSession session) {
    if (clientIdToSessionMap.get(clientId) != session) {
      // A newer login already replaced the session.
      return;
    }
    if (isClientConnected.test(clientId)) {
      // A newer connection completed its handshake during the grace period.
      return;
    }
    if (pendingConnections.contains(session)) {
      // Wait for the connection-completion timeout before deciding whether this session is stale.
      scheduleCleanup(clientId, session, connectCompletionTimeoutMillis);
      return;
    }
    if (clientIdToSessionMap.remove(clientId, session)) {
      pendingConnections.remove(session);
      closeSession(session);
    }
  }

  private void scheduleCleanup(String clientId, MqttClientSession session, long delayMillis) {
    try {
      cleanupExecutor.schedule(
          () -> cleanupIfDisconnected(clientId, session), delayMillis, TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      // The registry is shutting down; its sessions are closed by shutdown().
    }
  }

  private void scheduleIncompleteConnectionCheck(String clientId, MqttClientSession session) {
    try {
      cleanupExecutor.schedule(
          () -> cleanupIncompleteConnection(clientId, session),
          cleanupDelayMillis,
          TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      // The registry is shutting down; its sessions are closed by shutdown().
    }
  }

  private MqttClientSession createAndLoginSession(
      String clientId, String username, String password) {
    MqttClientSession session = new MqttClientSession(clientId);
    BasicOpenSessionResp response =
        sessionManager.login(
            session,
            username,
            password,
            ZoneId.systemDefault().toString(),
            TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3,
            ClientVersion.V_1_0,
            sqlDialect);
    if (response == null || response.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      LOG.warn(
          MqttMessages
              .LOG_FAILED_TO_LOG_IN_MQTT_CLIENT_ARG_USER_ARG_LOGIN_RETURNED_CODE_ARG_WITH_MESSAGE_ARG_6D3734AF,
          clientId,
          username,
          response == null ? null : response.getCode(),
          response == null ? null : response.getMessage());
      return null;
    }
    sessionManager.registerSessionForMqtt(session);
    return session;
  }

  private void closeSession(MqttClientSession session) {
    pendingConnections.remove(session);
    try {
      sessionManager.removeCurrSessionForMqtt(session);
      sessionManager.closeSession(session, queryCleanup);
    } catch (Exception e) {
      LOG.warn(
          MqttMessages.LOG_FAILED_TO_CLOSE_MQTT_SESSION_FOR_CLIENT_ARG_9FCDD14E,
          session.getClientID(),
          e);
    }
  }

  /** Stops pending cleanup tasks and closes all remaining sessions. */
  public void shutdown() {
    cleanupExecutor.shutdownNow();
    pendingConnections.clear();
    List<MqttClientSession> sessions = new ArrayList<>();
    for (String clientId : new ArrayList<>(clientIdToSessionMap.keySet())) {
      MqttClientSession session = clientIdToSessionMap.remove(clientId);
      if (session != null) {
        sessions.add(session);
      }
    }
    for (MqttClientSession session : sessions) {
      closeSession(session);
    }
  }
}
