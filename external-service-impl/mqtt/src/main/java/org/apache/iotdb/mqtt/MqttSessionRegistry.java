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

import java.lang.ref.WeakReference;
import java.time.ZoneId;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.LongConsumer;

/**
 * Registry of the IoTDB sessions used to execute MQTT publishes.
 *
 * <p>Moquette notifies interceptors asynchronously on its own thread pool, while its authenticator
 * is called synchronously before CONNACK is sent. The session is therefore created and logged in
 * during authentication so that it exists before a client can publish. The asynchronous connect
 * notification confirms successful handshakes, while a timeout releases sessions for connections
 * that do not complete.
 *
 * <p>Moquette's interceptor messages contain a client ID and username, but no connection ID. Keep
 * each authenticated session generation until its delayed cleanup completes. PUBLISH callbacks use
 * their username to find the corresponding generation, which preserves the login identity of queued
 * messages when the client reconnects with different credentials.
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
  private final Function<String, String> connectedConnectionId;
  private final LongConsumer queryCleanup;
  private final long cleanupDelayMillis;
  private final long connectCompletionTimeoutMillis;
  private final ScheduledExecutorService cleanupExecutor;
  private final AtomicLong nextGenerationId = new AtomicLong();
  private final ConcurrentHashMap<String, ClientSessions> clientIdToSessions =
      new ConcurrentHashMap<>();

  public MqttSessionRegistry(IoTDBConfig config) {
    this(config, (Function<String, String>) ignored -> null);
  }

  public MqttSessionRegistry(IoTDBConfig config, Function<String, String> connectedConnectionId) {
    this(
        SessionManager.getInstance(),
        resolveSqlDialect(config),
        connectedConnectionId,
        queryId -> Coordinator.getInstance().cleanupQueryExecution(queryId),
        DEFAULT_CLEANUP_DELAY_MILLIS,
        DEFAULT_CONNECT_COMPLETION_TIMEOUT_MILLIS);
  }

  MqttSessionRegistry(
      SessionManager sessionManager,
      SqlDialect sqlDialect,
      LongConsumer queryCleanup,
      long cleanupDelayMillis) {
    this(
        sessionManager,
        sqlDialect,
        (Function<String, String>) ignored -> null,
        queryCleanup,
        cleanupDelayMillis,
        DEFAULT_CONNECT_COMPLETION_TIMEOUT_MILLIS);
  }

  MqttSessionRegistry(
      SessionManager sessionManager,
      SqlDialect sqlDialect,
      Function<String, String> connectedConnectionId,
      LongConsumer queryCleanup,
      long cleanupDelayMillis,
      long connectCompletionTimeoutMillis) {
    this.sessionManager = sessionManager;
    this.sqlDialect = sqlDialect;
    this.connectedConnectionId = connectedConnectionId;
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
    ClientSessions sessions = clientId == null ? null : clientIdToSessions.get(clientId);
    return sessions == null ? null : sessions.getCurrentSession();
  }

  /** Returns the session generation for the client and username in a PUBLISH callback. */
  public MqttClientSession getSession(String clientId, String username) {
    ClientSessions sessions = clientId == null ? null : clientIdToSessions.get(clientId);
    return sessions == null ? null : sessions.getSession(username);
  }

  /**
   * Marks the generation whose CONNECT notification is being dispatched.
   *
   * <p>Moquette passes the same {@code MqttConnectMessage} payload array to the authenticator and
   * later to the CONNECT interceptor callback, so the password byte array identifies the
   * originating login even when several logins for the same client ID and username are pending.
   */
  public void connectionEstablished(String clientId, String username, byte[] connectionToken) {
    ClientSessions sessions = clientId == null ? null : clientIdToSessions.get(clientId);
    if (sessions == null) {
      return;
    }
    String connectionId = connectedConnectionId.apply(clientId);
    if (connectionToken == null) {
      sessions.activateLatestPendingGeneration(username, connectionId);
    } else {
      sessions.activateGeneration(username, connectionToken, connectionId);
    }
  }

  /** Fallback for callers that do not have a connection token to identify the CONNECT callback. */
  public void connectionEstablished(String clientId, String username) {
    connectionEstablished(clientId, username, null);
  }

  /**
   * Logs in the client and registers a new session generation. Older generations remain available
   * until their disconnect notification is processed, so already-queued publishes can retain the
   * login that authenticated their connection.
   *
   * <p>Called synchronously from {@link BrokerAuthenticator#checkValid(String, String, byte[])}
   * after the credentials were validated.
   *
   * @return true if the session was created, false if the login failed
   */
  public boolean login(String clientId, String username, String password) {
    return login(clientId, username, password, null);
  }

  /**
   * {@link #login(String, String, String)} with the password byte array reference received by the
   * authenticator, used to bind the later CONNECT interceptor notification to this login.
   */
  public boolean login(String clientId, String username, String password, byte[] connectionToken) {
    MqttClientSession session = createAndLoginSession(clientId, username, password);
    if (session == null) {
      return false;
    }
    SessionGeneration generation =
        new SessionGeneration(nextGenerationId.incrementAndGet(), session, connectionToken);
    clientIdToSessions.compute(
        clientId,
        (ignored, sessions) -> {
          ClientSessions result = sessions == null ? new ClientSessions() : sessions;
          result.add(generation);
          return result;
        });
    try {
      cleanupExecutor.schedule(
          () -> cleanupIncompleteConnection(clientId, generation),
          connectCompletionTimeoutMillis,
          TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      cleanupGeneration(clientId, generation);
      return false;
    }
    return true;
  }

  private void cleanupIncompleteConnection(String clientId, SessionGeneration generation) {
    ClientSessions sessions = clientIdToSessions.get(clientId);
    if (sessions == null || !sessions.isPending(generation)) {
      return;
    }

    // A later established generation owns the current connection for this client ID. Retire an
    // earlier generation whose CONNECT callback never completed, even though that client ID is
    // currently connected.
    if (sessions.hasEstablishedGenerationAfter(generation)) {
      if (sessions.disconnectPending(generation)) {
        cleanupGeneration(clientId, generation);
      }
      return;
    }

    String connectedId = connectedConnectionId.apply(clientId);
    if (connectedId != null) {
      // A previous established generation still owns the broker connection, so this pending
      // generation did not complete a replacement CONNECT.
      if (sessions.hasEstablishedGenerationBeforeOwning(generation, connectedId)) {
        if (sessions.disconnectPending(generation)) {
          cleanupGeneration(clientId, generation);
        }
        return;
      }
      // A newer broker connection is live but its CONNECT notification may still be queued on
      // Moquette's interceptor pool. Keep this generation until its callback or loss arrives.
      scheduleIncompleteConnectionCheck(clientId, generation);
      return;
    }
    if (sessions.disconnectPending(generation)) {
      cleanupGeneration(clientId, generation);
    }
  }

  private void scheduleIncompleteConnectionCheck(String clientId, SessionGeneration generation) {
    try {
      cleanupExecutor.schedule(
          () -> cleanupIncompleteConnection(clientId, generation),
          cleanupDelayMillis,
          TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      // The registry is shutting down; its sessions are closed by shutdown().
    }
  }

  /**
   * Releases the session of a client whose connection ended cleanly (DISCONNECT).
   *
   * <p>The notification retires the oldest non-disconnected generation with the supplied username.
   * This associates a delayed old-connection notification with its own session even if a newer
   * generation with the same client ID and username already exists.
   *
   * <p>Moquette emits both {@code onDisconnect} and {@code onConnectionLost} for the same channel
   * when a clean DISCONNECT closes it. Each connection can produce at most one notification of each
   * kind, so a second notification for an already-retired generation is paired with that same
   * generation and becomes a no-op instead of retiring a replacement connection.
   */
  public void logout(String clientId, String username) {
    handleDisconnect(clientId, username, true);
  }

  /**
   * Releases the session of a client whose connection was lost without a DISCONNECT packet.
   *
   * <p>See {@link #logout(String, String)} for how duplicate notifications of the same connection
   * are paired with the generation that the first notification retired.
   */
  public void connectionLost(String clientId, String username) {
    handleDisconnect(clientId, username, false);
  }

  private void handleDisconnect(String clientId, String username, boolean cleanDisconnect) {
    if (clientId == null) {
      return;
    }
    ClientSessions sessions = clientIdToSessions.get(clientId);
    SessionGeneration generation =
        sessions == null ? null : sessions.disconnect(username, cleanDisconnect);
    if (generation == null) {
      return;
    }
    try {
      cleanupExecutor.schedule(
          () -> cleanupGeneration(clientId, generation), cleanupDelayMillis, TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      // The registry is shutting down; its sessions are closed by shutdown().
    }
  }

  private void cleanupGeneration(String clientId, SessionGeneration generation) {
    boolean[] removed = new boolean[1];
    clientIdToSessions.computeIfPresent(
        clientId,
        (ignored, sessions) -> {
          removed[0] = sessions.remove(generation);
          return sessions.isEmpty() ? null : sessions;
        });
    if (removed[0]) {
      closeSession(generation.session);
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
    List<MqttClientSession> sessions = new ArrayList<>();
    for (ClientSessions clientSessions : clientIdToSessions.values()) {
      sessions.addAll(clientSessions.removeAll());
    }
    clientIdToSessions.clear();
    for (MqttClientSession session : sessions) {
      closeSession(session);
    }
  }

  private static final class SessionGeneration {
    private final long id;
    private final MqttClientSession session;
    private final WeakReference<byte[]> connectToken;
    private boolean active;
    private boolean disconnected;
    private boolean cleanDisconnectNotified;
    private boolean connectionLostNotified;
    private String connectionId;

    private SessionGeneration(long id, MqttClientSession session, byte[] connectToken) {
      this.id = id;
      this.session = session;
      this.connectToken = connectToken == null ? null : new WeakReference<>(connectToken);
    }

    private boolean matchesConnectToken(byte[] token) {
      return connectToken != null && connectToken.get() == token;
    }

    private boolean markNotification(boolean cleanDisconnect) {
      if (cleanDisconnect) {
        if (cleanDisconnectNotified) {
          return false;
        }
        cleanDisconnectNotified = true;
      } else {
        if (connectionLostNotified) {
          return false;
        }
        connectionLostNotified = true;
      }
      return true;
    }
  }

  private static final class ClientSessions {
    private final Deque<SessionGeneration> generations = new ArrayDeque<>();

    private synchronized void add(SessionGeneration generation) {
      generations.addLast(generation);
    }

    private synchronized MqttClientSession getCurrentSession() {
      SessionGeneration current = generations.peekLast();
      return current == null ? null : current.session;
    }

    private synchronized void activateLatestPendingGeneration(
        String username, String connectionId) {
      if (username == null) {
        return;
      }
      var iterator = generations.descendingIterator();
      while (iterator.hasNext()) {
        SessionGeneration generation = iterator.next();
        if (!generation.active
            && !generation.disconnected
            && username.equals(generation.session.getUsername())) {
          generation.active = true;
          generation.connectionId = connectionId;
          return;
        }
      }
    }

    private synchronized void activateGeneration(
        String username, byte[] connectionToken, String connectionId) {
      if (username == null) {
        return;
      }
      for (SessionGeneration generation : generations) {
        if (!generation.disconnected
            && username.equals(generation.session.getUsername())
            && generation.matchesConnectToken(connectionToken)) {
          generation.active = true;
          generation.connectionId = connectionId;
          return;
        }
      }
    }

    private synchronized boolean isPending(SessionGeneration target) {
      for (SessionGeneration generation : generations) {
        if (generation.id == target.id) {
          return !generation.active && !generation.disconnected;
        }
      }
      return false;
    }

    private synchronized boolean hasEstablishedGenerationAfter(SessionGeneration target) {
      for (SessionGeneration generation : generations) {
        if (generation.id > target.id && generation.active && !generation.disconnected) {
          return true;
        }
      }
      return false;
    }

    private synchronized boolean hasEstablishedGenerationBeforeOwning(
        SessionGeneration target, String connectionId) {
      if (connectionId == null) {
        return false;
      }
      for (SessionGeneration generation : generations) {
        if (generation.id < target.id
            && generation.active
            && !generation.disconnected
            && connectionId.equals(generation.connectionId)) {
          return true;
        }
      }
      return false;
    }

    private synchronized boolean disconnectPending(SessionGeneration target) {
      for (SessionGeneration generation : generations) {
        if (generation.id == target.id && !generation.active && !generation.disconnected) {
          generation.disconnected = true;
          return true;
        }
      }
      return false;
    }

    private synchronized MqttClientSession getSession(String username) {
      if (username == null) {
        return null;
      }

      // Prefer the latest non-disconnected generation for new messages. This also keeps a
      // replacement session in use while the old generation waits for delayed cleanup.
      var iterator = generations.descendingIterator();
      while (iterator.hasNext()) {
        SessionGeneration generation = iterator.next();
        if (!generation.disconnected && username.equals(generation.session.getUsername())) {
          return generation.session;
        }
      }

      // A PUBLISH callback for a disconnected connection may already be queued. Keep its session
      // available during the cleanup grace period so it still runs with the login that accepted
      // it. If the replacement uses the same username, the branch above has already selected the
      // replacement generation.
      iterator = generations.descendingIterator();
      while (iterator.hasNext()) {
        SessionGeneration generation = iterator.next();
        if (username.equals(generation.session.getUsername())) {
          return generation.session;
        }
      }
      return null;
    }

    private synchronized SessionGeneration disconnect(String username, boolean cleanDisconnect) {
      if (username == null) {
        return null;
      }
      // Moquette delivers both onDisconnect and onConnectionLost for a clean disconnect, and the
      // callbacks may be processed after a replacement connection with the same client ID and
      // username has already authenticated. Pair the duplicate notification with the generation
      // that is already retired and awaiting cleanup so it does not retire the replacement.
      for (SessionGeneration generation : generations) {
        if (generation.disconnected
            && username.equals(generation.session.getUsername())
            && generation.markNotification(cleanDisconnect)) {
          return null;
        }
      }
      for (SessionGeneration generation : generations) {
        if (generation.active
            && !generation.disconnected
            && username.equals(generation.session.getUsername())
            && generation.markNotification(cleanDisconnect)) {
          generation.disconnected = true;
          return generation;
        }
      }
      // The connection may have authenticated but failed before its CONNECT callback.
      for (SessionGeneration generation : generations) {
        if (!generation.active
            && !generation.disconnected
            && username.equals(generation.session.getUsername())
            && generation.markNotification(cleanDisconnect)) {
          generation.disconnected = true;
          return generation;
        }
      }
      return null;
    }

    private synchronized boolean remove(SessionGeneration generation) {
      return generations.removeIf(current -> current.id == generation.id);
    }

    private synchronized boolean isEmpty() {
      return generations.isEmpty();
    }

    private synchronized List<MqttClientSession> removeAll() {
      List<MqttClientSession> sessions = new ArrayList<>(generations.size());
      for (SessionGeneration generation : generations) {
        sessions.add(generation.session);
      }
      generations.clear();
      return sessions;
    }
  }
}
