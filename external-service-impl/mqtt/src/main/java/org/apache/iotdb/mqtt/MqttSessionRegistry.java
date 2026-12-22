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
import java.util.concurrent.atomic.AtomicReference;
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
 * <p>Moquette's interceptor messages contain a client ID and username, but no connection ID. Netty
 * decodes a fresh non-empty username string for every CONNECT, Moquette passes that same string
 * reference to the authenticator, stores it on the channel and forwards it to all later callbacks.
 * The registry therefore uses the username reference identity as the per-connection token: each
 * authenticated session generation is bound to its originating connection, so a delayed or
 * duplicate callback can only affect its own generation. The token matching depends on this
 * Netty/Moquette behavior across the CONNECT, PUBLISH, DISCONNECT and CONNECTION_LOST callbacks.
 *
 * <p>The broker endpoint is never queried during CONNECT, PUBLISH or authentication callbacks.
 * Authentication only snapshots the endpoint of the connection that exists before the new one is
 * installed, and the endpoint is queried again only when an unconfirmed generation reaches the
 * CONNECT completion timeout. The lookup is O(1) by client ID through Moquette's session map.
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
   * <p>The username string reference identifies the originating login: Moquette keeps the username
   * decoded for a CONNECT on the channel and passes the same reference to the authenticator and the
   * CONNECT interceptor callback even when several logins for the same client ID and username are
   * pending.
   */
  public void connectionEstablished(String clientId, String username) {
    ClientSessions sessions = clientId == null ? null : clientIdToSessions.get(clientId);
    if (sessions != null) {
      sessions.activateGeneration(username);
    }
  }

  /**
   * Logs in the client and registers a new session generation. Older generations remain available
   * until their disconnect notification is processed, so already-queued publishes can retain the
   * login that authenticated their connection.
   *
   * <p>Called synchronously from {@link BrokerAuthenticator#checkValid(String, String, byte[])}
   * after the credentials were validated. The username object is retained as the connection token
   * for this login and must be the same reference that Moquette later passes to the interceptor
   * callbacks.
   *
   * @return true if the session was created, false if the login failed
   */
  public boolean login(String clientId, String username, String password) {
    String previousConnectionId = connectedConnectionId.apply(clientId);
    MqttClientSession session = createAndLoginSession(clientId, username, password);
    if (session == null) {
      return false;
    }
    AtomicReference<SessionGeneration> generationRef = new AtomicReference<>();
    clientIdToSessions.compute(
        clientId,
        (ignored, sessions) -> {
          ClientSessions result = sessions == null ? new ClientSessions() : sessions;
          // Allocate the ID under the per-client compute lock so deque order, which callers treat
          // as generation order, always matches the monotonically increasing ID order.
          SessionGeneration newGeneration =
              new SessionGeneration(
                  nextGenerationId.incrementAndGet(), session, username, previousConnectionId);
          result.add(newGeneration);
          generationRef.set(newGeneration);
          return result;
        });
    SessionGeneration generation = generationRef.get();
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
    if (connectedId != null && !connectedId.equals(generation.previousConnectionId)) {
      // A broker connection different from the one that existed before this login is live: either
      // this connection completed its handshake and its CONNECT callback is still queued, or a
      // newer connection has replaced it. Keep this generation until its callbacks arrive.
      scheduleIncompleteConnectionCheck(clientId, generation);
      return;
    }
    // No broker connection exists, or the connection that existed before this login is still the
    // current one. This login never established a connection, so release its session.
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
   * <p>The notification is matched to its generating connection by username reference identity, so
   * a delayed old-connection notification cannot retire a newer generation even when the client ID
   * and username text are unchanged. A notification for an already removed generation is ignored.
   *
   * <p>Moquette emits both {@code onDisconnect} and {@code onConnectionLost} for the same channel
   * when a clean DISCONNECT closes it. Each connection can produce at most one notification of each
   * kind, so a second notification for the same generation becomes a no-op.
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
    private final String connectToken;
    private final String previousConnectionId;
    private boolean active;
    private boolean disconnected;
    private boolean cleanDisconnectNotified;
    private boolean connectionLostNotified;

    private SessionGeneration(
        long id, MqttClientSession session, String connectToken, String previousConnectionId) {
      this.id = id;
      this.session = session;
      this.connectToken = connectToken;
      this.previousConnectionId = previousConnectionId;
    }

    private boolean matchesConnectToken(String token) {
      return connectToken == token;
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

    private synchronized void activateGeneration(String connectionToken) {
      if (connectionToken == null) {
        return;
      }
      for (SessionGeneration generation : generations) {
        if (!generation.disconnected && generation.matchesConnectToken(connectionToken)) {
          generation.active = true;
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
      // The username reference identifies the originating connection, so only the session
      // generation authenticated by that connection can handle the callback, including a publish
      // callback still queued after the connection was disconnected and awaiting cleanup.
      var iterator = generations.descendingIterator();
      while (iterator.hasNext()) {
        SessionGeneration generation = iterator.next();
        if (generation.matchesConnectToken(username)) {
          return generation.session;
        }
      }
      return null;
    }

    private synchronized SessionGeneration disconnect(String username, boolean cleanDisconnect) {
      if (username == null) {
        return null;
      }
      for (SessionGeneration generation : generations) {
        if (!generation.matchesConnectToken(username)
            || !generation.markNotification(cleanDisconnect)) {
          continue;
        }
        if (generation.disconnected) {
          // Moquette emits both onDisconnect and onConnectionLost for the same channel on a clean
          // disconnect; the second notification for the same generation is a no-op.
          return null;
        }
        // The connection may have authenticated and lost the connection before its CONNECT
        // callback, or it may already be active. Both are retired by their own token.
        generation.disconnected = true;
        return generation;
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
