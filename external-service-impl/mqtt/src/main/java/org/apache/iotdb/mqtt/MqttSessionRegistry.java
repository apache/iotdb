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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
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
 * <p>Moquette may reuse a persistent session and omit the previous connection's loss callback. When
 * logins overlap, reconcile confirmed connections against the broker's current binding. A pending
 * login is checked separately at the handshake timeout. Neither the authentication nor the publish
 * path needs to query the broker.
 */
public final class MqttSessionRegistry {

  private static final Logger LOG = LoggerFactory.getLogger(MqttSessionRegistry.class);

  /** Keep the disconnected login briefly for its already queued publishes. */
  static final long DEFAULT_CLEANUP_DELAY_MILLIS = 1000L;

  /** Maximum time to wait for Moquette's asynchronous connect notification after authentication. */
  static final long DEFAULT_CONNECT_COMPLETION_TIMEOUT_MILLIS = 30000L;

  private final SessionManager sessionManager;
  private final SqlDialect sqlDialect;
  private final Function<String, String> currentToken;
  private final LongConsumer queryCleanup;
  private final long cleanupDelayMillis;
  private final long connectCompletionTimeoutMillis;
  private final int maxConnection;
  private final ScheduledExecutorService cleanupExecutor;
  private final AtomicLong nextGenerationId = new AtomicLong();
  private final AtomicInteger connectionCount = new AtomicInteger();
  private final AtomicBoolean shuttingDown = new AtomicBoolean();
  private final ConcurrentHashMap<String, ClientSessions> clientIdToSessions =
      new ConcurrentHashMap<>();

  public MqttSessionRegistry(IoTDBConfig config) {
    this(config, null);
  }

  public MqttSessionRegistry(IoTDBConfig config, Function<String, String> currentToken) {
    this(
        SessionManager.getInstance(),
        resolveSqlDialect(config),
        currentToken,
        queryId -> Coordinator.getInstance().cleanupQueryExecution(queryId),
        DEFAULT_CLEANUP_DELAY_MILLIS,
        DEFAULT_CONNECT_COMPLETION_TIMEOUT_MILLIS,
        config.getMqttMaxConnection());
  }

  MqttSessionRegistry(
      SessionManager sessionManager,
      SqlDialect sqlDialect,
      LongConsumer queryCleanup,
      long cleanupDelayMillis) {
    this(
        sessionManager,
        sqlDialect,
        null,
        queryCleanup,
        cleanupDelayMillis,
        DEFAULT_CONNECT_COMPLETION_TIMEOUT_MILLIS,
        Integer.MAX_VALUE);
  }

  MqttSessionRegistry(
      SessionManager sessionManager,
      SqlDialect sqlDialect,
      Function<String, String> currentToken,
      LongConsumer queryCleanup,
      long cleanupDelayMillis,
      long connectCompletionTimeoutMillis) {
    this(
        sessionManager,
        sqlDialect,
        currentToken,
        queryCleanup,
        cleanupDelayMillis,
        connectCompletionTimeoutMillis,
        Integer.MAX_VALUE);
  }

  MqttSessionRegistry(
      SessionManager sessionManager,
      SqlDialect sqlDialect,
      Function<String, String> currentToken,
      LongConsumer queryCleanup,
      long cleanupDelayMillis,
      long connectCompletionTimeoutMillis,
      int maxConnection) {
    this.sessionManager = sessionManager;
    this.sqlDialect = sqlDialect;
    this.currentToken = currentToken;
    this.queryCleanup = queryCleanup;
    this.cleanupDelayMillis = cleanupDelayMillis;
    this.connectCompletionTimeoutMillis = connectCompletionTimeoutMillis;
    this.maxConnection = maxConnection;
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
    if (sessions != null && sessions.activateGeneration(username)) {
      reconcileEstablished(clientId, sessions, username);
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
   * @return true if the session was created, false if login failed or the MQTT connection limit was
   *     reached
   */
  public boolean login(String clientId, String username, String password) {
    AtomicReference<SlotReservation> reservationRef = new AtomicReference<>();
    AtomicBoolean connectionLimitReached = new AtomicBoolean();
    clientIdToSessions.compute(
        clientId,
        (ignored, sessions) -> {
          if (shuttingDown.get()) {
            return sessions;
          }
          ConnectionSlot connectionSlot =
              sessions == null ? null : sessions.retainConnectionSlot(username);
          if (connectionSlot == null) {
            if (!tryAcquireConnectionSlot()) {
              connectionLimitReached.set(true);
              LOG.warn(
                  MqttMessages
                      .LOG_MQTT_CONNECTION_LIMIT_REACHED_FOR_CLIENT_ARG_MAXIMUM_CONNECTIONS_ARG_5ABA712C,
                  clientId,
                  maxConnection);
              return sessions;
            }
            connectionSlot = new ConnectionSlot(connectionCount);
          }
          SlotReservation reservation = new SlotReservation(username, connectionSlot);
          ClientSessions result = sessions == null ? new ClientSessions() : sessions;
          result.addReservation(reservation);
          reservationRef.set(reservation);
          return result;
        });
    if (connectionLimitReached.get()) {
      return false;
    }
    SlotReservation reservation = reservationRef.get();
    if (reservation == null) {
      return false;
    }
    // The shutdown check inside the compute block may have raced with a concurrent shutdown.
    if (shuttingDown.get()) {
      releaseReservation(clientId, reservation);
      return false;
    }

    // Logging in validates the password and may contact the ConfigNode, so it must not run while
    // holding the per-client map lock. The reservation already owns a connection slot and lets
    // overlapping logins for the same client ID and user share it.
    MqttClientSession session;
    try {
      session = createAndLoginSession(clientId, username, password);
    } catch (RuntimeException | Error e) {
      releaseReservation(clientId, reservation);
      throw e;
    }
    if (session == null) {
      releaseReservation(clientId, reservation);
      return false;
    }

    AtomicReference<SessionGeneration> generationRef = new AtomicReference<>();
    clientIdToSessions.compute(
        clientId,
        (ignored, sessions) -> {
          ClientSessions result = sessions == null ? new ClientSessions() : sessions;
          if (!result.removeReservation(reservation)) {
            // The registry was shut down and already released the reservation's slot.
            return result.isEmpty() ? null : result;
          }
          // Allocate the ID under the per-client compute lock so deque order, which callers treat
          // as generation order, always matches the monotonically increasing ID order.
          SessionGeneration newGeneration =
              new SessionGeneration(
                  nextGenerationId.incrementAndGet(),
                  session,
                  username,
                  reservation.connectionSlot);
          result.add(newGeneration);
          generationRef.set(newGeneration);
          return result;
        });
    SessionGeneration generation = generationRef.get();
    if (generation == null) {
      closeSession(session);
      return false;
    }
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

  private void releaseReservation(String clientId, SlotReservation reservation) {
    boolean[] removed = new boolean[1];
    clientIdToSessions.computeIfPresent(
        clientId,
        (ignored, sessions) -> {
          removed[0] = sessions.removeReservation(reservation);
          return sessions.isEmpty() ? null : sessions;
        });
    if (removed[0]) {
      reservation.connectionSlot.release();
    }
  }

  private boolean tryAcquireConnectionSlot() {
    int currentCount;
    do {
      currentCount = connectionCount.get();
      if (currentCount >= maxConnection) {
        return false;
      }
    } while (!connectionCount.compareAndSet(currentCount, currentCount + 1));
    return true;
  }

  private void cleanupIncompleteConnection(String clientId, SessionGeneration generation) {
    ClientSessions sessions = clientIdToSessions.get(clientId);
    if (sessions == null || !sessions.isPending(generation)) {
      return;
    }

    String owner;
    try {
      owner = currentToken == null ? null : currentToken.apply(clientId);
    } catch (RuntimeException e) {
      retryCheck(clientId, () -> cleanupIncompleteConnection(clientId, generation), e);
      return;
    }
    if (generation.matchesConnectToken(owner)) {
      // The transport is live and its CONNECT callback may still be queued.
      scheduleCleanup(() -> cleanupIncompleteConnection(clientId, generation));
    } else if (sessions.disconnectPending(generation)) {
      cleanupGeneration(clientId, generation);
      // A pending replacement may have disappeared without a terminal callback.
      reconcileEstablished(clientId, sessions, null);
    }
  }

  private void reconcileEstablished(
      String clientId, ClientSessions sessions, String connectingToken) {
    if (currentToken == null || clientIdToSessions.get(clientId) != sessions) {
      return;
    }
    // Take this snapshot before reading the broker. A CONNECT that completes during the
    // lookup must never be retired using an earlier observation. Pending logins are excluded.
    List<SessionGeneration> candidates = sessions.confirmedConnections();
    if (!candidates.isEmpty()) {
      reconcileConfirmed(clientId, sessions, candidates, connectingToken);
    }
  }

  private void reconcileConfirmed(
      String clientId,
      ClientSessions sessions,
      List<SessionGeneration> candidates,
      String connectingToken) {
    if (clientIdToSessions.get(clientId) != sessions) {
      return;
    }
    String owner;
    try {
      owner = currentToken.apply(clientId);
    } catch (RuntimeException e) {
      retryCheck(
          clientId, () -> reconcileConfirmed(clientId, sessions, candidates, connectingToken), e);
      return;
    }
    // The broker can be ahead of the interceptor queue. A delayed CONNECT for the old
    // connection may still precede its own publishes. Wait for the new owner's CONNECT or
    // terminal callback before starting the grace period for the old connection.
    if (owner != null && sessions.hasPendingOwner(owner)) {
      return;
    }
    for (SessionGeneration candidate : candidates) {
      if (owner == null && candidate.matchesConnectToken(connectingToken)) {
        // Even the replacement may already be offline. Give this CONNECT's own queued
        // publishes time to run until its terminal callback or a confirmed successor.
        // Bound the wait if Moquette omitted the loss notification. Recheck only this login.
        scheduleCleanup(
            () -> reconcileConfirmed(clientId, sessions, List.of(candidate), null),
            connectCompletionTimeoutMillis);
      } else if (!candidate.matchesConnectToken(owner) && sessions.disconnectActive(candidate)) {
        candidate.releaseConnectionSlot();
        scheduleCleanup(() -> cleanupGeneration(clientId, candidate));
      }
    }
  }

  private void retryCheck(String clientId, Runnable check, RuntimeException cause) {
    LOG.warn(
        MqttMessages
            .LOG_FAILED_TO_CHECK_THE_MQTT_CONNECTION_FOR_CLIENT_ARG_RETRYING_CLEANUP_9D645EE3,
        clientId,
        cause);
    scheduleCleanup(check);
  }

  private void scheduleCleanup(Runnable task) {
    scheduleCleanup(task, cleanupDelayMillis);
  }

  private void scheduleCleanup(Runnable task, long delayMillis) {
    try {
      cleanupExecutor.schedule(task, delayMillis, TimeUnit.MILLISECONDS);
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
    generation.releaseConnectionSlot();
    scheduleCleanup(() -> cleanupGeneration(clientId, generation));
    // The replacement can disconnect before its own CONNECT callback is delivered.
    if (!generation.active) {
      reconcileEstablished(clientId, sessions, null);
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
      generation.releaseConnectionSlot();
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
    shuttingDown.set(true);
    cleanupExecutor.shutdownNow();
    List<SessionGeneration> generations = new ArrayList<>();
    List<SlotReservation> reservations = new ArrayList<>();
    for (String clientId : new ArrayList<>(clientIdToSessions.keySet())) {
      clientIdToSessions.computeIfPresent(
          clientId,
          (ignored, sessions) -> {
            sessions.detachAll(generations, reservations);
            return null;
          });
    }
    for (SessionGeneration generation : generations) {
      generation.releaseConnectionSlot();
      closeSession(generation.session);
    }
    for (SlotReservation reservation : reservations) {
      reservation.connectionSlot.release();
    }
  }

  private static final class SessionGeneration {
    private final long id;
    private final MqttClientSession session;
    private final String connectToken;
    private final ConnectionSlot connectionSlot;
    private final AtomicBoolean connectionSlotReleased = new AtomicBoolean();
    private boolean active;
    private boolean disconnected;
    private boolean cleanDisconnectNotified;
    private boolean connectionLostNotified;

    private SessionGeneration(
        long id, MqttClientSession session, String connectToken, ConnectionSlot connectionSlot) {
      this.id = id;
      this.session = session;
      this.connectToken = connectToken;
      this.connectionSlot = connectionSlot;
    }

    private void releaseConnectionSlot() {
      if (connectionSlotReleased.compareAndSet(false, true)) {
        connectionSlot.release();
      }
    }

    private boolean retainConnectionSlot() {
      return !connectionSlotReleased.get() && connectionSlot.tryRetain();
    }

    private boolean matchesConnectToken(String token) {
      return token != null && connectToken == token;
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

  /** A connection slot held by a login that has not created its session generation yet. */
  private static final class SlotReservation {
    private final String username;
    private final ConnectionSlot connectionSlot;

    private SlotReservation(String username, ConnectionSlot connectionSlot) {
      this.username = username;
      this.connectionSlot = connectionSlot;
    }
  }

  private static final class ConnectionSlot {
    private final AtomicInteger connectionCount;
    private final AtomicInteger references = new AtomicInteger(1);

    private ConnectionSlot(AtomicInteger connectionCount) {
      this.connectionCount = connectionCount;
    }

    private boolean tryRetain() {
      int currentReferences;
      do {
        currentReferences = references.get();
        if (currentReferences == 0) {
          return false;
        }
      } while (!references.compareAndSet(currentReferences, currentReferences + 1));
      return true;
    }

    private void release() {
      if (references.decrementAndGet() == 0) {
        connectionCount.decrementAndGet();
      }
    }
  }

  private static final class ClientSessions {
    private final Deque<SessionGeneration> generations = new ArrayDeque<>();
    private final List<SlotReservation> reservations = new ArrayList<>();

    // A delayed CONNECT can arrive after the newer generation has already been removed.
    private boolean overlapped;

    private synchronized void add(SessionGeneration generation) {
      overlapped |= !generations.isEmpty();
      generations.addLast(generation);
    }

    private synchronized void addReservation(SlotReservation reservation) {
      reservations.add(reservation);
    }

    private synchronized boolean removeReservation(SlotReservation reservation) {
      return reservations.remove(reservation);
    }

    private synchronized ConnectionSlot retainConnectionSlot(String username) {
      var iterator = generations.descendingIterator();
      while (iterator.hasNext()) {
        SessionGeneration generation = iterator.next();
        // A slot may only be shared by overlapping logins for the same authenticated user.
        if (!generation.disconnected
            && username.equals(generation.session.getUsername())
            && generation.retainConnectionSlot()) {
          return generation.connectionSlot;
        }
      }
      // An in-progress login has no generation yet; share its reserved slot only with overlapping
      // logins for the same authenticated user.
      for (SlotReservation reservation : reservations) {
        if (username.equals(reservation.username) && reservation.connectionSlot.tryRetain()) {
          return reservation.connectionSlot;
        }
      }
      return null;
    }

    private synchronized MqttClientSession getCurrentSession() {
      SessionGeneration current = generations.peekLast();
      return current == null ? null : current.session;
    }

    private synchronized boolean activateGeneration(String connectionToken) {
      for (SessionGeneration generation : generations) {
        if (!generation.disconnected && generation.matchesConnectToken(connectionToken)) {
          generation.active = true;
          return overlapped;
        }
      }
      return false;
    }

    private synchronized List<SessionGeneration> confirmedConnections() {
      List<SessionGeneration> confirmed = new ArrayList<>();
      for (SessionGeneration generation : generations) {
        if (generation.active && !generation.disconnected) {
          confirmed.add(generation);
        }
      }
      return confirmed;
    }

    private synchronized boolean disconnectActive(SessionGeneration target) {
      if (!target.active || target.disconnected || !generations.contains(target)) {
        return false;
      }
      target.disconnected = true;
      return true;
    }

    private synchronized boolean hasPendingOwner(String owner) {
      for (SessionGeneration generation : generations) {
        if (generation.matchesConnectToken(owner)) {
          return !generation.active && !generation.disconnected;
        }
      }
      return false;
    }

    private synchronized boolean isPending(SessionGeneration target) {
      for (SessionGeneration generation : generations) {
        if (generation.id == target.id) {
          return !generation.active && !generation.disconnected;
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
      return generations.isEmpty() && reservations.isEmpty();
    }

    private synchronized void detachAll(
        List<SessionGeneration> detachedGenerations, List<SlotReservation> detachedReservations) {
      detachedGenerations.addAll(generations);
      generations.clear();
      detachedReservations.addAll(reservations);
      reservations.clear();
    }
  }
}
