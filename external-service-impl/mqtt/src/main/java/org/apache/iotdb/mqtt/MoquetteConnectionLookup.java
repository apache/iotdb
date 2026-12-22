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

import org.apache.iotdb.mqtt.i18n.MqttMessages;

import io.moquette.broker.Server;
import io.moquette.broker.SessionRegistry;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Optional;

/**
 * Looks up the endpoint of the broker connection currently registered for a client ID in O(1)
 * without scanning all connected clients.
 *
 * <p>Moquette does not expose a per-client connection lookup in its public API. {@code
 * Server.listConnectedClients()} builds a list of every connected client, while {@code
 * SessionRegistry.retrieve(String)} is a direct map lookup. The non-public members used here
 * ({@code Server.sessions}, {@code SessionRegistry.retrieve} and {@code Session.remoteAddress}) are
 * bound once at startup with {@link MethodHandles}; Moquette upgrades must keep these members
 * compatible.
 */
final class MoquetteConnectionLookup {

  private static final String SERVER_SESSIONS_FIELD = "sessions";
  private static final String SESSION_CLASS_NAME = "io.moquette.broker.Session";
  private static final String RETRIEVE_METHOD = "retrieve";
  private static final String REMOTE_ADDRESS_METHOD = "remoteAddress";

  private final MethodHandle sessionsGetter;
  private final MethodHandle retrieveSession;
  private final MethodHandle remoteAddress;

  private MoquetteConnectionLookup(
      MethodHandle sessionsGetter, MethodHandle retrieveSession, MethodHandle remoteAddress) {
    this.sessionsGetter = sessionsGetter;
    this.retrieveSession = retrieveSession;
    this.remoteAddress = remoteAddress;
  }

  static MoquetteConnectionLookup create() throws ReflectiveOperationException {
    Class<?> sessionClass = Class.forName(SESSION_CLASS_NAME);
    MethodHandles.Lookup lookup = MethodHandles.lookup();
    MethodHandle sessionsGetter =
        MethodHandles.privateLookupIn(Server.class, lookup)
            .findGetter(Server.class, SERVER_SESSIONS_FIELD, SessionRegistry.class);
    MethodHandle retrieveSession =
        MethodHandles.privateLookupIn(SessionRegistry.class, lookup)
            .findVirtual(
                SessionRegistry.class,
                RETRIEVE_METHOD,
                MethodType.methodType(sessionClass, String.class));
    MethodHandle remoteAddress =
        MethodHandles.privateLookupIn(sessionClass, lookup)
            .findVirtual(
                sessionClass, REMOTE_ADDRESS_METHOD, MethodType.methodType(Optional.class));
    return new MoquetteConnectionLookup(sessionsGetter, retrieveSession, remoteAddress);
  }

  /**
   * Returns the remote endpoint of the connection currently bound to the broker session of the
   * client ID, or null if the client has no connected session.
   */
  String connectedConnectionId(Server server, String clientId) {
    try {
      Object sessions = sessionsGetter.invoke(server);
      if (sessions == null) {
        return null;
      }
      Object session = retrieveSession.invoke(sessions, clientId);
      if (session == null) {
        return null;
      }
      Object address = remoteAddress.invoke(session);
      if (!(address instanceof Optional<?> optional) || optional.isEmpty()) {
        return null;
      }
      if (!(optional.get() instanceof InetSocketAddress socketAddress)) {
        return null;
      }
      InetAddress inetAddress = socketAddress.getAddress();
      String host =
          inetAddress == null ? socketAddress.getHostString() : inetAddress.getHostAddress();
      return host + ":" + socketAddress.getPort();
    } catch (Throwable t) {
      throw new IllegalStateException(
          String.format(
              MqttMessages
                  .EXCEPTION_FAILED_TO_QUERY_MOQUETTE_SESSION_STATE_FOR_MQTT_CLIENT_ARG_F40A9ADD,
              clientId),
          t);
    }
  }
}
