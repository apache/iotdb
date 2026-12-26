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

/**
 * Reads the per-CONNECT username reference of the current binding in Moquette's client-ID map.
 * These non-public members are bound once at startup. Check them on Moquette upgrades.
 */
final class MoquetteConnectionLookup {
  private final MethodHandle sessionsGetter;
  private final MethodHandle retrieveSession;
  private final MethodHandle connected;
  private final MethodHandle boundConnection;
  private final MethodHandle username;

  private MoquetteConnectionLookup() throws ReflectiveOperationException {
    MethodHandles.Lookup lookup = MethodHandles.lookup();
    sessionsGetter =
        MethodHandles.privateLookupIn(Server.class, lookup)
            .findGetter(Server.class, "sessions", SessionRegistry.class);
    retrieveSession =
        MethodHandles.privateLookupIn(SessionRegistry.class, lookup)
            .unreflect(SessionRegistry.class.getDeclaredMethod("retrieve", String.class));
    Class<?> session = retrieveSession.type().returnType();
    MethodHandles.Lookup access = MethodHandles.privateLookupIn(session, lookup);
    connected = access.findVirtual(session, "connected", MethodType.methodType(boolean.class));
    boundConnection = access.unreflectGetter(session.getDeclaredField("mqttConnection"));
    Class<?> connection = boundConnection.type().returnType();
    username =
        MethodHandles.privateLookupIn(connection, lookup)
            .findVirtual(connection, "getUsername", MethodType.methodType(String.class));
  }

  static MoquetteConnectionLookup create() throws ReflectiveOperationException {
    return new MoquetteConnectionLookup();
  }

  /** Returns the original connection token, or null when the client is offline. */
  String currentToken(Server server, String clientId) {
    try {
      SessionRegistry sessions = (SessionRegistry) sessionsGetter.invokeExact(server);
      if (sessions == null) {
        return null;
      }
      Object session = retrieveSession.invoke(sessions, clientId);
      // Moquette publishes the binding before its atomic transition to CONNECTED.
      if (session == null || !(boolean) connected.invoke(session)) {
        return null;
      }
      // A persistent session can be rebound. Read its connection only once.
      Object connection = boundConnection.invoke(session);
      return connection == null ? null : (String) username.invoke(connection);
    } catch (Error e) {
      throw e;
    } catch (Throwable t) {
      throw new IllegalStateException(
          String.format(
              MqttMessages
                  .EXCEPTION_FAILED_TO_QUERY_MOQUETTE_SESSION_STATE_FOR_MQTT_CLIENT_ARG_77525A73,
              clientId),
          t);
    }
  }
}
