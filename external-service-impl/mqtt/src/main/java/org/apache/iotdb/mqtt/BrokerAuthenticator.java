/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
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
import org.apache.iotdb.db.protocol.session.MqttClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TSProtocolVersion;

import io.moquette.broker.security.IAuthenticator;
import org.apache.ratis.thirdparty.com.google.common.cache.Cache;
import org.apache.ratis.thirdparty.com.google.common.cache.CacheBuilder;
import org.apache.ratis.thirdparty.com.google.common.cache.RemovalNotification;
import org.apache.tsfile.external.commons.lang3.StringUtils;

import java.time.ZoneId;

/** Authenticates MQTT connections before the broker acknowledges CONNECT. */
public class BrokerAuthenticator implements IAuthenticator {
  private final SessionManager sessionManager;
  private final SqlDialect dialect;

  // Moquette passes the decoded client ID from each CONNECT to the authenticator, stores that
  // same object on the channel and passes it to PUBLISH and disconnect interceptors. Weak identity
  // keys distinguish reconnects with the same MQTT ID and let abandoned handshakes be collected.
  private final Cache<String, ConnectionSession> sessions =
      CacheBuilder.newBuilder()
          .weakKeys()
          .removalListener(
              (RemovalNotification<String, ConnectionSession> entry) -> entry.getValue().close())
          .build();

  public BrokerAuthenticator() {
    this(SqlDialect.TREE, SessionManager.getInstance());
  }

  BrokerAuthenticator(SqlDialect dialect, SessionManager sessionManager) {
    this.dialect = dialect;
    this.sessionManager = sessionManager;
  }

  @Override
  public boolean checkValid(String clientId, String username, byte[] password) {
    if (StringUtils.isEmpty(clientId) || StringUtils.isBlank(username) || password == null) {
      return false;
    }
    ConnectionSession session = new ConnectionSession(clientId);
    if (sessionManager
            .login(
                session,
                username,
                new String(password),
                ZoneId.systemDefault().toString(),
                TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3,
                ClientVersion.V_1_0,
                dialect)
            .getCode()
        != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return false;
    }
    sessions.put(clientId, session);
    return true;
  }

  // Only a broker-accepted CONNECT or PUBLISH should make a login visible as a live session.
  MqttClientSession getSession(String clientId, String username) {
    ConnectionSession session = findSession(clientId, username);
    if (session != null) {
      session.register();
    }
    return session;
  }

  private ConnectionSession findSession(String clientId, String username) {
    if (clientId == null) {
      return null;
    }
    ConnectionSession session = sessions.getIfPresent(clientId);
    return session != null && session.getUsername().equals(username) ? session : null;
  }

  void disconnected(String clientId, String username) {
    ConnectionSession session = findSession(clientId, username);
    if (session != null) {
      // A PUBLISH already accepted by the broker can still be queued in its interceptor pool.
      session.close();
    }
  }

  void close() {
    sessions.invalidateAll();
    sessions.cleanUp();
  }

  private final class ConnectionSession extends MqttClientSession {
    private boolean registered;
    private boolean closed;

    private ConnectionSession(String brokerClientId) {
      // Keep the printable ID without retaining the cache's weak connection key.
      super(new String(brokerClientId));
    }

    private synchronized void register() {
      if (!registered && !closed) {
        sessionManager.registerSessionForMqtt(this);
        registered = true;
      }
    }

    private synchronized void close() {
      if (closed) {
        return;
      }
      closed = true;
      if (registered) {
        sessionManager.removeCurrSessionForMqtt(this);
        sessionManager.closeSession(
            this, queryId -> Coordinator.getInstance().cleanupQueryExecution(queryId));
      }
    }
  }
}
