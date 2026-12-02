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
import org.apache.iotdb.db.protocol.basic.BasicOpenSessionResp;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TSProtocolVersion;

import io.moquette.interception.messages.InterceptConnectMessage;
import io.moquette.interception.messages.InterceptConnectionLostMessage;
import io.moquette.interception.messages.InterceptDisconnectMessage;
import io.moquette.interception.messages.InterceptPublishMessage;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.mqtt.MqttFixedHeader;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import io.netty.handler.codec.mqtt.MqttMessageType;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.handler.codec.mqtt.MqttQoS;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import java.nio.charset.StandardCharsets;
import java.time.ZoneId;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class BrokerAuthenticatorTest {
  private static final String TOPIC = "root.sg.d1";
  private static final byte[] PASSWORD = "password".getBytes(StandardCharsets.UTF_8);
  private final SessionManager sessions = mock(SessionManager.class);
  private final PayloadFormatter formatter = mock(PayloadFormatter.class);

  @Test
  public void testFirstPublishBeforeConnectCallback() {
    String clientId = "first-publish";
    MPPPublishHandler handler = handler(PayloadFormatter.TREE_TYPE);
    allowLogin("alice", SqlDialect.TREE, TSStatusCode.SUCCESS_STATUS);
    assertTrue(handler.getAuthenticator().checkValid(clientId, "alice", PASSWORD));
    verify(sessions, never()).registerSessionForMqtt(any());

    ByteBuf data = publish(handler, clientId, "alice");
    verify(formatter).format(TOPIC, data);
    handler.onConnect(connect(clientId, "alice"));
    verify(sessions).registerSessionForMqtt(any());

    handler.onDisconnect(new InterceptDisconnectMessage(clientId, "alice"));
    handler.onConnectionLost(new InterceptConnectionLostMessage(clientId, "alice"));
    verify(sessions).closeSession(any(), any());
  }

  @Test
  public void testReconnectWithReusedClientId() {
    String first = new String("reused-id");
    String second = new String(first);
    MPPPublishHandler handler = handler(PayloadFormatter.TABLE_TYPE);
    allowLogin("alice", SqlDialect.TABLE, TSStatusCode.SUCCESS_STATUS);
    assertTrue(handler.getAuthenticator().checkValid(first, "alice", PASSWORD));
    handler.onConnect(connect(first, "alice"));
    assertTrue(handler.getAuthenticator().checkValid(second, "alice", PASSWORD));
    handler.onConnect(connect(second, "alice"));
    handler.onConnectionLost(new InterceptConnectionLostMessage(first, "alice"));
    handler.onConnect(connect(first, "alice"));

    ByteBuf data = publish(handler, second, "alice");
    verify(formatter).format(TOPIC, data);
    ArgumentCaptor<IClientSession> registered = ArgumentCaptor.forClass(IClientSession.class);
    verify(sessions, times(2)).registerSessionForMqtt(registered.capture());
    IClientSession original = registered.getAllValues().get(0);
    IClientSession replacement = registered.getAllValues().get(1);
    assertNotSame(original, replacement);
    verify(sessions).closeSession(eq(original), any());
    verify(sessions, never()).closeSession(eq(replacement), any());
    handler.getAuthenticator().close();
    verify(sessions).closeSession(eq(replacement), any());
  }

  @Test
  public void testDisconnectBeforeQueuedPublish() {
    String clientId = "queued-publish";
    MPPPublishHandler handler = handler(PayloadFormatter.TREE_TYPE);
    allowLogin("alice", SqlDialect.TREE, TSStatusCode.SUCCESS_STATUS);
    assertTrue(handler.getAuthenticator().checkValid(clientId, "alice", PASSWORD));

    handler.onDisconnect(new InterceptDisconnectMessage(clientId, "alice"));
    ByteBuf data = publish(handler, clientId, "alice");
    handler.onConnect(connect(clientId, "alice"));
    verify(formatter).format(TOPIC, data);
    verify(sessions, never()).registerSessionForMqtt(any());
  }

  @Test
  public void testCallbackCannotUseAnotherPrincipal() {
    String clientId = "same-id";
    MPPPublishHandler handler = handler(PayloadFormatter.TREE_TYPE);
    allowLogin("alice", SqlDialect.TREE, TSStatusCode.SUCCESS_STATUS);
    assertTrue(handler.getAuthenticator().checkValid(clientId, "alice", PASSWORD));

    publish(handler, clientId, "bob");
    handler.onDisconnect(new InterceptDisconnectMessage(clientId, "bob"));
    verify(formatter, never()).format(any(), any());
    ByteBuf data = publish(handler, clientId, "alice");
    verify(formatter).format(TOPIC, data);
    verify(sessions).registerSessionForMqtt(any());
  }

  @Test
  public void testRejectedLoginDoesNotCreateSession() {
    String clientId = "rejected";
    MPPPublishHandler handler = handler(PayloadFormatter.TREE_TYPE);
    allowLogin("alice", SqlDialect.TREE, TSStatusCode.USER_LOGIN_LOCKED);
    assertFalse(handler.getAuthenticator().checkValid(clientId, "alice", PASSWORD));
    assertFalse(handler.getAuthenticator().checkValid(clientId, "alice", null));
    assertFalse(handler.getAuthenticator().checkValid(clientId, "", PASSWORD));

    handler.onConnect(connect(clientId, "alice"));
    publish(handler, clientId, "alice");
    verify(formatter, never()).format(any(), any());
    verify(sessions, never()).registerSessionForMqtt(any());
  }

  private MPPPublishHandler handler(String formatterType) {
    when(formatter.getType()).thenReturn(formatterType);
    return new MPPPublishHandler(formatter, sessions);
  }

  private void allowLogin(String username, SqlDialect dialect, TSStatusCode status) {
    BasicOpenSessionResp response = new BasicOpenSessionResp();
    response.setCode(status.getStatusCode());
    when(sessions.login(
            any(),
            eq(username),
            eq("password"),
            eq(ZoneId.systemDefault().toString()),
            eq(TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3),
            eq(ClientVersion.V_1_0),
            eq(dialect)))
        .thenAnswer(
            invocation -> {
              if (status == TSStatusCode.SUCCESS_STATUS) {
                IClientSession session = invocation.getArgument(0);
                session.setUsername(username);
              }
              return response;
            });
  }

  private InterceptConnectMessage connect(String clientId, String username) {
    return new InterceptConnectMessage(
        MqttMessageBuilders.connect().clientId(clientId).username(username).build());
  }

  private ByteBuf publish(MPPPublishHandler handler, String clientId, String username) {
    ByteBuf data = Unpooled.copiedBuffer("payload", StandardCharsets.UTF_8);
    MqttPublishMessage publish =
        new MqttPublishMessage(
            new MqttFixedHeader(MqttMessageType.PUBLISH, false, MqttQoS.AT_LEAST_ONCE, false, 0),
            new MqttPublishVariableHeader(TOPIC, 1),
            data);
    handler.onPublish(new InterceptPublishMessage(publish, clientId, username));
    assertEquals(0, data.refCnt());
    return data;
  }
}
