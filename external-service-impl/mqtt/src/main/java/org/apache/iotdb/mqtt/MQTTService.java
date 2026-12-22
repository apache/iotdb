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

import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.externalservice.api.IExternalService;
import org.apache.iotdb.mqtt.i18n.MqttMessages;

import io.moquette.BrokerConstants;
import io.moquette.broker.Server;
import io.moquette.broker.config.IConfig;
import io.moquette.broker.config.MemoryConfig;
import io.moquette.broker.security.IAuthenticator;
import io.moquette.interception.InterceptHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

/** The IoTDB MQTT Service. */
public class MQTTService implements IExternalService {
  private static final Logger LOG = LoggerFactory.getLogger(MQTTService.class);
  private final Server server = new Server();
  private MqttSessionRegistry sessionRegistry;
  private MoquetteConnectionLookup connectionLookup;

  @Override
  public void start() {
    startup();
  }

  @Override
  public void stop() {
    shutdown();
  }

  public void startup() {
    IoTDBConfig iotDBConfig = IoTDBDescriptor.getInstance().getConfig();
    IConfig config = createBrokerConfig(iotDBConfig);
    try {
      connectionLookup = MoquetteConnectionLookup.create();
    } catch (ReflectiveOperationException e) {
      throw new RuntimeException(
          MqttMessages
              .EXCEPTION_FAILED_TO_BIND_MOQUETTE_INTERNAL_SESSION_LOOKUP_FOR_MQTT_CONNECTION_CLEANUP_79E207C8,
          e);
    }
    MqttSessionRegistry sessionRegistry =
        new MqttSessionRegistry(iotDBConfig, this::connectedConnectionId);
    this.sessionRegistry = sessionRegistry;
    List<InterceptHandler> handlers = new ArrayList<>(1);
    handlers.add(new MPPPublishHandler(iotDBConfig, sessionRegistry));
    IAuthenticator authenticator = new BrokerAuthenticator(sessionRegistry);

    try {
      server.startServer(config, handlers, null, authenticator, null);
    } catch (IOException e) {
      sessionRegistry.shutdown();
      this.sessionRegistry = null;
      throw new RuntimeException(MqttMessages.SERVER_START_EXCEPTION, e);
    }

    LOG.info(
        MqttMessages.LOG_START_MQTT_SERVICE_SUCCESSFULLY_LISTENING_IP_ARG_PORT_ARG_47CE46D5,
        iotDBConfig.getMqttHost(),
        iotDBConfig.getMqttPort());

    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                () -> {
                  LOG.info(MqttMessages.STOPPING_MQTT_SERVICE);
                  shutdown();
                  LOG.info(MqttMessages.MQTT_SERVICE_STOPPED);
                }));
  }

  private IConfig createBrokerConfig(IoTDBConfig iotDBConfig) {
    Properties properties = new Properties();
    properties.setProperty(BrokerConstants.HOST_PROPERTY_NAME, iotDBConfig.getMqttHost());
    properties.setProperty(
        BrokerConstants.PORT_PROPERTY_NAME, String.valueOf(iotDBConfig.getMqttPort()));
    properties.setProperty(
        BrokerConstants.BROKER_INTERCEPTOR_THREAD_POOL_SIZE,
        String.valueOf(iotDBConfig.getMqttHandlerPoolSize()));
    properties.setProperty(
        BrokerConstants.DATA_PATH_PROPERTY_NAME, String.valueOf(iotDBConfig.getMqttDataPath()));
    properties.setProperty(BrokerConstants.IMMEDIATE_BUFFER_FLUSH_PROPERTY_NAME, "true");
    properties.setProperty(BrokerConstants.ALLOW_ANONYMOUS_PROPERTY_NAME, "false");
    properties.setProperty(BrokerConstants.ALLOW_ZERO_BYTE_CLIENT_ID_PROPERTY_NAME, "false");
    properties.setProperty(
        BrokerConstants.NETTY_MAX_BYTES_PROPERTY_NAME,
        String.valueOf(iotDBConfig.getMqttMaxMessageSize()));
    return new MemoryConfig(properties);
  }

  public void shutdown() {
    server.stopServer();
    if (sessionRegistry != null) {
      sessionRegistry.shutdown();
      sessionRegistry = null;
    }
  }

  /**
   * Returns an identifier of the broker connection currently owning the given client ID, or null if
   * the broker has no live connection for it. The lookup reads the broker session map directly, so
   * it is O(1) and is only performed during authentication snapshots and for unconfirmed
   * generations reaching the CONNECT completion timeout.
   */
  private String connectedConnectionId(String clientId) {
    return connectionLookup.connectedConnectionId(server, clientId);
  }
}
