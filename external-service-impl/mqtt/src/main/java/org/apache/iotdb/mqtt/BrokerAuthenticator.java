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

import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.mqtt.i18n.MqttMessages;
import org.apache.iotdb.rpc.TSStatusCode;

import io.moquette.broker.security.IAuthenticator;
import org.apache.tsfile.external.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The MQTT broker authenticator.
 *
 * <p>Moquette calls {@link #checkValid(String, String, byte[])} synchronously before sending
 * CONNACK, so the IoTDB session is created or replaced here to make sure it exists before the
 * client can publish its first message and always reflects the current login. The {@code username}
 * reference decoded for this CONNECT is retained by the registry as the connection token used to
 * match Moquette's later interceptor callbacks.
 */
public class BrokerAuthenticator implements IAuthenticator {
  private static final Logger LOG = LoggerFactory.getLogger(BrokerAuthenticator.class);

  private final MqttSessionRegistry sessionRegistry;

  public BrokerAuthenticator(MqttSessionRegistry sessionRegistry) {
    this.sessionRegistry = sessionRegistry;
  }

  @Override
  public boolean checkValid(String clientId, String username, byte[] password) {
    if (StringUtils.isBlank(clientId)) {
      LOG.error(
          MqttMessages
              .LOG_CONNECTION_REFUSED_CLIENT_ID_MISSING_EMPTY_VALID_CLIENT_ID_REQUIRED_A566DC15);
      return false;
    }
    if (StringUtils.isBlank(username) || password == null) {
      return false;
    }

    String passwordStr = new String(password);
    if (AuthorityChecker.checkUser(username, passwordStr).getCode()
        != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      return false;
    }

    try {
      return sessionRegistry.login(clientId, username, passwordStr);
    } catch (Exception e) {
      LOG.warn(
          MqttMessages.LOG_FAILED_TO_CREATE_MQTT_SESSION_FOR_CLIENT_ARG_USER_ARG_7A5C4C20,
          clientId,
          username,
          e);
      return false;
    }
  }
}
