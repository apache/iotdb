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

package org.apache.iotdb.mqtt.i18n;

public final class MqttMessages {

  // --- LinePayloadFormatter ---
  public static final String INVALID_LINE_PROTOCOL = "Invalid line protocol format ,line is {}";
  public static final String TAGS_ERROR = "The tags is error , line is {}";
  public static final String ATTRIBUTES_ERROR = "The attributes is error , line is {}";
  public static final String FIELDS_ERROR = "The fields is error , line is {}";
  public static final String TIMESTAMP_ERROR = "The timestamp is error , line is {}";

  // --- MPPPublishHandler ---
  public static final String ON_PUBLISH_EXCEPTION =
      "onPublish execution exception, msg is [{}], error is ";
  public static final String PROCESS_RESULT = "process result: {}";

  // --- TsFileTopicHandler ---
  public static final String TSFILE_MESSAGE_DROPPED =
      "TsFile message from client {} on topic {} dropped: {}";
  public static final String TSFILE_MESSAGE_HANDED_OVER =
      "TsFile message from client {} on topic {} handed to active loading as {}";
  public static final String TSFILE_REASON_LOAD_DISABLED = "active loading is disabled";
  public static final String TSFILE_REASON_READ_ONLY = "the node is read-only";
  public static final String TSFILE_REASON_NO_USER = "the client has no user name";
  public static final String TSFILE_TOPIC_PREFIX =
      "MQTT messages on topic prefix {} are complete TsFiles handed to active loading";
  public static final String TSFILE_TOPIC_PREFIX_INVALID =
      "Invalid mqtt_tsfile_topic_prefix '%s': %s";
  public static final String TSFILE_TOPIC_PREFIX_WILDCARD = "it must not contain '+' or '#'";
  public static final String TSFILE_TOPIC_PREFIX_EMPTY_LEVEL =
      "it must not contain empty topic levels";
  public static final String TSFILE_REASON_RESERVED_TOPIC =
      "topic levels below the prefix that start with '$' are reserved for future versions";
  public static final String TSFILE_REASON_RESERVED_PAYLOAD =
      "the payload of %d bytes does not start with the TsFile magic; such payloads are reserved"
          + " for future versions";
  public static final String TSFILE_REASON_INCOMPLETE =
      "the payload of %d bytes starts with the TsFile magic but is not a complete TsFile";
  public static final String TSFILE_REASON_NO_STAGING_DIR =
      "no active loading directory available to stage the payload of %d bytes";
  public static final String TSFILE_REASON_LOAD_REFUSED = "no active loading directory available";
  public static final String TSFILE_REASON_HAND_OVER_FAILED =
      "staging the payload of %d bytes or handing it to active loading failed";

  // --- MQTTService ---
  public static final String SERVER_START_EXCEPTION = "Exception while starting server";
  public static final String STOPPING_MQTT_SERVICE = "Stopping IoTDB MQTT service...";
  public static final String MQTT_SERVICE_STOPPED = "IoTDB MQTT service stopped.";

  // --- PayloadFormatManager ---
  public static final String MQTT_DIR = "mqttDir: {}";
  public static final String PAYLOAD_FORMAT_MANAGER_INIT_ERROR =
      "MQTT PayloadFormatManager init() error.";
  public static final String FORMATTER_IS_NULL = "PayloadFormatManager(), formatter is null.";
  public static final String FIND_MQTT_PLUGIN =
      "PayloadFormatManager(), find MQTT Payload Plugin {}.";
  public static final String MQTT_PLUGIN_JAR_URLS = "MQTT Plugin jarURLs: {}";
  public static final String UNKNOWN_PAYLOAD_FORMAT_NAMED = "Unknown payload format named: ";

  // --- JSONPayloadFormatter ---
  public static final String PAYLOAD_INVALID = "payload is invalidate";

  private MqttMessages() {}
  // ---------------------------------------------------------------------------
  // Additional auto-collected messages
  // ---------------------------------------------------------------------------
  public static final String LOG_LINE_PATTERN_PARSING_FAILS_FAILED_LINE_MESSAGE_ARG_EXCEPTION_6EFB0EE2 = "The line pattern parsing fails, and the failed line message is {} ,exception is";
  public static final String LOG_CONNECTION_REFUSED_CLIENT_ID_MISSING_EMPTY_VALID_CLIENT_ID_REQUIRED_A566DC15 =
      "Connection refused: client_id is missing or empty. A valid client_id is required to establish"
      + " a connection.";
  public static final String LOG_RECEIVE_PUBLISH_MESSAGE_CLIENTID_ARG_USERNAME_ARG_QOS_ARG_TOPIC_7E60C3A6 = "Receive publish message. clientId: {}, username: {}, qos: {}, topic: {}, payload: {}";
  public static final String LOG_MQTT_JSON_INSERT_ERROR_CODE_ARG_MESSAGE_ARG_B1A78FBD = "mqtt json insert error, code={}, message={}";
  public static final String LOG_MEET_ERROR_INSERTING_DATABASE_ARG_TABLE_ARG_TAGS_ARG_ATTRIBUTES_173457D5 =
      "meet error when inserting database {}, table {}, tags {}, attributes {}, fields {}, at time"
      + " {}, because ";
  public static final String LOG_MEET_ERROR_INSERTING_DEVICE_ARG_MEASUREMENTS_ARG_AT_TIME_ARG_680D67D2 = "meet error when inserting device {}, measurements {}, at time {}, because ";
  public static final String LOG_START_MQTT_SERVICE_SUCCESSFULLY_LISTENING_IP_ARG_PORT_ARG_47CE46D5 = "Start MQTT service successfully, listening on ip {} port {}";
  public static final String LOG_DROP_PUBLISH_MESSAGE_FROM_CLIENT_ARG_ON_TOPIC_ARG_NO_MQTT_SESSION_IS_REGISTERED_FOR_THE_CLIENT_E20BD10D = "Drop publish message from client {} on topic {}: no MQTT session is registered for the client.";
  public static final String LOG_FAILED_TO_LOG_IN_MQTT_CLIENT_ARG_USER_ARG_LOGIN_RETURNED_CODE_ARG_WITH_MESSAGE_ARG_6D3734AF = "Failed to log in MQTT client {}, user {}: login returned code {} with message {}.";
  public static final String LOG_FAILED_TO_CREATE_MQTT_SESSION_FOR_CLIENT_ARG_USER_ARG_7A5C4C20 = "Failed to create MQTT session for client {}, user {}.";
  public static final String LOG_FAILED_TO_CLOSE_MQTT_SESSION_FOR_CLIENT_ARG_9FCDD14E = "Failed to close MQTT session for client {}.";
  public static final String EXCEPTION_FAILED_TO_BIND_MOQUETTE_INTERNAL_SESSION_LOOKUP_FOR_MQTT_CONNECTION_CLEANUP_79E207C8 = "Failed to bind Moquette internal session lookup for MQTT connection cleanup.";
  public static final String EXCEPTION_FAILED_TO_QUERY_MOQUETTE_SESSION_STATE_FOR_MQTT_CLIENT_ARG_77525A73 = "Failed to query Moquette session state for MQTT client %s.";
  public static final String LOG_FAILED_TO_CHECK_THE_MQTT_CONNECTION_FOR_CLIENT_ARG_RETRYING_CLEANUP_9D645EE3 = "Failed to check the MQTT connection for client {}. Retrying cleanup.";
  public static final String
      LOG_MQTT_CONNECTION_LIMIT_REACHED_FOR_CLIENT_ARG_MAXIMUM_CONNECTIONS_ARG_5ABA712C =
          "MQTT connection limit reached for client {}. Maximum connections: {}.";

}
