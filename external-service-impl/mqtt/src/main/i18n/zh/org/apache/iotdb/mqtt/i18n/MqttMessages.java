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
  public static final String INVALID_LINE_PROTOCOL = "行协议格式无效，行内容：{}";
  public static final String TAGS_ERROR = "标签格式错误，行内容：{}";
  public static final String ATTRIBUTES_ERROR = "属性格式错误，行内容：{}";
  public static final String FIELDS_ERROR = "字段格式错误，行内容：{}";
  public static final String TIMESTAMP_ERROR = "时间戳格式错误，行内容：{}";

  // --- MPPPublishHandler ---
  public static final String ON_PUBLISH_EXCEPTION =
      "onPublish 执行异常，消息为 [{}]，错误：";
  public static final String PROCESS_RESULT = "处理结果：{}";

  // --- TsFileTopicHandler ---
  public static final String TSFILE_MESSAGE_DROPPED = "来自客户端 {} 的主题 {} 上的 TsFile 消息已丢弃：{}";
  public static final String TSFILE_MESSAGE_HANDED_OVER = "来自客户端 {} 的主题 {} 上的 TsFile 消息已作为 {} 交给主动加载";
  public static final String TSFILE_REASON_LOAD_DISABLED = "主动加载未启用";
  public static final String TSFILE_REASON_READ_ONLY = "节点处于只读状态";
  public static final String TSFILE_REASON_NO_USER = "客户端没有用户名";
  public static final String TSFILE_TOPIC_PREFIX = "主题前缀 {} 上的 MQTT 消息是完整的 TsFile，将交给主动加载";
  public static final String TSFILE_TOPIC_PREFIX_INVALID = "无效的 mqtt_tsfile_topic_prefix '%s'：%s";
  public static final String TSFILE_TOPIC_PREFIX_WILDCARD = "不能包含 '+' 或 '#'";
  public static final String TSFILE_TOPIC_PREFIX_EMPTY_LEVEL = "不能包含空的主题层级";
  public static final String TSFILE_REASON_RESERVED_TOPIC = "前缀下以 '$' 开头的主题层级保留给未来版本";
  public static final String TSFILE_REASON_RESERVED_PAYLOAD =
      "%d 字节的负载不以 TsFile 魔数开头；此类负载保留给未来版本";
  public static final String TSFILE_REASON_INCOMPLETE = "%d 字节的负载以 TsFile 魔数开头，但不是完整的 TsFile";
  public static final String TSFILE_REASON_NO_STAGING_DIR = "没有可用的主动加载目录来暂存 %d 字节的负载";
  public static final String TSFILE_REASON_LOAD_REFUSED = "没有可用的主动加载目录";
  public static final String TSFILE_REASON_HAND_OVER_FAILED = "暂存 %d 字节的负载或将其交给主动加载失败";

  // --- MQTTService ---
  public static final String SERVER_START_EXCEPTION = "启动服务器时发生异常";
  public static final String STOPPING_MQTT_SERVICE = "正在停止 IoTDB MQTT 服务...";
  public static final String MQTT_SERVICE_STOPPED = "IoTDB MQTT 服务已停止。";

  // --- PayloadFormatManager ---
  public static final String MQTT_DIR = "mqttDir：{}";
  public static final String PAYLOAD_FORMAT_MANAGER_INIT_ERROR =
      "MQTT PayloadFormatManager init() 出错。";
  public static final String FORMATTER_IS_NULL = "PayloadFormatManager()，formatter 为 null。";
  public static final String FIND_MQTT_PLUGIN =
      "PayloadFormatManager()，找到 MQTT Payload 插件 {}。";
  public static final String MQTT_PLUGIN_JAR_URLS = "MQTT 插件 jarURLs：{}";
  public static final String UNKNOWN_PAYLOAD_FORMAT_NAMED = "未知 payload 格式名称：";

  // --- JSONPayloadFormatter ---
  public static final String PAYLOAD_INVALID = "payload 无效";

  private MqttMessages() {}
  // ---------------------------------------------------------------------------
  // Additional auto-collected messages
  // ---------------------------------------------------------------------------
  public static final String LOG_LINE_PATTERN_PARSING_FAILS_FAILED_LINE_MESSAGE_ARG_EXCEPTION_6EFB0EE2 = "行模式解析失败，失败的行消息为 {}，异常为";
  public static final String LOG_CONNECTION_REFUSED_CLIENT_ID_MISSING_EMPTY_VALID_CLIENT_ID_REQUIRED_A566DC15 = "连接被拒绝：client_id 缺失或为空。建立连接需要有效的 client_id。";
  public static final String LOG_RECEIVE_PUBLISH_MESSAGE_CLIENTID_ARG_USERNAME_ARG_QOS_ARG_TOPIC_7E60C3A6 = "收到 publish 消息。clientId: {}, 用户名: {}, qos: {}, 主题: {}, payload: {}";
  public static final String LOG_MQTT_JSON_INSERT_ERROR_CODE_ARG_MESSAGE_ARG_B1A78FBD = "MQTT JSON 插入错误，code={}，消息={}";
  public static final String LOG_MEET_ERROR_INSERTING_DATABASE_ARG_TABLE_ARG_TAGS_ARG_ATTRIBUTES_173457D5 = "插入数据库 {}、表 {}、标签 {}、属性 {}、字段 {}、时间 {} 时遇到错误，原因：";
  public static final String LOG_MEET_ERROR_INSERTING_DEVICE_ARG_MEASUREMENTS_ARG_AT_TIME_ARG_680D67D2 = "插入设备 {}、测点 {}、时间 {} 时遇到错误，原因：";
  public static final String LOG_START_MQTT_SERVICE_SUCCESSFULLY_LISTENING_IP_ARG_PORT_ARG_47CE46D5 = "MQTT 服务启动成功，监听 IP {}，端口 {}";
  public static final String LOG_DROP_PUBLISH_MESSAGE_FROM_CLIENT_ARG_ON_TOPIC_ARG_NO_MQTT_SESSION_IS_REGISTERED_FOR_THE_CLIENT_E20BD10D = "丢弃来自客户端 {} 主题为 {} 的发布消息：未找到该客户端的 MQTT 会话。";
  public static final String LOG_FAILED_TO_LOG_IN_MQTT_CLIENT_ARG_USER_ARG_LOGIN_RETURNED_CODE_ARG_WITH_MESSAGE_ARG_6D3734AF = "MQTT 客户端 {} 用户 {} 登录失败：登录返回码 {}，消息 {}。";
  public static final String LOG_FAILED_TO_CREATE_MQTT_SESSION_FOR_CLIENT_ARG_USER_ARG_7A5C4C20 = "为 MQTT 客户端 {} 用户 {} 创建会话失败。";
  public static final String LOG_FAILED_TO_CLOSE_MQTT_SESSION_FOR_CLIENT_ARG_9FCDD14E = "关闭 MQTT 客户端 {} 的会话失败。";
  public static final String EXCEPTION_FAILED_TO_BIND_MOQUETTE_INTERNAL_SESSION_LOOKUP_FOR_MQTT_CONNECTION_CLEANUP_79E207C8 = "绑定用于 MQTT 连接清理的 Moquette 内部会话查询失败。";
  public static final String EXCEPTION_FAILED_TO_QUERY_MOQUETTE_SESSION_STATE_FOR_MQTT_CLIENT_ARG_77525A73 = "查询 MQTT 客户端 %s 的 Moquette 会话状态失败。";
  public static final String LOG_FAILED_TO_CHECK_THE_MQTT_CONNECTION_FOR_CLIENT_ARG_RETRYING_CLEANUP_9D645EE3 = "检查 MQTT 客户端 {} 的连接时出错，将重试清理。";
  public static final String
      LOG_MQTT_CONNECTION_LIMIT_REACHED_FOR_CLIENT_ARG_MAXIMUM_CONNECTIONS_ARG_5ABA712C =
          "MQTT 客户端 {} 已达到连接数上限，最大连接数为 {}。";

}
