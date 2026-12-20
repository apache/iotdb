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

package org.apache.iotdb.db.i18n;

public final class DataNodeQueryMessages {
  public static final String MESSAGE_FAIL_TO_INSERT_MEASUREMENTS_ARG_CAUSED_BY_ARG_B9858E6B =
      "测点 %s 插入失败，原因：%s";

  private DataNodeQueryMessages() {}

  public static final String EXCEPTION_STATECHANGELISTENER_IS_NULL_B030E8A0 =
      "stateChangeListener 为空";
  public static final String LOG_ERROR_NOTIFYING_STATE_CHANGE_LISTENER_FOR_ARG_00D668A9 =
      "通知 {} 的状态变更监听器时出错";
  public static final String LOG_RELEASEMEMORY_RELEASE_ARG_CURRENT_REMAINING_MEMORY_ARG_4E7B461E =
      "[ReleaseMemory] 释放：{}，当前剩余内存：{}";

  public static final String
      EXCEPTION_LOAD_POINT_COUNT_MISMATCH_FOR_DEVICE_ARG_MEASUREMENT_ARG_EXPECTED_ARG_ACTUAL_ARG_F6331FAB =
          "Load 点数不匹配，设备 %s，测点 %s：期望 %d，实际 %d";
  public static final String EXCEPTION_FAILED_TO_CONVERT_TSFILE_ARG_TO_TABLETS_STATUS_ARG_E7C9F477 =
      "将 TsFile %s 转换为 tablet 失败。状态：%s";
  public static final String EXCEPTION_FAILED_TO_CONVERT_TSFILE_ARG_TO_TABLETS_ARG_96358FDD =
      "将 TsFile %s 转换为 tablet 失败：%s";
  public static final String MESSAGE_TABLET_CONVERSION_RETURNED_NO_STATUS_88BAB5D3 =
      "tablet 转换未返回状态";
  public static final String
      EXCEPTION_FAILED_TO_LOAD_TSFILES_AFTER_TABLET_CONVERSION_DETAILS_ARG_53647EC5 =
          "将 TsFile 转换为 tablet 后加载仍失败。详情：%s";
  public static final String
      LOG_LOAD_REJECTED_UUID_ARG_REGION_ARG_ENDPOINT_ARG_STATUS_ARG_8ED0679E =
          "LOAD 被拒绝：uuid={}，region={}，endpoint={}，status={}";
  public static final String
      MESSAGE_TARGET_NODE_REJECTED_LOAD_WITHOUT_A_STATUS_OR_A_MESSAGE_F4E4C645 =
          "目标节点拒绝 LOAD，且未返回状态或消息";
  public static final String LOG_LOAD_COMMAND_REJECTED_UUID_ARG_ENDPOINT_ARG_STATUS_ARG_E8D0031C =
      "LOAD command 被拒绝：uuid={}，endpoint={}，status={}";
  public static final String
      MESSAGE_FAILED_TO_DISPATCH_LOAD_ARG_FOR_REGION_ARG_TO_NODE_ARG_ARG_57EFEC3A =
          "分发 LOAD %s（region %s）到节点 %s 失败：%s";
  public static final String MESSAGE_FAILED_TO_DISPATCH_LOAD_COMMAND_ARG_TO_NODE_ARG_ARG_53D2BF0B =
      "分发 LOAD command %s 到节点 %s 失败：%s";

  public static final String RESULT_SET_COLUMN_MEMORY_SHORTAGE_EQUIVALENT =
      "本次失败的内存申请超出可用内存，按已记录列的平均内存估算，至少超出相当于 %,d 列的容量。";

  public static final String
      QUERY_EXCEPTION_THERE_IS_NOT_ENOUGH_MEMORY_FOR_QUERY_S_THE_CONTEXTHOLDER_546CDD02 =
          "Query %s 内存不足，contextHolder 为 %s，当前剩余空闲内存为 %dB，该 context 已预留总内存为 %dB，本次请求内存为 %dB。";
  public static final String
      EXCEPTION_THE_DATABASE_ARG_DOES_NOT_EXIST_AND_AUTO_CREATE_SCHEMA_IS_DISABLED_28F8D49A =
          "数据库 %s 不存在，且 auto-create-schema 已禁用。";
  public static final String LOG_DELETE_AFTER_LOADING_ARG_ERROR_C606A060 = "加载后删除 {} 时出错。";
  public static final String
      LOG_CONFIGNODE_LEADER_ARG_WARMING_UP_BEFORE_SERVING_DATANODE_ARG_WILL_WAIT_AND_RETRY_REASON_ARG_3A2A4163 =
          "ConfigNode Leader {} 正在预热，暂不能处理 DataNode {}，将等待并重试。原因：{}";
  public static final String
      LOG_UNEXPECTED_INTERRUPTION_WHILE_WAITING_TO_RETRY_CONFIGNODE_CONNECTION_D4F49D21 =
          "等待重试 ConfigNode 连接时发生意外中断。";
  public static final String LOG_FAILED_TO_AUTHORIZE_CQ_ARG_FOR_USER_ARG_ARG_B436A81F =
      "CQ {} 的用户 {} 鉴权失败：{}";

  // --- REST ExceptionHandler (v1 / v2) ---
  public static final String LOG_STATUS_CODE_ARG_REST_REQUEST_ARG_FAILED_BECAUSE_ARG_AF21F9FC =
      "状态码：%s，REST 请求：\"%s\" 执行失败，原因：%s";

  public static final String
      LOG_STATUS_CODE_ARG_QUERYID_ARG_REST_REQUEST_ARG_FAILED_BECAUSE_ARG_63CE846C =
          "状态码：%s，queryId：%s，REST 请求：\"%s\" 执行失败，原因：%s";
}
