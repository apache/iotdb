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

package org.apache.iotdb.commons.i18n;

public final class UtilMessages {

  private UtilMessages() {}

  public static final String
      EXCEPTION_DUPLICATE_PIPE_ATTRIBUTE_KEY_AFTER_TRIMMING_AND_CASE_NORMALIZATION_ARG_2D62A336 =
          "去除首尾空格并统一大小写后，Pipe 属性键重复：%s";

  public static final String
      EXCEPTION_FAILED_TO_TAKE_SNAPSHOT_FOR_CONSENSUS_GROUP_ARG_IN_ARG_CHECK_STATE_MACHINE_LOGS_FOR_THE_UNDERLYING_CAUSE_74663D2D =
          "为共识组 %s 在 %s 创建快照失败；请检查状态机日志以获取底层原因";

  public static final String EXCEPTION_FILE_CHANNEL_WRITE_MADE_NO_PROGRESS_B0F24ACD =
      "文件通道写入未取得进展";
  public static final String
      LOG_TIMED_OUT_AFTER_ARG_MS_WAITING_FOR_THE_FIRST_EXECUTION_OF_SUBTASK_ARG_CONTINUING_TASK_STARTUP_48AA75E6 =
          "等待子任务 %2$s 首次执行超时，已等待 %1$d 毫秒；继续启动任务";
  public static final String
      LOG_FAILED_TO_START_THE_TASK_OF_CONSENSUS_GROUP_ARG_FOR_PIPE_ARG_THE_TASK_IS_DROPPED_AND_WILL_BE_RECREATED_BY_THE_FOLLOWING_META_SYNC_7594577C =
          "启动共识组 {} 的 Pipe {} 任务失败。该任务已被丢弃，将由下一次元数据同步重新创建。";
  public static final String
      LOG_FAILED_TO_DROP_THE_TASK_OF_CONSENSUS_GROUP_ARG_FOR_PIPE_ARG_AFTER_IT_FAILED_TO_START_394297EC =
          "启动失败后，丢弃共识组 {} 的 Pipe {} 任务时出错。";

  public static final String
      MESSAGE_SYNC_LOG_REQUEST_WITH_SYNC_INDEX_ARG_WAS_INTERRUPTED_WHILE_WAITING_81B4ABB2 =
          "等待期间 SyncLog 请求（SyncIndex %d）被中断";

  public static final String
      MESSAGE_THIS_CONNECTION_IS_ALREADY_AUTHENTICATED_AS_ARG_AND_CANNOT_TRANSFER_DATA_AS_ARG_4182D17E =
          "当前连接已通过 %s 身份认证，不能以 %s 身份传输数据。";

  public static final String
      EXCEPTION_SOURCE_PASSWORD_MUST_BE_SET_WHEN_SOURCE_USERNAME_IS_SPECIFIED_2BA5FCFF =
          "指定 source username 时必须同时设置 source password。";
  public static final String
      EXCEPTION_SOURCE_USERNAME_MUST_BE_SET_WHEN_SOURCE_PASSWORD_IS_SPECIFIED_2F5EF32D =
          "指定 source password 时必须同时设置 source username。";
  public static final String EXCEPTION_FAILED_TO_AUTHENTICATE_SOURCE_USER_ARG_FOR_PIPE_ARG_FFD90D48 =
      "Source 用户 %s 在 Pipe %s 上认证失败。";
  public static final String
      EXCEPTION_SOURCE_AUTHENTICATION_IS_NOT_SUPPORTED_FOR_PIPE_ARG_E1624F5E =
          "Pipe %s 不支持 source 身份认证。";
  public static final String EXCEPTION_UNSUPPORTED_SOURCE_SKIPIF_OPTIONS_ARG_860DA831 =
      "不支持以下 source skipif 选项：%s";
  public static final String EXCEPTION_AUTHENTICATED_USER_MARKER_MUST_BE_TRUE_5DD530A0 =
      "已认证用户标记必须为 true。";
  public static final String EXCEPTION_PIPE_USER_IDENTITY_MARKER_MUST_BE_TRUE_71AB31EB =
      "Pipe 用户身份标记必须为 true。";
}
