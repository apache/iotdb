/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.i18n;

public final class StorageEngineMessages {

  private StorageEngineMessages() {}

  public static final String LOG_FAILED_TO_CREATE_SNAPSHOT_FOR_DATABASE_ARG_REGION_ARG_1A7C8DEA =
      "为 database {}、region {} 创建快照失败";

  public static final String STORAGE_LOG_ASYNC_CLOSE_TSFILE_FILE_START_TIME_FILE_END_TIME_65020832 =
      "异步关闭 TsFile：{}，文件开始时间：{}，文件结束时间：{}";

  public static final String LOG_ERROR_OCCURRED_DURING_MOVING_FILE_ARG_TO_FAIL_DIRECTORY_F40610CE =
      "将文件 {} 移动到失败目录时发生错误。";
  public static final String LOG_FAILED_TO_READ_ACTIVE_LOAD_FAILURE_METADATA_ARG_E152544E =
      "读取主动 LOAD 失败元数据 {} 失败";

  public static final String
      LOG_FILE_RENAMING_FAILED_WHEN_LOADING_TSFILE_ORIGIN_ARG_TARGET_ARG_13205CEC =
          "加载 TsFile 时重命名文件失败。源文件：{}，目标文件：{}";
  public static final String
      EXCEPTION_FILE_RENAMING_FAILED_WHEN_LOADING_TSFILE_ORIGIN_ARG_TARGET_ARG_BECAUSE_ARG_4A8CF51E =
          "加载 TsFile 时重命名文件失败。源文件：%s，目标文件：%s，原因：%s";
  public static final String
      LOG_FILE_RENAMING_FAILED_WHEN_LOADING_RESOURCE_FILE_ORIGIN_ARG_TARGET_ARG_5589CD09 =
          "加载 .resource 文件时重命名失败。源文件：{}，目标文件：{}";
  public static final String
      EXCEPTION_FILE_RENAMING_FAILED_WHEN_LOADING_RESOURCE_FILE_ORIGIN_ARG_TARGET_ARG_BECAUSE_ARG_77B1F6DE =
          "加载 .resource 文件时重命名失败。源文件：%s，目标文件：%s，原因：%s";
  public static final String
      LOG_FILE_RENAMING_FAILED_WHEN_LOADING_MOD_FILE_ORIGIN_ARG_TARGET_ARG_2493B8EE =
          "加载 .mod 文件时重命名失败。源文件：{}，目标文件：{}";
  public static final String
      EXCEPTION_FILE_RENAMING_FAILED_WHEN_LOADING_MOD_FILE_ORIGIN_ARG_TARGET_ARG_BECAUSE_ARG_93A853C4 =
          "加载 .mod 文件时重命名失败。源文件：%s，目标文件：%s，原因：%s";
  public static final String LOG_CANNOT_DELETE_LOCALMODFILE_ARG_F9CD0EA6 = "无法删除本地 mods 文件 {}";
  public static final String LOG_FAILED_TO_DELETE_FILE_OR_DIRECTORY_ARG_7EC21473 = "删除文件或目录失败：{}";
  public static final String
      EXCEPTION_TSFILE_STRUCTURE_CORRUPTION_TSFILE_ARG_IS_STRUCTURALLY_CORRUPTED_AT_OFFSET_ARG_1_MEANS_UNKNOWN_SHA_256_ARG_ARG_71F6105D =
          "[TSFILE_STRUCTURE_CORRUPTION] TsFile %s 在偏移 %d 处发生结构损坏（-1 表示未知；SHA-256: %s）：%s";

  public static final String EXCEPTION_UNEXPECTED_END_OF_FILE_1E5A6485 = "文件意外结束";
  public static final String EXCEPTION_UNEXPECTED_EXCEPTION_D66D276C = "意外异常";
  public static final String LOG_FAIL_TO_READ_WAL_LOGS_FROM_ARG_SKIP_THEM_2B0565D7 =
      "从 {} 读取 WAL 日志失败，跳过这些日志";
  public static final String
      EXCEPTION_THE_WAL_ENTRY_SIZE_ARG_EXCEEDS_THE_LIMIT_ARG_WHICH_MAY_BE_A_RESULT_OF_FILE_CORRUPTION_OR_CONFIGURATION_CHANGE_PLEASE_INCREASE_WAL_BUFFER_SIZE_IN_BYTE_OR_QUARANTINE_THE_FILE_ARG_CE8B6A74 =
          "WAL条目大小 %d 超过阈值 %d, 可能是由于文件损坏或者系统配置变更.请提高 wal_buffer_size_in_byte 或者隔离该文件 %s";

  public static final String
      EXCEPTION_THE_AUTHENTICATED_USER_FOR_ACTIVE_LOAD_COULD_NOT_BE_RESOLVED_B488E465 =
          "无法确定 Active LOAD 的已认证用户。";
  public static final String
      EXCEPTION_THE_ACTIVE_LOAD_USER_DOES_NOT_MATCH_THE_AUTHENTICATED_SESSION_56C43C4E =
          "Active LOAD 用户与已认证 session 不匹配。";
  public static final String
      EXCEPTION_THE_AUTHENTICATED_USER_MARKER_FOR_ACTIVE_LOAD_IS_MISSING_D2B46BA1 =
          "Active LOAD 缺少已认证用户标记。";
  public static final String
      MESSAGE_THE_PERSISTED_USER_IDENTITY_FOR_ACTIVE_LOAD_COULD_NOT_BE_RESOLVED_EC5F5564 =
          "无法确定 Active LOAD 已保存的用户身份。";
  public static final String
      MESSAGE_THE_AUTHENTICATED_USER_FOR_PIPE_LOAD_COULD_NOT_BE_RESOLVED_33BBF615 =
          "无法确定 Pipe LOAD 的已认证用户。";
  public static final String
      MESSAGE_THE_CURRENT_SESSION_FOR_PIPE_LOAD_IS_NOT_AUTHENTICATED_FE2CA5ED =
          "Pipe LOAD 的当前 session 尚未通过身份认证。";
  public static final String
      MESSAGE_THE_AUTHENTICATED_USER_FOR_PIPE_LOAD_DOES_NOT_MATCH_THE_CURRENT_SESSION_398FDA94 =
          "Pipe LOAD 的已认证用户与当前 session 不匹配。";
}
