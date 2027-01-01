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

public final class DataNodePipeMessages {

  public static final String LOG_FAILED_TO_ABORT_ASYNC_TRANSFER_FOR_CLIENT_ARG_ARG_F71254AF =
      "无法中止客户端 {}:{} 的异步传输。";

  public static final String EXCEPTION_IOTDB_ASYNC_CLIENT_MANAGER_HAS_BEEN_CLOSED_8AD35373 =
      "IoTDB 异步客户端管理器已关闭";
  public static final String FAILED_TO_CLOSE_OR_INVALIDATE_CLIENT_WHEN =
      "connector 关闭时关闭或作废 client 失败。Client：{}，Exception：{}";
  public static final String TIMED_OUT_WHEN_WAITING_FOR_CLIENT_HANDSHAKE = "等待客户端握手完成超时。";

  public static final String
      EXCEPTION_PIPE_ARG_ARG_TIME_PARTITION_ARG_CONTAINS_A_MISSING_TSFILE_DURING_HISTORICAL_EXTRACTION_129A5982 =
          "Pipe %s@%s：历史数据抽取期间，时间分区 %s 中的 TsFile 缺失";

  public static final String
      MESSAGE_SUBSCRIPTION_IS_DISABLED_WHEN_DATA_REGION_CONSENSUS_PROTOCOL_IS_RATIS_194CE431 =
          "当数据区域共识协议为 Ratis 时，Subscription 功能不可用。";

  public static final String
      MESSAGE_PIPE_DATA_INSERTION_IS_DISABLED_WHEN_DATA_REGION_CONSENSUS_PROTOCOL_IS_RATIS_7D669ECC =
          "当数据区域共识协议为 Ratis 时，包含 data.insert 的 Pipe 同步不可用。";

  public static final String
      EXCEPTION_TWO_STAGE_AGGREGATE_SENDER_FOR_PIPE_ARG_CREATION_TIME_ARG_IS_CLOSED_D76F95EA =
          "Pipe %s（创建时间 %d）的两阶段聚合发送端已关闭。";

  private DataNodePipeMessages() {}

  public static final String EXCEPTION_THE_AGGREGATOR_AND_OUTPUT_NAME_ARG_IS_INVALID_2C76EEE3 =
      "聚合器和输出名称 %s 无效。";

  public static final String
      EXCEPTION_FORCERESIZE_FAILED_AFTER_ARG_RETRIES_TOTAL_ARG_BYTES_USED_ARG_BYTES_USEDTABLETS_ARG_BYTES_USEDTSFILES_ARG_BYTES_TABLETLIMIT_ARG_BYTES_TSFILELIMIT_ARG_BYTES_TABLETANDTSFILELIMIT_ARG_BYTES_PROTECTEDPARSERLIMIT_ARG_BYTES_REQUESTED_ARG_BYTES_311C8C7E =
          "forceResize 重试 %d 次后仍无法分配内存：total=%d bytes，used=%d bytes，"
              + "usedTablets=%d bytes，usedTsFiles=%d bytes，tabletLimit=%d bytes，tsFileLimit=%d bytes，"
              + "tabletAndTsFileLimit=%d bytes，protectedParserLimit=%d bytes，requested=%d bytes";

  public static final String LOG_DECREASE_REFERENCE_COUNT_FOR_TSFILE_ARG_ERROR_8EF0D114 =
      "减少 TsFile {} 的引用计数时发生错误。";
  public static final String EXCEPTION_INCREASE_REFERENCE_COUNT_ERROR_HOLDER_MESSAGE_ARG_7E1D032D =
      "增加引用计数失败。持有者信息：%s";
  public static final String EVENT_CAN_NOT_BE_SUPPLIED_BECAUSE_DATA_IS_LOST =
      "Event %s 无法被提供，因为其引用计数无法增加，事件代表的数据已经丢失";

  // ===================== LEGACY PIPE RECEIVER RESPONSES =====================

  public static final String MESSAGE_PIPE_DATA_TRANSPORT_ERROR_ARG_ECE6A238 = "Pipe 数据传输错误：%s";
  public static final String MESSAGE_FAIL_TO_LOAD_PIPEDATA_BECAUSE_ARG_49526D0C =
      "加载 pipeData 失败，原因：%s";
  public static final String MESSAGE_FAILED_TO_RESOLVE_LEGACY_PIPE_RECEIVER_FILE_ARG_ARG_9B82CF3F =
      "解析 legacy pipe receiver 文件 %s 失败：%s";
  public static final String
      MESSAGE_FAILED_TO_APPEND_LEGACY_PIPE_RECEIVER_FILE_ARG_AT_OFFSET_ARG_WITH_ARG_BYTES_ARG_57428A06 =
          "追加 legacy pipe receiver 文件 %s 失败，偏移量 %d，写入 %d 字节：%s";

  public static final String PIPE_SKIPPING_TEMPORARY_TSFILE_WHICH_SHOULDN_T =
      "Pipe 跳过不应传输的临时 TsFile：{}";

  public static final String
      MESSAGE_PIPE_TRANSFER_CRC_MISMATCH_CRC_MISMATCH_EXPECTED_ARG_BUT_RECEIVED_ARG_AD3D3CBD =
          "[PIPE_TRANSFER_CRC_MISMATCH] CRC 不匹配：预期值 %d，实际值 %d";
  public static final String MESSAGE_UNKNOWN_AD921D60 = "未知";

  public static final String
      LOG_RECEIVER_REPORTED_STRUCTURAL_CORRUPTION_IN_TSFILE_ARG_SENDER_SHA_256_ARG_RECEIVER_STATUS_ARG_026A14BB =
          "接收端报告 TsFile {} 结构损坏；发送端 SHA-256: {}；接收端状态：{}";
  public static final String
      LOG_CRC_MISMATCH_WHILE_TRANSFERRING_TSFILE_ARG_SENDER_SHA_256_ARG_NETWORK_TRANSMISSION_CORRUPTED_THE_PAYLOAD_ARG_DE6B6FAD =
          "传输 TsFile {} 时 CRC 不匹配（发送端 SHA-256: {}）；网络传输导致数据包损坏：{}";
  public static final String
      LOG_FAILED_TO_ENFORCE_MAXIMUM_SIZE_FOR_ACTIVE_LOAD_FAILURE_DIRECTORY_ARG_D2F9631D =
          "无法限制 Active LOAD 失败目录 {} 的最大大小。";
  public static final String
      LOG_FAILED_TO_ARCHIVE_STRUCTURALLY_CORRUPTED_TSFILE_ARG_IN_ARG_CD62E23A =
          "无法将结构损坏的 TsFile {} 归档到 {}。";

  public static final String
      LOG_THIS_CONNECTOR_ONLY_SUPPORT_PIPEINSERTNODETABLETINSERTIONEVENT_AND_PIPERAWTABLETINSERTIONEVENT_IGNORE_ARG_9D8780C0 =
          "此 Connector 仅支持 PipeInsertNodeTabletInsertionEvent 和 PipeRawTabletInsertionEvent。忽略 {}。";

  public static final String
      MESSAGE_PIPE_RECEIVER_CONNECTION_IDENTITY_DOES_NOT_MATCH_THE_LOGGED_IN_SESSION_453B304F =
          "Pipe receiver 连接身份与已登录 session 不匹配。";
  public static final String
      EXCEPTION_SOURCE_USER_ARG_DOES_NOT_HAVE_READ_DATA_PRIVILEGE_FOR_MEASUREMENTS_ARG_EDB6295A =
          "Source 用户 %s 对 measurements %s 没有 READ_DATA 权限。";
  public static final String
      EXCEPTION_FAILED_TO_CONSTRUCT_A_SOURCE_MEASUREMENT_PATH_FOR_PRIVILEGE_CHECKING_D0954F1D =
          "构造 source 权限校验所需的 measurement path 失败。";
  public static final String EXCEPTION_FAILED_TO_CHECK_SCHEMA_SNAPSHOT_PRIVILEGE_F9F1B4F7 =
      "校验 schema snapshot 权限失败。";
  public static final String
      EXCEPTION_EXCEPTION_ENCOUNTERED_WHEN_TRIGGERING_SCHEMA_REGION_SNAPSHOT_CA44068C =
          "触发 schema region snapshot 时发生异常。";
  public static final String EXCEPTION_UNABLE_TO_PARSE_SCHEMA_REGION_SNAPSHOT_104C168F =
      "无法解析 schema-region snapshot。";
  public static final String EXCEPTION_FAILED_TO_PARSE_SCHEMA_REGION_SNAPSHOT_6E96A297 =
      "解析 schema-region snapshot 失败。";
  public static final String EXCEPTION_FAILED_TO_CHECK_SOURCE_PASSWORD_FOR_PIPE_ARG_F10E130C =
      "校验 Pipe %s 的 source password 失败。";
  public static final String
      EXCEPTION_SOURCE_USER_ARG_LACKS_ARG_PRIVILEGE_FOR_SCHEMA_EVENT_ARG_DC69C5E7 =
          "Source 用户 %s 缺少 %s 权限，无法处理 schema event %s。";
  public static final String
      EXCEPTION_FAILED_TO_CHECK_READ_DATA_PRIVILEGE_FOR_SCHEMA_EVENT_E98DE143 =
          "校验 schema event 的 READ_DATA 权限失败。";
  public static final String EXCEPTION_UNSUPPORTED_STATEMENT_IN_TREE_SCHEMA_SNAPSHOT_ARG_C9185CB1 =
      "tree schema snapshot 中不支持 statement：%s。";
  public static final String
      EXCEPTION_FAILED_TO_ARG_PIPE_ARG_SOURCE_PASSWORD_MUST_BE_SET_WHEN_SOURCE_USERNAME_IS_SPECIFIED_890ACF8B =
          "无法%s Pipe %s：指定 source username 时必须设置 source password。";
  public static final String
      EXCEPTION_FAILED_TO_ARG_PIPE_ARG_SOURCE_USERNAME_MUST_BE_SET_WHEN_SOURCE_PASSWORD_IS_SPECIFIED_B4E5EEFF =
          "无法%s Pipe %s：指定 source password 时必须设置 source username。";
  public static final String EXCEPTION_PIPE_SOURCE_CREATOR_IDENTITY_IS_UNAVAILABLE_DE842934 =
      "Pipe source 创建者身份不可用。";
  public static final String
      LOG_EXCEPTION_OCCURRED_WHILE_PERSISTING_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN_F9B6163D =
          "停机期间持久化所有 Pipe 进度索引时发生异常。";
  public static final String
      LOG_COLLECTED_PIPE_METAS_FOR_SHUTDOWN_PROGRESS_PERSIST_LOCAL_PIPE_COUNT_ARG_COLLECTED_PIPE_META_COUNT_ARG_TOTAL_SERIALIZED_SIZE_ARG_BYTES_COST_ARG_MS_F997BA62 =
          "已收集用于停机进度持久化的 Pipe 元数据，本地 Pipe 数量为 {}，收集的元数据数量为 {}，序列化总大小为 {} 字节，耗时 {} 毫秒。";
  public static final String
      LOG_COLLECTED_EMPTY_PIPE_METAS_DURING_SHUTDOWN_WHILE_LOCAL_PIPE_COUNT_IS_ARG_C9FE57B4 =
          "停机期间收集到的 Pipe 元数据为空，本地 Pipe 数量为 {}。";
  public static final String
      LOG_START_TO_PERSIST_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN_PIPE_COUNT_ARG_TIMEOUT_ARG_MS_A3FBC611 =
          "开始在停机期间持久化所有 Pipe 进度索引，Pipe 数量为 {}，超时时间为 {} 毫秒。";
  public static final String
      LOG_FAILED_TO_PERSIST_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN_COST_ARG_MS_6AECE3E1 =
          "停机期间持久化所有 Pipe 进度索引失败，耗时 {} 毫秒。";
  public static final String
      LOG_INTERRUPTED_WHILE_PERSISTING_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN_3C613C5A =
          "停机期间持久化所有 Pipe 进度索引时被中断。";
  public static final String
      LOG_TIMED_OUT_WHILE_PERSISTING_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN_COST_ARG_MS_B0AF4E98 =
          "停机期间持久化所有 Pipe 进度索引超时，耗时 {} 毫秒。";
  public static final String
      LOG_PERSISTING_PIPE_PROGRESS_INDEXES_BEFORE_SHUTDOWN_WITH_TIMEOUT_ARG_MS_57E22B71 =
          "正在停机前持久化 Pipe 进度索引，超时时间为 {} 毫秒。";
  public static final String LOG_PIPE_PROGRESS_INDEXES_WERE_NOT_CONFIRMED_DURING_SHUTDOWN_8BDF83A8 =
      "停机期间未能确认 Pipe 进度索引已持久化。";
  public static final String PIPE_SINK_SUBTASK_CLOSE_OPERATION_STILL_RUNNING = "仍在运行";
  public static final String
      PIPE_SINK_SUBTASK_CLOSE_OPERATION_WILL_RUN_AFTER_CURRENT_CONNECTOR_OPERATION =
          "将在当前 connector 操作完成后运行，或等到清理线程可用时运行";
  public static final String PIPE_SINK_SUBTASK_CLOSE_TIMED_OUT =
      "关闭 pipe connector 子任务超时 {} ms：{}。继续丢弃该子任务。关闭操作{}。";
  public static final String EXCEPTION_OCCURRED_WHEN_CLOSING_PIPE_CONNECTOR_SUBTASK =
      "关闭 pipe connector 子任务时发生异常 {}，根因：{}";
}
