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
      "Failed to abort async transfer for client {}:{}.";

  public static final String EXCEPTION_IOTDB_ASYNC_CLIENT_MANAGER_HAS_BEEN_CLOSED_8AD35373 =
      "IoTDB async client manager has been closed";
  public static final String FAILED_TO_CLOSE_OR_INVALIDATE_CLIENT_WHEN =
      "Failed to close or invalidate client when connector is closed. Client: {}, Exception: {}";
  public static final String TIMED_OUT_WHEN_WAITING_FOR_CLIENT_HANDSHAKE =
      "Timed out when waiting for client handshake finish.";

  public static final String
      EXCEPTION_PIPE_ARG_ARG_TIME_PARTITION_ARG_CONTAINS_A_MISSING_TSFILE_DURING_HISTORICAL_EXTRACTION_129A5982 =
          "Pipe %s@%s: time partition %s contains a missing TsFile during historical extraction";

  public static final String
      MESSAGE_SUBSCRIPTION_IS_DISABLED_WHEN_DATA_REGION_CONSENSUS_PROTOCOL_IS_RATIS_194CE431 =
          "Subscription is disabled when data region consensus protocol is Ratis.";

  public static final String
      MESSAGE_PIPE_DATA_INSERTION_IS_DISABLED_WHEN_DATA_REGION_CONSENSUS_PROTOCOL_IS_RATIS_7D669ECC =
          "Pipe synchronization with data insertion is disabled when data region consensus protocol is Ratis.";

  public static final String
      EXCEPTION_TWO_STAGE_AGGREGATE_SENDER_FOR_PIPE_ARG_CREATION_TIME_ARG_IS_CLOSED_D76F95EA =
          "Two-stage aggregate sender for Pipe %s (creation time %d) is closed.";

  public static final String
      MESSAGE_UNAUTHENTICATED_COMPRESSED_PIPE_TRANSFER_REQUEST_EXCEEDS_THE_CONFIGURED_LIMIT_OF_ARG_BYTES_B79A943F =
          "Unauthenticated compressed pipe transfer request exceeds the configured limit of %d bytes.";

  private DataNodePipeMessages() {}

  public static final String EXCEPTION_THE_AGGREGATOR_AND_OUTPUT_NAME_ARG_IS_INVALID_2C76EEE3 =
      "The aggregator and output name %s is invalid.";

  public static final String
      EXCEPTION_FORCERESIZE_FAILED_AFTER_ARG_RETRIES_TOTAL_ARG_BYTES_USED_ARG_BYTES_USEDTABLETS_ARG_BYTES_USEDTSFILES_ARG_BYTES_TABLETLIMIT_ARG_BYTES_TSFILELIMIT_ARG_BYTES_TABLETANDTSFILELIMIT_ARG_BYTES_PROTECTEDPARSERLIMIT_ARG_BYTES_REQUESTED_ARG_BYTES_311C8C7E =
          "forceResize failed after %d retries: total=%d bytes, used=%d bytes, "
              + "usedTablets=%d bytes, usedTsFiles=%d bytes, tabletLimit=%d bytes, tsFileLimit=%d bytes, "
              + "tabletAndTsFileLimit=%d bytes, protectedParserLimit=%d bytes, requested=%d bytes";

  public static final String LOG_DECREASE_REFERENCE_COUNT_FOR_TSFILE_ARG_ERROR_8EF0D114 =
      "Decrease reference count for TsFile {} error.";

  public static final String EXCEPTION_INCREASE_REFERENCE_COUNT_ERROR_HOLDER_MESSAGE_ARG_7E1D032D =
      "Increase reference count error. Holder Message: %s";
  public static final String EVENT_CAN_NOT_BE_SUPPLIED_BECAUSE_DATA_IS_LOST =
      "Event %s can not be supplied because the reference count can not be increased, the data represented by this event is lost";

  // ===================== LEGACY PIPE RECEIVER RESPONSES =====================

  public static final String MESSAGE_PIPE_DATA_TRANSPORT_ERROR_ARG_ECE6A238 =
      "Pipe data transport error, %s";
  public static final String MESSAGE_FAIL_TO_LOAD_PIPEDATA_BECAUSE_ARG_49526D0C =
      "Fail to load pipeData because %s";
  public static final String MESSAGE_FAILED_TO_RESOLVE_LEGACY_PIPE_RECEIVER_FILE_ARG_ARG_9B82CF3F =
      "Failed to resolve legacy pipe receiver file %s: %s";
  public static final String
      MESSAGE_FAILED_TO_APPEND_LEGACY_PIPE_RECEIVER_FILE_ARG_AT_OFFSET_ARG_WITH_ARG_BYTES_ARG_57428A06 =
          "Failed to append legacy pipe receiver file %s at offset %d with %d bytes: %s";

  public static final String PIPE_SKIPPING_TEMPORARY_TSFILE_WHICH_SHOULDN_T =
      "Pipe skipping temporary TsFile which shouldn't be transferred: {}";

  public static final String
      MESSAGE_PIPE_TRANSFER_CRC_MISMATCH_CRC_MISMATCH_EXPECTED_ARG_BUT_RECEIVED_ARG_AD3D3CBD =
          "[PIPE_TRANSFER_CRC_MISMATCH] CRC mismatch: expected %d but received %d";
  public static final String MESSAGE_UNKNOWN_AD921D60 = "unknown";

  public static final String
      LOG_RECEIVER_REPORTED_STRUCTURAL_CORRUPTION_IN_TSFILE_ARG_SENDER_SHA_256_ARG_RECEIVER_STATUS_ARG_026A14BB =
          "Receiver reported structural corruption in TsFile {}; sender SHA-256: {}; receiver status: {}";
  public static final String
      LOG_CRC_MISMATCH_WHILE_TRANSFERRING_TSFILE_ARG_SENDER_SHA_256_ARG_NETWORK_TRANSMISSION_CORRUPTED_THE_PAYLOAD_ARG_DE6B6FAD =
          "CRC mismatch while transferring TsFile {} (sender SHA-256: {}); network transmission corrupted the payload: {}";
  public static final String
      LOG_FAILED_TO_ENFORCE_MAXIMUM_SIZE_FOR_ACTIVE_LOAD_FAILURE_DIRECTORY_ARG_D2F9631D =
          "Failed to enforce maximum size for active load failure directory {}.";
  public static final String
      LOG_FAILED_TO_ARCHIVE_STRUCTURALLY_CORRUPTED_TSFILE_ARG_IN_ARG_CD62E23A =
          "Failed to archive structurally corrupted TsFile {} in {}.";

  public static final String
      LOG_THIS_CONNECTOR_ONLY_SUPPORT_PIPEINSERTNODETABLETINSERTIONEVENT_AND_PIPERAWTABLETINSERTIONEVENT_IGNORE_ARG_9D8780C0 =
          "This Connector only support PipeInsertNodeTabletInsertionEvent and PipeRawTabletInsertionEvent. Ignore {}.";

  public static final String
      LOG_EXCEPTION_OCCURRED_WHILE_PERSISTING_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN_F9B6163D =
          "Exception occurred while persisting all pipe progress indexes during shutdown.";
  public static final String
      LOG_COLLECTED_PIPE_METAS_FOR_SHUTDOWN_PROGRESS_PERSIST_LOCAL_PIPE_COUNT_ARG_COLLECTED_PIPE_META_COUNT_ARG_TOTAL_SERIALIZED_SIZE_ARG_BYTES_COST_ARG_MS_F997BA62 =
          "Collected pipe metas for shutdown progress persist, local pipe count: {}, collected pipe meta count: {}, total serialized size: {} bytes, cost: {} ms.";
  public static final String
      LOG_COLLECTED_EMPTY_PIPE_METAS_DURING_SHUTDOWN_WHILE_LOCAL_PIPE_COUNT_IS_ARG_C9FE57B4 =
          "Collected empty pipe metas during shutdown while local pipe count is {}.";
  public static final String
      LOG_START_TO_PERSIST_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN_PIPE_COUNT_ARG_TIMEOUT_ARG_MS_A3FBC611 =
          "Start to persist all pipe progress indexes during shutdown, pipe count: {}, timeout: {} ms.";
  public static final String
      LOG_FAILED_TO_PERSIST_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN_COST_ARG_MS_6AECE3E1 =
          "Failed to persist all pipe progress indexes during shutdown, cost {} ms.";
  public static final String
      LOG_INTERRUPTED_WHILE_PERSISTING_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN_3C613C5A =
          "Interrupted while persisting all pipe progress indexes during shutdown.";
  public static final String
      LOG_TIMED_OUT_WHILE_PERSISTING_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN_COST_ARG_MS_B0AF4E98 =
          "Timed out while persisting all pipe progress indexes during shutdown, cost {} ms.";
  public static final String
      LOG_PERSISTING_PIPE_PROGRESS_INDEXES_BEFORE_SHUTDOWN_WITH_TIMEOUT_ARG_MS_57E22B71 =
          "Persisting pipe progress indexes before shutdown with timeout {} ms.";
  public static final String LOG_PIPE_PROGRESS_INDEXES_WERE_NOT_CONFIRMED_DURING_SHUTDOWN_8BDF83A8 =
      "Pipe progress indexes were not confirmed during shutdown.";
  public static final String PIPE_SINK_SUBTASK_CLOSE_OPERATION_STILL_RUNNING = "is still running";
  public static final String
      PIPE_SINK_SUBTASK_CLOSE_OPERATION_WILL_RUN_AFTER_CURRENT_CONNECTOR_OPERATION =
          "will run after the current connector operation finishes or when a cleanup thread becomes available";
  public static final String PIPE_SINK_SUBTASK_CLOSE_TIMED_OUT =
      "Timed out after {} ms when closing pipe connector subtask {}. Continue dropping it. The close operation {}.";
  public static final String EXCEPTION_OCCURRED_WHEN_CLOSING_PIPE_CONNECTOR_SUBTASK =
      "Exception occurred when closing pipe connector subtask {}, root cause: {}";
}
