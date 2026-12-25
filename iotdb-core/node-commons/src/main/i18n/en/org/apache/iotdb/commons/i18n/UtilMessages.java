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
          "Duplicate pipe attribute key after trimming and case normalization: %s";

  public static final String
      EXCEPTION_FAILED_TO_TAKE_SNAPSHOT_FOR_CONSENSUS_GROUP_ARG_IN_ARG_CHECK_STATE_MACHINE_LOGS_FOR_THE_UNDERLYING_CAUSE_74663D2D =
          "Failed to take snapshot for consensus group %s in %s; check state machine logs for the underlying cause";

  public static final String EXCEPTION_FILE_CHANNEL_WRITE_MADE_NO_PROGRESS_B0F24ACD =
      "File channel write made no progress";
  public static final String
      LOG_TIMED_OUT_AFTER_ARG_MS_WAITING_FOR_THE_FIRST_EXECUTION_OF_SUBTASK_ARG_CONTINUING_TASK_STARTUP_48AA75E6 =
          "Timed out after %d ms waiting for the first execution of subtask %s; continuing task startup";
  public static final String
      LOG_FAILED_TO_START_THE_TASK_OF_CONSENSUS_GROUP_ARG_FOR_PIPE_ARG_THE_TASK_IS_DROPPED_AND_WILL_BE_RECREATED_BY_THE_FOLLOWING_META_SYNC_7594577C =
          "Failed to start the task of consensus group {} for pipe {}. The task is dropped and "
              + "will be recreated by the following meta sync.";
  public static final String
      LOG_FAILED_TO_DROP_THE_TASK_OF_CONSENSUS_GROUP_ARG_FOR_PIPE_ARG_AFTER_IT_FAILED_TO_START_394297EC =
          "Failed to drop the task of consensus group {} for pipe {} after it failed to start.";

  public static final String
      MESSAGE_SYNC_LOG_REQUEST_WITH_SYNC_INDEX_ARG_WAS_INTERRUPTED_WHILE_WAITING_81B4ABB2 =
          "SyncLog request with SyncIndex %d was interrupted while waiting";

  public static final String
      MESSAGE_THIS_CONNECTION_IS_ALREADY_AUTHENTICATED_AS_ARG_AND_CANNOT_TRANSFER_DATA_AS_ARG_4182D17E =
          "This connection is already authenticated as %s and cannot transfer data as %s.";

  public static final String
      EXCEPTION_SOURCE_PASSWORD_MUST_BE_SET_WHEN_SOURCE_USERNAME_IS_SPECIFIED_2BA5FCFF =
          "Source password must be set when source username is specified.";
  public static final String
      EXCEPTION_SOURCE_USERNAME_MUST_BE_SET_WHEN_SOURCE_PASSWORD_IS_SPECIFIED_2F5EF32D =
          "Source username must be set when source password is specified.";
  public static final String EXCEPTION_FAILED_TO_AUTHENTICATE_SOURCE_USER_ARG_FOR_PIPE_ARG_FFD90D48 =
      "Failed to authenticate source user %s for pipe %s.";
  public static final String
      EXCEPTION_SOURCE_AUTHENTICATION_IS_NOT_SUPPORTED_FOR_PIPE_ARG_E1624F5E =
          "Source authentication is not supported for pipe %s.";
  public static final String EXCEPTION_UNSUPPORTED_SOURCE_SKIPIF_OPTIONS_ARG_860DA831 =
      "Unsupported source skipif options: %s";
  public static final String EXCEPTION_AUTHENTICATED_USER_MARKER_MUST_BE_TRUE_5DD530A0 =
      "Authenticated user marker must be true.";
  public static final String EXCEPTION_PIPE_USER_IDENTITY_MARKER_MUST_BE_TRUE_71AB31EB =
      "Pipe user identity marker must be true.";
}
