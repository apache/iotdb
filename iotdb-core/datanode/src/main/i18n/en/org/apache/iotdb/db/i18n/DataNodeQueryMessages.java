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
      "Fail to insert measurements %s caused by %s";

  private DataNodeQueryMessages() {}

  public static final String EXCEPTION_STATECHANGELISTENER_IS_NULL_B030E8A0 =
      "stateChangeListener is null";
  public static final String LOG_ERROR_NOTIFYING_STATE_CHANGE_LISTENER_FOR_ARG_00D668A9 =
      "Error notifying state change listener for {}";
  public static final String LOG_RELEASEMEMORY_RELEASE_ARG_CURRENT_REMAINING_MEMORY_ARG_4E7B461E =
      "[ReleaseMemory] release: {}, current remaining memory: {}";

  public static final String EXCEPTION_FAILED_TO_CONVERT_TSFILE_ARG_TO_TABLETS_STATUS_ARG_E7C9F477 =
      "Failed to convert TsFile %s to tablets. Status: %s";
  public static final String EXCEPTION_FAILED_TO_CONVERT_TSFILE_ARG_TO_TABLETS_ARG_96358FDD =
      "Failed to convert TsFile %s to tablets: %s";
  public static final String
      EXCEPTION_LOAD_POINT_COUNT_MISMATCH_FOR_DEVICE_ARG_MEASUREMENT_ARG_EXPECTED_ARG_ACTUAL_ARG_F6331FAB =
          "Load point count mismatch for device %s, measurement %s: expected %d, actual %d";
  public static final String MESSAGE_TABLET_CONVERSION_RETURNED_NO_STATUS_88BAB5D3 =
      "Tablet conversion returned no status";
  public static final String
      EXCEPTION_FAILED_TO_LOAD_TSFILES_AFTER_TABLET_CONVERSION_DETAILS_ARG_53647EC5 =
          "Failed to load TsFiles after tablet conversion. Details: %s";
  public static final String
      LOG_LOAD_REJECTED_UUID_ARG_REGION_ARG_ENDPOINT_ARG_STATUS_ARG_8ED0679E =
          "LOAD rejected: uuid={}, region={}, endpoint={}, status={}";
  public static final String LOG_LOAD_COMMAND_REJECTED_UUID_ARG_ENDPOINT_ARG_STATUS_ARG_E8D0031C =
      "LOAD command rejected: uuid={}, endpoint={}, status={}";
  public static final String
      MESSAGE_TARGET_NODE_REJECTED_LOAD_WITHOUT_A_STATUS_OR_A_MESSAGE_F4E4C645 =
          "Target node rejected LOAD without a status or a message";
  public static final String
      MESSAGE_FAILED_TO_DISPATCH_LOAD_ARG_FOR_REGION_ARG_TO_NODE_ARG_ARG_57EFEC3A =
          "Failed to dispatch LOAD %s for region %s to node %s: %s";
  public static final String MESSAGE_FAILED_TO_DISPATCH_LOAD_COMMAND_ARG_TO_NODE_ARG_ARG_53D2BF0B =
      "Failed to dispatch LOAD command %s to node %s: %s";

  public static final String RESULT_SET_COLUMN_MEMORY_SHORTAGE_EQUIVALENT =
      "The failed memory reservation exceeds available memory by the equivalent of at least "
          + "%,d columns, estimated from the observed average column size. ";

  public static final String
      QUERY_EXCEPTION_THERE_IS_NOT_ENOUGH_MEMORY_FOR_QUERY_S_THE_CONTEXTHOLDER_546CDD02 =
          "There is not enough memory for Query %s, the contextHolder is %s,current remaining free "
              + "memory is %dB, already reserved memory for this context in total is %dB, the memory "
              + "requested this time is %dB";
  public static final String
      EXCEPTION_THE_DATABASE_ARG_DOES_NOT_EXIST_AND_AUTO_CREATE_SCHEMA_IS_DISABLED_28F8D49A =
          "The database %s does not exist and auto-create-schema is disabled.";
  public static final String LOG_DELETE_AFTER_LOADING_ARG_ERROR_C606A060 =
      "Delete After Loading {} error.";
  public static final String LOG_FAILED_TO_AUTHORIZE_CQ_ARG_FOR_USER_ARG_ARG_B436A81F =
      "Failed to authorize CQ {} for user {}: {}";
  public static final String
      LOG_CONFIGNODE_LEADER_ARG_WARMING_UP_BEFORE_SERVING_DATANODE_ARG_WILL_WAIT_AND_RETRY_REASON_ARG_3A2A4163 =
          "ConfigNode leader {} is warming up before serving DataNode {}, will wait and retry. Reason: {}";
  public static final String
      LOG_UNEXPECTED_INTERRUPTION_WHILE_WAITING_TO_RETRY_CONFIGNODE_CONNECTION_D4F49D21 =
          "Unexpected interruption while waiting to retry a ConfigNode connection.";

  // --- REST ExceptionHandler (v1 / v2) ---
  public static final String LOG_STATUS_CODE_ARG_REST_REQUEST_ARG_FAILED_BECAUSE_ARG_AF21F9FC =
      "Status code: %s, REST request: \"%s\" failed because %s";

  public static final String
      LOG_STATUS_CODE_ARG_QUERYID_ARG_REST_REQUEST_ARG_FAILED_BECAUSE_ARG_63CE846C =
          "Status code: %s, queryId: %s, REST request: \"%s\" failed because %s";
}
