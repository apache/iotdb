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

package org.apache.iotdb.session.i18n;

public final class SessionMessages {

  public static final String EXCEPTION_SERVER_DID_NOT_ACKNOWLEDGE_THE_REQUESTED_TEST_INSERTION_STAGE_41067D1C =
      "Server did not acknowledge the requested test insertion stage";

  public static final String MESSAGE_SERVER_DOES_NOT_SUPPORT_STAGED_TEST_INSERTION_0127CF25 =
      "Server does not support staged test insertion";

  public static final String EXCEPTION_TEST_INSERTION_HAS_NO_NON_NULL_VALUES_40F5D116 =
      "Test insertion has no non-null values";

  public static final String EXCEPTION_TEST_INSERTION_STAGE_MUST_NOT_BE_NULL_EC9D4E51 =
      "Test insertion stage must not be null";

  public static final String EXCEPTION_INTERNAL_NODE_SUPPLIER_MUST_NOT_BE_NULL_C5CAF392 =
      "Internal node supplier must not be null";

  public static final String EXCEPTION_AN_INTERNAL_NODE_SUPPLIER_IS_REQUIRED_WHEN_AUTO_FETCH_IS_ENABLED_9CB6BA02 =
      "An internal node supplier is required when auto-fetch is enabled";

  public static final String EXCEPTION_AN_INTERNAL_SUBSCRIPTION_PULL_CONSUMER_REQUIRES_AN_EXPLICIT_HOST_AND_PORT_7B82801E =
      "An internal subscription pull consumer requires an explicit host and port";

  // Session
  public static final String NODE_URLS_EMPTY = "nodeUrls shouldn't be empty.";
  public static final String REDIRECT_TWICE_LOG = "redirect twice";
  public static final String REDIRECT_TWICE_LOG_WITH_SQL = "{} redirect twice";
  public static final String REDIRECT_TWICE_MSG = "redirect twice, please try again.";
  public static final String REDIRECT_TWICE_MSG_WITH_SQL =
      "%s redirect twice, please try again.";
  public static final String FAILED_TO_EXECUTE_FOR_ENDPOINT = "failed to execute '{}' for {}";
  public static final String ALL_VALUES_NULL =
      "All values of the {} are null,null values are {}";
  public static final String SOME_VALUES_NULL =
      "Some values of {} are null,null values are {}";
  public static final String MEET_ERROR_WHEN_ASYNC_INSERT = "Meet error when async insert!";
  public static final String MEASUREMENT_NON_NULL = "measurement should be non null value";
  public static final String NO_TABLET_INSERTING = "No tablet is inserting!";
  public static final String SESSION_NOT_OPEN =
      "Session is not open, please invoke Session.open() first";
  public static final String ALL_INSERT_DATA_IS_NULL = "All inserted data is null.";

  // SessionConnection
  public static final String CLUSTER_NO_NODES = "Cluster has no nodes to connect";
  public static final String CLOSE_SESSION_ERROR =
      "Error occurs when closing session at server. Maybe server is down.";
  public static final String REDIRECT_QUERY_ERROR =
      "need to redirect query, should not see this.";
  public static final String RETRY_RECONNECTING =
      "Retry attempt #{}, Reconnecting to other datanode";
  public static final String NODE_DOWN_TRY_NEXT =
      "The current node may have been down {}, try next node";
  public static final String LOGIN_FAILED = "login in failed, because {}";
  public static final String CLOSE_CONNECTION_FAILED = "close connection failed, {}";
  public static final String THREAD_INTERRUPTED_DURING_RETRY =
      "Thread {} was interrupted during retry {} with wait time {} ms. Exiting retry loop.";

  // ThriftConnection
  public static final String CLOSING_SESSION_FAILED =
      "Closing Session-{} with {} failed.";

  // NodesSupplier
  public static final String FAILED_TO_CREATE_CONNECTION =
      "Failed to create connection with {}.";
  public static final String FAILED_TO_FETCH_DATA_NODE_LIST =
      "Failed to fetch data node list from {}.";

  // SessionUtils
  public static final String NODE_URLS_IS_NULL = "nodeUrls is null";
  public static final String EXCEPTION_NODEURL_INCORRECT_FORMAT_C1463B2C =
      "NodeUrl Incorrect format";

  // InternalNode (template)
  public static final String DUPLICATED_CHILD_IN_TEMPLATE =
      "Duplicated child of node in template.";

  // SessionPool
  public static final String SESSION_POOL_IS_CLOSED = "Session pool is closed";
  public static final String CLOSE_THE_SESSION_FAILED = "close the session failed.";
  public static final String TIMEOUT_TO_GET_CONNECTION =
      "timeout to get a connection from %s";
  public static final String INTERRUPTED = "Interrupted!";
  public static final String CLOSING_SESSION_POOL = "closing the session pool, cleaning queues...";

  // SessionPool - configuration
  public static final String SESSION_POOL_MAX_SIZE_ARG_ILLEGAL =
      "the maxSize %d must be positive";
  public static final String SESSION_POOL_CORE_SIZE_ARG_ILLEGAL =
      "the coreSize %d must be in [0, maxSize(%d)]";
  public static final String SESSION_POOL_MAX_IDLE_TIME_ARG_ILLEGAL =
      "the maxIdleTimeInMs %d must not be negative";
  public static final String EVICT_IDLE_SESSIONS =
      "evicted {} idle sessions, remaining session count: {}, coreSize: {}";
  public static final String EVICT_IDLE_SESSIONS_FAILED = "failed to evict idle sessions";

  // SessionPool - operation failed (warn)
  public static final String INSERT_TABLET_FAILED = "insertTablet failed";
  public static final String INSERT_ALIGNED_TABLET_FAILED = "insertAlignedTablet failed";
  public static final String INSERT_TABLETS_FAILED = "insertTablets failed";
  public static final String INSERT_ALIGNED_TABLETS_FAILED = "insertAlignedTablets failed";
  public static final String INSERT_RECORDS_FAILED = "insertRecords failed";
  public static final String INSERT_ALIGNED_RECORDS_FAILED = "insertAlignedRecords failed";
  public static final String INSERT_RECORD_FAILED = "insertRecord failed";
  public static final String INSERT_ALIGNED_RECORD_FAILED = "insertAlignedRecord failed";
  public static final String INSERT_RECORDS_OF_ONE_DEVICE_FAILED =
      "insertRecordsOfOneDevice failed";
  public static final String INSERT_STRING_RECORDS_OF_ONE_DEVICE_FAILED =
      "insertStringRecordsOfOneDevice failed";
  public static final String INSERT_ALIGNED_RECORDS_OF_ONE_DEVICE_FAILED =
      "insertAlignedRecordsOfOneDevice failed";
  public static final String INSERT_ALIGNED_STRING_RECORDS_OF_ONE_DEVICE_FAILED =
      "insertAlignedStringRecordsOfOneDevice failed";
  public static final String DELETE_DATA_FAILED = "deleteData failed";
  public static final String DELETE_TIMESERIES_FAILED = "deleteTimeseries failed";
  public static final String SET_STORAGE_GROUP_FAILED = "setStorageGroup failed";
  public static final String DELETE_STORAGE_GROUP_FAILED = "deleteStorageGroup failed";
  public static final String DELETE_STORAGE_GROUPS_FAILED = "deleteStorageGroups failed";
  public static final String CREATE_DATABASE_FAILED = "createDatabase failed";
  public static final String DELETE_DATABASE_FAILED = "deleteDatabase failed";
  public static final String DELETE_DATABASES_FAILED = "deleteDatabases failed";
  public static final String CREATE_TIMESERIES_FAILED = "createTimeseries failed";
  public static final String CREATE_ALIGNED_TIMESERIES_FAILED = "createAlignedTimeseries failed";
  public static final String CREATE_MULTI_TIMESERIES_FAILED = "createMultiTimeseries failed";
  public static final String CHECK_TIMESERIES_EXISTS_FAILED = "checkTimeseriesExists failed";
  public static final String EXECUTE_QUERY_STATEMENT_FAILED = "executeQueryStatement failed";
  public static final String EXECUTE_NON_QUERY_STATEMENT_FAILED =
      "executeNonQueryStatement failed";
  public static final String EXECUTE_RAW_DATA_QUERY_FAILED = "executeRawDataQuery failed";
  public static final String EXECUTE_LAST_DATA_QUERY_FAILED = "executeLastDataQuery failed";
  public static final String EXECUTE_AGGREGATION_QUERY_FAILED = "executeAggregationQuery failed";
  public static final String GET_TIMESTAMP_PRECISION_FAILED = "getTimestampPrecision failed";
  public static final String TEST_INSERT_TABLET_FAILED = "testInsertTablet failed";
  public static final String TEST_INSERT_TABLETS_FAILED = "testInsertTablets failed";
  public static final String TEST_INSERT_RECORD_FAILED = "testInsertRecord failed";
  public static final String TEST_INSERT_RECORDS_FAILED = "testInsertRecords failed";
  public static final String CREATE_SCHEMA_TEMPLATE_FAILED = "createSchemaTemplate failed";
  public static final String ADD_ALIGNED_MEASUREMENTS_IN_TEMPLATE_FAILED =
      "addAlignedMeasurementsInTemplate failed";
  public static final String ADD_ALIGNED_MEASUREMENT_IN_TEMPLATE_FAILED =
      "addAlignedMeasurementInTemplate failed";
  public static final String ADD_UNALIGNED_MEASUREMENTS_IN_TEMPLATE_FAILED =
      "addUnalignedMeasurementsInTemplate failed";
  public static final String ADD_UNALIGNED_MEASUREMENT_IN_TEMPLATE_FAILED =
      "addUnalignedMeasurementInTemplate failed";
  public static final String DELETE_NODE_IN_TEMPLATE_FAILED = "deleteNodeInTemplate failed";
  public static final String COUNT_MEASUREMENTS_IN_TEMPLATE_FAILED =
      "countMeasurementsInTemplate failed";
  public static final String IS_MEASUREMENT_IN_TEMPLATE_FAILED =
      "isMeasurementInTemplate failed";
  public static final String IS_PATH_EXIST_IN_TEMPLATE_FAILED =
      "isPathExistInTemplata failed";
  public static final String SHOW_MEASUREMENTS_IN_TEMPLATE_FAILED =
      "showMeasurementsInTemplate failed";
  public static final String SHOW_ALL_TEMPLATES_FAILED = "showAllTemplates failed";
  public static final String SHOW_PATHS_TEMPLATE_SET_ON_FAILED =
      "showPathsTemplateSetOn failed";
  public static final String SHOW_PATHS_TEMPLATE_USING_ON_FAILED =
      "showPathsTemplateUsingOn failed";
  public static final String SET_SCHEMA_TEMPLATE_ON_FAILED =
      "setSchemaTemplate [{}] on [{}] failed";
  public static final String UNSET_SCHEMA_TEMPLATE_ON_FAILED =
      "unsetSchemaTemplate [{}] on [{}] failed";
  public static final String DROP_SCHEMA_TEMPLATE_FAILED =
      "dropSchemaTemplate [{}] failed";
  public static final String CREATE_TIMESERIES_OF_SCHEMA_TEMPLATE_FAILED =
      "createTimeseriesOfSchemaTemplate {} failed";
  public static final String SET_TIMEZONE_FAILED = "setTimeZone to [{}] failed";
  public static final String FETCH_ALL_CONNECTIONS_FAILED = "fetchAllConnections failed";

  // SessionPool - unexpected error (error)
  public static final String UNEXPECTED_ERROR_IN_INSERT_TABLET =
      "unexpected error in insertTablet";
  public static final String UNEXPECTED_ERROR_IN_INSERT_ALIGNED_TABLET =
      "unexpected error in insertAlignedTablet";
  public static final String UNEXPECTED_ERROR_IN_INSERT_TABLETS =
      "unexpected error in insertTablets";
  public static final String UNEXPECTED_ERROR_IN_INSERT_ALIGNED_TABLETS =
      "unexpected error in insertAlignedTablets";
  public static final String UNEXPECTED_ERROR_IN_INSERT_RECORDS =
      "unexpected error in insertRecords";
  public static final String UNEXPECTED_ERROR_IN_INSERT_ALIGNED_RECORDS =
      "unexpected error in insertAlignedRecords";
  public static final String UNEXPECTED_ERROR_IN_INSERT_RECORD =
      "unexpected error in insertRecord";
  public static final String UNEXPECTED_ERROR_IN_INSERT_ALIGNED_RECORD =
      "unexpected error in insertAlignedRecord";
  public static final String UNEXPECTED_ERROR_IN_INSERT_RECORDS_OF_ONE_DEVICE =
      "unexpected error in insertRecordsOfOneDevice";
  public static final String UNEXPECTED_ERROR_IN_INSERT_STRING_RECORDS_OF_ONE_DEVICE =
      "unexpected error in insertStringRecordsOfOneDevice";
  public static final String UNEXPECTED_ERROR_IN_INSERT_ALIGNED_RECORDS_OF_ONE_DEVICE =
      "unexpected error in insertAlignedRecordsOfOneDevice";
  public static final String UNEXPECTED_ERROR_IN_INSERT_ALIGNED_STRING_RECORDS_OF_ONE_DEVICE =
      "unexpected error in insertAlignedStringRecordsOfOneDevice";
  public static final String UNEXPECTED_ERROR_IN_DELETE_DATA =
      "unexpected error in deleteData";
  public static final String UNEXPECTED_ERROR_IN_DELETE_TIMESERIES =
      "unexpected error in deleteTimeseries";
  public static final String UNEXPECTED_ERROR_IN_SET_STORAGE_GROUP =
      "unexpected error in setStorageGroup";
  public static final String UNEXPECTED_ERROR_IN_DELETE_STORAGE_GROUP =
      "unexpected error in deleteStorageGroup";
  public static final String UNEXPECTED_ERROR_IN_DELETE_STORAGE_GROUPS =
      "unexpected error in deleteStorageGroups";
  public static final String UNEXPECTED_ERROR_IN_CREATE_DATABASE =
      "unexpected error in createDatabase";
  public static final String UNEXPECTED_ERROR_IN_DELETE_DATABASE =
      "unexpected error in deleteDatabase";
  public static final String UNEXPECTED_ERROR_IN_DELETE_DATABASES =
      "unexpected error in deleteDatabases";
  public static final String UNEXPECTED_ERROR_IN_CREATE_TIMESERIES =
      "unexpected error in createTimeseries";
  public static final String UNEXPECTED_ERROR_IN_CREATE_ALIGNED_TIMESERIES =
      "unexpected error in createAlignedTimeseries";
  public static final String UNEXPECTED_ERROR_IN_CREATE_MULTI_TIMESERIES =
      "unexpected error in createMultiTimeseries";
  public static final String UNEXPECTED_ERROR_IN_CHECK_TIMESERIES_EXISTS =
      "unexpected error in checkTimeseriesExists";
  public static final String UNEXPECTED_ERROR_IN_EXECUTE_QUERY_STATEMENT =
      "unexpected error in executeQueryStatement";
  public static final String UNEXPECTED_ERROR_IN_EXECUTE_NON_QUERY_STATEMENT =
      "unexpected error in executeNonQueryStatement";
  public static final String UNEXPECTED_ERROR_IN_EXECUTE_RAW_DATA_QUERY =
      "unexpected error in executeRawDataQuery";
  public static final String UNEXPECTED_ERROR_IN_EXECUTE_LAST_DATA_QUERY =
      "unexpected error in executeLastDataQuery";
  public static final String UNEXPECTED_ERROR_IN_EXECUTE_AGGREGATION_QUERY =
      "unexpected error in executeAggregationQuery";
  public static final String UNEXPECTED_ERROR_IN_GET_TIMESTAMP_PRECISION =
      "unexpected error in getTimestampPrecision";
  public static final String UNEXPECTED_ERROR_IN_TEST_INSERT_TABLET =
      "unexpected error in testInsertTablet";
  public static final String UNEXPECTED_ERROR_IN_TEST_INSERT_TABLETS =
      "unexpected error in testInsertTablets";
  public static final String UNEXPECTED_ERROR_IN_TEST_INSERT_RECORD =
      "unexpected error in testInsertRecord";
  public static final String UNEXPECTED_ERROR_IN_TEST_INSERT_RECORDS =
      "unexpected error in testInsertRecords";
  public static final String UNEXPECTED_ERROR_IN_CREATE_SCHEMA_TEMPLATE =
      "unexpected error in createSchemaTemplate";
  public static final String UNEXPECTED_ERROR_IN_ADD_ALIGNED_MEASUREMENTS_IN_TEMPLATE =
      "unexpected error in addAlignedMeasurementsInTemplate";
  public static final String UNEXPECTED_ERROR_IN_ADD_ALIGNED_MEASUREMENT_IN_TEMPLATE =
      "unexpected error in addAlignedMeasurementInTemplate";
  public static final String UNEXPECTED_ERROR_IN_ADD_UNALIGNED_MEASUREMENTS_IN_TEMPLATE =
      "unexpected error in addUnalignedMeasurementsInTemplate";
  public static final String UNEXPECTED_ERROR_IN_ADD_UNALIGNED_MEASUREMENT_IN_TEMPLATE =
      "unexpected error in addUnalignedMeasurementInTemplate";
  public static final String UNEXPECTED_ERROR_IN_DELETE_NODE_IN_TEMPLATE =
      "unexpected error in deleteNodeInTemplate";
  public static final String UNEXPECTED_ERROR_IN_COUNT_MEASUREMENTS_IN_TEMPLATE =
      "unexpected error in countMeasurementsInTemplate";
  public static final String UNEXPECTED_ERROR_IN_IS_MEASUREMENT_IN_TEMPLATE =
      "unexpected error in isMeasurementInTemplate";
  public static final String UNEXPECTED_ERROR_IN_IS_PATH_EXIST_IN_TEMPLATE =
      "unexpected error in isPathExistInTemplate";
  public static final String UNEXPECTED_ERROR_IN_SHOW_MEASUREMENTS_IN_TEMPLATE =
      "unexpected error in showMeasurementsInTemplate";
  public static final String UNEXPECTED_ERROR_IN_SHOW_ALL_TEMPLATES =
      "unexpected error in showAllTemplates";
  public static final String UNEXPECTED_ERROR_IN_SHOW_PATHS_TEMPLATE_SET_ON =
      "unexpected error in showPathsTemplateSetOn";
  public static final String UNEXPECTED_ERROR_IN_SHOW_PATHS_TEMPLATE_USING_ON =
      "unexpected error in showPathsTemplateUsingOn";
  public static final String UNEXPECTED_ERROR_IN_SET_SCHEMA_TEMPLATE =
      "unexpected error in setSchemaTemplate";
  public static final String UNEXPECTED_ERROR_IN_UNSET_SCHEMA_TEMPLATE =
      "unexpected error in unsetSchemaTemplate";
  public static final String UNEXPECTED_ERROR_IN_DROP_SCHEMA_TEMPLATE =
      "unexpected error in dropSchemaTemplate";
  public static final String UNEXPECTED_ERROR_IN_CREATE_TIMESERIES_USING_SCHEMA_TEMPLATE =
      "unexpected error in createTimeseriesUsingSchemaTemplate";

  private SessionMessages() {}
  // ---------------------------------------------------------------------------
  // Additional auto-collected messages
  // ---------------------------------------------------------------------------
  public static final String LOG_PROTOCOL_DIFFER_CLIENT_VERSION_ARG_BUT_SERVER_VERSION_ARG_9C8EC583 = "Protocol differ, Client version is {}, but Server version is {}";
  public static final String EXCEPTION_PROTOCOL_NOT_SUPPORTED_CLIENT_VERSION_ARG_BUT_SERVER_VERSION_ARG_53F892DC = "Protocol not supported, Client version is %s, but Server version is %s";
  public static final String LOG_RETRY_ATTEMPT_ARG_RESULT_ARG_EXCEPTION_ARG_20E5D9DA = "Retry attempt #{}, result {}, exception {}";
  public static final String LOG_ALL_VALUES_NULL_SUBMISSION_IGNORED_DEVICEID_ARG_TIME_ARG_MEASUREMENTS_07AFDDFE =
      "All values are null and this submission is ignored,deviceId is [{}],time is [{}],measurements"
      + " are [{}]";
  public static final String EXCEPTION_DEVICEIDS_TIMES_MEASUREMENTSLIST_VALUESLIST_S_SIZE_SHOULD_EQUAL_EC87D88B = "deviceIds, times, measurementsList and valuesList's size should be equal";
  public static final String EXCEPTION_PREFIXPATHS_TIMES_SUBMEASUREMENTSLIST_VALUESLIST_S_SIZE_SHOULD_EQUAL_1465011C = "prefixPaths, times, subMeasurementsList and valuesList's size should be equal";
  public static final String EXCEPTION_TIMES_SUBMEASUREMENTSLIST_VALUESLIST_S_SIZE_SHOULD_EQUAL_002C539A = "times, subMeasurementsList and valuesList's size should be equal";
  public static final String EXCEPTION_DIFFERENT_LENGTH_MEASUREMENTS_DATATYPES_ENCODINGS_ED354A24 = "Different length of measurements, datatypes, encodings ";
  public static final String EXCEPTION_COMPRESSORS_CREATE_DEVICE_TEMPLATE_BBDBB28E = "or compressors when create device template.";
  public static final String EXCEPTION_GIVEN_DEVICE_PATH_LIST_SHOULD_NOT_CONTAINS_NULL_E9132577 = "Given device path list should not be  or contains null.";
  public static final String EXCEPTION_YOU_SHOULD_SPECIFY_EITHER_NODEURLS_HOST_RPCPORT_BUT_NOT_BOTH_77E7B084 = "You should specify either nodeUrls or (host + rpcPort), but not both";
  public static final String LOG_CANNOT_PUT_VALUES_MEASUREMENT_ARG_TYPE_ARG_27AFC67B = "Cannot put values for measurement {}, type={}";
  public static final String EXCEPTION_DATA_TYPE_ARG_NOT_SUPPORTED_31213160 = "Data type %s is not supported.";
  public static final String LOG_FAILED_CHANGE_BACK_SQL_DIALECT_EXECUTING_SET_SQL_DIALECT_ARG_947F35E7 = "Failed to change back sql_dialect by executing: set sql_dialect={}";
  public static final String LOG_FAILED_CHANGE_BACK_DATABASE_EXECUTING_USE_ARG_274541CA = "Failed to change back database by executing: use {}";
  public static final String LOG_SESSIONPOOL_HAS_WAIT_ARG_SECONDS_GET_NEW_CONNECTION_ARG_ARG_D053274A = "the SessionPool has wait for {} seconds to get a new connection: {} with {}";
  public static final String LOG_CURRENT_OCCUPIED_SIZE_ARG_QUEUE_SIZE_ARG_CONSIDERED_SIZE_ARG_DE97C14E = "current occupied size {}, queue size {}, considered size {} ";
  public static final String EXCEPTION_RETRY_EXECUTE_STATEMENT_ARG_FAILED_ARG_TIMES_ARG_216C6873 = "retry to execute statement on %s failed %d times: %s";
  public static final String EXCEPTION_SESSIONPOOL_DOESN_T_SUPPORT_EXECUTING_ARG_DIRECTLY_B778F701 = "SessionPool doesn't support executing %s directly";

  public static final String
      EXCEPTION_FAIL_TO_RECONNECT_TO_SERVER_PLEASE_CHECK_SERVER_STATUS_D9A2790F =
          "Fail to reconnect to server. Please check server status.";

  public static final String EXCEPTION_UNSUPPORTED_DATA_TYPE_07BE17C0 = "Unsupported data type:";

  public static final String
      EXCEPTION_QUERY_DO_NOT_ENABLE_REDIRECT_PLEASE_CONFIRM_THE_SESSION_AND_SERVER_CONF_AE321ADB =
          "Query do not enable redirect, please confirm the session and server conf.";

  public static final String
      EXCEPTION_TIMES_MEASUREMENTSLIST_AND_VALUESLIST_S_SIZE_SHOULD_BE_EQUAL_626B0CD6 =
          "times, measurementsList and valuesList's size should be equal";

  public static final String EXCEPTION_SESSION_CAN_NOT_CONNECT_TO_ARG_226FBA66 =
      "Session can not connect to {}";

  public static final String EXCEPTION_INVALID_TABLE_MODEL_DATABASE_NAME_ARG_ARG_BC5566E2 =
      "Invalid table-model database name \"%s\". Expected an identifier of at most %d characters"
          + " using letters, numbers, Chinese characters, backticks, underscores, or hyphens.";

  public static final String
      EXCEPTION_SERVER_DOES_NOT_SUPPORT_DATABASE_SCOPED_TABLET_INSERTION_01CFFAF8 =
          "The connected server does not support database-scoped Tablet insertion. Upgrade the"
              + " server to use insert(Tablet, String database).";

  public static final String
      EXCEPTION_ALL_VALUES_ARE_NULL_AND_THIS_SUBMISSION_IS_IGNORED_DEVICEID_IS_ARG_TIME_IS_ARG_MEASUREMENTS_IS_ARG_5524221C =
          "All values are null and this submission is ignored,deviceId is [{}],time is"
              + " [{}],measurements is [{}]";

  public static final String
      EXCEPTION_ALL_VALUES_ARE_NULL_AND_THIS_SUBMISSION_IS_IGNORED_DEVICEID_IS_ARG_TIMES_ARE_ARG_MEASUREMENTS_ARE_ARG_12C45858 =
          "All values are null and this submission is ignored,deviceId is [{}],times are"
              + " [{}],measurements are [{}]";

  public static final String
      EXCEPTION_ALL_VALUES_ARE_NULL_AND_THIS_SUBMISSION_IS_IGNORED_DEVICEIDS_ARE_ARG_TIMES_ARE_ARG_MEASUREMENTS_ARE_ARG_6A993BCB =
          "All values are null and this submission is ignored,deviceIds are [{}],times are"
              + " [{}],measurements are [{}]";
}
