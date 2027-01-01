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

/** Compile-time i18n constants for DataNode misc subsystems (English). */
public final class DataNodeMiscMessages {

  public static final String MESSAGE_TEST_INSERTION_REQUIRES_A_KNOWN_STAGE_AND_EXACTLY_ONE_INSERTION_PAYLOAD_B0F3D171 =
      "Test insertion requires a known stage and exactly one insertion payload";

  public static final String EXCEPTION_INVALID_IOTCONSENSUS_LOG_COMPRESSION_CODEC_ARG_2B9C27F7 = "Invalid IoTConsensus log compression codec: %s";

  public static final String LOG_FAILED_TO_AUTHORIZE_CQ_ARG_FOR_USER_ARG_ARG_B436A81F =
      "Failed to authorize CQ {} for user {}: {}";

  public static final String MESSAGE_QUERY_DOES_NOT_BELONG_TO_CURRENT_SESSION_A1198237 =
      "The requested query does not belong to the current session.";

  public static final String MESSAGE_MISSING_LOAD_TSFILE_SLICE_METADATA_ARG_DE4333DA =
      "Missing Load TsFile slice metadata: %s";

  public static final String
      EXCEPTION_NEGATIVE_ACCOUNTED_RAM_IN_BYTES_ARRAY_ARG_STRUCTURE_ARG_6F6C5A6B =
          "Negative accounted RAM in bytes (array=%d, structure=%d)";

    public static final String INVALID_PIPE_NAME =
      "Invalid pipeName";
  public static final String READ_OBJECT_CONTENT_FROM_REMOTE_FILE =
      "readObjectContentFromRemoteFile";
  public static final String ERROR_EXCEPTION =
      "error,  exception:";
  public static final String ACCOUNT_BLOCKED_DUE_TO_CONSECUTIVE_FAILED_LOGINS =
      "Account is blocked due to consecutive failed logins.";
  public static final String VERSION_INCOMPATIBLE_PLEASE_UPGRADE_TO =
      "The version is incompatible, please upgrade to ";
  public static final String ADD_PEER_FOR_REGION_SUCCEED =
      "addPeer %s for region %s succeed";
  public static final String REMOVE_PEER_FOR_REGION_SUCCEED =
      "removePeer %s for region %s succeed";
  public static final String DELETE_PEER_FROM_CONSENSUS_GROUP_SUCCEED =
      "deletePeer from consensus group %ssucceed";
  public static final String DELETE_REGION_ERROR =
      "deleteRegion %s error, %s";
  public static final String DELETE_REGION_SUCCEED =
      "deleteRegion %s succeed";
  public static final String START_TO_ADD_PEER_FOR_REGION =
      "{}, Start to addPeer {} for region {}";
  public static final String EXECUTED_ADD_PEER_FOR_REGION_ERROR =
      "{}, executed addPeer {} for region {} error";
  public static final String REGION_MIGRATE_UNEXPECTED_EXCEPTION =
      "Unexpected exception";
  public static final String ADD_PEER_FOR_REGION_ERROR_FMT =
      "%s, AddPeer for region error, peerId: %s, regionId: %s";
  public static final String SUCCEED_TO_ADD_PEER_FOR_REGION =
      "{}, Succeed to addPeer {} for region {}";
  public static final String START_TO_REMOVE_PEER_FOR_REGION =
      "{}, Start to removePeer {} for region {}";
  public static final String EXECUTED_REMOVE_PEER_FOR_REGION_ERROR_RETRY_TIMES =
      "{}, executed removePeer {} for region {} error, retry times: {}";
  public static final String REMOVE_PEER_FOR_REGION_ERROR_AFTER_MAX_RETRY_TIMES_FMT =
      "%s, RemovePeer for region error after max retry times, peerId: %s, regionId: %s";
  public static final String SUCCEED_TO_REMOVE_PEER_FOR_REGION =
      "{}, Succeed to removePeer {} for region {}";
  public static final String START_TO_DELETE_PEER_FOR_REGION =
      "{}, Start to deletePeer {} for region {}";
  public static final String DELETE_PEER_ERROR_WITH_ERROR_MESSAGE_FMT =
      "deletePeer error, regionId: %s, errorMessage: %s";
  public static final String DELETE_PEER_ERROR_WITH_REGION_ID =
      "{}, deletePeer error, regionId: {}";
  public static final String DELETE_PEER_FOR_REGION_ERROR_EXCEPTION_FMT =
      "deletePeer for region: %s error. exception: %s";
  public static final String SUCCEED_TO_DELETE_PEER_FROM_CONSENSUS_GROUP =
      "{}, Succeed to deletePeer {} from consensus group";
  public static final String START_TO_DELETE_REGION_FOR_DATANODE =
      "{}, Start to deleteRegion {} for datanode {}";
  public static final String DELETE_REGION_ERROR_LOG =
      "{}, deleteRegion {} error";
  public static final String SUCCEED_TO_DELETE_REGION =
      "{}, Succeed to deleteRegion {}";
  public static final String ERROR_PROCESSING_DATA_REGION =
      "Error processing data region: {}";
  public static final String FAILED_TO_PROCESS_TSFILE =
      "Failed to process tsfile {}, {}";

  public static final String INVALID_COLUMN_FILTER_FMT = "Invalid column-filter: %s";
  public static final String COLUMN_FILTER_SHOULD_NOT_BE_EMPTY =
      "column-filter should not be empty";
  public static final String EXPECTED_COLUMN_PREDICATE_OPERATOR =
      "expected column predicate operator";
  public static final String EXPECTED_STRING_LITERAL = "expected string literal";
  public static final String UNSUPPORTED_COMPARISON_OPERATOR_FMT =
      "unsupported comparison operator '%s'";
  public static final String UNEXPECTED_CHARACTER_FMT = "unexpected character '%s'";
  public static final String UNSUPPORTED_COLUMN_FILTER_PREDICATE =
      "unsupported column-filter predicate";
  public static final String UNSUPPORTED_EXPRESSION_FMT = "unsupported expression: %s";
  public static final String ONLY_COLUMN_FILTER_COMPARISONS_SUPPORTED =
      "only =, !=, and <> comparisons are supported in column-filter";
  public static final String IN_PREDICATE_MUST_USE_STRING_LITERAL_LIST =
      "IN predicate must use a string literal list";
  public static final String ONLY_REGEXP_SUPPORTED_AS_REGEXP_LIKE =
      "only REGEXP is supported as regexp_like(field, pattern)";
  public static final String ILLEGAL_REGEXP_PATTERN_FMT =
      "illegal REGEXP pattern: %s";
  public static final String LEFT_OPERAND_MUST_BE_COLUMN_METADATA_FIELD =
      "left operand must be one of column metadata fields";
  public static final String UNSUPPORTED_COLUMN_METADATA_FIELD_FMT =
      "unsupported column metadata field: %s";
  public static final String MUST_BE_STRING_LITERAL_FMT = "%s must be a string literal";
  public static final String LIKE_ESCAPE_MUST_BE_SINGLE_CHARACTER =
      "LIKE escape must be a single character";
  public static final String LIKE_PATTERN_ENDS_WITH_ESCAPE_CHARACTER =
      "LIKE pattern ends with escape character";
  public static final String UNSUPPORTED_TABLE_COLUMN_CATEGORY_FMT =
      "Unsupported table column category: %s";
  public static final String COLUMN_FILTER_COMPARISON_RIGHT_OPERAND =
      "comparison right operand";
  public static final String COLUMN_FILTER_IN_ELEMENT = "IN element";
  public static final String COLUMN_FILTER_LIKE_PATTERN = "LIKE pattern";
  public static final String COLUMN_FILTER_LIKE_ESCAPE = "LIKE escape";
  public static final String COLUMN_FILTER_REGEXP_PATTERN = "REGEXP pattern";
  public static final String EXCEPTION_INVALID_TAG_FILTER_ARG_E4B1C1C6 =
      "Invalid tag-filter: %s";
  public static final String EXCEPTION_TAG_FILTER_SHOULD_NOT_BE_EMPTY_507CA5B0 =
      "tag-filter should not be empty";
  public static final String
      EXCEPTION_ONLY_AND_COMPARISONS_ARE_SUPPORTED_IN_TAG_FILTER_19946958 =
          "only =, !=, and <> comparisons are supported in tag-filter";
  public static final String EXCEPTION_LEFT_OPERAND_MUST_BE_A_TAG_COLUMN_F9D4548B =
      "left operand must be a TAG column";
  public static final String EXCEPTION_TAG_FILTER_EVALUATION_FAILED_ARG_1B239B2F =
      "Tag-filter evaluation failed: %s";
  public static final String EXCEPTION_TAG_FILTER_SCHEMA_BINDING_FAILED_ARG_7A5D2D47 =
      "Tag-filter schema binding failed: %s";
  public static final String EXCEPTION_TAG_FILTER_EXCEEDS_MAXIMUM_UTF_8_LENGTH_OF_ARG_BYTES_9C8400F2 =
      "tag-filter exceeds maximum UTF-8 length of %s bytes";
  public static final String EXCEPTION_TAG_FILTER_AST_DEPTH_EXCEEDS_MAXIMUM_OF_ARG_64C92731 =
      "tag-filter AST depth exceeds maximum of %s";
  public static final String EXCEPTION_TAG_FILTER_AST_NODE_COUNT_EXCEEDS_MAXIMUM_OF_ARG_40CCE694 =
      "tag-filter AST node count exceeds maximum of %s";
  public static final String EXCEPTION_TAG_FILTER_IN_LIST_EXCEEDS_MAXIMUM_OF_ARG_VALUES_07E7FC6C =
      "tag-filter IN list exceeds maximum of %s values";
  public static final String EXCEPTION_TAG_FILTER_REGEXP_PATTERN_EXCEEDS_MAXIMUM_LENGTH_OF_ARG_CHARACTERS_67590971 =
      "tag-filter REGEXP pattern exceeds maximum length of %s characters";
  public static final String EXCEPTION_TABLE_SCHEMA_IS_NOT_AVAILABLE_FOR_TAG_FILTER_993AB728 =
      "table schema is not available for tag-filter";
  public static final String
      EXCEPTION_TABLE_SCHEMA_ARG_ARG_IS_ABSENT_FROM_THIS_DATANODE_S_TABLE_CACHE_THE_TABLE_MAY_NOT_EXIST_OR_ITS_SCHEMA_HAS_NOT_BEEN_SYNCHRONIZED_YET_23975BDF =
          "Table schema %s.%s is absent from this DataNode's table cache; the table may not exist or its schema has not been synchronized yet";
  public static final String
      EXCEPTION_TABLE_SCHEMA_KEPT_CHANGING_WHILE_BINDING_TAG_FILTER_FOR_DATABASE_PATTERN_ARG_AND_TABLE_PATTERN_ARG_RETRY_AFTER_SCHEMA_SYNCHRONIZATION_77A005E9 =
          "Table schema kept changing while binding tag-filter for database pattern %s and table pattern %s; retry after schema synchronization";
  public static final String EXCEPTION_REFERENCED_TAG_COLUMN_IS_MISSING_ARG_F5300BEA =
      "referenced TAG column is missing: %s";
  public static final String EXCEPTION_REFERENCED_COLUMN_IS_NOT_A_TAG_COLUMN_ARG_34D60881 =
      "referenced column is not a TAG column: %s";
  public static final String EXCEPTION_UNCOMPILED_LIKE_PREDICATE_01AEE439 =
      "uncompiled LIKE predicate";
  public static final String EXCEPTION_UNCOMPILED_REGEXP_PREDICATE_2B0DD646 =
      "uncompiled REGEXP predicate";
  public static final String EXCEPTION_MATCHER_IS_UNAVAILABLE_1A659D47 = "matcher is unavailable";
  public static final String EXCEPTION_TABLET_SCHEMA_IS_MISSING_164075B0 = "tablet schema is missing";
  public static final String EXCEPTION_TABLET_VALUE_COLUMNS_ARE_INCOMPLETE_DCD09F3C =
      "tablet value columns are incomplete";
  public static final String EXCEPTION_FAILED_TO_EVALUATE_A_TABLET_ROW_7E4E94CE =
      "failed to evaluate a tablet row";
  public static final String EXCEPTION_TABLE_BINDING_IS_NOT_AVAILABLE_882C5F2F =
      "table binding is not available";
  public static final String EXCEPTION_REFERENCED_COLUMN_IS_NOT_A_TAG_COLUMN_33FA34BC =
      "referenced column is not a TAG column";
  public static final String EXCEPTION_REFERENCED_COLUMN_CATEGORY_CHANGED_564594D8 =
      "referenced column category changed";
  public static final String EXCEPTION_REFERENCED_TAG_COLUMN_IS_MISSING_55E07377 =
      "referenced TAG column is missing";
  public static final String EXCEPTION_TABLET_MEASUREMENT_SCHEMA_IS_INCOMPLETE_6A813472 =
      "tablet measurement schema is incomplete";
  public static final String EXCEPTION_FAILED_TO_COMPACT_FILTERED_TABLET_5D4AD8AA =
      "failed to compact filtered tablet";
  public static final String EXCEPTION_TABLET_COLUMN_CATEGORIES_ARE_MISSING_2C660532 =
      "tablet column categories are missing";
  public static final String EXCEPTION_TABLET_COLUMN_CATEGORY_IS_MISSING_A812B500 =
      "tablet column category is missing";
  public static final String EXCEPTION_TABLET_TIMESTAMPS_ARE_INCOMPLETE_24F8CE6F =
      "tablet timestamps are incomplete";
  public static final String EXCEPTION_TABLET_BITMAPS_ARE_INCOMPLETE_7BBC8035 =
      "tablet bitmaps are incomplete";
  public static final String EXCEPTION_TABLET_VALUE_COLUMN_IS_INCOMPLETE_845721FE =
      "tablet value column is incomplete";
  public static final String EXCEPTION_TREE_VIEW_PROJECTOR_IS_UNAVAILABLE_FOR_FILTERED_SUBSCRIPTION_DATA_B5F396A5 =
      "Tree View projector is unavailable for filtered subscription data";
  public static final String
      EXCEPTION_TOPIC_CONFIGURATION_IS_NOT_AVAILABLE_FOR_TAG_FILTER_1E023E3A =
          "topic configuration is not available for tag-filter";
  public static final String
      EXCEPTION_TOPIC_CONFIGURATION_CHANGED_WHILE_CAPTURING_TAG_FILTER_SNAPSHOT_984CEB1B =
          "topic configuration changed while capturing tag-filter snapshot";
  public static final String
      LOG_SUBSCRIPTION_TABLE_SCHEMA_IS_NOT_AVAILABLE_FOR_TAG_FILTER_TOPIC_ARG_E864C98F =
      "Subscription: table schema is not available for tag-filter topic [{}]";

  public static final String CREATE_NEW_REGION_ERROR_FMT = "create new region %s error,  exception:%s";
  public static final String CREATE_NEW_REGION_SUCCEED_FMT = "create new region %s succeed";
  public static final String LOG_USER_ARG_ROLE_ARG_422D48D3 = "user: %s, role: %s";
  private DataNodeMiscMessages() {}

  // ---------------------------------------------------------------------------
  // protocol – BaseServerContextHandler
  // ---------------------------------------------------------------------------
  public static final String MULTIPLE_SERVER_CONTEXT_FACTORY =
      "There are more than one ServerContextFactory implementation. pls check.";
  public static final String SET_SERVER_CONTEXT_FACTORY =
      "Will set ServerContextFactory from {} ";

  // ---------------------------------------------------------------------------
  // protocol – DataNodeInternalClient
  // ---------------------------------------------------------------------------
  public static final String USER_OPENS_INTERNAL_SESSION =
      "User: {}, opens internal Session-{}.";
  public static final String USER_OPENS_INTERNAL_SESSION_FAILED =
      "User {} opens internal Session failed.";
  public static final String USER_OPENS_INTERNAL_SESSION_FAILED_FMT =
      "User %s opens internal Session failed.";

  // ---------------------------------------------------------------------------
  // protocol – AsyncTSStatusRPCHandler / AsyncConfigNodeTSStatusRPCHandler
  // ---------------------------------------------------------------------------
  public static final String SUCCESSFULLY_ON_DATANODE =
      "Successfully {} on DataNode: {}";
  public static final String FAILED_ON_DATANODE =
      "Failed to {} on DataNode: {}, response: {}";
  public static final String SUCCESSFULLY_ON_CONFIG_NODE =
      "Successfully {} on ConfigNode: {}";
  public static final String FAILED_ON_CONFIG_NODE =
      "Failed to {} on ConfigNode: {}, response: {}";

  // ---------------------------------------------------------------------------
  // protocol – AINodeClient
  // ---------------------------------------------------------------------------
  public static final String AINODE_MAY_DOWN =
      "The current AINode may have been down {}, because";
  public static final String CANNOT_CONNECT_ANY_AINODE =
      "Cannot connect to any AINode due to there are no available ones.";
  public static final String UNEXPECTED_INTERRUPTION_CONNECT_AINODE =
      "Unexpected interruption when waiting to try to connect to AINode, may because current node has been down. Will break current execution process to avoid meaningless wait.";

  // ---------------------------------------------------------------------------
  // protocol – SessionManager
  // ---------------------------------------------------------------------------
  public static final String LOGIN_STATUS =
      "{}: Login status: {}. User : {}, opens Session-{}";
  public static final String CLIENT_TRYING_CLOSE_ANOTHER_SESSION =
      "The client-%s is trying to close another session %s, pls check if it's a bug";
  public static final String SESSION_CLOSING = "Session-%s is closing";
  public static final String FAILED_RELEASE_PREPARED_STATEMENT =
      "Failed to release PreparedStatement resources for session {}: {}";
  public static final String FAILED_RELEASE_PREPARED_STATEMENT_CLOSE =
      "Failed to release PreparedStatement '{}' resources when closing statement {} for session {}: {}";
  public static final String NOT_LOGIN = "{}: Not login. ";
  public static final String CLIENT_SESSION_REGISTERED_REPEATEDLY =
      "the client session is registered repeatedly, pls check whether this is a bug.";

  // ---------------------------------------------------------------------------
  // protocol – DataNodeRegionManager
  // ---------------------------------------------------------------------------
  public static final String CREATE_SCHEMA_REGION_FAILED_ILLEGAL_PATH =
      "Create Schema Region {} failed because path is illegal.";
  public static final String CREATE_SCHEMA_REGION_FAILED =
      "Create Schema Region {} failed because {}";
  public static final String CREATE_SCHEMA_REGION_FAILED_FMT =
      "Create Schema Region failed because of %s";
  public static final String SCHEMA_REGION_ALREADY_EXISTS_FMT =
      "SchemaRegion %d already exists.";
  public static final String CREATE_DATA_REGION_FAILED =
      "Create Data Region {} failed because {}";
  public static final String CREATE_DATA_REGION_FAILED_FMT =
      "Create Data Region failed because of %s";
  public static final String DATA_REGION_ALREADY_EXISTS_FMT = "DataRegion %d already exists.";
  public static final String START_CREATE_NEW_REGION = "start to create new region {}";
  public static final String CREATE_NEW_REGION_ERROR = "create new region {} error";
  public static final String SUCCEED_CREATE_NEW_REGION = "succeed to create new region {}";
  public static final String METADATA_ERROR = "{}: MetaData error: ";
  public static final String CREATE_SCHEMA_REGION_FAILED_ILLEGAL_PATH_MSG =
      "Create Schema Region failed because storageGroup path is illegal.";

  // ---------------------------------------------------------------------------
  // protocol – DataNodeInternalRPCServiceImpl
  // ---------------------------------------------------------------------------
  public static final String CONSENSUS_NOT_STARTED =
      "Consensus has not been started after {} seconds, rejecting region request";
  public static final String RECEIVE_FRAGMENT_INSTANCE =
      "receive FragmentInstance to group[{}]";
  public static final String DESERIALIZE_CONSENSUS_GROUP_ID_FAILED =
      "Deserialize ConsensusGroupId failed. ";
  public static final String DESERIALIZE_FRAGMENT_INSTANCE_FAILED =
      "Deserialize FragmentInstance failed.";
  public static final String RECEIVE_LOAD_NODE = "Receive load node from uuid {}.";
  public static final String SCHEMA_CACHE_INVALIDATED =
      "Schema cache of {} has been invalidated";
  public static final String ERROR_PUSHING_PIPE_META =
      "Error occurred when pushing pipe meta";
  public static final String ERROR_PUSHING_SINGLE_PIPE_META =
      "Error occurred when pushing single pipe meta";
  public static final String ERROR_PUSHING_MULTI_PIPE_META =
      "Error occurred when pushing multi pipe meta";
  public static final String ERROR_PUSHING_TOPIC_META =
      "Error occurred when pushing topic meta";
  public static final String ERROR_PUSHING_SINGLE_TOPIC_META =
      "Error occurred when pushing single topic meta";
  public static final String ERROR_PUSHING_MULTI_TOPIC_META =
      "Error occurred when pushing multi topic meta";
  public static final String ERROR_PUSHING_TOPIC_OWNER_LEASE =
      "Error occurred when pushing topic owner lease";
  public static final String ERROR_PUSHING_CONSUMER_GROUP_META =
      "Error occurred when pushing consumer group meta";
  public static final String ERROR_PUSHING_SINGLE_CONSUMER_GROUP_META =
      "Error occurred when pushing single consumer group meta";
  public static final String EXCEPTION_EXECUTING_INTERNAL_SCHEMA_TASK =
      "Exception occurs when executing internal schema task: ";
  public static final String UNSUPPORTED_TYPE_UPDATING_TABLE =
      "Unsupported type {} when updating table";
  public static final String UNSUPPORTED_TYPE_UPDATING_TEMPLATE =
      "Unsupported type {} when updating template";
  public static final String FAILED_GET_MEMORY_FROM_METRIC =
      "Failed to get memory from metric because: ";
  public static final String CHANGE_REGION_LEADER = "[ChangeRegionLeader] {}";
  public static final String REGION_TYPE_ILLEGAL = "region {} type is illegal";
  public static final String START_DISABLE_DATA_NODE =
      "start disable data node in the request: {}";
  public static final String EXECUTE_STOP_AND_CLEAR = "Execute stopAndClearDataNode RPC method";
  public static final String INTERRUPTED_STOP_AND_CLEAR =
      "Meets InterruptedException in stopAndClearDataNode RPC method";
  public static final String STOP_AND_CLEAR_ERROR = "Stop And Clear Data Node error";
  public static final String RETRIEVED_EARLIEST_TIMESLOTS =
      "Retrieved earliest timeslots for {} databases";
  public static final String FAILED_GET_EARLIEST_TIMESLOTS = "Failed to get earliest timeslots";
  public static final String FAILED_GENERATE_DATA_PARTITION_TABLE =
      "Failed to generate DataPartitionTable";
  public static final String FAILED_CHECK_DATA_PARTITION_TABLE_STATUS =
      "Failed to check DataPartitionTable generation status";
  public static final String DATA_PARTITION_TABLE_COMPLETED =
      "DataPartitionTable generation completed with task ID: {}";
  public static final String DATA_PARTITION_TABLE_FAILED =
      "DataPartitionTable generation failed with task ID: {}";
  public static final String PROCESS_DATA_DIR_COMPLETED =
      "Process data directory for earliestTimeslots completed successfully";
  public static final String ERROR_EXECUTING_BATCH_STATEMENT =
      "Error occurred when executing executeBatchStatement: ";

  // ---------------------------------------------------------------------------
  // protocol – ClientRPCServiceImpl
  // ---------------------------------------------------------------------------
  public static final String IOTDB_SERVER_VERSION = "IoTDB server version: {}";
  public static final String TEST_INSERT_BATCH_RECEIVE = "Test insert batch request receive.";
  public static final String TEST_INSERT_ROW_RECEIVE = "Test insert row request receive.";
  public static final String TEST_INSERT_STRING_RECORD_RECEIVE =
      "Test insert string record request receive.";
  public static final String TEST_INSERT_ROW_IN_BATCH_RECEIVE =
      "Test insert row in batch request receive.";
  public static final String TEST_INSERT_ROWS_IN_BATCH_RECEIVE =
      "Test insert rows in batch request receive.";
  public static final String TEST_INSERT_STRING_RECORDS_RECEIVE =
      "Test insert string records request receive.";
  public static final String START_BATCH_EXECUTING_TREE =
      "Start batch executing {} sub-statement(s) in tree model, queryId: {}";
  public static final String EXECUTING_SUB_STATEMENT_TREE =
      "Executing sub-statement {}/{} in tree model, queryId: {}";
  public static final String FAILED_EXECUTE_SUB_STATEMENT_TREE =
      "Failed to execute sub-statement {}/{} in tree model, queryId: {}, completed: {}, remaining: {}, progress: {}%, error: {}";
  public static final String SUCCESSFULLY_EXECUTED_SUB_STATEMENT_TREE =
      "Successfully executed sub-statement {}/{} in tree model, queryId: {}";
  public static final String COMPLETED_BATCH_EXECUTING_TREE =
      "Completed batch executing all {} sub-statement(s) in tree model, queryId: {}";
  public static final String START_BATCH_EXECUTING_TABLE =
      "Start batch executing {} sub-statement(s) in table model, queryId: {}";
  public static final String EXECUTING_SUB_STATEMENT_TABLE =
      "Executing sub-statement {}/{} in table model, queryId: {}";
  public static final String FAILED_EXECUTE_SUB_STATEMENT_TABLE =
      "Failed to execute sub-statement {}/{} in table model, queryId: {}, completed: {}, remaining: {}, progress: {}%, error: {}";
  public static final String SUCCESSFULLY_EXECUTED_SUB_STATEMENT_TABLE =
      "Successfully executed sub-statement {}/{} in table model, queryId: {}";
  public static final String COMPLETED_BATCH_EXECUTING_TABLE =
      "Completed batch executing all {} sub-statement(s) in table model, queryId: {}";

  // ---------------------------------------------------------------------------
  // service – DataNode
  // ---------------------------------------------------------------------------
  public static final String DATANODE_ENV_VARS =
      "IoTDB-DataNode environment variables: {}";
  public static final String DATANODE_DEFAULT_CHARSET =
      "IoTDB-DataNode default charset is: {}";
  public static final String STARTING_DATANODE = "Starting DataNode...";
  public static final String DATANODE_FIRST_START =
      "DataNode is starting for the first time...";
  public static final String DATANODE_RESTARTING = "DataNode is restarting...";
  public static final String IOTDB_CONFIGURATION = "IoTDB configuration: {}";
  public static final String DATANODE_SETUP_SUCCESSFULLY =
      "Congratulations, IoTDB DataNode is set up successfully. Now, enjoy yourself!";
  public static final String FAIL_TO_START_SERVER = "Fail to start server";
  public static final String DATANODE_STARTED = "DataNode started";
  public static final String DATANODE_PREPARED_SUCCESSFULLY =
      "The DataNode is prepared successfully, which takes {} ms";
  public static final String PULLING_SYSTEM_CONFIGURATIONS =
      "Pulling system configurations from the ConfigNode-leader...";
  public static final String CANNOT_PULL_SYSTEM_CONFIGURATIONS =
      "Cannot pull system configurations from ConfigNode-leader";
  public static final String SENDING_REGISTER_REQUEST =
      "Sending register request to ConfigNode-leader...";
  public static final String CANNOT_REGISTER_TO_CLUSTER =
      "Cannot register to the cluster, because: {}";
  public static final String CANNOT_REGISTER_AFTER_RETRIES =
      "Cannot register into cluster after {} retries.";
  public static final String PRECHECK_PASSED =
      "Successfully pass the precheck, will do the formal registration soon.";
  public static final String DELETE_SUCCEED = "delete {} succeed.";
  public static final String DELETE_FAILED_NOT_EXIST =
      "delete {} failed, because it does not exist.";
  public static final String SENDING_RESTART_REQUEST =
      "Sending restart request to ConfigNode-leader...";
  public static final String CLEANED_SORT_TEMP_DIR =
      "Cleaned up stale sort temp directory: {}";
  public static final String MEET_ERROR_STARTING_UP = "Meet error while starting up.";
  public static final String IOTDB_DATANODE_HAS_STARTED = "IoTDB DataNode has started.";
  public static final String SETTING_UP_DATANODE = "Setting up IoTDB DataNode...";
  public static final String RECOVER_SCHEMA = "Recover the schema...";
  public static final String DATANODE_FAILED_SETUP = "IoTDB DataNode failed to set up.";
  public static final String
      MISC_LOG_WAIT_FOR_LOCAL_DATAREGION_RECOVERY_TASKS_TO_FINISH_WHICH_TAKES_ARG_MS_8B33DC6C =
          "Wait for local DataRegion recovery tasks to finish, which takes {} ms.";
  public static final String PREPARE_PIPE_RESOURCES =
      "Prepare pipe resources successfully, which takes {} ms.";
  public static final String RECOVER_SCHEMA_SUCCESSFULLY =
      "Recover schema successfully, which takes {} ms.";
  public static final String LOAD_CLASS_ERROR = "load class error: ";
  public static final String EXCEPTION_SCHEMA_REGION_CONSENSUS_STOPPING =
      "Exception during SchemaRegionConsensusImpl stopping";
  public static final String EXCEPTION_DATA_REGION_CONSENSUS_STOPPING =
      "Exception during DataRegionConsensusImpl stopping";

  // ---------------------------------------------------------------------------
  // service – DataNodeShutdownHook
  // ---------------------------------------------------------------------------
  public static final String DATANODE_EXITING = "DataNode exiting...";
  public static final String INTERRUPTED_WAITING_PIPE_FINISH =
      "Interrupted when waiting for pipe to finish";
  public static final String TIMED_OUT_WAITING_PIPES =
      "Timed out when waiting for pipes to finish, will break";
  public static final String FAILED_BORROW_CONFIG_NODE_CLIENT =
      "Failed to borrow ConfigNodeClient";
  public static final String FAILED_REPORT_SHUTDOWN = "Failed to report shutdown";

  // ---------------------------------------------------------------------------
  // service – RegionMigrateService
  // ---------------------------------------------------------------------------
  public static final String REGION_BEGIN_MIGRATING =
      "Region {} is notified to begin migrating";
  public static final String REGION_FINISH_MIGRATING =
      "Region {} is notified to finish migrating";
  public static final String RESET_PEER_LIST_FAIL = "reset peer list fail";
  public static final String REGION_MIGRATE_SERVICE_START = "Region migrate service start";
  public static final String REGION_MIGRATE_SERVICE_STOP = "Region migrate service stop";

  // ---------------------------------------------------------------------------
  // service – SettleService
  // ---------------------------------------------------------------------------
  public static final String START_ERROR = "Start error";
  public static final String WAITING_SETTLE_POOL_SHUTDOWN =
      "Waiting for settle task pool to shut down";
  public static final String SETTLE_SERVICE_STOPPED = "Settle service stopped";

  // ---------------------------------------------------------------------------
  // service – IoTDBInternalLocalReporter
  // ---------------------------------------------------------------------------
  public static final String CHECK_OR_CREATE_DATABASE_FAILED =
      "IoTDBSessionReporter checkOrCreateDatabase failed.";
  public static final String CHECK_OR_CREATE_DATABASE_FAILED_BECAUSE =
      "IoTDBSessionReporter checkOrCreateDatabase failed because ";
  public static final String INTERNAL_REPORTER_ALREADY_STARTED =
      "IoTDB Internal Reporter already start";
  public static final String INTERNAL_REPORTER_START = "IoTDBInternalReporter start!";
  public static final String INTERNAL_REPORTER_STOP = "IoTDBInternalReporter stop!";
  public static final String FAILED_UPDATE_METRIC_VALUE =
      "Failed to update the value of metric with status {}";
  public static final String FAILED_AUTO_CREATE_TIMESERIES =
      "Failed to auto create timeseries for {} with status {}";

  // ---------------------------------------------------------------------------
  // service – ExternalService
  // ---------------------------------------------------------------------------
  public static final String FAILED_MAKE_EXTERNAL_SERVICE_DIR =
      "Failed to make external service dir";
  public static final String EXTERNAL_SERVICE_LIB_ROOT = "External Service lib root: {}";
  public static final String FAILED_GET_OPEN_FILE_NUMBER =
      "Failed to get open file number, because ";
  public static final String UNEXPECTED_ERROR_GETTING_TSFILE_NAME =
      "Unexpected error occurred when getting tsfile name";

  // ---------------------------------------------------------------------------
  // service – metrics
  // ---------------------------------------------------------------------------
  public static final String DATANODE_PORT_CHECK_SUCCESSFUL = "DataNode port check successful.";

  // ---------------------------------------------------------------------------
  // tools – WalChecker
  // ---------------------------------------------------------------------------
  public static final String CHECKING_FOLDER = "Checking folder: {}";
  public static final String NO_SUB_DIRECTORIES =
      "No sub-directories under the given directory, check ends";
  public static final String CHECKING_DIRECTORY = "Checking the No.{} directory {}";
  public static final String WAL_FILE_NOT_EXIST = "Wal file doesn't exist, skipping";
  public static final String WAL_CHECK_FAILED = "{} fails the check because";
  public static final String CHECK_FINISHED_NO_DAMAGED =
      "Check finished. There is no damaged file";
  public static final String FAILED_FILES_FOUND =
      "There are {} failed files. They are {}";
  public static final String NO_ENOUGH_ARGS =
      "No enough args: require the walRootDirectory";

  // ---------------------------------------------------------------------------
  // tools – TsFileSketchTool
  // ---------------------------------------------------------------------------
  public static final String FAIL_INIT_SKETCH_TOOL = "Fail to init TsFileSketchTool, {}";
  public static final String FAIL_PARSE_TSFILE_METADATA = "Fail to parse TsFileMetadata, {}";
  public static final String FAIL_PRINT_FILE_INFO = "Fail to printFileInfo, {}";
  public static final String FAIL_PARSE_CHUNK = "Fail to parse chunk, {}";
  public static final String FAIL_PRINT_TIMESERIES_INDEX = "Fail to printTimeseriesIndex, {}";

  // ---------------------------------------------------------------------------
  // tools – TsFileSplitTool
  // ---------------------------------------------------------------------------
  public static final String SPLITTING_TSFILE = "Splitting TsFile {} ...";
  public static final String UNSUPPORTED_SPLIT_WITH_MODIFICATION =
      "Unsupported to split TsFile with modification currently.";
  public static final String UNSUPPORTED_SPLIT_WITH_ALIGNED =
      "Unsupported to split TsFile with aligned timeseries currently.";

  // ---------------------------------------------------------------------------
  // tools – TsFileSplitByPartitionTool
  // ---------------------------------------------------------------------------
  public static final String DELETE_UNCOMPLETED_FILE = "delete uncomplated file {}";
  public static final String CREATE_TSFILE_FAILED_EXISTS =
      "Create new TsFile {} failed because it exists";
  public static final String CREATE_TSFILE_FAILED = "Create new TsFile {} failed ";
  public static final String INCORRECT_MAGIC_STRING =
      "the file's MAGIC STRING is incorrect, file path: {}";
  public static final String INCORRECT_VERSION_NUMBER =
      "the file's Version Number is incorrect, file path: {}";
  public static final String FILE_NOT_CLOSED_CORRECTLY =
      "the file is not closed correctly, file path: {}";

  // ---------------------------------------------------------------------------
  // tools – TsFileSelfCheckTool
  // ---------------------------------------------------------------------------
  public static final String ERROR_GETTING_TIMESERIES_METADATA =
      "Error occurred while getting all TimeseriesMetadata with offset in TsFile.";
  public static final String FILE_PATH = "file path: {}";

  // ---------------------------------------------------------------------------
  // tools – TsFileValidationTool
  // ---------------------------------------------------------------------------
  public static final String NOT_DIRECTORY_OR_NOT_EXIST =
      "{} is not a directory or does not exist, skip it.";

  // ---------------------------------------------------------------------------
  // tools – TsFileValidationScan / TsFileStatisticScan
  // ---------------------------------------------------------------------------
  public static final String MEET_ERRORS_READING_FILE =
      "Meet errors in reading file {} , skip it.";
  public static final String MEET_ERROR = "meet error.";

  // ---------------------------------------------------------------------------
  // tools – MLogParser / PBTreeFileSketchTool
  // ---------------------------------------------------------------------------
  public static final String TOO_FEW_PARAMS =
      "Too few params input, please check the following hint.";
  public static final String PARSE_ERROR = "Parse error: {}";
  public static final String ENCOUNTER_ERROR = "Encounter an error, because: {} ";
  public static final String USE_HELP = "Use -help for more information";

  // ---------------------------------------------------------------------------
  // tools – SchemaRegionSnapshotParser
  // ---------------------------------------------------------------------------
  public static final String IOEXCEPTION_GET_FOLDER =
      "ioexception when get {}'s folder";

  // ---------------------------------------------------------------------------
  // tools – SRStatementGenerator
  // ---------------------------------------------------------------------------
  public static final String ERROR_PARSER_TAG_ATTRIBUTES =
      "Error when parser tag and attributes files";
  public static final String MEASUREMENT_ATTRIBUTES_NO_SNAPSHOT =
      "Measurement has set attributes or tags, but not find snapshot files";

  // ---------------------------------------------------------------------------
  // tools – TsFileAndModSettleTool
  // ---------------------------------------------------------------------------
  public static final String CANNOT_FIND_TSFILE = "Cannot find TsFile : {}";
  public static final String NOT_DIRECTORY_PATH = "It's not a directory path : {}";
  public static final String CANNOT_FIND_DIRECTORY = "Cannot find Directory : {}";
  public static final String START_SETTLING_TSFILE =
      "Start settling for tsFile : {}";
  public static final String FINISH_SETTLING_ALL =
      "Finish settling all tsfiles Successfully!";
  public static final String FAIL_SERIALIZE_TSFILE_RESOURCE =
      "fail to serialize new tsfile resource.";
  public static final String FAILED_DELETE_SETTLE_LOG =
      "failed to delete settle log, log path:{}";

  // ---------------------------------------------------------------------------
  // tools – TsFileSettleByCompactionTool
  // ---------------------------------------------------------------------------
  public static final String PARSE_COMMAND_LINE_FAILED =
      "Parse command line args failed: {}";
  public static final String ADD_SETTLE_COMPACTION_TASK_SUCCESS =
      "Add Settle Compaction Task Successfully";
  public static final String ADD_SETTLE_COMPACTION_TASK_FAILED =
      "Add settle compaction task failed with status code: {}";

  // ---------------------------------------------------------------------------
  // tools – TsFileResourcePipeStatisticsSetTool
  // ---------------------------------------------------------------------------
  public static final String UNKNOWN_ARGUMENT = "Unknown argument: {}";
  public static final String NO_DATA_DIRS_PROVIDED =
      "No data directories provided. Please specify with --dirs <dir1> <dir2> ...";
  public static final String VALIDATION_REPAIR_COMPLETED =
      "Validation and repair completed. Statistics:";
  public static final String SEPARATOR_LINE = "------------------------------------------------------";
  public static final String IS_GENERATED_BY_PIPE_MARK = "isGeneratedByPipe mark: {}";
  public static final String RESET_PROGRESS_INDEX = "resetProgressIndex: {}";
  public static final String DATA_DIRECTORIES = "Data directories: ";
  public static final String INDENT_PATH = "  {}";
  public static final String ERROR_VALIDATING_REPAIRING_RESOURCE = "Error validating or repairing resource {}: {}";
  public static final String ERROR_LOADING_RESOURCES_FROM_PARTITION = "Error loading resources from partition {}: {}";
  public static final String TIME_PARTITION_PROCESS_COMPLETED = "TimePartition {} has {} total resources, {} to set isGeneratedByPipe resources, {} to reset progressIndex resources, {} changed resources. Process completed.";
  public static final String SKIPPED_RESOURCE_FILE_NOT_EXIST = "{} is skipped because resource file is not exist.";
  public static final String REPAIRING_TSFILE_RESOURCE = "Repairing TsFileResource: {}, isGeneratedByPipe mark: {}, actual mark: {}";
  public static final String RESETTING_PROGRESS_INDEX_TO_MINIMUM = "Resetting TsFileResource:{} 's progressIndex to minimum, original progressIndex: {}";
  public static final String MARKED_TSFILE_RESOURCE_AS = "Marked TsFileResource as {} in resource: {}";
  public static final String RESET_PROGRESS_INDEX_TO_MINIMUM = "Reset TsFileResource:{} 's progressIndex to minimum.";
  public static final String FAILED_TO_REPAIR_TSFILE_RESOURCE = "ERROR: Failed to repair TsFileResource: {}";
  public static final String TOTAL_TIME_TAKEN = "Total time taken: {} ms, total TsFile resources: {}, set isGeneratedByPipe resources: {}, reset progressIndex resources: {}, changed resources: {}";

  // ---------------------------------------------------------------------------
  // tools – DelayAnalyzer
  // ---------------------------------------------------------------------------
  public static final String DELAY_ANALYZER_RESET = "[DelayAnalyzer] DelayAnalyzer has been reset";

  // ---------------------------------------------------------------------------
  // utils – DataNodeObjectFileService
  // ---------------------------------------------------------------------------
  public static final String FAILED_REMOVE_OBJECT_FILE =
      "Failed to remove object file {}";
  public static final String FAILED_REMOVE_EMPTY_OBJECT_DIR =
      "Failed to remove empty object dir {}";
  public static final String REMOVE_OBJECT_FILE =
      "Remove object file {}, size is {}(byte)";

  // ---------------------------------------------------------------------------
  // utils – OpenFileNumUtil
  // ---------------------------------------------------------------------------
  public static final String CANNOT_GET_PID =
      "Cannot get PID of IoTDB process because ";
  public static final String UNSUPPORTED_OS_GET_PID =
      "Unsupported OS {} for OpenFileNumUtil to get the PID of IoTDB.";
  public static final String CANNOT_GET_OPEN_FILE_NUMBER =
      "Cannot get open file number of IoTDB process because ";

  // ---------------------------------------------------------------------------
  // utils – MemUtils
  // ---------------------------------------------------------------------------
  public static final String UNSUPPORTED_DATA_POINT_TYPE = "Unsupported data point type";

  // ---------------------------------------------------------------------------
  // utils – ErrorHandlingUtils
  // ---------------------------------------------------------------------------
  public static final String ERROR_OPERATION_LOG =
      "Status code: {}, operation: {} failed";

  // ---------------------------------------------------------------------------
  // utils – CommonUtils
  // ---------------------------------------------------------------------------
  public static final String INPUT_FLOAT_INFINITY = "The input float value is Infinity";
  public static final String INPUT_DOUBLE_INFINITY = "The input double value is Infinity";
  public static final String BOOLEAN_PARSE_ERROR =
      "The BOOLEAN should be true/TRUE, false/FALSE or 0/1";
  public static final String EXCEPTION_DATA_TYPE_IS_NOT_CONSISTENT_INPUT_ARG_REGISTERED_ARG_0EF32FD3 =
      "data type is not consistent, input %s, registered %s";
  public static final String EXCEPTION_DATA_TYPE_IS_NOT_CONSISTENT_INPUT_ARG_REGISTERED_ARG_BECAUSE_ARG_C8637858 =
      "data type is not consistent, input %s, registered %s because %s";
  public static final String UNSUPPORTED_DATA_TYPE_FMT =
      "Unsupported data type:%s";
  public static final String UNSUPPORTED_DATA_TYPE = "Unsupported data type: ";
  public static final String AGGREGATE_FUNCTION_NAME_NULL =
      "AggregateFunction Name must not be null";
  public static final String INVALID_AGGREGATION_FUNCTION =
      "Invalid Aggregation function: ";
  public static final String INVALID_AGGREGATION_FUNCTION_FMT =
      "Invalid Aggregation function: %s";
  public static final String SCALAR_FUNCTION_NAME_NULL =
      "ScalarFunction Name must not be null.";
  public static final String DELETE_CURSOR_SIZE_ERROR =
      "deleteCursor should be an array whose size is 1";

  // ---------------------------------------------------------------------------
  // utils – ThreadUtils
  // ---------------------------------------------------------------------------
  public static final String WAITING_TERMINATED_TIMEOUT =
      "Waiting {} to be terminated is timeout";
  public static final String POOL_NOT_EXIT_AFTER_TIMEOUT =
      "{} still doesn't exit after 60s";

  // ---------------------------------------------------------------------------
  // utils – WindowEvaluationTaskPoolManager
  // ---------------------------------------------------------------------------
  public static final String WINDOW_EVAL_POOL_INIT =
      "WindowEvaluationTaskPoolManager is initializing, thread number: {}";

  // ---------------------------------------------------------------------------
  // utils – LogWriter
  // ---------------------------------------------------------------------------
  public static final String INTERRUPTED_NO_WRITE =
      "someone interrupt current thread, so no need to do write for io safety";

  // ---------------------------------------------------------------------------
  // conf – IoTDBStartCheck
  // ---------------------------------------------------------------------------
  public static final String STARTING_IOTDB = "Starting IoTDB {}";
  public static final String CANNOT_CREATE_SCHEMA_DIR = "Can not create schema dir: {}";
  public static final String SCHEMA_DIR_CREATED = " {} dir has been created.";
  public static final String UNEXPECTED_CONSENSUS_GROUP_TYPE =
      "Unexpected consensus group type";
  public static final String ENCRYPT_MAGIC_STRING_NOT_MATCHED =
      "encrypt_magic_string is not matched";

  // ---------------------------------------------------------------------------
  // conf – IoTDBDescriptor
  // ---------------------------------------------------------------------------
  public static final String FAILED_UPDATE_CONFIG_FILE = "Failed to update config file";
  public static final String WILL_RELOAD_PROPERTIES = "Will reload properties from {} ";
  public static final String GET_URL_FAILED = "get url failed";
  public static final String START_READ_CONFIG_FILE = "Start to read config file {}";
  public static final String FAIL_FIND_CONFIG_FILE =
      "Fail to find config file {}, reject DataNode startup.";
  public static final String CANNOT_LOAD_CONFIG_FILE =
      "Cannot load config file, reject DataNode startup.";
  public static final String INCORRECT_FORMAT_CONFIG_FILE =
      "Incorrect format in config file, reject DataNode startup.";
  public static final String COULD_NOT_LOAD_CONFIG =
      "Couldn't load the configuration from any of the known sources.";
  public static final String START_RELOAD_CONFIG_FILE = "Start to reload config file {}";
  public static final String FAIL_RELOAD_CONFIG_FILE = "Fail to reload config file {}";
  public static final String RELOAD_METRIC_SERVICE = "Reload metric service in level {}";
  public static final String PAGE_SIZE_GREATER_THAN_GROUP_SIZE =
      "page_size is greater than group size, will set it as the same with group size";
  public static final String MQTT_HOST_NOT_CONFIGURED =
      "MQTT host is not configured, will use dn_rpc_address.";
  public static final String FAILED_PARSE_TRUSTED_URI =
      "Failed to parse trusted_uri_pattern {}";
  public static final String FAILED_GET_FILE_SIZE = "Failed to get file size of {}, because";
  public static final String SET_DELAY_ANALYZER_WINDOW_SIZE =
      "[DelayAnalyzer] Set delay_analyzer_window_size to {}";
  public static final String FAIL_RELOAD_CONFIGURATION_FMT =
      "Fail to reload configuration because %s";

  // ---------------------------------------------------------------------------
  // conf – IoTDBConfig
  // ---------------------------------------------------------------------------
  public static final String FAIL_GET_CANONICAL_PATH = "Fail to get canonical path of {}";
  public static final String NO_DATA_DIR_SET =
      "No data directory is set. loadTsFileDirs is kept as the default value.";
  public static final String FAILED_GET_FIELD = "Failed to get field {}";
  public static final String SKIP_FAILED_TABLE_SCHEMA_CHECK =
      "skipFailedTableSchemaCheck is set to {}.";
  public static final String DIR_REMOVED_FROM_DATA_DIRS =
      "%s is removed from data_dirs parameter, please add it back.";

  // ---------------------------------------------------------------------------
  // conf – DataNodeMemoryConfig
  // ---------------------------------------------------------------------------
  public static final String FAIL_RELOAD_MEMORY_CONFIG_FMT =
      "Fail to reload configuration because %s";

  // ---------------------------------------------------------------------------
  // conf – DataNodeStartupCheck
  // ---------------------------------------------------------------------------
  public static final String PORTS_HAVE_REPEAT =
      "ports used in datanode have repeat.";

  // ---------------------------------------------------------------------------
  // conf – REST service
  // ---------------------------------------------------------------------------
  public static final String REST_COULD_NOT_LOAD_CONFIG =
      "Couldn't load the REST Service configuration from any of the known sources.";
  public static final String REST_START_READ_CONFIG = "Start to read config file {}";
  public static final String REST_FAIL_FIND_CONFIG =
      "REST service fail to find config file {}";
  public static final String REST_CANNOT_LOAD_CONFIG =
      "REST service cannot load config file, use default configuration";
  public static final String REST_INCORRECT_FORMAT =
      "REST service Incorrect format in config file, use default configuration";

  // ---------------------------------------------------------------------------
  // subscription – SubscriptionBroker
  // ---------------------------------------------------------------------------
  public static final String SUBSCRIPTION_PREFETCHING_QUEUE_STATE =
      "Subscription: SubscriptionPrefetchingQueue state {}";
  public static final String SUBSCRIPTION_UNEXPECTED_EXCEPTION =
      "Subscription: unexpected exception (broken invariant) {}";

  // ---------------------------------------------------------------------------
  // subscription – SubscriptionReceiverV1
  // ---------------------------------------------------------------------------
  public static final String SUBSCRIPTION_UNKNOWN_REQUEST_TYPE =
      "Subscription: Unknown PipeSubscribeRequestType, response status = {}.";
  public static final String SUBSCRIPTION_CONSUMER_HEARTBEAT_SUCCESS =
      "Subscription: consumer {} heartbeat successfully";
  public static final String SUBSCRIPTION_CONSUMER_SUBSCRIBE_SUCCESS =
      "Subscription: consumer {} subscribe {} successfully";
  public static final String SUBSCRIPTION_CONSUMER_CLOSE_SUCCESS =
      "Subscription: consumer {} close successfully";
  public static final String SUBSCRIPTION_EXCEPTION_HANDSHAKING =
      "Exception occurred when handshaking with request {}";
  public static final String SUBSCRIPTION_EXCEPTION_HEARTBEAT =
      "Exception occurred when heartbeat with request {}";
  public static final String SUBSCRIPTION_EXCEPTION_SUBSCRIBING =
      "Exception occurred when subscribing with request {}";
  public static final String SUBSCRIPTION_EXCEPTION_UNSUBSCRIBING =
      "Exception occurred when unsubscribing with request {}";
  public static final String SUBSCRIPTION_EXCEPTION_POLLING =
      "Exception occurred when polling with request {}";
  public static final String SUBSCRIPTION_EXCEPTION_COMMITTING =
      "Exception occurred when committing with request {}";
  public static final String SUBSCRIPTION_EXCEPTION_CLOSING =
      "Exception occurred when closing with request {}";
  public static final String SUBSCRIPTION_EXCEPTION_CREATING_CONSUMER =
      "Exception occurred when creating consumer {} in config node";
  public static final String SUBSCRIPTION_EXCEPTION_CLOSING_CONSUMER =
      "Exception occurred when closing consumer {} in config node";

  // ---------------------------------------------------------------------------
  // subscription – SubscriptionBrokerAgent
  // ---------------------------------------------------------------------------
  public static final String SUBSCRIPTION_CREATE_BROKER =
      "Subscription: create broker bound to consumer group [{}]";
  public static final String SUBSCRIPTION_DROP_BROKER =
      "Subscription: drop broker bound to consumer group [{}]";
  public static final String SUBSCRIPTION_BROKER_NOT_EXIST_FMT =
      "Subscription: broker bound to consumer group [%s] does not exist";
  public static final String SUBSCRIPTION_PIPE_BROKER_NOT_EMPTY =
      "Subscription: pipe broker bound to consumer group [{}] is not empty when dropping";
  public static final String SUBSCRIPTION_CONSENSUS_BROKER_NOT_EMPTY =
      "Subscription: consensus broker bound to consumer group [{}] is not empty when dropping";
  public static final String SUBSCRIPTION_DROP_CONSENSUS_BROKER =
      "Subscription: drop consensus broker bound to consumer group [{}]";
  public static final String SUBSCRIPTION_CREATE_PIPE_BROKER_FOR_BINDING =
      "Subscription: pipe broker bound to consumer group [{}] does not exist, create new for binding prefetching queue";
  public static final String SUBSCRIPTION_CREATE_CONSENSUS_BROKER_FOR_BINDING =
      "Subscription: consensus broker bound to consumer group [{}] does not exist, create new for binding consensus prefetching queue";
  public static final String SUBSCRIPTION_CONSENSUS_UNEXPECTED_IN_FLIGHT_RESPONSE_FMT =
      "ConsensusPrefetchingQueue %s: unexpected in-flight response for consumer %s, commit context %s, offset %s";
  public static final String SUBSCRIPTION_COLUMN_FILTER_SCHEMA_NOT_AVAILABLE =
      "Subscription: postpone refreshing column-filter matcher for topic [{}] because its table schema is not available locally";
  public static final String SUBSCRIPTION_REFRESH_COLUMN_FILTER_FAILED =
      "Subscription: failed to refresh column-filter matcher for topic [{}], use empty matcher to fail closed";
  public static final String SUBSCRIPTION_REFRESH_COLUMN_FILTER_SUCCESS =
      "Subscription: refreshed column-filter matcher for topic [{}]";
  public static final String SUBSCRIPTION_LAZY_REFRESH_COLUMN_FILTER_FAILED =
      "Subscription: failed to lazily refresh column-filter matcher for topic [{}]";
  public static final String SUBSCRIPTION_DROP_COLUMN_FILTER =
      "Subscription: dropped column-filter matcher for topic [{}]";
  public static final String
      LOG_SUBSCRIPTION_FAILED_TO_REFRESH_TAG_FILTER_MATCHER_FOR_TOPIC_ARG_USE_EMPTY_MATCHER_TO_FAIL_CLOSED_3CB76D70 =
          "Subscription: failed to refresh tag-filter matcher for topic [{}], use empty matcher to fail closed";
  public static final String
      LOG_SUBSCRIPTION_REFRESHED_TAG_FILTER_MATCHER_FOR_TOPIC_ARG_71598849 =
          "Subscription: refreshed tag-filter matcher for topic [{}]";
  public static final String LOG_SUBSCRIPTION_DROPPED_TAG_FILTER_MATCHER_FOR_TOPIC_ARG_9EA52458 =
      "Subscription: dropped tag-filter matcher for topic [{}]";
  public static final String SUBSCRIPTION_UNSUPPORTED_CONSENSUS_PROGRESS_FILE_VERSION_FMT =
      "Unsupported consensus subscription progress file version %s";

  // ---------------------------------------------------------------------------
  // subscription – SubscriptionConsumerAgent
  // ---------------------------------------------------------------------------
  public static final String EXCEPTION_DROPPING_CONSUMER_GROUP =
      "Exception occurred when dropping consumer group {}";

  // ---------------------------------------------------------------------------
  // subscription – SubscriptionTopicAgent
  // ---------------------------------------------------------------------------
  public static final String EXCEPTION_DROPPING_TOPIC =
      "Exception occurred when dropping topic {}";

  // ---------------------------------------------------------------------------
  // subscription – SubscriptionEvent
  // ---------------------------------------------------------------------------
  public static final String EVENT_NACKED_TIMES = "{} has been nacked {} times";

  // ---------------------------------------------------------------------------
  // subscription – SubscriptionPollResponseCache
  // ---------------------------------------------------------------------------
  public static final String NULL_RESPONSE_INVALIDATING =
      "null response when invalidating, skip it";

  // ---------------------------------------------------------------------------
  // subscription – SubscriptionEventTsFileResponse
  // ---------------------------------------------------------------------------
  public static final String UNEXPECTED_RESPONSE_TYPE = "unexpected response type: {}";
  public static final String UNEXPECTED_MESSAGE_TYPE = "unexpected message type: {}";
  public static final String UNEXPECTED_RESPONSE_TYPE_FMT = "unexpected response type: %s";

  // ---------------------------------------------------------------------------
  // subscription – SubscriptionPipeEventBatches
  // ---------------------------------------------------------------------------
  public static final String EXCEPTION_SEALING_EVENTS =
      "Exception occurred when sealing events from batch {}";
  public static final String EXCEPTION_CONSTRUCT_NEW_BATCH =
      "Exception occurred when construct new batch";
  public static final String EXCEPTION_FAILED_TO_SEAL_SUBSCRIPTION_EVENT_BATCH_1FB7E92C =
      "Failed to seal subscription event batch";

  // ---------------------------------------------------------------------------
  // subscription – SubscriptionPrefetchingQueue
  // ---------------------------------------------------------------------------
  public static final String EXCEPTION_EXECUTE_RECEIVER_SUBTASK =
      "Exception {} occurred when {} execute receiver subtask";
  public static final String EXCEPTION_CONSTRUCT_TABLET_ITERATOR =
      "Exception {} occurred when {} construct ToTabletIterator";
  public static final String EXCEPTION_EMIT_EVENTS_BEFORE_COMMIT_TERMINATE_EVENT =
      "Subscription: SubscriptionPrefetchingQueue {} failed to emit remaining events before "
          + "committing PipeTerminateEvent {}";
  public static final String COMMIT_TERMINATE_EVENT =
      "Subscription: SubscriptionPrefetchingQueue {} commit PipeTerminateEvent {}";

  // ---------------------------------------------------------------------------
  // consensus – BaseStateMachine
  // ---------------------------------------------------------------------------
  public static final String UNEXPECTED_CONSENSUS_REQUEST =
      "Unexpected IConsensusRequest : {}";
  public static final String UNEXPECTED_CONSENSUS_REQUEST_EXCEPTION =
      "Unexpected IConsensusRequest!";

  // ---------------------------------------------------------------------------
  // consensus – SchemaExecutionVisitor
  // ---------------------------------------------------------------------------
  public static final String IO_ERROR = "{}: IO error: ";
  public static final String OPENED_PIPE_LISTENING_QUEUE =
      "Opened pipe listening queue on schema region {}";
  public static final String CLOSED_PIPE_LISTENING_QUEUE =
      "Closed pipe listening queue on schema region {}";

  // ---------------------------------------------------------------------------
  // consensus – SchemaRegionStateMachine
  // ---------------------------------------------------------------------------
  public static final String FAIL_LOAD_SNAPSHOT = "Fail to load snapshot from {}";

  // ---------------------------------------------------------------------------
  // consensus – DataExecutionVisitor
  // ---------------------------------------------------------------------------
  public static final String ERROR_EXECUTING_PLAN_NODE =
      "Error in executing plan node: {}";
  public static final String ERROR_EXECUTING_PLAN_NODE_CAUSED =
      "Error in executing plan node: {}, caused by {}";
  public static final String REJECT_EXECUTING_PLAN_NODE =
      "Reject in executing plan node: {}, caused by {}";
  public static final String BATCH_FAILURE_INSERT_ROWS =
      "Batch failure in executing a InsertRowsNode.";
  public static final String BATCH_FAILURE_INSERT_MULTI_TABLETS =
      "Batch failure in executing a InsertMultiTabletsNode.";
  public static final String BATCH_FAILURE_INSERT_ROWS_ONE_DEVICE =
      "Batch failure in executing a InsertRowsOfOneDeviceNode.";

  // ---------------------------------------------------------------------------
  // consensus – DataRegionStateMachine
  // ---------------------------------------------------------------------------
  public static final String EXCEPTION_REPLACING_DATA_REGION =
      "Exception occurs when replacing data region in storage engine.";
  public static final String UNEXPECTED_PLAN_NODE_TYPE =
      "Unexpected PlanNode type {}, which is not SearchNode";
  public static final String TABLE_NOT_EXISTS_OR_LOST =
      "table is not exists or lost, result code is {}";
  public static final String GET_FRAGMENT_INSTANCE_FAILED = "Get fragment instance failed";
  public static final String CANNOT_GET_CANONICAL_FILE =
      "{}: cannot get the canonical file of {} due to {}";

  // ---------------------------------------------------------------------------
  // auth – LoginLockManager
  // ---------------------------------------------------------------------------
  public static final String IP_LOGIN_ATTEMPTS_DISABLED =
      "IP-level login attempts disabled (set to {})";
  public static final String USER_LOGIN_ATTEMPTS_DISABLED =
      "User-level login attempts disabled (set to {})";
  public static final String IP_LOCKED = "IP '{}' locked for user ID '{}'";
  public static final String USER_UNLOCKED_MANUAL = "User ID '{}' unlocked (manual)";
  public static final String IP_UNLOCKED_MANUAL =
      "IP '{}' for user ID '{}' unlocked (manual)";
  public static final String USER_UNLOCKED_EXPIRED = "User ID '{}' unlocked (expired)";
  public static final String IP_UNLOCKED_EXPIRED =
      "IP '{}' for user ID '{}' unlocked (expired)";
  public static final String IP_LOCKED_MULTIPLE_USERS =
      "IP '{}' locked by {} different users → potential attack";
  public static final String USER_MULTIPLE_IP_LOCKS =
      "User ID '{}' has {} IP locks → potential attack";
  public static final String FAILED_CHECK_IP_UP =
      "Failed to check if IP address={} is up";

  // ---------------------------------------------------------------------------
  // auth – ClusterAuthorityFetcher
  // ---------------------------------------------------------------------------
  public static final String CACHE_USER_PATH_PRIVILEGES_ERROR =
      "cache user's path privileges error";
  public static final String CACHE_ROLE_PATH_PRIVILEGES_ERROR =
      "cache role's path privileges error";

  // ---------------------------------------------------------------------------
  // trigger – TriggerExecutor
  // ---------------------------------------------------------------------------
  public static final String TRIGGER_FIRE_ERROR =
      "Error occurred when firing trigger, trigger: {}, cause: {}";

  // ---------------------------------------------------------------------------
  // trigger – TriggerInformationUpdater
  // ---------------------------------------------------------------------------
  public static final String TRIGGER_INFO_UPDATER_STARTED =
      "Stateful-Trigger-Information-Updater is successfully started.";
  public static final String TRIGGER_INFO_UPDATER_STOPPED =
      "Stateful-Trigger-Information-Updater is successfully stopped.";
  public static final String ERROR_UPDATING_TRIGGER_INFO =
      "Meet error when updating trigger information:";

  // ---------------------------------------------------------------------------
  // trigger – TriggerFireVisitor
  // ---------------------------------------------------------------------------
  public static final String TRIGGER_INTERRUPTED_SLEEP =
      "{} interrupted when sleep";

  // ---------------------------------------------------------------------------
  // trigger – TriggerClassLoaderManager / TriggerClassLoader
  // ---------------------------------------------------------------------------
  public static final String TRIGGER_LIB_ROOT = "Trigger lib root: {}";

  // ---------------------------------------------------------------------------
  // trigger – TriggerManagementService
  // ---------------------------------------------------------------------------
  public static final String ERROR_READING_MD5 =
      "Error occurred when trying to read md5 of {}";

  // ---------------------------------------------------------------------------
  // partition – DataPartitionTableGenerator
  // ---------------------------------------------------------------------------
  public static final String TASK_ALREADY_STARTED =
      "Task is already started or completed";

  public static final String FROM_CONFIG_NODE = "' from config node.'";
  public static final String IS_NOT_SUPPORTED = "' is not supported'";
  public static final String CANNOT_SSL_HANDSHAKE_WITH_CN_LEADER = "Cannot SSL Handshake with ConfigNode-leader.";
  public static final String CANNOT_CONNECT_TO_CN_LEADER = "Cannot connect to ConfigNode-leader.";
  public static final String CAPACITY_LARGER_THAN_INITIAL_PERMITS = "Capacity should be larger than initial permits.";
  public static final String CURRENT_TV_LIST_NOT_SORTED = "Current TVList is not sorted";
  public static final String DN_CLIENT_NOT_SUPPORT_ADD_CONSENSUS_GROUP = "DataNode to ConfigNode client doesn't support addConsensusGroup.";
  public static final String DN_CLIENT_NOT_SUPPORT_GET_HEARTBEAT = "DataNode to ConfigNode client doesn't support getConfigNodeHeartBeat.";
  public static final String DN_CLIENT_NOT_SUPPORT_NOTIFY_REGISTER = "DataNode to ConfigNode client doesn't support notifyRegisterSuccess.";
  public static final String DN_CLIENT_NOT_SUPPORT_REGISTER_CN = "DataNode to ConfigNode client doesn't support registerConfigNode.";
  public static final String DN_CLIENT_NOT_SUPPORT_REMOVE_CONSENSUS_GROUP = "DataNode to ConfigNode client doesn't support removeConsensusGroup.";
  public static final String DN_CLIENT_NOT_SUPPORT_REPORT_SHUTDOWN = "DataNode to ConfigNode client doesn't support reportConfigNodeShutdown.";
  public static final String DN_CLIENT_NOT_SUPPORT_SET_STATUS = "DataNode to ConfigNode client doesn't support setDataNodeStatus.";
  public static final String DN_CLIENT_NOT_SUPPORT_STOP_AND_CLEAR = "DataNode to ConfigNode client doesn't support stopAndClearConfigNode.";
  public static final String ERROR_OCCURRED_DURING_CREATING_DIR = "Error occurred during creating directory ";
  public static final String EXPECTING_NON_EMPTY_STRING_FOR = "Expecting a non-empty string for ";
  public static final String FAILED_TO_CONSTRUCT_PIPE_SINK = "Failed to construct PipeSink, because of ";
  public static final String FAILED_TO_GET_UDF_JAR = "Failed to get UDF jar from config node.";
  public static final String FAILED_TO_GET_CONSUMER_GROUP_META = "Failed to get consumer group meta from config node.";
  public static final String FAILED_TO_GET_TOPIC_META = "Failed to get topic meta from config node.";
  public static final String FAILED_TO_GET_TRIGGER_JAR = "Failed to get trigger jar from config node.";
  public static final String FETCH_SCHEMA_FAILED = "Fetch Schema failed. ";
  public static final String INDEX_BELOW_START_POSITION = "Index below startPosition: ";
  public static final String INDEX_EXCEEDS_END_POSITION = "Index exceeds endPosition: ";
  public static final String INDEX_OUT_OF_BOUND_ERROR = "Index out of bound error!";
  public static final String INVALID_PUSH_MULTI_PIPE_META_REQ = "Invalid TPushMultiPipeMetaReq";
  public static final String INVALID_PUSH_MULTI_TOPIC_META_REQ = "Invalid TPushMultiTopicMetaReq";
  public static final String INVALID_PUSH_SINGLE_PIPE_META_REQ = "Invalid TPushSinglePipeMetaReq";
  public static final String INVALID_PARAM = "Invalid param";
  public static final String INVALID_PARAMETERS_CHECK_USER_GUIDE = "Invalid parameters. Please check the user guide.";
  public static final String AGGREGATE_MIN_MAX_VALUE_ONLY_SUPPORT_ALLOWED_TYPES =
      "Aggregate functions [MIN_VALUE, MAX_VALUE] only support data types [INT32, INT64, FLOAT, DOUBLE, STRING, DATE, TIMESTAMP]";
  public static final String AGGREGATE_AVG_SUM_STDDEV_ONLY_SUPPORT_NUMERIC_TYPES =
      "Aggregate functions [AVG, SUM, EXTREME, STDDEV, STDDEV_POP, STDDEV_SAMP, VARIANCE, VAR_POP, VAR_SAMP] only support numeric data types [INT32, INT64, FLOAT, DOUBLE]";
  public static final String AGGREGATE_SKEWNESS_KURTOSIS_ONLY_SUPPORT_NUMERIC_TYPES =
      "Aggregate functions [SKEWNESS, KURTOSIS] only support numeric data types [INT32, INT64, FLOAT, DOUBLE, TIMESTAMP]";
  public static final String AGGREGATE_FUNCTION_INPUT_SERIES_ONLY_SUPPORTS_BOOLEAN =
      "Input series of Aggregation function [%s] only supports data type [BOOLEAN]";
  public static final String AGGREGATE_CORR_COVAR_REGR_ONLY_SUPPORT_NUMERIC_TYPES =
      "Aggregate functions [CORR, COVAR_POP, COVAR_SAMP, REGR_SLOPE, REGR_INTERCEPT] only support numeric data types [INT32, INT64, FLOAT, DOUBLE, TIMESTAMP]";
  public static final String CHECK_AGGREGATION_KEEP_CONDITION =
      "Please check input keep condition of Aggregation function [%s]";
  public static final String AGGREGATION_KEEP_CONDITION_REQUIREMENT =
      "Keep condition of Aggregation function [%s] need to be constant or compare expression constructed by keep and a long number";
  public static final String DATABASE_NAME_IS_TREE_MODEL_DATABASE =
      "The database name %s is a tree model database, which is not allowed to set in the client session.";
  public static final String INVALID_REQUEST = "Invalid request ";
  public static final String PREPARED_STMT_NOT_SUPPORTED_FOR_TREE = "PreparedStatement is not supported for Tree model";
  public static final String FILE_LENGTH_LARGER_THAN_MAX = "The file length is larger than max_object_file_size_in_bytes";
  public static final String UNKNOWN_CONSENSUS_GROUP_TYPE = "Unknown consensus group type: ";
  public static final String UNKNOWN_DATA_TYPE = "Unknown data type: ";
  public static final String UNKNOWN_PARAMETER_TYPE = "Unknown parameter type: ";
  public static final String UNKNOWN_SQL_DIALECT = "Unknown sql_dialect: ";
  public static final String UNRECOGNIZED_MNODE_TYPE = "Unrecognized MNode type";
  public static final String UNRECOGNIZED_DATATYPE = "Unrecognized datatype: ";
  public static final String UNSUPPORTED_COLUMN_GENERATOR_TYPE = "Unsupported ColumnGeneratorType: ";
  public static final String UNSUPPORTED_TRIGGER_FIRE_RESULT_TYPE = "Unsupported TriggerFireResult Type";
  public static final String UTILITY_CLASS = "Utility class";
  public static final String APPEND_SIZE_MUST_BE_POSITIVE = "appendSize must be positive";
  public static final String BLOCKS_SHOULD_NEVER_BE_ZERO = "blocks should never be zero.";
  public static final String END_INDEX_MUST_BE_GE_START_INDEX = "endIndex must be >= startIndex";
  public static final String ERROR_CODE = "error code: ";
  public static final String NULL_RESPONSE_WHEN_SERIALIZING = "null response when serializing";
  public static final String OBJECT_STORAGE_NOT_SUPPORTED_YET = "object storage is not supported yet";
  public static final String REGISTERED_TASK_COUNT_LT_ZERO = "registeredTaskCount < 0";
  public static final String REGISTERED_TASK_COUNT_LE_ZERO = "registeredTaskCount <= 0";
  public static final String REQUEST_TYPE_NOT_SUPPORTED = "request type is not supported: ";
  public static final String UNEXPECTED_REQUEST_TYPE = "unexpected request type: %s";

  // --- DataNodeInternalRPCServiceImpl ---
  public static final String LOAD_COMMAND_REQUIRES_TIME_PARTITION_TO_PROGRESS_INDEX_MAP =
      "Load command requires time partition to progress index map";
  public static final String LOG_THE_LOAD_COMMAND_PROTOCOL_WAS_REMOVED_THE_REQUEST_OF_TASK_ARG_IS_REJECTED_76937A9C =
      "The LOAD command protocol was removed; the request of task {} is rejected.";
  public static final String MESSAGE_THE_LOAD_COMMAND_PROTOCOL_WAS_REMOVED_LOAD_TRAVELS_THROUGH_CONSENSUS_NOW_0165EE16 =
      "The LOAD command protocol was removed, LOAD travels through consensus now.";
  public static final String TOPOLOGY_PROBING_TIMED_OUT_AFTER_S_MS =
      "Topology probing timed out after %sms";
  public static final String NO_SUCH_QUERY = "No such query";
  public static final String CHANGE_REGION_LEADER_ERROR_REGION_TYPE =
      "[ChangeRegionLeader] Error Region type: ";
  public static final String SUBMIT_ADD_REGION_PEER_TASK_FAILED_REGION =
      "Submit addRegionPeer task failed, region: ";
  public static final String SUBMIT_REMOVE_REGION_PEER_TASK_FAILED_REGION =
      "Submit removeRegionPeer task failed, region: ";
  public static final String SUBMIT_DELETE_OLD_REGION_PEER_TASK_FAILED_REGION =
      "Submit deleteOldRegionPeer task failed, region: ";
  public static final String CREATE_NEW_REGION_PEER_SUCCEED_REGION_ID =
      "createNewRegionPeer succeed, regionId: ";
  public static final String DISABLE_DATANODE_SUCCEED = "disable datanode succeed";
  public static final String STOP_AND_CLEAR_DATA_NODE_SUCCEED = "Stop And Clear Data Node succeed";
  public static final String NO_DATA_PARTITION_TABLE_GENERATION_TASK_FOUND =
      "No DataPartitionTable generation task found";

  // --- DataNode ---
  public static final String SUCCESSFULLY_REGISTERED_ALL_UDFS_TAKES_MS =
      "successfully registered all the UDFs, which takes {} ms.";
  public static final String GET_TREE_UDF = "get tree udf: {}";
  public static final String GET_TABLE_UDF = "get table udf: {}";
  public static final String GET_TRIGGER = "get trigger: {}";
  // ---------------------------------------------------------------------------
  // Additional log messages
  // ---------------------------------------------------------------------------
  public static final String MISC_LOG_DELAYANALYZER_CALCULATED_SAFE_WATERMARK_CURRENTTIME_P_DELAY_74E1214C =
      "[DelayAnalyzer] Calculated safe watermark: {} (currentTime: {}, P{} delay: {}ms)";
  public static final String MISC_LOG_LOGIN_LOCK_MANAGER_INITIALIZED_WITH_IP_LEVEL_ATTEMPTS_USER_57AE7966 =
      "Login lock manager initialized with: IP-level attempts={}, User-level attempts={}, Lock "
          + "time={} minutes";
  public static final String MISC_LOG_USER_ID_LOCKED_DUE_TO_FAILED_ATTEMPTS_743CFB3A =
      "User ID '{}' locked due to {} failed attempts";
  public static final String MISC_LOG_USER_LEVEL_ATTEMPTS_AUTO_ENABLED_WITH_DEFAULT_1000_BECAUSE_FAB86B7D =
      "User-level attempts auto-enabled with default 1000 because IP-level is enabled (set to {})";
  public static final String MISC_LOG_INVALID_LOCK_TIME_VALUE_RESET_TO_DEFAULT_10_MINUTES_8DCE21EF =
      "Invalid lock time value ({}), reset to default (10 minutes)";
  public static final String MISC_LOG_SUCCESSFULLY_WAITED_FOR_PIPE_TO_FINISH_FBDF5157 =
      "Successfully waited for pipe {} to finish.";
  public static final String MISC_LOG_DATANODE_EXITS_JVM_MEMORY_USAGE_BE69D1F5 =
      "DataNode exits. Jvm memory usage: {}";
  public static final String MISC_LOG_FAILED_TO_REPORT_DATANODE_S_SHUTDOWN_TO_CONFIGNODE_THE_CLUSTER_E6727497 =
      "Failed to confirm the DataNode shutdown report with the ConfigNode leader.";
  public static final String MISC_LOG_SOMETHING_WRONG_HAPPENED_WHILE_CALLING_CONSENSUS_LAYER_S_8B8FBB16 =
      "Something wrong happened while calling consensus layer's triggerSnapshot API.";
  public static final String MISC_LOG_THE_ADDREGIONPEERTASK_HAS_ALREADY_BEEN_SUBMITTED_AND_WILL_4D398F73 =
      "{} The AddRegionPeerTask {} has already been submitted and will not be submitted again.";
  public static final String MISC_LOG_THE_REMOVEREGIONPEER_HAS_ALREADY_BEEN_SUBMITTED_AND_WILL_6754D9FB =
      "{} The RemoveRegionPeer {} has already been submitted and will not be submitted again.";
  public static final String MISC_LOG_THE_DELETEOLDREGIONPEERTASK_HAS_ALREADY_BEEN_SUBMITTED_AND_75815D37 =
      "{} The DeleteOldRegionPeerTask {} has already been submitted and will not be submitted "
          + "again.";
  public static final String MISC_LOG_RESET_PEER_LIST_FAIL_THIS_DATANODE_NOT_CONTAINS_PEER_OF_6539945C =
      "Reset peer list fail, this DataNode not contains peer of consensus group {}. Maybe caused "
          + "by create local peer failure.";
  public static final String MISC_LOG_SUBMIT_ADDREGIONPEERTASK_ERROR_FOR_REGION_4E999BA9 =
      "{}, Submit AddRegionPeerTask error for Region: {}";
  public static final String MISC_LOG_SUBMIT_REMOVEREGIONPEER_TASK_ERROR_FOR_REGION_200E7F68 =
      "{}, Submit RemoveRegionPeer task error for Region: {}";
  public static final String MISC_LOG_SUBMIT_DELETEOLDREGIONPEERTASK_ERROR_FOR_REGION_460C308A =
      "{}, Submit DeleteOldRegionPeerTask error for Region: {}";
  public static final String MISC_LOG_GET_TRIGGER_EXECUTOR_1727D243 = "get trigger executor: {}";
  public static final String MISC_LOG_SUCCESSFULLY_PULL_SYSTEM_CONFIGURATIONS_FROM_CONFIGNODE_C8E04BF8 =
      "Successfully pull system configurations from ConfigNode-leader, which takes {} ms";
  public static final String MISC_LOG_SUCCESSFULLY_REGISTER_TO_THE_CLUSTER_WHICH_TAKES_MS_ED479CA7 =
      "Successfully register to the cluster: {} , which takes {} ms.";
  public static final String MISC_LOG_RESTART_REQUEST_TO_CLUSTER_IS_ACCEPTED_WHICH_TAKES_MS_E8305E02 =
      "Restart request to cluster: {} is accepted, which takes {} ms.";
  public static final String MISC_LOG_SCHEMAREGION_CONSENSUS_START_SUCCESSFULLY_WHICH_TAKES_MS_3D1B8523 =
      "SchemaRegion consensus start successfully, which takes {} ms.";
  public static final String MISC_LOG_DATAREGION_CONSENSUS_START_SUCCESSFULLY_WHICH_TAKES_MS_2B2DB4CB =
      "DataRegion consensus start successfully, which takes {} ms.";
  public static final String MISC_LOG_IOTDB_DATANODE_IS_SETTING_UP_SOME_DATABASES_MAY_NOT_BE_READY_961523F0 =
      "IoTDB DataNode is setting up, some databases may not be ready now, please wait several "
          + "seconds...";
  public static final String MISC_LOG_SUCCESSFULLY_REGISTERED_ALL_THE_TRIGGERS_WHICH_TAKES_MS_246178BB =
      "successfully registered all the triggers, which takes {} ms.";
  public static final String MISC_LOG_PREPARE_EXTERNAL_SERVICE_RESOURCES_SUCCESSFULLY_WHICH_TAKES_00E62CB0 =
      "Prepare external-service resources successfully, which takes {} ms.";
  public static final String MISC_LOG_CANNOT_SEND_RESTART_REQUEST_TO_THE_CONFIGNODE_LEADER_BECAUSE_AB17D41A =
      "Cannot send restart request to the ConfigNode-leader, because: {}";
  public static final String MISC_LOG_CANNOT_PULL_SYSTEM_CONFIGURATIONS_FROM_CONFIGNODE_LEADER_FE630DAE =
      "Cannot pull system configurations from ConfigNode-leader after {} retries.";
  public static final String MISC_LOG_CANNOT_SEND_RESTART_DATANODE_REQUEST_TO_CONFIGNODE_LEADER_4F50C19F =
      "Cannot send restart DataNode request to ConfigNode-leader after {} retries.";
  public static final String MISC_LOG_TOTALLY_FIND_TSFILES_TO_BE_SETTLED_DB47A63C =
      "Totally find {} tsFiles to be settled.";
  public static final String MISC_LOG_SYSTEM_PROPERTIES_FILE_HAS_BEEN_MOVED_SUCCESSFULLY_4445A448 =
      "system.properties file has been moved successfully: {} -> {}";
  public static final String MISC_LOG_SYSTEMPROPERTIES_NORMALIZE_FROM_TO_FOR_COMPATIBILITY_BE1C725F =
      "[SystemProperties] Normalize {} from {} to {} for compatibility.";
  public static final String MISC_LOG_CANNOT_FIND_IOTDB_HOME_OR_IOTDB_CONF_ENVIRONMENT_VARIABLE_BE01B2FE =
      "Cannot find IOTDB_HOME or IOTDB_CONF environment variable when loading config file {}, use "
          + "default configuration";
  public static final String MISC_LOG_COULDN_T_LOAD_THE_CONFIGURATION_FROM_ANY_OF_THE_KNOWN_SOURCES_EE3ED103 =
      "Couldn't load the configuration {} from any of the known sources.";
  public static final String MISC_LOG_THE_PARAMETER_DN_MAX_CONNECTION_FOR_INTERNAL_SERVICE_IS_D2F24BEB =
      "The parameter dn_max_connection_for_internal_service is out of date. Please rename it to "
          + "dn_max_client_count_for_each_node_in_client_manager.";
  public static final String MISC_LOG_PARTITION_TABLE_RECOVER_WORKER_NUM_SHOULD_BE_GREATER_THAN_74A2512B =
      "partition_table_recover_worker_num should be greater than 0, but current value is {}, "
          + "ignore that and use the default value {}";
  public static final String MISC_LOG_PARTITION_TABLE_RECOVER_MAX_READ_MB_PER_SEC_SHOULD_42BCDFBC =
      "partition_table_recover_max_read_mb_per_sec should be greater than 0, but current "
          + "value is {}, ignore that and use the default value {}";
  public static final String MISC_LOG_THE_THROTTLE_THRESHOLD_PARAMS_IS_DEPRECATED_PLEASE_USE_AA0E8EC7 =
      "The throttle threshold params: {} is deprecated, please use {}";
  public static final String MISC_LOG_FAILED_TO_PARSE_QUERY_SAMPLE_THROUGHPUT_BYTES_PER_SEC_TO_00144244 =
      "Failed to parse query_sample_throughput_bytes_per_sec {} to integer";
  public static final String MISC_LOG_THE_PARAMETER_DN_TARGET_CONFIG_NODE_LIST_HAS_BEEN_ABANDONED_6C0DE50B =
      "The parameter dn_target_config_node_list has been abandoned, only the first ConfigNode "
          + "address will be used to join in the cluster. Please use dn_seed_config_node instead.";
  public static final String MISC_LOG_FAILED_TO_RELOAD_PROPERTIES_FROM_REJECT_DATANODE_STARTUP_74E66EEC =
      "Failed to reload properties from {}, reject DataNode startup.";
  public static final String MISC_LOG_CONFIGNODES_ARE_SET_IN_WRONG_FORMAT_PLEASE_SET_THEM_LIKE_18E97679 =
      "ConfigNodes are set in wrong format, please set them like 127.0.0.1:10710";
  public static final String MISC_LOG_INITIAL_ALLOCATEMEMORYFORWRITE_B90EC7D9 =
      "initial allocateMemoryForWrite = {}";
  public static final String MISC_LOG_INITIAL_ALLOCATEMEMORYFORREAD_07FB30F0 =
      "initial allocateMemoryForRead = {}";
  public static final String MISC_LOG_INITIAL_ALLOCATEMEMORYFORSCHEMA_965D4CE3 =
      "initial allocateMemoryForSchema = {}";
  public static final String MISC_LOG_INITIAL_ALLOCATEMEMORYFORCONSENSUS_18B40138 =
      "initial allocateMemoryForConsensus = {}";
  public static final String MISC_LOG_INITIAL_ALLOCATEMEMORYFORPIPE_616F9713 =
      "initial allocateMemoryForPipe = {}";
  public static final String MISC_LOG_ALLOCATEMEMORYFORSCHEMAREGION_3BE141E8 =
      "allocateMemoryForSchemaRegion = {}";
  public static final String MISC_LOG_ALLOCATEMEMORYFORSCHEMACACHE_61BFCE7D =
      "allocateMemoryForSchemaCache = {}";
  public static final String MISC_LOG_ALLOCATEMEMORYFORPARTITIONCACHE_809AA695 =
      "allocateMemoryForPartitionCache = {}";
  public static final String MISC_LOG_THE_PARAMETER_STORAGE_QUERY_SCHEMA_CONSENSUS_FREE_MEMORY_51C9A377 =
      "The parameter storage_query_schema_consensus_free_memory_proportion is deprecated since "
          + "v1.2.3, please use datanode_memory_proportion instead.";
  public static final String MISC_LOG_THE_SUM_OF_REJECT_PROPORTION_WAL_BUFFER_QUEUE_PROPORTION_185B1C49 =
      "The sum of reject_proportion, wal_buffer_queue_proportion and device_path_cache_proportion "
          + "is too large, use default values 0.8, 0.1 and 0.05.";
  public static final String MISC_LOG_THE_VALUE_OF_STORAGE_ENGINE_MEMORY_PROPORTION_IS_ILLEGAL_22CA9433 =
      "The value of storage_engine_memory_proportion is illegal, use default value 8:2 .";
  public static final String MISC_LOG_THE_VALUE_OF_WRITE_MEMORY_PROPORTION_IS_ILLEGAL_USE_DEFAULT_EE4FA112 =
      "The value of write_memory_proportion is illegal, use default value 19:1 .";
  public static final String MISC_LOG_SET_LOADTSFILESPILTPARTITIONMAXSIZE_FROM_TO_560BA8F7 =
      "Set loadTsFileSpiltPartitionMaxSize from {} to {}";
  public static final String MISC_LOG_LOADTSFILESTATEMENTSPLITTHRESHOLD_CHANGED_FROM_TO_1CB90529 =
      "loadTsFileStatementSplitThreshold changed from {} to {}";
  public static final String MISC_LOG_LOADTSFILESUBSTATEMENTBATCHSIZE_CHANGED_FROM_TO_D4EF3D07 =
      "loadTsFileSubStatementBatchSize changed from {} to {}";
  public static final String MISC_LOG_CANNOT_FIND_GIVEN_DIRECTORY_STRATEGY_USING_THE_DEFAULT_VALUE_7997B145 =
      "Cannot find given directory strategy {}, using the default value";
  public static final String MISC_LOG_CONFIG_PROPERTY_BOOLEAN_STRING_INFER_TYPE_CAN_ONLY_BE_BOOLEAN_2FA3AFC5 =
      "Config Property boolean_string_infer_type can only be BOOLEAN or TEXT but is {}";
  public static final String MISC_LOG_CONFIG_PROPERTY_FLOATING_STRING_INFER_TYPE_CAN_ONLY_BE_FLOAT_8041EAC4 =
      "Config Property floating_string_infer_type can only be FLOAT, DOUBLE or TEXT but is {}";
  public static final String MISC_LOG_CONFIG_PROPERTY_NAN_STRING_INFER_TYPE_CAN_ONLY_BE_FLOAT_61F60E0E =
      "Config Property nan_string_infer_type can only be FLOAT, DOUBLE or TEXT but is {}";
  public static final String MISC_LOG_ILLEGAL_DEFAULTDATABASELEVEL_SHOULD_1_USE_DEFAULT_VALUE_97F43732 =
      "Illegal defaultDatabaseLevel: {}, should >= 1, use default value 1";
  public static final String MISC_LOG_INVALID_LOADTSFILESTATEMENTSPLITTHRESHOLD_VALUE_USING_DEFAULT_45EA7FBF =
      "Invalid loadTsFileStatementSplitThreshold value: {}. Using default value: 10";
  public static final String MISC_LOG_INVALID_LOADTSFILESUBSTATEMENTBATCHSIZE_VALUE_USING_DEFAULT_5C285109 =
      "Invalid loadTsFileSubStatementBatchSize value: {}. Using default value: 10";
  public static final String MISC_LOG_FAILED_TO_UPDATE_THE_VALUE_OF_METRIC_BECAUSE_OF_CONNECTION_B0FC4929 =
      "Failed to update the value of metric because of connection failure, because ";
  public static final String MISC_LOG_FAILED_TO_UPDATE_THE_VALUE_OF_METRIC_BECAUSE_OF_INTERNAL_E5C64806 =
      "Failed to update the value of metric because of internal error, because ";
  public static final String MISC_LOG_FAILED_TO_STOP_EXTERNAL_SERVICE_S_BECAUSE_S_IT_WILL_BE_DROP_B2909C1E =
      "Failed to stop External Service %s because %s. It will be drop forcedly";
  public static final String MISC_LOG_CHANGEREGIONLEADER_START_CHANGE_THE_LEADER_OF_REGIONGROUP_248A99AD =
      "[ChangeRegionLeader] Start change the leader of RegionGroup: {} to DataNode: {}";
  public static final String MISC_LOG_SUCCESSFULLY_SUBMIT_ADDREGIONPEER_TASK_FOR_REGION_TARGET_64183781 =
      "Successfully submit addRegionPeer task for region: {}, target DataNode: {}";
  public static final String MISC_LOG_SUCCESSFULLY_SUBMIT_REMOVEREGIONPEER_TASK_FOR_REGION_DATANODE_9B74B948 =
      "Successfully submit removeRegionPeer task for region: {}, DataNode to be removed: {}";
  public static final String MISC_LOG_SUCCESSFULLY_SUBMIT_DELETEOLDREGIONPEER_TASK_FOR_REGION_3F3BB495 =
      "Successfully submit deleteOldRegionPeer task for region: {}, DataNode to be removed: {}";
  public static final String MISC_LOG_START_TO_CREATENEWREGIONPEER_TO_REGION_6DCE04AD =
      "{}, Start to createNewRegionPeer {} to region {}";
  public static final String MISC_LOG_SUCCEED_TO_CREATENEWREGIONPEER_FOR_REGION_FDF176E3 =
      "{}, Succeed to createNewRegionPeer {} for region {}";
  public static final String MISC_LOG_EXECUTING_SYSTEM_EXIT_0_IN_STOPANDCLEARDATANODE_RPC_METHOD_647927C6 =
      "Executing system.exit(0) in stopAndClearDataNode RPC method after 30 seconds";
  public static final String MISC_LOG_ERROR_OCCURRED_WHEN_PULLING_COMMIT_PROGRESS_48C12E4B =
      "Error occurred when pulling commit progress";
  public static final String MISC_LOG_ERROR_OCCURRED_WHEN_RECEIVING_SUBSCRIPTION_PROGRESS_BROADCAST_94B2CF10 =
      "Error occurred when receiving subscription progress broadcast";
  public static final String MISC_LOG_ERROR_OCCURRED_WHEN_PUSHING_SUBSCRIPTION_RUNTIME_STATE_D4E71CE3 =
      "Error occurred when pushing subscription runtime state";
  public static final String MISC_LOG_FAILED_TO_PROCESS_CONSENSUS_SUBSCRIPTION_ROUTE_UPDATE_80D73E2B =
      "Failed to process consensus subscription route update";
  public static final String MISC_LOG_THE_AVAILABLE_DISK_SPACE_IS_THE_TOTAL_DISK_SPACE_IS_AND_4506856F =
      "The available disk space is : {}, the total disk space is : {}, and the remaining disk "
          + "usage ratio: {} is less than disk_space_warning_threshold: {}, set system to readonly!";
  public static final String MISC_LOG_CHANGEREGIONLEADER_FAILED_TO_CHANGE_THE_LEADER_OF_REGIONGROUP_F1A1DC14 =
      "[ChangeRegionLeader] Failed to change the leader of RegionGroup: {}";
  public static final String MISC_LOG_ERROR_OCCURRED_WHEN_CREATING_TRIGGER_INSTANCE_FOR_TRIGGER_5A8F8890 =
      "Error occurred when creating trigger instance for trigger: {}. The cause is {}.";
  public static final String MISC_LOG_ERROR_OCCURRED_DURING_ACTIVE_TRIGGER_INSTANCE_FOR_TRIGGER_7731ECF2 =
      "Error occurred during active trigger instance for trigger: {}. The cause is {}.";
  public static final String MISC_LOG_ERROR_OCCURRED_WHEN_TRY_TO_INACTIVE_TRIGGER_INSTANCE_FOR_FA93D7E7 =
      "Error occurred when try to inactive trigger instance for trigger: {}. The cause is {}. ";
  public static final String MISC_LOG_ERROR_OCCURRED_WHEN_DROPPING_TRIGGER_INSTANCE_FOR_TRIGGER_23B94EBE =
      "Error occurred when dropping trigger instance for trigger: {}. The cause is {}.";
  public static final String MISC_LOG_ERROR_OCCURRED_WHEN_UPDATING_LOCATION_FOR_TRIGGER_THE_CAUSE_1C076D98 =
      "Error occurred when updating Location for trigger: {}. The cause is {}.";
  public static final String MISC_LOG_CREATENEWREGIONPEER_ERROR_PEERS_REGIONID_ERRORMESSAGE_2EDAE3C8 =
      "{}, CreateNewRegionPeer error, peers: {}, regionId: {}, errorMessage";
  public static final String MISC_LOG_FAILED_TO_SERIALIZE_DATABASESCOPEDDATAPARTITIONTABLE_FOR_2EFDD270 =
      "Failed to serialize DatabaseScopedDataPartitionTable for database: {}";
  public static final String MISC_LOG_ERROR_OCCURRED_WHEN_TRYING_TO_FIRE_TRIGGER_ON_TENDPOINT_BFCBA56E =
      "Error occurred when trying to fire trigger({}) on TEndPoint: {}, the cause is: {}";
  public static final String MISC_LOG_FAILED_TO_UPDATE_LOCATION_OF_STATEFUL_TRIGGER_THROUGH_CONFIG_E6777439 =
      "Failed to update location of stateful trigger({}) through config node. The cause is {}.";
  public static final String MISC_LOG_TRIGGER_WAS_FIRED_WITH_WRONG_EVENT_43D89454 =
      "Trigger {} was fired with wrong event {}";
  public static final String MISC_LOG_DOES_NOT_EXIST_SKIP_IT_EFB94454 =
      "{} does not exist ,skip it.";
  public static final String MISC_LOG_ERROR_WHEN_PARSE_TAG_AND_ATTRIBUTES_FILE_OF_NODE_PATH_D1492217 =
      "Error when parse tag and attributes file of node path {}";
  public static final String MISC_LOG_TOTALLY_FIND_TSFILES_TO_BE_SETTLED_INCLUDING_TSFILES_TO_522BCA28 =
      "Totally find {} tsFiles to be settled, including {} tsFiles to be recovered.";
  public static final String MISC_LOG_FINISH_SETTLING_SUCCESSFULLY_FOR_TSFILE_C8BF06D7 =
      "Finish settling successfully for tsFile : {}";
  public static final String MISC_LOG_MEET_ERROR_WHILE_SETTLING_THE_TSFILE_A3515E1A =
      "Meet error while settling the tsFile : {}";
  public static final String MISC_LOG_FINISH_SETTLING_TSFILES_MEET_ERRORS_6B564B68 =
      "Finish Settling, {} tsfiles meet errors.";
  public static final String MISC_LOG_THE_TSFILE_SHOULD_BE_SEALED_WHEN_REWRITTING_8B631F6C =
      "The tsFile {} should be sealed when rewritting.";
  public static final String MISC_LOG_MEET_ERROR_WHEN_READING_SETTLE_LOG_LOG_PATH_2B076234 =
      "meet error when reading settle log, log path:{}";

  // ---------------------------------------------------------------------------
  // Additional exception messages
  // ---------------------------------------------------------------------------
  public static final String MISC_EXCEPTION_CANNOT_LOAD_FILE_S_BECAUSE_THE_FILE_HAS_CRASHED_6C180DF9 =
      "Cannot load file %s because the file has crashed.";
  public static final String MISC_EXCEPTION_THE_VERSION_OF_THIS_TSFILE_IS_TOO_LOW_PLEASE_UPGRADE_IT_19CC276C =
      "The version of this tsfile is too low, please upgrade it to the version 4.";
  public static final String MISC_EXCEPTION_TSFILE_REWRITE_PROCESS_CANNOT_PROCEED_AT_POSITION_SBECAUSE_3763D32F =
      "TsFile rewrite process cannot proceed at position %sbecause: %s";
  public static final String MISC_EXCEPTION_DATA_TYPE_S_IS_NOT_SUPPORTED_5D5C02E4 =
      "Data type %s is not supported.";
  public static final String MISC_EXCEPTION_WINDOW_SIZE_MUST_BE_BETWEEN_D_AND_D_GOT_D_3559BE09 =
      "Window size must be between %d and %d, got %d";
  public static final String MISC_EXCEPTION_CONFIDENCE_LEVEL_MUST_BE_BETWEEN_0_AND_1_GOT_F_2CDA358E =
      "Confidence level must be between 0 and 1, got %f";
  public static final String MISC_EXCEPTION_PERCENTILE_MUST_BE_BETWEEN_0_AND_1_GOT_F_DE6B1311 =
      "Percentile must be between 0 and 1, got %f";
  public static final String MISC_EXCEPTION_IRREGULAR_DATA_DIR_STRUCTURE_THERE_SHOULD_BE_A_SEQUENCE_95B4D431 =
      "Irregular data dir structure.There should be a sequence and unsequence directory under the "
          + "data directory %s";
  public static final String MISC_EXCEPTION_IRREGULAR_DATA_DIR_STRUCTURE_THERE_SHOULD_BE_DATABASE_DIRECTORIES_10C36DC2 =
      "Irregular data dir structure.There should be database directories under the "
          + "sequence/unsequence directory %s";
  public static final String MISC_EXCEPTION_IRREGULAR_DATA_DIR_STRUCTURE_THERE_SHOULD_BE_DATAREGION_6BCDBFA1 =
      "Irregular data dir structure.There should be dataRegion directories under the database "
          + "directory %s";
  public static final String MISC_EXCEPTION_IRREGULAR_DATA_DIR_STRUCTURE_THERE_SHOULD_BE_TIMEINTERVAL_8D074700 =
      "Irregular data dir structure.There should be timeInterval directories under the database "
          + "directory %s";
  public static final String MISC_EXCEPTION_IRREGULAR_DATA_DIR_STRUCTURE_THERE_SHOULD_BE_TSFILES_UNDER_6381FDA5 =
      "Irregular data dir structure.There should be tsfiles under the timeInterval directories "
          + "directory %s";
  public static final String MISC_EXCEPTION_USER_S_DOES_NOT_EXIST_0CE725D8 =
      "User %s does not exist";
  public static final String MISC_EXCEPTION_DATA_TYPE_IS_NOT_CONSISTENT_INPUT_S_REGISTERED_S_AE9DBDC0 =
      "data type is not consistent, input %s, registered %s";
  public static final String MISC_EXCEPTION_DATA_TYPE_IS_NOT_CONSISTENT_INPUT_S_REGISTERED_S_BECAUSE_50C4BF31 =
      "data type is not consistent, input %s, registered %s because %s";
  public static final String MISC_EXCEPTION_DATA_TYPE_S_IS_NOT_SUPPORTED_WHEN_CONVERT_DATA_AT_CLIENT_405429CC =
      "data type %s is not supported when convert data at client";
  public static final String MISC_EXCEPTION_DEVICEID_SHOULD_NOT_BE_EMPTY_IN_GETTTL_METHOD_IN_TIMEFILTERFORDEVICETTL_8A501A45 =
      "deviceID should not be empty in getTTL method in TimeFilterForDeviceTTL";
  public static final String MISC_EXCEPTION_FAILED_TO_DECOMPRESS_COMPRESSEDBUFFER_56398D3E =
      "Failed to decompress compressedBuffer";
  public static final String MISC_EXCEPTION_ENCODING_S_DOES_NOT_SUPPORT_S_58301155 =
      "encoding %s does not support %s";
  public static final String MISC_EXCEPTION_STORAGEENGINE_FAILED_TO_STOP_BECAUSE_OF_S_84D26574 =
      "StorageEngine failed to stop because of %s.";
  public static final String MISC_EXCEPTION_THE_FILE_LENGTH_S_IS_NOT_EQUAL_TO_THE_OFFSET_S_73905F07 =
      "The file length %s is not equal to the offset %s";
  public static final String MISC_EXCEPTION_THE_REMOVE_DATANODE_SCRIPT_HAS_BEEN_DEPRECATED_PLEASE_CONNECT_F91DF360 =
      "The remove-datanode script has been deprecated. Please connect to the CLI and use SQL: "
          + "remove datanode [datanode_id].";
  public static final String MISC_EXCEPTION_CANNOT_PULL_SYSTEM_CONFIGURATIONS_FROM_CONFIGNODE_LEADER_BAD295DC =
      "Cannot pull system configurations from ConfigNode-leader. Please check whether the "
          + "dn_seed_config_node in iotdb-system.properties is correct or alive.";
  public static final String MISC_EXCEPTION_CANNOT_REGISTER_INTO_THE_CLUSTER_PLEASE_CHECK_WHETHER_THE_D8B29F58 =
      "Cannot register into the cluster. Please check whether the dn_seed_config_node in "
          + "iotdb-system.properties is correct or alive.";
  public static final String MISC_EXCEPTION_CANNOT_SEND_RESTART_DATANODE_REQUEST_TO_CONFIGNODE_LEADER_368BE214 =
      "Cannot send restart DataNode request to ConfigNode-leader. Please check whether the "
          + "dn_seed_config_node in iotdb-system.properties is correct or alive.";
  public static final String MISC_EXCEPTION_FAIL_TO_GET_SG_OF_THIS_TSFILE_WHILE_PARSING_THE_FILE_PATH_9EADADE1 =
      "Fail to get sg of this tsFile while parsing the file path.";
  public static final String MISC_EXCEPTION_CONFIGURING_THE_DATA_DIRECTORIES_AS_CROSS_DISK_DIRECTORIES_FC0A3875 =
      "Configuring the data directories as cross-disk directories is not supported under "
          + "RatisConsensus(it will be supported in a later version).";
  public static final String MISC_EXCEPTION_CONFIGURING_THE_WALMODE_AS_DISABLE_IS_NOT_SUPPORTED_UNDER_49298819 =
      "Configuring the WALMode as disable is not supported under IoTConsensus and IoTConsensusV2 "
          + "stream mode";
  public static final String MISC_EXCEPTION_ENCRYPTTYPE_IS_NOT_UNENCRYPTED_BUT_USER_ENCRYPT_TOKEN_IS_F828C20B =
      "encryptType is not UNENCRYPTED, but user_encrypt_token is not set. Please set it in the "
          + "environment variable.";
  public static final String MISC_EXCEPTION_USER_ENCRYPT_TOKEN_HINT_SHOULD_NOT_INCLUDE_USER_ENCRYPT_50531D40 =
      "user_encrypt_token_hint should not include user_encrypt_token, please check it in your "
          + "environment variable.";
  public static final String MISC_EXCEPTION_USER_ENCRYPT_TOKEN_HINT_SHOULD_NOT_INCLUDE_THE_REVERSE_OF_39B2D35C =
      "user_encrypt_token_hint should not include the reverse of user_encrypt_token, please check "
          + "it in your environment variable.";
  public static final String MISC_EXCEPTION_RESTART_SYSTEM_AFTER_NOT_STORING_KEY_BUT_USER_ENCRYPT_TOKEN_61CCF9A2 =
      "restart system after not storing key, but user_encrypt_token is not set. Please set it in "
          + "the environment variable before restart. Here is your token hint info: %s";
  public static final String MISC_EXCEPTION_CHANGING_ENCRYPT_TYPE_OR_KEY_FOR_TSFILE_ENCRYPTION_AFTER_0668F74E =
      "Changing encrypt type or key for tsfile encryption after first start is not permitted. Here "
          + "is your token hint info: %s";
  public static final String MISC_EXCEPTION_FAIL_TO_RELOAD_CONFIG_FILE_S_BECAUSE_S_93CCAB8D =
      "Fail to reload config file %s because %s";
  public static final String MISC_EXCEPTION_EACH_SUBSECTION_OF_CONFIGURATION_ITEM_UDF_READER_TRANSFORMER_97CA8962 =
      "Each subsection of configuration item udf_reader_transformer_collector_memory_proportion "
          + "should be an integer, which is %s";
  public static final String
      EXCEPTION_QUERY_MEMORY_PROPORTIONS_MUST_CONTAIN_8_OR_9_COLON_SEPARATED_VALUES_BUT_FOUND_ARG_03A03941 =
          "Query memory proportions must contain 8 or 9 colon-separated values, but found %d";
  public static final String
      EXCEPTION_QUERY_MEMORY_PROPORTION_AT_POSITION_ARG_MUST_BE_NON_NEGATIVE_BUT_FOUND_ARG_DC69BC75 =
          "Query memory proportion at position %d must be non-negative, but found %d";
  public static final String
      EXCEPTION_THE_SUM_OF_QUERY_MEMORY_PROPORTIONS_MUST_BE_POSITIVE_BUT_WAS_ARG_407092B6 =
          "The sum of query memory proportions must be positive, but was %d";
  public static final String MISC_EXCEPTION_EACH_SUBSECTION_OF_CONFIGURATION_ITEM_CHUNKMETA_CHUNK_TIMESERIESMETA_77A43CE2 =
      "Each subsection of configuration item chunkmeta_chunk_timeseriesmeta_free_memory_proportion "
          + "should be an integer, which is %s";
  public static final String MISC_EXCEPTION_ILLEGAL_DEFAULTDATABASELEVEL_D_SHOULD_1_03088B38 =
      "Illegal defaultDatabaseLevel: %d, should >= 1";
  public static final String MISC_EXCEPTION_LOADTSFILESPILTPARTITIONMAXSIZE_SHOULD_BE_GREATER_THAN_0_17B75192 = "loadTsFileSpiltPartitionMaxSize should be greater than 0";
  public static final String MISC_EXCEPTION_STATEMENTID_SDOESN_T_EXIST_IN_THIS_SESSION_S_BD5B4733 =
      "StatementId: %sdoesn't exist in this session %s";
  public static final String MISC_EXCEPTION_INTERNALCLIENTSESSION_SHOULD_NEVER_CALL_PREPARE_STATEMENT_CCAB3CDC =
      "InternalClientSession should never call PREPARE statement methods.";
  public static final String MISC_EXCEPTION_STATEMENTID_S_DOESN_T_EXIST_IN_THIS_SESSION_S_4AA25E49 =
      "StatementId: %s doesn't exist in this session %s";
  public static final String MISC_EXCEPTION_MQTT_CLIENT_SESSION_DOES_NOT_SUPPORT_PREPARE_STATEMENT_B42FBC65 =
      "MQTT client session does not support PREPARE statement.";
  public static final String MISC_EXCEPTION_DATAREGIONLIST_SIZE_SHOULD_ONLY_BE_1_NOW_CURRENT_SIZE_IS_282E453C =
      "dataRegionList.size() should only be 1 now,  current size is %s";
  public static final String MISC_EXCEPTION_PARAMETER_WINDOWSIZE_D_SHOULD_BE_POSITIVE_D95CBF33 =
      "Parameter windowSize(%d) should be positive.";
  public static final String MISC_EXCEPTION_PARAMETER_SLIDINGSTEP_D_SHOULD_BE_POSITIVE_C0C25C2C =
      "Parameter slidingStep(%d) should be positive.";
  public static final String MISC_EXCEPTION_PARAMETER_TIMEINTERVAL_D_SHOULD_BE_POSITIVE_53A6CE3B =
      "Parameter timeInterval(%d) should be positive.";
  public static final String MISC_EXCEPTION_FAILED_TO_REFLECT_TRIGGER_INSTANCE_WITH_CLASSNAME_S_BECAUSE_C0CC44E2 =
      "Failed to reflect trigger instance with className(%s), because %s";
  public static final String MISC_EXCEPTION_S_IS_NOT_ALLOWED_ONLY_SUPPORT_S_862A4D86 =
      "%s is not allowed, only support %s";
  public static final String MISC_EXCEPTION_S_IS_NOT_ALLOWED_ONLY_SUPPORT_S_1B06E0B7 =
      " %s is not allowed, only support %s";
  public static final String UNSUPPORTED_INVOCATION_BY_DATANODE =
      "This method is not supported for invocation by DataNode";
  public static final String UNSUPPORTED_INVOCATION_BY_DATANODE_USE_SUBMIT_LOAD_CONFIGURATION_TASK =
      "This method is not supported for invocation by DataNode, please call "
          + "submitLoadConfigurationTask instead";
  public static final String INVALID_REQUEST_FROM_CONFIG_NODE_FMT =
      "Invalid request %s from config node.";
  public static final String INVALID_METHOD_NAME_FMT = "Invalid method name: '%s'";
  public static final String DATA_PARTITION_TABLE_GENERATION_IN_PROGRESS_FMT =
      "DataPartitionTable generation in progress: %.1f%%";
  public static final String DATA_PARTITION_TABLE_GENERATION_WITH_TASK_ID_IN_PROGRESS_FMT =
      "DataPartitionTable generation with task ID: %s in progress: %.1f%%";
  public static final String DATA_PARTITION_TABLE_GENERATION_COMPLETED_STATS =
      "DataPartitionTable generation completed successfully. Processed: {}, Failed: {}";
  public static final String DATA_PARTITION_TABLE_GENERATION_ALREADY_IN_PROGRESS_FMT =
      "DataPartitionTable generation is already in the progress: %.1f%%";
  public static final String DATA_PARTITION_TABLE_GENERATION_COMPLETED_SUCCESSFULLY =
      "DataPartitionTable generation completed successfully";
  public static final String DATA_PARTITION_TABLE_GENERATION_FAILED_FMT =
      "DataPartitionTable generation failed: %s";
  public static final String BATCH_PROCESS_FAILED_FMT = "Batch process failed:%s";
  public static final String DATABASE_NOT_READY_FMT =
      "the sg %s may not ready now, please wait and retry later";
  public static final String BAD_NODE_URL_FORMAT_FMT =
      "Node url %s has bad format, which should be {IP/DomainName}:{Port}";
  public static final String INCONSISTENT_DATA_TYPES_FMT =
      "Inconsistent data types, existing data type: %s, incoming: %s";
  public static final String CREATE_SYSTEM_DIRECTORY_FAILED = "Create system directory failed! ";
  public static final String DATABASE_READ_ONLY_NON_QUERY =
      "Database is read-only, and does not accept non-query operation now";
  public static final String AINODE_CONNECTION_FAILED_FMT =
      "Failed to connect to AINode because [%s], please check the status of your AINode.";
  public static final String AINODE_CLIENT_REFRESH_FROM_CONFIG_NODE_FAILED =
      "[AINodeClient] refreshFromConfigNode failed: {}";

  // ---------------------------------------------------------------------------
  // Additional auto-collected messages
  // ---------------------------------------------------------------------------
  public static final String MESSAGE_DB_34B9E556 = " ON DB:";
  public static final String MESSAGE_MESSAGE_CECB319D = " ON ";
  public static final String MESSAGE_MESSAGE_57992626 = " on ";
  public static final String MESSAGE_REGION_ARG_STATE_ARG_EXECUTED_SUCCEED_F78C5849 = "Region: %s, state: %s, executed succeed";
  public static final String MESSAGE_FAILED_CREATE_EXTERNAL_SERVICE_ARG_IT_ALREADY_EXISTS_50AE69DF = "Failed to create External Service %s, it already exists!";
  public static final String MESSAGE_FAILED_START_EXTERNAL_SERVICE_ARG_BECAUSE_IT_NOT_EXISTED_29D6D3F2 = "Failed to start External Service %s, because it is not existed!";
  public static final String MESSAGE_FAILED_START_EXTERNAL_SERVICE_ARG_BECAUSE_ITS_INSTANCE_CAN_NOT_F5A6C198 =
      "Failed to start External Service %s, because its instance can not be constructed"
      + " successfully. Exception: %s";
  public static final String MESSAGE_FAILED_STOP_EXTERNAL_SERVICE_ARG_BECAUSE_IT_NOT_EXISTED_3CCCDA42 = "Failed to stop External Service %s, because it is not existed!";
  public static final String MESSAGE_FAILED_DROP_EXTERNAL_SERVICE_ARG_BECAUSE_IT_NOT_EXISTED_FDD11F17 = "Failed to drop External Service %s, because it is not existed!";
  public static final String MESSAGE_FAILED_DROP_EXTERNAL_SERVICE_ARG_BECAUSE_IT_BUILT_59858F3F = "Failed to drop External Service %s, because it is BUILT-IN!";
  public static final String MESSAGE_FAILED_DROP_EXTERNAL_SERVICE_ARG_BECAUSE_IT_RUNNING_89B38F80 = "Failed to drop External Service %s, because it is RUNNING!";
  public static final String MESSAGE_CHANGEREGIONLEADER_SUCCESSFULLY_CHANGE_LEADER_REGIONGROUP_462797B4 = "[ChangeRegionLeader] Successfully change the leader of RegionGroup: ";
  public static final String MESSAGE_MESSAGE_3501C7E6 = " to ";
  public static final String MESSAGE_EXECUTEFASTLASTDATAQUERYFORONEPREFIXPATH_DOS_NOT_SUPPORT_WILDCARDS_8E8F44F5 = "The \"executeFastLastDataQueryForOnePrefixPath\" dos not support wildcards.";
  public static final String MESSAGE_THE_TEMPLATE_IS_NULL_WHEN_TRYING_TO_ACTIVATE_TEMPLATE_MAY_BE_THE_TEMPLATE_IS_BEING_UNSET_THE_TEMPLATE_IDS_ARE_ARG_7B5F4F72 =
      "The template is null when trying to activate template, may be the template is being unset. The template ids are %s.";
  public static final String MESSAGE_DOT_9D9B854A = ".";
  public static final String MESSAGE_ERROR_OCCURRED_WHILE_PARSING_SQL_TO_PHYSICAL_PLAN_COLON_5C9F2C59 = "Error occurred while parsing SQL to physical plan: ";
  public static final String MESSAGE_ERROR_OCCURRED_IN_READ_PROCESS_COLON_CD184195 = "Error occurred in read process: ";
  public static final String MESSAGE_THE_READ_STATEMENT_IS_NOT_ALLOWED_IN_BATCH_COLON_D6A3D5EB = "The read statement is not allowed in batch: ";
  public static final String MESSAGE_LEFT_BRACKET_ARG_RIGHT_BRACKET_EXCEPTION_OCCURRED_COLON_ARG_FAILED_DOT_909D8FFA = "[%s] Exception occurred: %s failed. ";
  public static final String EXCEPTION_SUFFIX_IS_NULL_6CC6B965 = "Suffix is null";
  public static final String EXCEPTION_RUNTIMESTATE_D4D018BA = "runtimeState";
  public static final String EXCEPTION_STATEMENTNAME_IS_NULL_C03BB8D4 = "statementName is null";
  public static final String EXCEPTION_SQL_IS_NULL_BEDB2B7A = "sql is null";
  public static final String EXCEPTION_TRUST_STORE_PATH_MUST_BE_SET_WHEN_THRIFT_SSL_CLIENT_AUTH_IS_TRUE_36016171 = "trust_store_path must be set when thrift_ssl_client_auth is true";
  public static final String EXCEPTION_CONTINUOUS_QUERY_MIN_EVERY_INTERVAL_IN_MS_SHOULD_BE_GREATER_THAN_0_BUT_CURRENT_VALUE_IS_F9A1BEC4 = "continuous_query_min_every_interval_in_ms should be greater than 0, but current value is ";
  public static final String EXCEPTION_UNKNOWN_READ_CONSISTENCY_LEVEL_ARG_PLEASE_SET_TO_STRONG_OR_WEAK_8CF29949 = "Unknown read_consistency_level: %s, please set to \"strong\" or \"weak\"";
  public static final String MESSAGE_INITIAL_ALLOCATEMEMORYFORAUTORESIZINGBUFFER_ARG_A0DB6DA0 = "initial allocateMemoryForAutoResizingBuffer = {}";
  public static final String LOG_SKIP_SETTING_ARG_TO_ARG_BECAUSE_IT_IS_UNDER_DATA_DIRECTORY_KEEP_USING_ORIGINAL_CONFIGURATION_EE87FFD9 =
      "Skip setting {} to {} because it is under data directory. Keep using the original "
          + "configuration: {}.";
  public static final String LOG_SKIP_SETTING_ARG_TO_ARG_BECAUSE_ITS_CANONICAL_PATH_CANNOT_BE_RESOLVED_ARG_KEEP_USING_ORIGINAL_CONFIGURATION_C0A8ED09 =
      "Skip setting {} to {} because its canonical path cannot be resolved: {}. Keep using the "
          + "original configuration: {}.";
  public static final String MISC_EXCEPTION_FAILED_TO_RESOLVE_CANONICAL_PATH_FOR_ACTIVE_LOAD_LISTENING_DIRECTORY_S_ARG_0E6A508E =
      "Failed to resolve canonical path for active load listening directory %s: %s";

  public static final String EXCEPTION_COLUMNSTOCLONE_CANNOT_BE_NULL_458FDF37 =
      "columnsToClone cannot be null";
  public static final String EXCEPTION_CLONELIST_CANNOT_BE_NULL_47AEEA8F =
      "cloneList cannot be null";
  public static final String EXCEPTION_TARGET_ALIGNEDTVLIST_HAS_INCOMPATIBLE_COLUMN_CONTAINERS_31FAC613 =
      "Target AlignedTVList has incompatible column containers";
  public static final String EXCEPTION_MISSING_VALUE_ARRAYS_FOR_ALIGNED_COLUMN_INDEX_ARG_DURING_MOVE_08D46037 =
      "Missing value arrays for aligned column index %d during move";
  public static final String EXCEPTION_TARGET_VALUE_COLUMN_INDEX_ARG_IS_NOT_READY_FOR_MOVE_7889C74F =
      "Target value column index %d is not ready for move";
  public static final String EXCEPTION_TARGET_BITMAP_COLUMN_INDEX_ARG_IS_NOT_READY_FOR_MOVE_AE3B5F88 =
      "Target bitmap column index %d is not ready for move";
  public static final String EXCEPTION_MISSING_VALUE_ARRAYS_FOR_ALIGNED_COLUMN_INDEX_ARG_DURING_CLONE_795EB1C5 =
      "Missing value arrays for aligned column index %d during clone";
  public static final String EXCEPTION_MISSING_VALUE_ARRAYS_FOR_ALIGNED_COLUMN_INDEX_ARG_DURING_EXPAND_68E0C8B6 =
      "Missing value arrays for aligned column index %d during expand";
  public static final String EXCEPTION_MISSING_VALUE_ARRAYS_FOR_ALIGNED_COLUMN_INDEX_ARG_DURING_MARK_NULL_VALUE_2893628E =
      "Missing value arrays for aligned column index %d during mark null value";
  public static final String
      LOG_TABLE_QUERY_DEVICE_ENTRY_BATCH_SIZE_IN_BYTES_ARG_EXCEEDS_DN_THRIFT_MAX_FRAME_SIZE_ARG_USING_ARG_AS_THE_EFFECTIVE_VALUE_2AE1BEDA =
          "table_query_device_entry_batch_size_in_bytes (%d) exceeds the maximum RPC payload (dn_thrift_max_frame_size %d minus 1024 bytes); using %d as the effective value";
  public static final String
      LOG_MPP_DATA_EXCHANGE_MAX_PAYLOAD_SIZE_ARG_IS_NOT_POSITIVE_USING_DEFAULT_VALUE_ARG_1AA821B2 =
          "mpp_data_exchange_max_payload_size_in_bytes (%d) is not positive, using default value %d";
  public static final String
      LOG_MPP_DATA_EXCHANGE_MAX_PAYLOAD_SIZE_ARG_EXCEEDS_MAXIMUM_ALLOWED_VALUE_ARG_USING_ARG_D9BF0BBC =
          "mpp_data_exchange_max_payload_size_in_bytes (%d) exceeds the maximum allowed value %d, using %d";
  public static final String
      LOG_MPP_DATA_EXCHANGE_MAX_PAYLOAD_SIZE_ARG_IS_BELOW_MINIMUM_ALLOWED_VALUE_ARG_USING_ARG_794ABC76 =
          "mpp_data_exchange_max_payload_size_in_bytes (%d) is below the minimum allowed value %d, using %d";

  public static final String MESSAGE_MULTIPLE_TYPES_ENCOUNTERED_WHEN_AUTO_DETECTING_TYPE_OF_MEASUREMENT_ARG_PLEASE_CHECK_6EDF48DB =
      "Multiple types encountered when auto detecting type of measurement '%s', please check";

  public static final String LOG_FAILED_TO_COLLECT_THE_DEVICES_USING_THE_EXTENDED_TEMPLATE_ARG_AB32D554 =
      "Failed to collect the devices using the extended template {}";

  public static final String
      MISC_EXCEPTION_LOAD_TSFILE_WRITE_BUFFER_SIZE_SHOULD_BE_GREATER_THAN_0_AB1BA936 =
          "loadTsFileWriteBufferSize should be greater than 0";
  public static final String EXCEPTION_BUFFER_SIZE_SHOULD_BE_GREATER_THAN_0_BB68B5C4 =
      "bufferSize should be greater than 0";

  public static final String
      EXCEPTION_STATUS_CODE_ARG_QUERY_STATEMENT_ARG_FAILED_BECAUSE_ARG_3BC781BF =
          "Status code: %s, Query Statement: %s failed because %s";

  public static final String EXCEPTION_ARG_EXCEPTION_OCCURRED_ARG_FAILED_ARG_16CE5428 =
      "[%s] Exception occurred: %s failed. %s";

  public static final String
      EXCEPTION_REQUEST_NAME_TSRAWDATAQUERYREQ_PATHS_SIZE_ARG_STARTIME_ARG_ENDTIME_ARG_SOME_PATHS_ARG_92B722A4 =
          "Request name: TSRawDataQueryReq, paths size: %s, starTime: %s, endTime: %s, some paths:"
              + " %s";

  public static final String
      EXCEPTION_REQUEST_NAME_TSLASTDATAQUERYREQ_PATHS_SIZE_ARG_SOME_PATHS_ARG_46D12DFF =
          "Request name: TSLastDataQueryReq, paths size: %s, some paths: %s";

  public static final String
      EXCEPTION_REQUEST_NAME_TSAGGREGATIONQUERYREQ_STARTTIME_ARG_ENDTIME_ARG_PATHS_SIZE_ARG_SOME_PATHS_ARG_9E59CBB8 =
          "Request name: TSAggregationQueryReq, startTime: %s, endTime: %s, paths size: %s, some"
              + " paths: %s";

  public static final String
      EXCEPTION_REQUEST_NAME_TSFETCHRESULTSREQ_QUERYID_ARG_OUTPUT_VALUE_COLUMN_COUNT_ARG_FETCHSIZE_ARG_SOME_RESPONSE_HEADERS_ARG_15468822 =
          "Request name: TSFetchResultsReq, queryId: %s, output value column count: %s, fetchSize:"
              + " %s, some response headers: %s";

  public static final String
      EXCEPTION_REQUEST_NAME_TSFASTLASTDATAQUERYFORONEDEVICEREQ_DB_ARG_DEVICEID_ARG_SENSORSIZE_ARG_SENSORS_ARG_D1F9A498 =
          "Request name: TSFastLastDataQueryForOneDeviceReq, db: %s, deviceId: %s, sensorSize: %s,"
              + " sensors: %s";

  public static final String
      EXCEPTION_FAILED_TO_REGISTERED_TRIGGER_ARG_BECAUSE_EXISTED_MD5_OF_JAR_FILE_FOR_TRIGGER_ARG_IS_DIFFERENT_FROM_THE_NEW_JAR_FILE_4069F2F9 =
          "Failed to registered trigger %s, because existed md5 of jar file for trigger %s is"
              + " different from the new jar file. ";

  public static final String
      EXCEPTION_FAILED_TO_REGISTERED_TRIGGER_ARG_BECAUSE_ERROR_OCCURRED_WHEN_TRYING_TO_COMPUTE_MD5_OF_JAR_FILE_FOR_TRIGGER_ARG_27F35B86 =
          "Failed to registered trigger %s, because error occurred when trying to compute md5 of"
              + " jar file for trigger %s ";

  public static final String
      EXCEPTION_FAILED_TO_REGISTER_TRIGGER_ARG_WITH_CLASSNAME_ARG_THE_CAUSE_IS_ARG_D08E9589 =
          "Failed to register trigger %s with className: %s. The cause is: %s";

  public static final String
      EXCEPTION_ERROR_OCCURRED_DURING_EXECUTING_TRIGGER_ARG_ARG_ARG_PLEASE_CHECK_WHETHER_THE_IMPLEMENTATION_OF_TRIGGER_IS_CORRECT_ACCORDING_TO_THE_TRIGGER_API_DESCRIPTION_98708501 =
          "Error occurred during executing Trigger(%s)#%s: %s, please check whether the"
              + " implementation of Trigger is correct according to the trigger-api description.";

  public static final String
      LOG_PLEASE_INPUT_CORRECT_PARAM_WHICH_IS_PATH_OF_DATA_DIR_PD_PRINT_DETAILS_OR_NOT_F_PATH_OF_OUTFILE_EG_XXX_IOTDB_DATA_DATA_PD_TRUE_F_XXX_TSFILE_VALIDATION_VIEW_TXT_19739CB5 =
          "Please input correct param, which is [path of data dir] [-pd = print details or not] [-f"
              + " = path of outFile]. Eg: xxx/iotdb/data/data -pd=true"
              + " -f=xxx/TsFile_validation_view.txt";

  public static final String LOG_ARG_IS_NOT_A_CORRECT_DATA_DIRECTORY_OR_TSFILE_OF_IOTDB_CD028542 =
      "%s is not a correct data directory or tsfile of IOTDB.";

  public static final String LOG_PLEASE_INPUT_SEQUENCE_DATA_DIR_PATH_6B8E0450 =
      "Please input sequence data dir path.";

  public static final String LOG_TIMEPARTITIONS_WHICH_HAVE_OVERLAP_FILES_B50DEB6C =
      "TimePartitions which have overlap files:";

  public static final String LOG_OVERLAP_TSFILE_NUM_IS_ARG_TOTAL_TSFILE_NUM_IS_ARG_892F7267 =
      "Overlap tsfile num is %d, total tsfile num is %d\n";

  public static final String LOG_REPAIR_OVERLAP_TSFILES_Y_N_D8587D19 =
      "Repair overlap tsfiles (y/n)";

  public static final String LOG_ARG_DOES_NOT_EXIST_WHEN_REPAIRING_763A5B2F =
      "%s does not exist when repairing";

  public static final String LOG_FAILED_TO_REPAIR_ARG_6522A1E2 = "Failed to repair %s";

  public static final String LOG_REPAIR_FILE_ARG_BEFC61E6 = "Repair file %s";

  public static final String LOG_ARG_IS_NOT_A_CORRECT_PATH_F2B497AA = "%s is not a correct path";

  public static final String LOG_TIMEPARTITION_ARG_HAS_OVERLAP_FILE_DIR_IS_ARG_3F69AA70 =
      "TimePartition %s has overlap file, dir is %s";

  public static final String
      LOG_PREVIOUS_FILE_ARG_CURRENT_FILE_ARG_DEVICE_ARG_IN_PREVIOUS_FILE_END_TIME_IS_ARG_DEVICE_IN_CURRENT_FILE_START_TIME_IS_ARG_6AB6F44C =
          "previous file: %s, current file: %s, device %s in previous file end time is %d, device"
              + " in current file start time is %d\n";

  public static final String
      LOG_TIME_PARTITION_ARG_IS_SKIPPED_BECAUSE_A_COMPACTION_IS_NOT_FINISHED_4A775D07 =
          "Time partition %s is skipped because a compaction is not finished";

  public static final String LOG_ARG_IS_SKIPPED_BECAUSE_RESOURCE_FILE_IS_NOT_EXIST_24044E7F =
      "%s is skipped because resource file is not exist.";

  public static final String LOG_SERIES_DATA_TYPE_COUNT_ARG_4D78B18F = "Series data type count: %s";

  public static final String
      LOG_INT64_SERIES_STATISTICS_OVERPRECISED_ARG_JUSTPRECISED_ARG_SMALLRANGE_ARG_LARGERANGE_ARG_29005700 =
          "Int64 series statistics: overPrecised %s, justPrecised %s, smallRange %s, largeRange %s";

  public static final String LOG_DATA_TYPE_SIZE_ARG_3003BCA0 = "data type -> size: %s";

  public static final String LOG_DATA_TYPE_POINT_COUNT_ARG_37821A36 =
      "data type -> point count: %s";

  public static final String LOG_DATA_TYPE_CHUNK_COUNT_ARG_15B8F1E4 =
      "data type -> chunk count: %s";

  public static final String LOG_AVERAGE_DISTINCT_BINARY_VALUE_NUM_ARG_E12BEF2A =
      "average distinct binary value num: %s";

  public static final String LOG_BEFORE_REWRITE_ARG_AFTER_REWRITE_ARG_RATIO_ARG_ARG_5D6B0081 =
      "Before rewrite %d, after rewrite %d, ratio %f%n";

  public static final String LOG_PROCESSED_A_CHUNK_OF_ARG_ARG_C6C93E9E =
      "Processed a chunk of %s.%s";

  public static final String LOG_TSFILE_PATH_ARG_5BCB5137 = "TsFile path:%s";

  public static final String LOG_SKETCH_SAVE_PATH_ARG_9586FA20 = "Sketch save path:%s";

  public static final String LOG_ANALYZING_THE_RESOURCE_FILE_FOLDER_ARG_FINISHED_75334FCE =
      "Analyzing the resource file folder %s finished.";

  public static final String LOG_ANALYZING_THE_RESOURCE_FILE_ARG_FINISHED_95367812 =
      "Analyzing the resource file %s finished.";

  public static final String LOG_ANALYZING_ARG_ARG_0AFCE795 = "Analyzing %s ...%n";

  public static final String LOG_TIME_INDEX_TYPE_ARG_63B81EC5 = "Time index type: %s";

  public static final String LOG_RESOURCE_PLAN_INDEX_RANGE_ARG_ARG_ARG_BB9E5A74 =
      "Resource plan index range [%d, %d]%n";

  public static final String LOG_DEVICE_ARG_START_TIME_ARG_ARG_END_TIME_ARG_ARG_ARG_7CC98253 =
      "device %s, start time %d (%s), end time %d (%s)%n";

  public static final String LOG_OUTPUT_SAVE_PATH_ARG_1876448C = "output save path:%s";

  public static final String LOG_DATA_DIR_NUM_ARG_5D16D696 = "data dir num:%s";

  public static final String EXCEPTION_DEVICE_ARG_START_TIME_IS_NULL_0A1A37C4 =
      "|  |  |  |  |  |--device %s, start time is null";

  public static final String EXCEPTION_DEVICE_ARG_END_TIME_IS_NULL_60C3310D =
      "|  |  |  |  |  |--device %s, end time is null";

  public static final String EXCEPTION_DEVICE_ARG_START_TIME_ARG_ARG_END_TIME_ARG_ARG_00865978 =
      "|  |  |  |  |  |--device %s, start time %d (%s), end time %d (%s)";

  public static final String
      EXCEPTION_DELAYANALYZER_STATISTICS_SAMPLES_ARG_ARG_P50_ARG_MS_P95_ARG_MS_P99_ARG_MS_MAX_ARG_MS_F0EBB575 =
          "DelayAnalyzer Statistics -> Samples: %d/%d, P50: %dms, P95: %dms, P99: %dms, Max: %dms";

  public static final String EXCEPTION_ARG_METADATA_ERROR_69A34C2E = "%s: MetaData error: ";

  public static final String
      EXCEPTION_FAILED_TO_RESOLVE_CANONICAL_PATH_FOR_LOAD_TSFILE_ALLOWED_DIRECTORY_ARG_ARG_9BD3ABDA =
          "Failed to resolve canonical path for Load TsFile allowed directory %s: %s";

  public static final String
      EXCEPTION_CANNOT_SET_MULTI_DIR_STRATEGY_TO_ARG_BECAUSE_CLUSTER_MODE_ONLY_ALLOWS_ARG_B0E64F6D =
          "Cannot set multi_dir_strategy to %s, because cluster mode only allows %s.";

  public static final String EXCEPTION_DATANODE_ARG_EXITING_75D198C4 = "DataNode %s exiting...";

  public static final String
      EXCEPTION_SUCCESSFULLY_START_THE_AUDIT_SERVICE_WITH_CONFIGURATIONS_AUDITABLEOPERATIONTYPE_ARG_AUDITABLEOPERATIONLEVEL_ARG_AUDITABLEOPERATIONRESULT_ARG_IN_DATANODE_ARG_5BC6AC7D =
          "Successfully start the Audit service with configurations (auditableOperationType %s,"
              + " auditableOperationLevel %s, auditableOperationResult %s) in DataNode %s";

  public static final String
      EXCEPTION_FAILED_TO_CONNECT_TO_AINODE_AFTER_ARG_RETRIES_PLEASE_CHECK_THE_STATUS_OF_AINODE_C93D40BE =
          "Failed to connect to AINode after %d retries, please check the status of AINode";

  public static final String
      EXCEPTION_ARG_LOGIN_STATUS_ARG_USER_ARG_ID_ARG_OPENS_SESSION_ARG_70586F85 =
          "%s: Login status: %s. User %s (ID=%d), opens Session-%s";

  public static final String EXCEPTION_USER_ARG_ID_ARG_LOGIN_FAILED_WITH_CODE_ARG_ARG_93FAE4FD =
      "User %s (ID=%d) login failed with code: %d, %s";

  public static final String EXCEPTION_EXCEPTION_OCCURRED_WHILE_PROCESSING_NON_READ_2EEBCBDC =
      "Exception occurred while processing non-read. ";

  public static final String EXCEPTION_DATATYPE_NOT_CONSISTENT_27AE280F = "DataType not consistent";

  public static final String EXCEPTION_TRIGGER_FIRES_SUCCESSFULLY_FACD095E =
      "Trigger fires successfully";

  public static final String
      EXCEPTION_EXCEPTION_OCCURRED_WHEN_FIRING_AN_TRIGGER_WITH_OPTIMISTIC_STRATEGY_623857A6 =
          "Exception occurred when firing an trigger with optimistic strategy";

  public static final String
      EXCEPTION_EXCEPTION_OCCURRED_WHEN_FIRING_AN_TRIGGER_WITH_PESSIMISTIC_STRATEGY_ED052363 =
          "Exception occurred when firing an trigger with pessimistic strategy";

  public static final String EXCEPTION_START_CHECKING_SEQ_FILES_8AE84FCD =
      "Start checking seq files ...";

  public static final String EXCEPTION_CHECK_FILES_IN_DATABASE_ARG_34C82099 =
      "- Check files in database: %s";

  public static final String
      EXCEPTION_FINISH_CHECKING_SUCCESSFULLY_TOTALLY_FIND_ARG_BAD_FILES_70EE9E55 =
          "Finish checking successfully, totally find %s bad files.";

  public static final String
      EXCEPTION_USAGE_ISGENERATEDBYPIPE_TRUE_FALSE_RESETPROGRESSINDEX_DIRS_DIR1_DIR2_ISGENERATEDBYPIPE_WHETHER_THE_TSFILERESOURCE_IS_ISGENERATEDBYPIPE_TO_BE_GENERATED_BY_PIPE_RESETPROGRESSINDEX_WHETHER_TO_RESET_THE_TSFILERESOURCES_PROGRESSINDEXES_DIRS_LIST_OF_DATA_DIRECTORIES_TO_VALIDATE_AND_REPAIR_2C27E522 =
          "Usage: [--isGeneratedByPipe true|false] [--resetProgressIndex] --dirs <dir1> <dir2>"
              + " ...\n"
              + "  --isGeneratedByPipe: whether the TsFileResource is isGeneratedByPipe to be"
              + " generated by pipe\n"
              + "  --resetProgressIndex: whether to reset the TsFileResources' progressIndexes\n"
              + "  --dirs: list of data directories to validate and repair";

  public static final String
      EXCEPTION_MEET_ERRORS_IN_READING_FILE_ARG_TSFILE_MAY_BE_CORRUPTED_35B0E30A =
          "-- Meet errors in reading file %s, tsfile may be corrupted.";

  public static final String EXCEPTION_TSFILE_SKETCH_1EC1BE8B =
      "-------------------------------- TsFile Sketch --------------------------------";

  public static final String EXCEPTION_FILE_PATH_ARG_24A369C1 = "file path: %s";

  public static final String EXCEPTION_FILE_LENGTH_ARG_D908AA1C = "file length: %s";

  public static final String EXCEPTION_ARG_END_OF_TSFILE_119E234F = "%s|\tEND of TsFile";

  public static final String EXCEPTION_INDEXOFTIMERSERIESINDEX_TREE_D0E6F25B =
      "---------------------------- IndexOfTimerseriesIndex Tree -----------------------------";

  public static final String EXCEPTION_TSFILE_SKETCH_END_8C796669 =
      "---------------------------------- TsFile Sketch End ----------------------------------";

  public static final String EXCEPTION_ARG_META_OFFSET_ARG_4D94DFFD = "%s|\t[meta offset] %s";

  public static final String
      EXCEPTION_ARG_BLOOM_FILTER_BIT_VECTOR_BYTE_ARRAY_LENGTH_ARG_FILTERSIZE_ARG_HASHFUNCTIONSIZE_ARG_9F9959F5 =
          "%s|\t[bloom filter] bit vector byte array length=%s, filterSize=%s, hashFunctionSize=%s";

  public static final String EXCEPTION_ARG_MAGIC_TAIL_ARG_5A49658F = "%s|\t[magic tail] %s";

  public static final String EXCEPTION_ARG_INDEXOFTIMERSERIESINDEX_NODE_TYPE_ARG_D0FE344F =
      "%s|\t[IndexOfTimerseriesIndex Node] type=%s";

  public static final String EXCEPTION_ARG_MAGIC_HEAD_ARG_BD711EBD = "%s|\t[magic head] %s";

  public static final String EXCEPTION_ARG_VERSION_NUMBER_ARG_0FBD10B6 = "%s|\t[version number] %s";

  public static final String EXCEPTION_ARG_CHUNK_GROUP_OF_ARG_NUM_OF_CHUNKS_ARG_52E5BE1A =
      "%s [Chunk Group] of %s, num of Chunks:%s";

  public static final String EXCEPTION_ARG_CHUNK_GROUP_HEADER_7D173A5C =
      "%s|\t[Chunk Group Header]";

  public static final String
      EXCEPTION_ARG_CHUNK_HEADER_MARKER_ARG_MEASUREMENTID_ARG_DATASIZE_ARG_DATATYPE_ARG_COMPRESSIONTYPE_ARG_ENCODINGTYPE_ARG_5831221F =
          "%s|\t\t[chunk header] marker=%s, measurementID=%s, dataSize=%s, dataType=%s,"
              + " compressionType=%s, encodingType=%s";

  public static final String EXCEPTION_ARG_CHUNK_GROUP_OF_ARG_ENDS_F5B5A51D =
      "%s [Chunk Group] of %s ends";

  public static final String EXCEPTION_FILE_PATHS_8A252140 = "file paths";

  public static final String EXCEPTION_HOST_NAME_OPTIONAL_DEFAULT_127_0_0_1_A3013008 =
      "Host Name (optional, default 127.0.0.1";

  public static final String EXCEPTION_FILE_PATHS_REQUIRED_09CF75D5 = "File Paths (required)";

  public static final String EXCEPTION_DELAYANALYZER_NO_DATA_COLLECTED_YET_A237116F =
      "[DelayAnalyzer] No data collected yet";

  public static final String EXCEPTION_FAILED_TO_CONNECT_TO_CONFIG_NODE_DE88B1B7 =
      "Failed to connect to config node.";

  public static final String EXCEPTION_AUTHENTICATION_FAILED_802B207B = "Authentication failed.";

  public static final String
      EXCEPTION_NO_PERMISSIONS_FOR_THIS_OPERATION_ONLY_ROOT_USER_IS_ALLOWED_550785E7 =
          "No permissions for this operation, only root user is allowed";

  public static final String
      EXCEPTION_NO_PERMISSIONS_FOR_THIS_OPERATION_PLEASE_ADD_PRIVILEGE_428F7542 =
          "No permissions for this operation, please add privilege ";

  public static final String
      EXCEPTION_NO_PERMISSIONS_FOR_THIS_OPERATION_PLEASE_ADD_GRANT_OPTION_TO_PRIVILEGE_52CAE93E =
          "No permissions for this operation, please add grant option to privilege ";

  public static final String
      EXCEPTION_SOME_DATA_DIRS_ARE_REMOVED_FROM_DATA_DIRS_PARAMETER_PLEASE_ADD_THEM_BACK_7BF4DBFE =
          "some data dirs are removed from data_dirs parameter, please add them back.";

  public static final String EXCEPTION_EXECUTE_SUCCESSFULLY_BF983B59 = "Execute successfully";

  public static final String EXCEPTION_CONSENSUS_HAS_NOT_BEEN_STARTED_AFTER_ARG_SECONDS_AC8147E7 =
      "Consensus has not been started after %s seconds";

  public static final String EXCEPTION_THIS_OPERATION_TYPE_IS_NOT_SUPPORTED_DD44BACE =
      "This operation type is not supported";

  public static final String EXCEPTION_PREVIOUS_REPAIR_TASK_IS_STILL_STOPPING_F6FAD84A =
      "previous repair task is still stopping";

  public static final String EXCEPTION_ALREADY_HAVE_A_RUNNING_REPAIR_TASK_826E4880 =
      "already have a running repair task";

  public static final String
      EXCEPTION_CHANGEREGIONLEADER_THE_CURRENT_DATANODE_ARG_IS_ALREADY_THE_LEADER_OF_REGIONGROUP_ARG_SKIP_LEADER_TRANSFER_68699742 =
          "[ChangeRegionLeader] The current DataNode: %s is already the leader of RegionGroup: %s,"
              + " skip leader transfer.";

  public static final String EXCEPTION_UNKNOWN_TASK_STATUS_ARG_62ED14CA = "Unknown task status: %s";

  public static final String
      EXCEPTION_QUERY_IS_NOT_FOUND_IT_MAY_BE_KILLED_BY_OTHERS_TIMEOUT_OR_SOME_OTHER_RUNTIME_ERRORS_YOU_CAN_SEE_MORE_DETAILS_IN_SERVER_LOG_90BD085E =
          "Query is not found, it may be killed by others, timeout or some other runtime errors,"
              + " you can see more details in server log.";

  public static final String EXCEPTION_CANCELLATION_IS_NOT_IMPLEMENTED_91FA6607 =
      "Cancellation is not implemented";

  public static final String EXCEPTION_FAILED_TO_PARSE_SQL_ARG_20075759 = "Failed to parse SQL: %s";

  public static final String EXCEPTION_UNKNOWN_TIME_ZONE_D224D82D = "Unknown time zone";

  public static final String EXCEPTION_FETCH_METADATA_IS_NOT_SUPPORTED_20489A74 =
      "Fetch Metadata is not supported.";

  public static final String EXCEPTION_EXECUTE_BATCH_STATEMENTS_SUCCESSFULLY_38422BA6 =
      "Execute batch statements successfully";

  public static final String EXCEPTION_MODIFY_TEMPLATE_HAS_NOT_BEEN_SUPPORTED_976B19DE =
      "Modify template has not been supported.";

  public static final String EXCEPTION_ARG_HAS_NOT_BEEN_SUPPORTED_F90BAF99 =
      "%shas not been supported.";

  public static final String EXCEPTION_LOGIN_SUCCESSFULLY_1C2EF670 = "Login successfully";

  public static final String EXCEPTION_STATEMENT_ID_NOT_SET_BY_CLIENT_BDA3B354 =
      "statement id not set by client.";

  public static final String EXCEPTION_FAILED_TO_ARG_ON_DATANODE_ARG_EXCEPTION_ARG_87B8946D =
      "Failed to %s on DataNode: %s, exception: %s";

  public static final String EXCEPTION_FAILED_TO_ARG_ON_CONFIGNODE_ARG_EXCEPTION_ARG_CD279F8B =
      "Failed to %s on ConfigNode: %s, exception: %s";

  public static final String
      EXCEPTION_FAIL_TO_CONNECT_TO_AINODE_FROM_DATANODE_ARG_WHEN_EXECUTING_ARG_2DE6EA1D =
          "Fail to connect to AINode from DataNode %s when executing %s.";

  public static final String
      EXCEPTION_EXTERNAL_SERVICE_INSTANCE_IS_NULL_WHEN_STATE_IS_RUNNING_B062C897 =
          "External Service instance is null when state is RUNNING!";

  public static final String EXCEPTION_STACK_TRACE_OF_SHUTDOWN_HOOK_2EB9D12F =
      "Stack trace of shutdown hook:\n";

  public static final String
      EXCEPTION_UNEXPECTED_INTERRUPTION_WHEN_WAITING_TO_REGISTER_TO_THE_CLUSTER_DD7A0BEC =
          "Unexpected interruption when waiting to register to the cluster";

  public static final String EXCEPTION_STACK_TRACE_OF_MAIN_THREAD_0B7EC78B =
      "Stack trace of main thread:\n";

  public static final String LOG_FIND_THE_BAD_FILE_ARG_OVERLAP_WITH_LATTER_FILES_ECF50A14 =
      "-- Find the bad file %s, overlap with latter files.";

  public static final String LOG_FIND_THE_BAD_FILE_ARG_4251BC8D = "-- Find the bad file %s";

  public static final String LOG_DEVICE_ARG_OVERLAP_BETWEEN_FILES_WITH_PREVIOUS_FILE_ARG_781B1DA1 =
      "---- Device %s overlap between files, with previous file %s";

  public static final String
      LOG_TIMESERIES_ARG_OVERLAP_BETWEEN_FILES_WITH_PREVIOUS_FILE_ARG_6DF56DE2 =
          "-------- Timeseries %s overlap between files, with previous file %s";

  public static final String LOG_TIMESERIES_ARG_OVERLAP_BETWEEN_CHUNKS_99A2EA3F =
      "-------- Timeseries %s overlap between chunks";

  public static final String LOG_TIMESERIES_ARG_OVERLAP_BETWEEN_PAGES_E7D98B39 =
      "-------- Timeseries %s overlap between pages";

  public static final String LOG_TIMESERIES_ARG_OVERLAP_WITHIN_ONE_PAGE_A712F779 =
      "-------- Timeseries %s overlap within one page";

  public static final String
      LOG_FAILED_TO_CLEAN_UP_INTERNAL_CLIENT_SESSION_AFTER_CONNECTION_CLOSED_9BD1700E =
          "Failed to clean up internal client session after connection closed";

  public static final String LOG_INVALID_PIVOT_CONFIGURATION_VALUE_FOR_ARG_ARG_KEEPING_ARG_FCB21FF0 =
      "Invalid PIVOT configuration value for {}: {}; keeping {}";
  public static final String
      EXCEPTION_THE_FIRST_RESPONSE_OF_A_FRAGMENTED_FAST_LAST_RESULT_MUST_NOT_BE_COMPLETE_DEF121D5 =
          "The first response of a fragmented Fast LAST result must not be complete";

  public static final String EXCEPTION_INVALID_TABLET_ROW_COUNT_ARG_MAXIMUM_ARG_607C841E =
      "Invalid tablet row count %s, maximum allowed is %s";
  public static final String EXCEPTION_INVALID_TABLET_BUFFER_SIZE_ARG_AVAILABLE_ARG_198A42BC =
      "Invalid tablet buffer size %s bytes, available bytes %s";
  public static final String EXCEPTION_INVALID_TABLET_COLUMN_COUNT_ARG_EXPECTED_ARG_31028900 =
      "Invalid tablet column count %s, expected %s";
  public static final String
      EXCEPTION_INVALID_TABLET_UNCOMPRESSED_LENGTH_ARG_MAXIMUM_ALLOWED_ARG_59F6680B =
          "Invalid tablet uncompressed length %s bytes, maximum allowed is %s bytes";
  public static final String
      EXCEPTION_DECODED_TABLET_ALLOCATION_ARG_BYTES_EXCEEDS_REMAINING_BUDGET_ARG_BYTES_E1B36295 =
          "Decoded tablet allocation %s bytes exceeds remaining budget %s bytes";
  public static final String
      EXCEPTION_INVALID_MQTT_MAX_CONNECTION_VALUE_ARG_EXPECTED_A_POSITIVE_INTEGER_2A2D09AD =
          "Invalid mqtt_max_connection value '%s'. Expected a positive integer.";
}
