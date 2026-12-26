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

package org.apache.iotdb.commons.i18n;

public final class PipeMessages {
  public static final String EXCEPTION_STRICTLY_UNIDIRECTIONAL_AIR_GAP_TRANSPORT_REQUIRES_UDP_78921AF9 =
      "Strictly unidirectional air-gap transport requires UDP.";
  public static final String LOG_STRICTLY_UNIDIRECTIONAL_UDP_TRANSPORT_IS_ENABLED_REQUESTS_ARE_SENT_WITHOUT_ACKNOWLEDGEMENTS_DELIVERY_AND_RECEIVER_ERRORS_CANNOT_BE_CONFIRMED_0A2F4382 =
      "Strictly unidirectional UDP transport is enabled. Requests are sent without acknowledgements; delivery and receiver errors cannot be confirmed.";
  public static final String LOG_AIR_GAP_HANDSHAKE_REQUEST_SENT_ON_SOCKET_ARG_WITHOUT_WAITING_FOR_ACKNOWLEDGEMENT_E1ECD582 =
      "Air gap handshake request sent on socket {} without waiting for acknowledgement.";

  public static final String MESSAGE_SUBSCRIPTION_IS_DISABLED_WHEN_DATA_REGION_CONSENSUS_PROTOCOL_IS_RATIS_194CE431 =
      "Subscription is disabled when data region consensus protocol is Ratis.";

  public static final String MESSAGE_PIPE_DATA_INSERTION_IS_DISABLED_WHEN_DATA_REGION_CONSENSUS_PROTOCOL_IS_RATIS_7D669ECC =
      "Pipe synchronization with data insertion is disabled when data region consensus protocol is Ratis.";

  // ===================== Common / Shared =====================

  public static final String UTILITY_CLASS = "Utility class";

  // ===================== PipeConfig (printAllConfigs) =====================
  // All use SLF4J {} placeholder pattern: "ConfigName: {}"

  public static final String CONFIG_PIPE_HARDLINK_BASE_DIR_NAME = "PipeHardlinkBaseDirName: {}";
  public static final String CONFIG_PIPE_HARDLINK_TSFILE_DIR_NAME =
      "PipeHardlinkTsFileDirName: {}";
  public static final String CONFIG_PIPE_FILE_RECEIVER_FSYNC_ENABLED =
      "PipeFileReceiverFsyncEnabled: {}";
  public static final String CONFIG_PIPE_DATA_STRUCTURE_TABLET_ROW_SIZE =
      "PipeDataStructureTabletRowSize: {}";
  public static final String CONFIG_PIPE_DATA_STRUCTURE_TABLET_SIZE_IN_BYTES =
      "PipeDataStructureTabletSizeInBytes: {}";
  public static final String
      CONFIG_PIPE_DATA_STRUCTURE_TABLET_MEMORY_BLOCK_ALLOCATION_REJECT_THRESHOLD =
          "PipeDataStructureTabletMemoryBlockAllocationRejectThreshold: {}";
  public static final String
      CONFIG_PIPE_DATA_STRUCTURE_TSFILE_MEMORY_BLOCK_ALLOCATION_REJECT_THRESHOLD =
          "PipeDataStructureTsFileMemoryBlockAllocationRejectThreshold: {}";
  public static final String CONFIG_PIPE_TOTAL_FLOATING_MEMORY_PROPORTION =
      "PipeTotalFloatingMemoryProportion: {}";
  public static final String CONFIG_IS_PIPE_ENABLE_MEMORY_CHECK =
      "IsPipeEnableMemoryCheck: {}";
  public static final String CONFIG_PIPE_TSFILE_PARSER_MEMORY = "PipeTsFileParserMemory: {}";
  public static final String CONFIG_PIPE_TSFILE_PARSER_IN_FLIGHT_MAX_NUM =
      "PipeTsFileParserInFlightMaxNum: {}";
  public static final String CONFIG_PIPE_TSFILE_PARSER_IN_FLIGHT_MAX_NUM_PER_PIPE_REGION =
      "PipeTsFileParserInFlightMaxNumPerPipeRegion: {}";
  public static final String CONFIG_SINK_BATCH_MEMORY_INSERT_NODE =
      "SinkBatchMemoryInsertNode: {}";
  public static final String CONFIG_SINK_BATCH_MEMORY_TSFILE = "SinkBatchMemoryTsFile: {}";
  public static final String CONFIG_SEND_TSFILE_READ_BUFFER = "SendTsFileReadBuffer: {}";
  public static final String CONFIG_PIPE_RESERVED_MEMORY_PERCENTAGE =
      "PipeReservedMemoryPercentage: {}";
  public static final String CONFIG_PIPE_MINIMUM_RECEIVER_MEMORY =
      "PipeMinimumReceiverMemory: {}";
  public static final String CONFIG_PIPE_REALTIME_QUEUE_POLL_TSFILE_THRESHOLD =
      "PipeRealTimeQueuePollTsFileThreshold: {}";
  public static final String CONFIG_PIPE_REALTIME_QUEUE_POLL_HISTORICAL_TSFILE_THRESHOLD =
      "PipeRealTimeQueuePollHistoricalTsFileThreshold: {}";
  public static final String CONFIG_PIPE_REALTIME_QUEUE_MAX_WAITING_TSFILE_SIZE =
      "PipeRealTimeQueueMaxWaitingTsFileSize: {}";
  public static final String CONFIG_PIPE_REALTIME_FORCE_DOWNGRADING_ENABLED =
      "PipeRealtimeForceDowngradingEnabled: {}";
  public static final String CONFIG_PIPE_REALTIME_FORCE_DOWNGRADING_PROPORTION =
      "PipeRealtimeForceDowngradingProportion: {}";
  public static final String CONFIG_PIPE_SUBTASK_EXECUTOR_MAX_THREAD_NUM =
      "PipeSubtaskExecutorMaxThreadNum: {}";
  public static final String
      CONFIG_PIPE_SUBTASK_EXECUTOR_BASIC_CHECKPOINT_INTERVAL_BY_CONSUMED_EVENT_COUNT =
          "PipeSubtaskExecutorBasicCheckPointIntervalByConsumedEventCount: {}";
  public static final String
      CONFIG_PIPE_SUBTASK_EXECUTOR_BASIC_CHECKPOINT_INTERVAL_BY_TIME_DURATION =
          "PipeSubtaskExecutorBasicCheckPointIntervalByTimeDuration: {}";
  public static final String CONFIG_PIPE_SUBTASK_EXECUTOR_PENDING_QUEUE_MAX_BLOCKING_TIME_MS =
      "PipeSubtaskExecutorPendingQueueMaxBlockingTimeMs: {}";
  public static final String
      CONFIG_PIPE_SUBTASK_EXECUTOR_CRON_HEARTBEAT_EVENT_INTERVAL_SECONDS =
          "PipeSubtaskExecutorCronHeartbeatEventIntervalSeconds: {}";
  public static final String CONFIG_PIPE_MAX_WAIT_FINISH_TIME = "PipeMaxWaitFinishTime: {}";
  public static final String CONFIG_PIPE_SINK_SUBTASK_SLEEP_INTERVAL_INIT_MS =
      "PipeSinkSubtaskSleepIntervalInitMs: {}";
  public static final String CONFIG_PIPE_SINK_SUBTASK_SLEEP_INTERVAL_MAX_MS =
      "PipeSinkSubtaskSleepIntervalMaxMs: {}";
  public static final String CONFIG_PIPE_SOURCE_ASSIGNER_DISRUPTOR_RING_BUFFER_SIZE =
      "PipeSourceAssignerDisruptorRingBufferSize: {}";
  public static final String
      CONFIG_PIPE_SOURCE_ASSIGNER_DISRUPTOR_RING_BUFFER_ENTRY_SIZE_IN_BYTES =
          "PipeSourceAssignerDisruptorRingBufferEntrySizeInBytes: {}";
  public static final String CONFIG_PIPE_SOURCE_MATCHER_CACHE_SIZE =
      "PipeSourceMatcherCacheSize: {}";
  public static final String CONFIG_PIPE_SINK_HANDSHAKE_TIMEOUT_MS =
      "PipeSinkHandshakeTimeoutMs: {}";
  public static final String CONFIG_PIPE_SINK_TRANSFER_TIMEOUT_MS =
      "PipeSinkTransferTimeoutMs: {}";
  public static final String CONFIG_PIPE_SINK_READ_FILE_BUFFER_SIZE =
      "PipeSinkReadFileBufferSize: {}";
  public static final String CONFIG_PIPE_SINK_READ_FILE_BUFFER_MEMORY_CONTROL_ENABLED =
      "PipeSinkReadFileBufferMemoryControlEnabled: {}";
  public static final String CONFIG_PIPE_SINK_RETRY_INTERVAL_MS =
      "PipeSinkRetryIntervalMs: {}";
  public static final String CONFIG_PIPE_SINK_RPC_THRIFT_COMPRESSION_ENABLED =
      "PipeSinkRPCThriftCompressionEnabled: {}";
  public static final String CONFIG_PIPE_LEADER_CACHE_MEMORY_USAGE_PERCENTAGE =
      "PipeLeaderCacheMemoryUsagePercentage: {}";
  public static final String CONFIG_PIPE_MAX_ALIGNED_SERIES_CHUNK_SIZE_IN_ONE_BATCH =
      "PipeMaxAlignedSeriesChunkSizeInOneBatch: {}";
  public static final String CONFIG_PIPE_LISTENING_QUEUE_TRANSFER_SNAPSHOT_THRESHOLD =
      "PipeListeningQueueTransferSnapshotThreshold: {}";
  public static final String CONFIG_PIPE_SNAPSHOT_EXECUTION_MAX_BATCH_SIZE =
      "PipeSnapshotExecutionMaxBatchSize: {}";
  public static final String CONFIG_PIPE_REMAINING_TIME_COMMIT_AUTO_SWITCH_SECONDS =
      "PipeRemainingTimeCommitAutoSwitchSeconds: {}";
  public static final String CONFIG_PIPE_REMAINING_TIME_COMMIT_RATE_AVERAGE_TIME =
      "PipeRemainingTimeCommitRateAverageTime: {}";
  public static final String CONFIG_PIPE_REMAINING_INSERT_EVENT_COUNT_AVERAGE =
      "PipePipeRemainingInsertEventCountAverage: {}";
  public static final String CONFIG_PIPE_TSFILE_SCAN_PARSING_THRESHOLD =
      "PipeTsFileScanParsingThreshold(): {}";
  public static final String CONFIG_PIPE_TRANSFER_TSFILE_SYNC = "PipeTransferTsFileSync: {}";
  public static final String CONFIG_PIPE_CHECK_ALL_SYNC_CLIENT_LIVE_TIME_INTERVAL_MS =
      "PipeCheckAllSyncClientLiveTimeIntervalMs: {}";
  public static final String CONFIG_PIPE_DYNAMIC_MEMORY_HISTORY_WEIGHT =
      "PipeDynamicMemoryHistoryWeight: {}";
  public static final String CONFIG_PIPE_DYNAMIC_MEMORY_ADJUSTMENT_THRESHOLD =
      "PipeDynamicMemoryAdjustmentThreshold: {}";
  public static final String
      CONFIG_PIPE_THRESHOLD_ALLOCATION_STRATEGY_MAXIMUM_MEMORY_INCREMENT_RATIO =
          "PipeThresholdAllocationStrategyMaximumMemoryIncrementRatio: {}";
  public static final String CONFIG_PIPE_THRESHOLD_ALLOCATION_STRATEGY_LOW_USAGE_THRESHOLD =
      "PipeThresholdAllocationStrategyLowUsageThreshold: {}";
  public static final String
      CONFIG_PIPE_THRESHOLD_ALLOCATION_STRATEGY_FIXED_MEMORY_HIGH_USAGE_THRESHOLD =
          "PipeThresholdAllocationStrategyFixedMemoryHighUsageThreshold: {}";
  public static final String
      CONFIG_PIPE_ASYNC_SINK_FORCED_RETRY_TSFILE_EVENT_QUEUE_SIZE_THRESHOLD =
          "PipeAsyncSinkForcedRetryTsFileEventQueueSizeThreshold: {}";
  public static final String
      CONFIG_PIPE_ASYNC_SINK_FORCED_RETRY_TABLET_EVENT_QUEUE_SIZE_THRESHOLD =
          "PipeAsyncSinkForcedRetryTabletEventQueueSizeThreshold: {}";
  public static final String
      CONFIG_PIPE_ASYNC_SINK_FORCED_RETRY_TOTAL_EVENT_QUEUE_SIZE_THRESHOLD =
          "PipeAsyncSinkForcedRetryTotalEventQueueSizeThreshold: {}";
  public static final String CONFIG_PIPE_ASYNC_SINK_MAX_RETRY_EXECUTION_TIME_MS_PER_CALL =
      "PipeAsyncSinkMaxRetryExecutionTimeMsPerCall: {}";
  public static final String CONFIG_PIPE_ASYNC_SINK_RETRY_MAX_DURATION_MS =
      "PipeAsyncSinkRetryMaxDurationMs: {}";
  public static final String CONFIG_PIPE_ASYNC_SINK_RETRY_PROBE_INTERVAL_MS =
      "PipeAsyncSinkRetryProbeIntervalMs: {}";
  public static final String CONFIG_PIPE_ASYNC_SINK_SELECTOR_NUMBER =
      "PipeAsyncSinkSelectorNumber: {}";
  public static final String CONFIG_PIPE_ASYNC_SINK_MAX_CLIENT_NUMBER =
      "PipeAsyncSinkMaxClientNumber: {}";
  public static final String CONFIG_PIPE_ASYNC_SINK_MAX_TSFILE_CLIENT_NUMBER =
      "PipeAsyncSinkMaxTsFileClientNumber: {}";
  public static final String CONFIG_PIPE_SEND_TSFILE_RATE_LIMIT_BYTES_PER_SECOND =
      "PipeSendTsFileRateLimitBytesPerSecond: {}";
  public static final String CONFIG_PIPE_ALL_SINKS_RATE_LIMIT_BYTES_PER_SECOND =
      "PipeAllSinksRateLimitBytesPerSecond: {}";
  public static final String CONFIG_RATE_LIMITER_HOT_RELOAD_CHECK_INTERVAL_MS =
      "RateLimiterHotReloadCheckIntervalMs: {}";
  public static final String CONFIG_PIPE_SINK_REQUEST_SLICE_THRESHOLD_BYTES =
      "PipeSinkRequestSliceThresholdBytes: {}";
  public static final String CONFIG_SEPERATED_PIPE_HEARTBEAT_ENABLED =
      "SeperatedPipeHeartbeatEnabled: {}";
  public static final String CONFIG_PIPE_HEARTBEAT_INTERVAL_SECONDS_FOR_COLLECTING_PIPE_META =
      "PipeHeartbeatIntervalSecondsForCollectingPipeMeta: {}";
  public static final String CONFIG_PIPE_META_SYNCER_INITIAL_SYNC_DELAY_MINUTES =
      "PipeMetaSyncerInitialSyncDelayMinutes: {}";
  public static final String CONFIG_PIPE_META_SYNCER_SYNC_INTERVAL_MINUTES =
      "PipeMetaSyncerSyncIntervalMinutes: {}";
  public static final String
      CONFIG_PIPE_META_SYNCER_AUTO_RESTART_PIPE_CHECK_INTERVAL_ROUND =
          "PipeMetaSyncerAutoRestartPipeCheckIntervalRound: {}";
  public static final String CONFIG_PIPE_AUTO_RESTART_ENABLED = "PipeAutoRestartEnabled: {}";
  public static final String CONFIG_PIPE_AIR_GAP_RECEIVER_ENABLED =
      "PipeAirGapReceiverEnabled: {}";
  public static final String CONFIG_PIPE_AIR_GAP_RECEIVER_PORT = "PipeAirGapReceiverPort: {}";
  public static final String CONFIG_PIPE_AIR_GAP_SINK_TABLET_TIMEOUT_MS =
      "PipeAirGapSinkTabletTimeoutMs: {}";
  public static final String CONFIG_PIPE_RECEIVER_LOGIN_PERIODIC_VERIFICATION_INTERVAL_MS =
      "PipeReceiverLoginPeriodicVerificationIntervalMs: {}";
  public static final String CONFIG_PIPE_RECEIVER_ACTUAL_TO_ESTIMATED_MEMORY_RATIO =
      "PipeReceiverActualToEstimatedMemoryRatio: {}";
  public static final String CONFIG_PIPE_RECEIVER_REQ_DECOMPRESSED_MAX_LENGTH_IN_BYTES =
      "PipeReceiverReqDecompressedMaxLengthInBytes: {}";
  public static final String CONFIG_PIPE_AIR_GAP_RECEIVER_MAX_PAYLOAD_SIZE_IN_BYTES =
      "PipeAirGapReceiverMaxPayloadSizeInBytes: {}";
  public static final String
      CONFIG_PIPE_AIR_GAP_RECEIVER_PRE_AUTH_COMPRESSED_MAX_DECOMPRESSED_LENGTH_IN_BYTES =
          "PipeAirGapReceiverPreAuthCompressedMaxDecompressedLengthInBytes: {}";
  public static final String CONFIG_PIPE_RECEIVER_LOAD_CONVERSION_ENABLED =
      "PipeReceiverLoadConversionEnabled: {}";
  public static final String CONFIG_PIPE_PERIODICAL_LOG_MIN_INTERVAL_SECONDS =
      "LoggerPeriodicalLogMinIntervalSeconds: {}";
  public static final String CONFIG_PIPE_RETRY_LOCALLY_FOR_PARALLEL_OR_USER_CONFLICT =
      "PipeRetryLocallyForParallelOrUserConflict: {}";
  public static final String CONFIG_PIPE_META_REPORT_MAX_LOG_NUM_PER_ROUND =
      "PipeMetaReportMaxLogNumPerRound: {}";
  public static final String CONFIG_PIPE_META_REPORT_MAX_LOG_INTERVAL_ROUNDS =
      "PipeMetaReportMaxLogIntervalRounds: {}";
  public static final String CONFIG_PIPE_TSFILE_PIN_MAX_LOG_NUM_PER_ROUND =
      "PipeTsFilePinMaxLogNumPerRound: {}";
  public static final String CONFIG_PIPE_TSFILE_PIN_MAX_LOG_INTERVAL_ROUNDS =
      "PipeTsFilePinMaxLogIntervalRounds: {}";
  public static final String CONFIG_PIPE_LOGGER_CACHE_MAX_SIZE_IN_BYTES =
      "LoggerCacheMaxSizeInBytes: {}";
  public static final String CONFIG_PIPE_MEMORY_MANAGEMENT_ENABLED =
      "PipeMemoryManagementEnabled: {}";
  public static final String CONFIG_PIPE_MEMORY_ALLOCATE_MAX_RETRIES =
      "PipeMemoryAllocateMaxRetries: {}";
  public static final String CONFIG_PIPE_MEMORY_ALLOCATE_RETRY_INTERVAL_IN_MS =
      "PipeMemoryAllocateRetryIntervalInMs: {}";
  public static final String CONFIG_PIPE_MEMORY_ALLOCATE_MIN_SIZE_IN_BYTES =
      "PipeMemoryAllocateMinSizeInBytes: {}";
  public static final String CONFIG_PIPE_MEMORY_ALLOCATE_FOR_TSFILE_SEQUENCE_READER_IN_BYTES =
      "PipeMemoryAllocateForTsFileSequenceReaderInBytes: {}";
  public static final String CONFIG_PIPE_MEMORY_EXPANDER_INTERVAL_SECONDS =
      "PipeMemoryExpanderIntervalSeconds: {}";
  public static final String CONFIG_PIPE_CHECK_MEMORY_ENOUGH_INTERVAL_MS =
      "PipeCheckMemoryEnoughIntervalMs: {}";
  public static final String CONFIG_TWO_STAGE_AGGREGATE_MAX_COMBINER_LIVE_TIME_IN_MS =
      "TwoStageAggregateMaxCombinerLiveTimeInMs: {}";
  public static final String CONFIG_TWO_STAGE_AGGREGATE_DATA_REGION_INFO_CACHE_TIME_IN_MS =
      "TwoStageAggregateDataRegionInfoCacheTimeInMs: {}";
  public static final String CONFIG_TWO_STAGE_AGGREGATE_SENDER_END_POINTS_CACHE_IN_MS =
      "TwoStageAggregateSenderEndPointsCacheInMs: {}";
  public static final String CONFIG_PIPE_EVENT_REFERENCE_TRACKING_ENABLED =
      "PipeEventReferenceTrackingEnabled: {}";
  public static final String CONFIG_PIPE_EVENT_REFERENCE_ELIMINATE_INTERVAL_SECONDS =
      "PipeEventReferenceEliminateIntervalSeconds: {}";
  public static final String CONFIG_PIPE_AUTO_SPLIT_FULL_ENABLED =
      "PipeAutoSplitFullEnabled: {}";

  // ===================== PipePluginAgent =====================

  public static final String FAILED_TO_CLOSE_TEMPORARY_SOURCE =
      "Failed to close temporary source: {}";
  public static final String FAILED_TO_CLOSE_TEMPORARY_PROCESSOR =
      "Failed to close temporary processor: {}";
  public static final String FAILED_TO_CLOSE_TEMPORARY_CONNECTOR =
      "Failed to close temporary connector: {}";

  // ===================== PipePluginExecutableManager =====================

  public static final String FAILED_TO_READ_MD5_FOR_PIPE_PLUGIN =
      "Failed to read md5 from txt file for pipe plugin {}";

  // ===================== AbstractPipePeriodicalJobExecutor =====================

  public static final String PERIODICAL_JOB_FAILED = "Periodical job {} failed.";
  public static final String PERIODICAL_JOB_REGISTERED =
      "Pipe periodical job {} is registered successfully. Interval: {} seconds.";
  public static final String PERIODICAL_JOB_EXECUTOR_STARTED =
      "Pipe periodical job executor is started successfully.";
  public static final String PERIODICAL_JOB_EXECUTOR_STOPPED =
      "Pipe periodical job executor is stopped successfully.";
  public static final String PERIODICAL_JOBS_CLEARED =
      "All pipe periodical jobs are cleared successfully.";

  // ===================== PipeTaskAgent =====================

  public static final String NOT_ENOUGH_MEMORY_FOR_PIPE = "Not enough memory for pipe.";
  public static final String NOT_ENOUGH_MEMORY_FOR_PIPE_FORMAT =
      NOT_ENOUGH_MEMORY_FOR_PIPE
          + " Need memory: %d bytes, free memory: %d bytes, "
          + "reserved memory: %d bytes, total memory: %d bytes";
  public static final String NOT_ENOUGH_FLOATING_MEMORY_FOR_PIPE_FORMAT =
      NOT_ENOUGH_MEMORY_FOR_PIPE
          + " Need floating memory: %d bytes, free floating memory: %d bytes";
  public static final String UNKNOWN_PIPE_STATUS = "Unknown pipe status %s for pipe %s";
  public static final String UNEXPECTED_PIPE_STATUS = "Unexpected pipe status %s: ";
  public static final String INTERRUPTED_ACQUIRING_READ_LOCK =
      "Interruption during requiring pipeMetaKeeper read lock.";
  public static final String INTERRUPTED_ACQUIRING_WRITE_LOCK =
      "Interruption during requiring pipeMetaKeeper write lock.";
  public static final String FAILED_TO_HANDLE_SINGLE_PIPE_META_CHANGES =
      "Failed to handle single pipe meta changes for {}";
  public static final String FAILED_TO_HANDLE_SINGLE_PIPE_META_CHANGES_FORMAT =
      "Failed to handle single pipe meta changes for %s, because %s";
  public static final String FAILED_TO_DROP_PIPE = "Failed to drop pipe {}";
  public static final String FAILED_TO_DROP_PIPE_FORMAT =
      "Failed to drop pipe %s, because %s";
  public static final String FAILED_TO_ACQUIRE_LOCK_DROPPING_ALL =
      "Failed to acquire lock when dropping all pipe tasks, will skip dropping";
  public static final String FAILED_TO_DROP_PIPE_WITH_CREATION_TIME =
      "Failed to drop pipe {} with creation time {}";
  public static final String STOPPED_ALL_PIPES_WITH_CRITICAL_EXCEPTION =
      "Stopped all pipes with critical exception.";
  public static final String FAILED_TO_STOP_ALL_PIPES_RETRY =
      "Failed to stop all pipes with critical exception, retry count: {}.";
  public static final String INTERRUPTED_STOPPING_ALL_PIPES =
      "Interrupted when trying to stop all pipes with critical exception, exception message: {}";
  public static final String FAILED_TO_STOP_ALL_PIPES =
      "Failed to stop all pipes with critical exception, exception message: {}";
  public static final String FAILED_TO_HANDLE_PIPE_META_CHANGES_FORMAT =
      "Failed to handle pipe meta changes for %s, because %s";
  public static final String FAILED_TO_HANDLE_PIPE_META_CHANGES_LOG =
      "Failed to handle pipe meta changes for %s";
  public static final String CREATE_PIPE_FAILED_ENCRYPTION =
      "Failed to create Pipe %s because TSFile is configured with encryption, which prohibits the use of Pipe";
  public static final String PIPE_ALREADY_CREATED =
      "Pipe {} (creation time = {}) has already been created. Current status = {}. Skip creating.";
  public static final String PIPE_ALREADY_DROPPED_RECREATING =
      "Pipe {} (creation time = {}) has already been dropped, "
          + "but the pipe task meta has not been cleaned up. "
          + "Current status = {}. Try dropping the pipe and recreating it.";
  public static final String PIPE_ALREADY_DROPPED_SKIP_NO_CREATION_TIME =
      "Pipe {} has already been dropped or has not been created. Skip dropping.";
  public static final String PIPE_ALREADY_DROPPED_SKIP_STARTING =
      "Pipe {} (creation time = {}) has already been dropped or has not been created. "
          + "Skip starting.";
  public static final String PIPE_ALREADY_DROPPED_SKIP_STOPPING =
      "Pipe {} (creation time = {}) has already been dropped or has not been created. "
          + "Skip stopping.";
  public static final String PIPE_CREATION_TIME_MISMATCH_STARTING =
      "Pipe {} (creation time = {}) has been created but does not match "
          + "the creation time ({}) in startPipe request. Skip starting.";
  public static final String PIPE_CREATION_TIME_MISMATCH_STOPPING =
      "Pipe {} (creation time = {}) has been created but does not match "
          + "the creation time ({}) in stopPipe request. Skip stopping.";
  public static final String PIPE_CREATION_TIME_MISMATCH_DROPPING =
      "Pipe {} (creation time = {}) has been created but does not match "
          + "the creation time ({}) in dropPipe request. Skip dropping.";
  public static final String PIPE_STARTED_CURRENT_STATUS =
      "Pipe {} (creation time = {}) has been created. Current status = {}. Starting.";
  public static final String PIPE_ALREADY_STARTED =
      "Pipe {} (creation time = {}) has already been started. Current status = {}. "
          + "Skip starting.";
  public static final String PIPE_ALREADY_DROPPED_SKIP_STARTING_STATUS =
      "Pipe {} (creation time = {}) has already been dropped. Current status = {}. "
          + "Skip starting.";
  public static final String PIPE_ALREADY_STOPPED =
      "Pipe {} (creation time = {}) has already been stopped. Current status = {}. "
          + "Skip stopping.";
  public static final String PIPE_RUNNING_STOPPING =
      "Pipe {} (creation time = {}) has been started. Current status = {}. Stopping.";
  public static final String PIPE_ALREADY_DROPPED_SKIP_STOPPING_STATUS =
      "Pipe {} (creation time = {}) has already been dropped. Current status = {}. "
          + "Skip stopping.";
  public static final String CREATE_ALL_PIPE_TASKS =
      "Create all pipe tasks on Pipe {} successfully within {} ms";
  public static final String DROP_ALL_PIPE_TASKS =
      "Drop all pipe tasks on Pipe {} successfully within {} ms";
  public static final String START_ALL_PIPE_TASKS =
      "Start all pipe tasks on Pipe {} successfully within {} ms";
  public static final String STOP_ALL_PIPE_TASKS =
      "Stop all pipe tasks on Pipe {} successfully within {} ms";
  public static final String PIPE_ALREADY_DROPPED_OR_NOT_CREATED_SKIP =
      "Pipe {} (creation time = {}) has already been dropped or has not been created. "
          + "Skip dropping.";
  public static final String PIPE_STOPPED_CRITICAL_EXCEPTION =
      "Pipe %s (creation time = %s) will be stopped because of critical exception "
          + "(occurred time %s) in connector %s.";
  public static final String PIPE_WAS_STOPPED_CRITICAL_EXCEPTION =
      "Pipe %s (creation time = %s) was stopped because of critical exception "
          + "(occurred time %s).";
  public static final String
      LOG_FAILED_TO_START_THE_TASK_OF_CONSENSUS_GROUP_ARG_FOR_PIPE_ARG_THE_TASK_IS_DROPPED_AND_WILL_BE_RECREATED_BY_THE_FOLLOWING_META_SYNC_7594577C =
          "Failed to start the task of consensus group {} for pipe {}. The task is dropped and "
              + "will be recreated by the following meta sync.";
  public static final String
      LOG_FAILED_TO_DROP_THE_TASK_OF_CONSENSUS_GROUP_ARG_FOR_PIPE_ARG_AFTER_IT_FAILED_TO_START_394297EC =
          "Failed to drop the task of consensus group {} for pipe {} after it failed to start.";

  // ===================== PipeEventCommitManager =====================

  public static final String PIPE_COMMITTER_REGISTERED =
      "Pipe committer registered for pipe on region: {}";
  public static final String PIPE_COMMITTER_OVERWRITING =
      "Pipe with same name is already registered on this region, overwriting: {}";
  public static final String PIPE_COMMITTER_DEREGISTERED =
      "Pipe committer deregistered for pipe on region: {}";

  // ===================== BlockingPendingQueue =====================

  public static final String PENDING_QUEUE_PUT_INTERRUPTED =
      "pending queue put is interrupted.";
  public static final String PENDING_QUEUE_POLL_INTERRUPTED =
      "pending queue poll is interrupted.";

  // ===================== PipeSubtaskExecutor =====================

  public static final String SUBTASK_ALREADY_REGISTERED =
      "The subtask {} is already registered.";
  public static final String SUBTASK_NOT_REGISTERED = "The subtask {} is not registered.";
  public static final String SUBTASK_ALREADY_RUNNING = "The subtask {} is already running.";
  public static final String
      EXCEPTION_TIMED_OUT_AFTER_ARG_MS_WAITING_FOR_THE_FIRST_EXECUTION_OF_SUBTASK_ARG_71E546A8 =
          "Timed out after %d ms waiting for the first execution of subtask %s";
  public static final String
      LOG_FIRST_EXECUTION_OF_SUBTASK_ARG_DID_NOT_START_BEFORE_THE_PIPE_TASK_STARTUP_DEADLINE_AE1C5F39 =
          "First execution of subtask {} did not start before the pipe task startup deadline.";
  public static final String SUBTASK_STARTED = "The subtask {} is started to submit self.";
  public static final String SUBTASK_CLOSED = "The subtask {} is closed successfully.";
  public static final String
      LOG_FAILED_TO_SUBMIT_THE_SUBTASK_ARG_BECAUSE_THE_EXECUTOR_HAS_BEEN_SHUT_DOWN_198335BE =
          "Failed to submit the subtask {} because the executor has been shut down.";
  public static final String SUBTASK_CLOSE_FAILED = "Failed to close the subtask {}.";
  public static final String LOG_FAILED_TO_START_THE_SUBTASK_DD3FC1BA =
      "Failed to start the subtask {}.";
  public static final String
      EXCEPTION_THE_SUBTASK_CAN_NOT_BE_STARTED_BECAUSE_THE_EXECUTOR_HAS_BEEN_SHUT_DOWN_9989B212 =
          "The subtask can not be started because the executor has been shut down.";

  // ===================== PipeReportableSubtask =====================

  public static final String ON_FAILURE_IGNORED_PIPE_DROPPED =
      "onFailure in pipe subtask, ignored because pipe is dropped.";
  public static final String INTERRUPTED_WAITING_HIGH_PRIORITY =
      "Interrupted while waiting for the high priority lock task.";
  public static final String FAILED_TO_EXECUTE_SUBTASK =
      "Failed to execute subtask {} (creation time: {}, simple class: {}), because of {}. Will retry for {} times.";
  public static final String RETRY_EXECUTING_SUBTASK =
      "Retry executing subtask {} (creation time: {}, simple class: {}), retry count [{}/{}], last exception: {}";
  public static final String INTERRUPTED_RETRYING_SUBTASK =
      "Interrupted when retrying to execute subtask {} (creation time: {}, simple class: {})";
  public static final String SUBTASK_RETRY_EXCEEDED_FORMAT =
      "Failed to execute subtask %s (creation time: %s, simple class: %s), "
          + "retry count exceeds the max retry times %d, last exception: %s, root cause: %s";
  public static final String SUBTASK_EXCEPTION_REPORTED =
      "The last event is an instance of EnrichedEvent, so the exception is reported. "
          + "Stopping current pipe subtask {} (creation time: {}, simple class: {}) locally... "
          + "Status shown when query the pipe will be 'STOPPED'. "
          + "Please restart the task by executing 'START PIPE' manually if needed.";
  public static final String FAILED_TO_EXECUTE_SUBTASK_RETRY_FOREVER =
      "Failed to execute subtask {} (creation time: {}, simple class: {}), "
          + "because of {}. Will retry forever.";
  public static final String RETRY_EXECUTING_SUBTASK_FOREVER =
      "Retry executing subtask {} (creation time: {}, simple class: {}), retry count {}, last exception: {}";
  public static final String PATTERN_INCLUSION_CANNOT_BE_USED_WITH_PATTERN_OR_PATH =
      "Pipe: %s cannot be used together with %s or %s.";
  public static final String PATTERN_INCLUSION_CANNOT_BE_USED_WITH_PATH_EXCLUSION =
      "Pipe: %s cannot be used together with %s.";
  public static final String PATH_AND_PATTERN_CANNOT_BE_USED_TOGETHER =
      "Pipe: %s and %s cannot be used together.";
  public static final String PARAMETER_ONLY_SUPPORTS_SINGLE_PATTERN =
      "Pipe: The parameter %s only supports a single pattern now.";
  public static final String FAILED_TO_PERFORM_PATTERN_COVERAGE_CHECK =
      "Pipe: Failed to perform pattern coverage check for inclusion [{}] and exclusion [{}].";
  public static final String EXCLUSION_PATTERN_FULLY_COVERS_INCLUSION_PATTERN =
      "Pipe: The provided exclusion pattern fully covers the inclusion pattern. This pipe pattern will match nothing. Inclusion: [%s], Exclusion: [%s]";
  public static final String EXCLUSION_PATTERN_COVERS_PART_OF_INCLUSION_PATHS =
      "Pipe: The provided exclusion pattern covers {} out of {} inclusion paths. These paths will be excluded. Inclusion: [{}], Exclusion: [{}]";

  // ===================== PipeAbstractSinkSubtask =====================

  public static final String ON_FAILURE_IGNORED_CONNECTOR_DROPPED =
      "onFailure in pipe transfer, ignored because the connector subtask is dropped.";
  public static final String ON_FAILURE_IGNORED_EVENT_RELEASED =
      "onFailure in pipe transfer, ignored because the failure event is released.";
  public static final String ON_FAILURE_IGNORED_EVENT_PIPE_DROPPED =
      "onFailure in pipe transfer, ignored because the failure event's pipe is dropped.";
  public static final String NON_CRITICAL_EXCEPTION_WILL_THROW_CRITICAL =
      "A non PipeRuntimeSinkCriticalException occurred, will throw a PipeRuntimeSinkCriticalException.";
  public static final String PIPE_CONNECTION_EXCEPTION_RETRYING =
      "PipeConnectionException occurred, %s retries to handshake with the target system. Root cause: %s.";
  public static final String HANDSHAKE_SUCCESS = "{} handshakes with the target system successfully.";
  public static final String HANDSHAKE_FAILED_RETRYING =
      "{} failed to handshake with the target system for {} times, "
          + "will retry at most {} times. Root cause: {}.";
  public static final String INTERRUPTED_WHILE_SLEEPING_RETRY_HANDSHAKE =
      "Interrupted while sleeping, will retry to handshake with the target system.";
  public static final String HANDSHAKE_FAILED_STOPPING =
      "{} failed to handshake with the target system after {} times, "
          + "stopping current subtask {} (creation time: {}, simple class: {}). "
          + "Status shown when query the pipe will be 'STOPPED'. "
          + "Please restart the task by executing 'START PIPE' manually if needed.";
  public static final String TEMPORARILY_OUT_OF_MEMORY =
      "Temporarily out of memory in pipe event transferring, will wait for the memory to release.";
  public static final String EXCEPTION_IN_PIPE_TRANSFER_FORMAT =
      "Exception in pipe transfer, subtask: %s, last event: %s, root cause: %s";
  public static final String EXCEPTION_IN_PIPE_TRANSFER_IGNORED =
      "Exception in pipe transfer, ignored because the sink subtask is dropped.{}";
  public static final String PIPE_EXCEPTION_IGNORED =
      "{} in pipe transfer, ignored because the connector subtask is dropped.{}";

  // ===================== PipeCompressorFactory =====================

  public static final String COMPRESSOR_CONFIG_NULL = "PipeCompressorConfig is null";
  public static final String COMPRESSOR_CONFIG_NAME_NULL =
      "PipeCompressorConfig.getName() is null";
  public static final String CREATE_ZSTD_COMPRESSOR =
      "Create new PipeZSTDCompressor with level: {}";
  public static final String COMPRESSOR_NOT_FOUND_BY_NAME =
      "PipeCompressor not found for name: %s";
  public static final String COMPRESSOR_NOT_FOUND_BY_INDEX =
      "PipeCompressor not found for index: %s";

  // ===================== PipeTransferSliceReqHandler =====================

  public static final String INVALID_STATE_SLICE =
      "Invalid state: orderId={}, originReqType={}, originBodySize={}, sliceCount={}, sliceBodies.size={}";
  public static final String ORDER_ID_MISMATCH =
      "Order ID mismatch: expected {}, actual {}";
  public static final String SLICE_COUNT_MISMATCH =
      "Slice count mismatch: expected {}, actual {}";

  // ===================== IoTDBSink =====================

  public static final String IOTDB_SINK_NODE_URLS = "IoTDBSink nodeUrls: {}";
  public static final String IOTDB_SINK_TABLET_BATCH_MODE =
      "IoTDBSink isTabletBatchModeEnabled: {}";
  public static final String IOTDB_SINK_MARK_AS_PIPE_REQUEST =
      "IoTDBSink shouldMarkAsPipeRequest: {}";
  public static final String IOTDB_SINK_SKIP_IF_NO_PRIVILEGES =
      "IoTDBSink skipIfNoPrivileges: {}";
  public static final String HOST_CANNOT_BE_EMPTY = "host cannot be empty";
  public static final String PORT_CANNOT_BE_EMPTY = "port cannot be empty";

  // ===================== IoTDBSslSyncSink =====================

  public static final String SSL_TRUST_STORE_PAIR_REQUIRED_WHEN_SSL_ENABLED =
      "When ssl transport is enabled, specify a complete trust-store pair under the same "
          + "alias: %s and %s, %s and %s, or %s and %s";
  public static final String SSL_KEY_STORE_PATH_AND_PASSWORD_MUST_BE_SPECIFIED_TOGETHER =
      "SSL key-store path and password must be specified together under the same "
          + "alias: %s and %s, %s and %s, or %s and %s";
  public static final String EXCEPTION_IOTDB_ASYNC_CLIENT_MANAGER_HAS_BEEN_CLOSED_8AD35373 =
      "IoTDB async client manager has been closed";
  public static final String SYNC_CLIENT_MANAGER_CLOSED =
      "IoTDB sync client manager has been closed";
  public static final String REDIRECT_FILE_POSITION = "Redirect file position to {}.";

  // ===================== IoTDBAirGapSink =====================

  public static final String AIR_GAP_CUSTOMIZED_HANDSHAKE_TIMEOUT =
      "IoTDBAirGapConnector is customized with handshakeTimeoutMs: {}.";
  public static final String AIR_GAP_CUSTOMIZED_E_LANGUAGE =
      "IoTDBAirGapConnector is customized with eLanguageEnable: {}.";
  public static final String
      EXCEPTION_AIR_GAP_UDP_DATAGRAM_SIZE_ARG_EXCEEDS_CONFIGURED_PACKET_SIZE_ARG_559D0654 =
          "Air gap UDP datagram size %d exceeds configured packet size %d.";
  public static final String EXCEPTION_TIMED_OUT_WAITING_FOR_THE_MATCHING_AIR_GAP_ACK_DD2F3706 =
      "Timed out waiting for the matching air-gap ACK.";
  public static final String
      EXCEPTION_AIR_GAP_UDP_PACKET_SIZE_ARG_IS_TOO_SMALL_TO_TRANSFER_SLICED_REQUESTS_722B32AB =
          "Air gap UDP packet size %d is too small to transfer sliced requests.";
  public static final String CONNECTED_TO_TARGET_SERVER =
      "Successfully connected to target server ip: {}, port: {}.";
  public static final String FAILED_TO_CLOSE_SOCKET =
      "Failed to close socket with target server ip: {}, port: {}, because: {}. Ignore it.";
  public static final String FAILED_TO_CONNECT_TO_TARGET =
      "Failed to connect to target server ip: {}, port: {}, because: {}. Ignore it.";
  public static final String HANDSHAKE_ERROR_RECEIVING_END =
      "Handshake error occurs. It may be caused by an error on the receiving end. Ignore it. Root cause: {}.";
  public static final String HANDSHAKE_ERROR_WITH_TARGET =
      "Handshake error with target server, endpoint: %s";
  public static final String HANDSHAKE_SUCCESS_SOCKET = "Handshake success. Socket: {}";
  public static final String FAILED_TO_CLOSE_CLIENT = "Failed to close client {}.";
  public static final String UNKNOWN_LOAD_BALANCE_STRATEGY =
      "Unknown load balance strategy: {}, use round-robin strategy instead.";

  // ===================== IoTDBSyncClientManager =====================

  public static final String CLIENT_CLOSED = "Client {}:{} closed.";
  public static final String FAILED_TO_CLOSE_CLIENT_ENDPOINT =
      "Failed to close client {}:{}, because: {}.";
  public static final String FAILED_TO_INIT_CLIENT =
      "Failed to initialize client with target server ip: %s, port: %s, because %s";

  // ===================== IoTDBNonDataRegionSource =====================

  public static final String CANNOT_GET_NEWEST_SNAPSHOT =
      "Cannot get the newest snapshot after triggering one.";

  // ===================== PipeInclusionOptions =====================

  public static final String ILLEGAL_PATH_INITIALIZING_OPTIONS =
      "Illegal path encountered when initializing LEGAL_OPTIONS.";

  // ===================== IoTDBTreePattern / TablePattern =====================

  public static final String ILLEGAL_IOTDB_PIPE_PATTERN =
      "Illegal IoTDBPipePattern: %s";
  // ===================== ConcurrentIterableLinkedQueue =====================

  public static final String NULL_ELEMENT_NOT_ALLOWED = "Null element is not allowed.";
  public static final String CALLING_NEXT_ON_CLOSED_ITERATOR =
      "Calling next() to a closed iterator, will return null.";
  public static final String INTERRUPTED_WAITING_FOR_NEXT =
      "Interrupted while waiting for next element.";

  // ===================== PlainQueueSerializer =====================

  public static final String FAILED_TO_LOAD_SNAPSHOT = "Failed to load snapshot.";

  // ===================== AbstractSerializableListeningQueue =====================

  public static final String UNKNOWN_SERIALIZER_TYPE =
      "Unknown serializer type: %s";

  // ===================== EnrichedEvent =====================

  // ===================== PipeEventCommitMetrics =====================


  // ===================== PipePhantomReferenceManager =====================

  public static final String CLEAN_PHANTOM_REFERENCES =
      "Clean {} pipe phantom reference(s) successfully within {} ms, remaining reference count: {}";
  public static final String REMAINING_PHANTOM_REFERENCE_COUNT =
      "Remaining pipe phantom reference count: {}";
  public static final String PIPE_EVENT_RESOURCE_LEAK =
      "PIPE EVENT RESOURCE LEAK DETECTED ({}): {}";

  // ===================== PipeSnapshotResourceManager =====================

  public static final String CANNOT_FIND_SNAPSHOT_PATH =
      "Cannot find correct target snapshot path in pipe dir for {}";
  public static final String CANNOT_FIND_SNAPSHOT_PATH_EXCEPTION =
      "Cannot find correct target snapshot path in pipe dir for %s";

  // ===================== IoTDBReceiverAgent =====================

  public static final String CLEAN_RECEIVER_DIR_SUCCESS =
      "Clean pipe receiver dir {} successfully.";
  public static final String CLEAN_RECEIVER_DIR_FAILED =
      "Clean pipe receiver dir {} failed.";
  public static final String CREATE_RECEIVER_DIR_SUCCESS =
      "Create pipe receiver dir {} successfully.";
  public static final String CREATE_RECEIVER_DIR_FAILED =
      "Create pipe receiver dir {} failed.";

  // ===================== PipeReceiverFilePathUtils =====================

  public static final String ILLEGAL_FILENAME_PATH_TRAVERSAL =
      "Illegal fileName: %s (Path traversal detected)";

  // ===================== IoTDBFileReceiver =====================

  public static final String RECEIVER_HANDSHAKE_FAILED =
      "Handshake failed, response status = %s.";
  public static final String RECEIVER_HANDSHAKE_FAILED_WITH_ID =
      "Receiver id = %s: Handshake failed, response status = %s.";
  public static final String RECEIVER_HANDSHAKE_FAILED_LOGIN =
      "Receiver id = %s: Handshake failed because login failed, response status = %s.";
  public static final String MESSAGE_THE_PIPE_RECEIVER_CONNECTION_IS_ALREADY_AUTHENTICATED_AS_ANOTHER_USER_AND_CANNOT_BE_USED_TO_TRANSFER_DATA_AS_ARG_FFA5DF78 =
      "The pipe receiver connection is already authenticated as another user and cannot be used to transfer data as %s.";
  public static final String RECEIVER_TEMPORARILY_OUT_OF_MEMORY_FORMAT =
      "Temporarily out of memory when %s. Requested memory: %d bytes. Root cause: %s";
  public static final String RECEIVER_USER_LOGIN_SUCCESS =
      "Receiver id = {}: User {} login successfully.";
  public static final String RECEIVER_EXITED =
      "Receiver id = {}: Handling exit: Receiver exited.";
  public static final String RECEIVER_ORIGINAL_DIR_DELETED =
      "Receiver id = {}: Original receiver file dir {} was deleted.";
  public static final String RECEIVER_FAILED_DELETE_ORIGINAL_DIR =
      "Receiver id = %s: Failed to delete original receiver file dir %s, because %s.";
  public static final String RECEIVER_ORIGINAL_DIR_NOT_EXIST =
      "Receiver id = {}: Original receiver file dir {} is not existed. No need to delete.";
  public static final String RECEIVER_DIR_NULL_NO_DELETE =
      "Receiver id = {}: Current receiver file dir is null. No need to delete.";
  public static final String RECEIVER_FAILED_INIT_FOLDER_FULL =
      "Receiver id = %s: Failed to init pipe receiver file folder manager because all disks of folders are full.";
  public static final String RECEIVER_FAILED_CREATE_FOLDER_FULL =
      "Receiver id = %s: Failed to create pipe receiver file folder because all disks of folders are full.";
  public static final String RECEIVER_HANDSHAKE_SUCCESS =
      "Receiver id = {}: Handshake successfully! Sender's host = {}, port = {}. Receiver's file dir = {}.";
  public static final String RECEIVER_FAILED_CREATE_DIR =
      "Receiver id = %s: Failed to create receiver file dir %s.";
  public static final String RECEIVER_FAILED_CREATE_DIR_STATUS =
      "Failed to create receiver file dir %s.";
  public static final String RECEIVER_CANNOT_GET_CLUSTER_ID =
      "Receiver can not get clusterId from config node.";
  public static final String RECEIVER_NO_CLUSTER_ID_IN_REQUEST =
      "Handshake request does not contain clusterId.";
  public static final String RECEIVER_SAME_CLUSTER =
      "Receiver and sender are from the same cluster %s.";
  public static final String RECEIVER_NO_TIMESTAMP_PRECISION =
      "Handshake request does not contain timestampPrecision.";
  public static final String RECEIVER_TIMESTAMP_PRECISION_MISMATCH =
      "IoTDB receiver's timestamp precision %s, "
          + "connector's timestamp precision %s. Validation fails.";
  public static final String RECEIVER_FAILED_LOGIN =
      "Receiver id = %s: Failed to login, username = %s, response = %s.";
  public static final String RECEIVER_FILE_OFFSET_RESET =
      "Receiver id = %s: File offset reset requested by receiver, response status = %s.";
  public static final String RECEIVER_FAILED_WRITE_FILE_PIECE =
      "Receiver id = %s: Failed to write file piece from req %s.";
  public static final String FAILED_TO_WRITE_FILE_PIECE =
      "Failed to write file piece, because %s";
  public static final String RECEIVER_WRITING_FILE_NOT_EXIST =
      "Receiver id = {}: Writing file {} is not existed or name is not correct, try to create it. "
          + "Current writing file is {}.";
  public static final String RECEIVER_FILE_DIR_CREATED =
      "Receiver id = {}: Receiver file dir {} was created.";
  public static final String RECEIVER_FAILED_CREATE_FILE_DIR =
      "Receiver id = {}: Failed to create receiver file dir {}.";
  public static final String RECEIVER_WRITING_FILE_CREATED =
      "Receiver id = {}: Writing file {} was created. Ready to write file pieces.";
  public static final String RECEIVER_ILLEGAL_FILENAME =
      "Receiver id = %s: Illegal file name %s when checking writing file.";
  public static final String RECEIVER_PATH_TRAVERSAL =
      "Receiver id = {}: Path traversal attempt detected! Filename: {}";
  public static final String RECEIVER_WRITER_CLOSED =
      "Receiver id = {}: Current writing file writer {} was closed, length {}.";
  public static final String RECEIVER_FAILED_CLOSE_WRITER =
      "Receiver id = %s: Failed to close current writing file writer %s, because %s.";
  public static final String RECEIVER_WRITER_NULL =
      "Receiver id = {}: Current writing file writer is null. No need to close.";
  public static final String RECEIVER_FILE_NULL =
      "Receiver id = {}: Current writing file is null. No need to delete.";
  public static final String RECEIVER_ORIGINAL_FILE_DELETED =
      "Receiver id = {}: Original writing file {} was deleted.";
  public static final String RECEIVER_FAILED_DELETE_FILE =
      "Receiver id = %s: Failed to delete original writing file %s, because %s.";
  public static final String RECEIVER_ORIGINAL_FILE_NOT_EXIST =
      "Receiver id = {}: Original file {} is not existed. No need to delete.";
  public static final String RECEIVER_FILE_OFFSET_MISMATCH =
      "Receiver id = %s: Writing file %s's offset is %s, but request sender's offset is %s.";
  public static final String RECEIVER_FILE_NOT_AVAILABLE =
      "Receiver id = {}: Writing file {} is not available. "
          + "Writing file is null: {}, writing file exists: {}, writing file writer is null: {}.";
  public static final String FAILED_TO_SEAL_FILE_NOT_AVAILABLE =
      "Failed to seal file, because writing file %s is not available.";
  public static final String FAILED_TO_SEAL_FILE_WRITING_FILE_MISMATCH =
      "Failed to seal file %s, because writing file is %s.";
  public static final String RECEIVER_FAILED_SEAL_FILE_WRITING =
      "Receiver id = %s: Failed to seal file %s, because writing file is %s.";
  public static final String FAILED_TO_SEAL_FILE_NOT_EXIST =
      "Failed to seal file %s, the file does not exist.";
  public static final String RECEIVER_FAILED_SEAL_FILE_NOT_EXIST =
      "Receiver id = %s: Failed to seal file %s, because the file does not exist.";
  public static final String FAILED_TO_SEAL_FILE_LENGTH_INCORRECT =
      "Failed to seal file %s, because the length of file is not correct. "
          + "The original file has length %s, but receiver file has length %s.";
  public static final String RECEIVER_FAILED_SEAL_FILE_LENGTH_INCORRECT =
      "Receiver id = %s: Failed to seal file %s, because the length of file is not correct. "
          + "The original file has length %s, but receiver file has length %s.";
  public static final String
      INVALID_MODIFICATION_FILE_NAME_ARG_FOR_TSFILE_ARG_EXPECTED_ARG_OR_ARG_B5CCC358 =
          "Invalid modification file name %s for TsFile %s, expected %s or %s.";
  public static final String RECEIVER_SEAL_FILE_SUCCESS =
      "Receiver id = {}: Seal file {} successfully.";
  public static final String RECEIVER_FAILED_SEAL_FILE =
      "Receiver id = %s: Failed to seal file %s, because %s.";
  public static final String RECEIVER_FAILED_SEAL_FILE_STATUS =
      "Receiver id = %s: Failed to seal file %s, status is %s.";
  public static final String RECEIVER_FAILED_SEAL_FILE_FROM_REQ =
      "Receiver id = %s: Failed to seal file %s from req %s.";
  public static final String FAILED_TO_SEAL_FILE =
      "Failed to seal file %s because %s";
  public static final String FAILED_TO_SEAL_FILE_MULTI =
      "Failed to seal file %s, because writing file %s is not available.";
  public static final String REQUEST_SENDER_RESET_OFFSET =
      "Request sender to reset file reader's offset from %s to %s.";
  public static final String RECEIVER_EXIT_WRITER_CLOSED =
      "Receiver id = {}: Handling exit: Writing file writer was closed.";
  public static final String RECEIVER_EXIT_CLOSE_WRITER_ERROR =
      "Receiver id = {}: Handling exit: Close writing file writer error.";
  public static final String RECEIVER_EXIT_WRITER_NULL =
      "Receiver id = {}: Handling exit: Writing file writer is null. No need to close.";
  public static final String RECEIVER_EXIT_FILE_DELETED =
      "Receiver id = {}: Handling exit: Writing file {} was deleted.";
  public static final String RECEIVER_EXIT_DELETE_FILE_ERROR =
      "Receiver id = {}: Handling exit: Delete writing file {} error.";
  public static final String RECEIVER_EXIT_FILE_NULL =
      "Receiver id = {}: Handling exit: Writing file is null. No need to delete.";
  public static final String RECEIVER_EXIT_DIR_DELETED =
      "Receiver id = {}: Handling exit: Original receiver file dir {} was deleted.";
  public static final String RECEIVER_EXIT_DELETE_DIR_ERROR =
      "Receiver id = {}: Handling exit: Delete original receiver file dir {} error.";
  public static final String RECEIVER_EXIT_DIR_NOT_EXIST =
      "Receiver id = {}: Handling exit: Original receiver file dir {} does not exist. No need to delete.";
  public static final String RECEIVER_EXIT_DIR_NULL =
      "Receiver id = {}: Handling exit: Original receiver file dir is null. No need to delete.";

  // ===================== PipeReceiverStatusHandler =====================

  public static final String IOT_CONSENSUS_RETRY_WITH_INTERVAL =
      "IoTConsensusV2: will retry with increasing interval. status: {}";
  public static final String IOT_CONSENSUS_WILL_NOT_RETRY =
      "IoTConsensusV2: will not retry. status: {}";
  public static final String IDEMPOTENT_CONFLICT_IGNORED =
      "Idempotent conflict exception: will be ignored. status: {}";
  public static final String TEMPORARY_UNAVAILABLE_RETRY =
      "Temporary unavailable exception: will retry forever. status: %s, message: %s";
  public static final String USER_CONFLICT_IGNORED =
      "{}: Skip if no privileges. will be ignored. event: {}. status: {}";
  public static final String USER_CONFLICT_RETRY_TIMEOUT =
      "User conflict exception: retry timeout. will be ignored. event: {}. status: {}";
  public static final String USER_CONFLICT_WILL_RETRY =
      "User conflict exception: will retry {}. status: {}";
  public static final String MESSAGE_FOR_AT_LEAST_ADE37405 = "for at least ";
  public static final String USER_CONFLICT_NOT_ALLOWED =
      "User conflict exception: will be ignored because retry is not allowed. event: {}. status: {}";
  public static final String OTHER_EXCEPTION_RETRY_TIMEOUT =
      "{}: retry timeout. will be ignored. event: {}. status: {}";
  public static final String OTHER_EXCEPTION_RETRY_FOREVER =
      "%s: will retry forever. status: %s, message: %s";
  public static final String OTHER_EXCEPTION_RETRY_SECONDS =
      "{}: will retry for at least {} seconds. status: {}";

  public static final String EXCEPTION_CATEGORY_SHOULD_NOT_BE_NULL_78602159 =
      "category should not be null";
  public static final String EXCEPTION_COLUMNNAME_SHOULD_NOT_BE_NULL_695366FD =
      "columnName should not be null";
  public static final String EXCEPTION_DATABASE_SHOULD_NOT_BE_NULL_3CF2693B =
      "database should not be null";
  public static final String EXCEPTION_DATATYPE_SHOULD_NOT_BE_NULL_58A47BB3 =
      "datatype should not be null";
  public static final String EXCEPTION_HOST_ARG_PORT_ARG_BECAUSE_ARG_E9F2BDE7 =
      " (host: %s, port: %s, because: %s)";
  public static final String EXCEPTION_TABLENAME_SHOULD_NOT_BE_NULL_FFA95ABE =
      "tableName should not be null";
  public static final String
      EXCEPTION_THE_INCLUSION_EXCLUSION_STRING_CONTAINS_ILLEGAL_PATH_1BC64146 =
          "The 'inclusion.exclusion' string contains illegal path.";
  public static final String EXCEPTION_THE_INCLUSION_STRING_CONTAINS_ILLEGAL_PATH_B97B3F90 =
      "The 'inclusion' string contains illegal path.";
  public static final String
      EXCEPTION_THE_NUMBER_OF_COMPRESSORS_SHOULD_BE_LESS_THAN_OR_EQUAL_TO_ARG_BUT_GOT_ARG_128D372F =
          "The number of compressors should be less than or equal to %d, but got %d.";
  public static final String
      EXCEPTION_THE_VALUE_OF_KEY_ARG_OR_ARG_MUST_BE_EITHER_RETRY_OR_IGNORE_783FDB2B =
          "The value of key %s or %s must be either 'retry' or 'ignore'.";
  public static final String LOG_AIR_GAP_TRANSPORT_IS_ARG_UDP_PACKET_SIZE_IS_ARG_BYTES_61CDFC29 =
      "Air gap transport is {}, udp packet size is {} bytes.";
  public static final String
      LOG_FAILED_TO_BUILD_PIPE_RECEIVER_RUNTIME_INFO_CLEANUP_REQUEST_FOR_PIPE_ARG_ARG_982EAA59 =
          "Failed to build pipe receiver runtime info cleanup request for pipe {}@{}.";
  public static final String
      LOG_FAILED_TO_CLEANUP_PIPE_RECEIVER_RUNTIME_INFO_FOR_PIPE_ARG_ARG_ON_TARGET_ARG_ARG_ACF5450E =
          "Failed to cleanup pipe receiver runtime info for pipe {}@{} on target {}:{}.";
  public static final String
      LOG_FAILED_TO_CLEANUP_PIPE_RECEIVER_RUNTIME_INFO_FOR_PIPE_ARG_ARG_ON_TARGET_ARG_ARG_RESPONSE_IS_NULL_BDD53753 =
          "Failed to cleanup pipe receiver runtime info for pipe {}@{} on target {}:{}, response is"
              + " null.";
  public static final String
      LOG_FAILED_TO_CLEANUP_PIPE_RECEIVER_RUNTIME_INFO_FOR_PIPE_ARG_ARG_ON_TARGET_ARG_ARG_RESPONSE_STATUS_ARG_2AFF0D91 =
          "Failed to cleanup pipe receiver runtime info for pipe {}@{} on target {}:{}, response"
              + " status: {}.";
  public static final String
      LOG_RECEIVED_SLICE_BODY_SIZE_ARG_EXCEEDS_ORIGIN_BODY_SIZE_ARG_12E71952 =
          "Received slice body size {} exceeds origin body size {}";
  public static final String
      LOG_RECEIVED_SLICE_BODY_SIZE_ARG_IS_NOT_EQUAL_TO_ORIGIN_BODY_SIZE_ARG_EBE1BB1E =
          "Received slice body size {} is not equal to origin body size {}";
  public static final String LOG_RECEIVING_PIPE_FILE_PIECE_6162A697 = "receiving pipe file piece";
  public static final String MESSAGE_AIR_GAP_TRANSPORT_SHOULD_BE_ONE_OF_ARG_BUT_GOT_ARG_A32FE833 =
      "Air gap transport should be one of %s, but got %s.";
  public static final String MESSAGE_ARG_MUST_BE_0_BUT_GOT_ARG_B2A3D4A2 =
      "%s must be > 0, but got %s";
  public static final String MESSAGE_CODE_ARG_MESSAGE_ARG_5265299D = "code: %d, message: %s";
  public static final String MESSAGE_COMPRESSOR_SHOULD_BE_ONE_OF_ARG_BUT_GOT_ARG_A1E39742 =
      "Compressor should be one of %s, but got %s.";
  public static final String
      MESSAGE_FAILED_TO_REFLECT_PIPEPLUGIN_ARG_ARG_INSTANCE_BECAUSE_ARG_1F0896A9 =
          "Failed to reflect PipePlugin %s(%s) instance, because %s";
  public static final String
      MESSAGE_FAILED_TO_REFLECT_PIPEPLUGIN_INSTANCE_BECAUSE_PIPEPLUGIN_ARG_FAILED_TO_LOAD_ARG_81A13C60 =
          "Failed to reflect PipePlugin instance, because PipePlugin %s failed to load: %s";
  public static final String
      MESSAGE_FAILED_TO_REFLECT_PIPEPLUGIN_INSTANCE_BECAUSE_PIPEPLUGIN_ARG_HAS_NOT_BEEN_REGISTERED_34B1267F =
          "Failed to reflect PipePlugin instance, because PipePlugin %s has not been registered.";
  public static final String
      MESSAGE_INCOMPATIBLE_VISIBILITY_DETECTED_PARENT_CLASS_ARG_VISIBILITY_ARG_CHILD_CLASS_ARG_VISIBILITY_ARG_FCDC2616 =
          "Incompatible visibility detected:\n"
              + "Parent class: %s, Visibility: %s\n"
              + "Child class: %s, Visibility: %s";
  public static final String
      MESSAGE_LOAD_BALANCE_STRATEGY_SHOULD_BE_ONE_OF_ARG_BUT_GOT_ARG_9247DA78 =
          "Load balance strategy should be one of %s, but got %s.";
  public static final String
      MESSAGE_LOAD_TSFILE_STRATEGY_SHOULD_BE_ONE_OF_ARG_BUT_GOT_ARG_FF567B85 =
          "Load tsfile strategy should be one of %s, but got %s.";
  public static final String
      MESSAGE_LOG_IN_FAILED_EITHER_YOU_ARE_NOT_AUTHORIZED_OR_THE_SESSION_HAS_TIMED_OUT_A2078D30 =
          "Log in failed. Either you are not authorized or the session has timed out.";
  public static final String MESSAGE_MESSAGE_ARG_F49E6C85 = " Message: %s";
  public static final String MESSAGE_NOT_RECORDED_06D234C1 = "not recorded";
  public static final String MESSAGE_NO_PERMISSION_7EA2F5F6 = "No permission";
  public static final String MESSAGE_ONE_OF_ARG_ARG_ARG_ARG_ARG_ARG_MUST_BE_SPECIFIED_A41C7BCE =
      "One of %s, %s:%s, %s, %s:%s must be specified";
  public static final String MESSAGE_PIPE_HANDSHAKE_MISSING_USERNAME_OR_PASSWORD_BDC2F19E =
      "Pipe handshake missing username or password.";
  public static final String
      MESSAGE_PIPE_HANDSHAKE_V1_IS_NO_LONGER_SUPPORTED_PLEASE_USE_HANDSHAKE_V2_WITH_USERNAME_AND_PASSWORD_85FE0371 =
          "Pipe handshake V1 is no longer supported. Please use handshake V2 with username and"
              + " password.";
  public static final String MESSAGE_RATE_LIMIT_SHOULD_BE_IN_THE_RANGE_0_F_BUT_GOT_F_A84E09CD =
      "Rate limit should be in the range (0, %f], but got %f.";
  public static final String MESSAGE_RETRY_IS_NOT_ALLOWED_84FB8FBC = "retry is not allowed";
  public static final String MESSAGE_RETRY_TIMEOUT_5FCC0622 = "retry timeout";
  public static final String MESSAGE_THE_PIPETASKSTAGE_HAS_BEEN_DROPPED_900F76E5 =
      "The PipeTaskStage has been dropped";
  public static final String MESSAGE_THE_PIPETASKSTAGE_HAS_BEEN_EXTERNALLY_STOPPED_E79BC421 =
      "The PipeTaskStage has been externally stopped";
  public static final String MESSAGE_THE_PIPETASKSTAGE_HAS_BEEN_STARTED_D1041DE5 =
      "The PipeTaskStage has been started";
  public static final String MESSAGE_THE_PIPETASKSTAGE_HAS_NOT_BEEN_CREATED_DCBE2DDD =
      "The PipeTaskStage has not been created";
  public static final String MESSAGE_THE_PIPE_DOES_NOT_EXIST_91EBC1F4 = "the pipe does not exist";
  public static final String MESSAGE_THE_PIPE_INCLUSION_CONTENT_CAN_T_BE_EMPTY_80945D2A =
      "The pipe inclusion content can't be empty.";
  public static final String MESSAGE_THE_PIPE_WITH_THE_SAME_NAME_HAS_BEEN_CREATED_6D246B19 =
      "the pipe with the same name has been created";
  public static final String MESSAGE_THIS_CLASS_IS_A_PLACEHOLDER_AND_SHOULD_NOT_BE_USED_A72EDAFA =
      "This class is a placeholder and should not be used.";
  public static final String
      MESSAGE_TIMED_OUT_TO_WAIT_FOR_THE_PIPE_TASK_AGENT_WRITE_LOCK_WHEN_DROPPING_PIPE_ARG_53CC5A3B =
          "Timed out to wait for the pipe task agent write lock when dropping pipe %s.";
  public static final String
      MESSAGE_TIMED_OUT_TO_WAIT_FOR_THE_PIPE_TASK_AGENT_WRITE_LOCK_WHEN_HANDLING_SINGLE_PIPE_META_CHANGES_FOR_PIPE_ARG_BB90A99C =
          "Timed out to wait for the pipe task agent write lock when handling single pipe meta"
              + " changes for pipe %s.";
  public static final String MESSAGE_TRANSFER_FILE_ARG_ERROR_RESULT_STATUS_ARG_E565D9FD =
      "Transfer file %s error, result status %s.";
  public static final String MESSAGE_TRANSFER_FILE_ARG_ERROR_SOCKET_ARG_E5731EE7 =
      "Transfer file %s error. Socket %s.";
  public static final String
      MESSAGE_UDP_PACKET_SIZE_SHOULD_BE_IN_THE_RANGE_ARG_ARG_BUT_GOT_ARG_8FE01537 =
          "UDP packet size should be in the range [%d, %d], but got %d.";
  public static final String MESSAGE_UNCLASSIFIED_EXCEPTION_783F6E1F = "Unclassified exception";
  public static final String
      MESSAGE_ZSTD_COMPRESSION_LEVEL_SHOULD_BE_IN_THE_RANGE_ARG_ARG_BUT_GOT_ARG_E5A3079B =
          "Zstd compression level should be in the range [%d, %d], but got %d.";

  private PipeMessages() {}

  public static final String THROWING_EXCEPTION_IN_VALIDATE = "Throwing exception in validate";
  public static final String THROWING_EXCEPTION_IN_CUSTOMIZE = "Throwing exception in customize";
  public static final String THROWING_EXCEPTION_IN_PROCESS_TABLET = "Throwing exception in process(TabletInsertionEvent, EventCollector)";
  public static final String THROWING_EXCEPTION_IN_PROCESS_TSFILE = "Throwing exception in process(TsFileInsertionEvent, EventCollector)";
  public static final String THROWING_EXCEPTION_IN_PROCESS_EVENT = "Throwing exception in process(Event, EventCollector)";
  public static final String THROWING_EXCEPTION_IN_CLOSE = "Throwing exception in close";
  public static final String ILLEGAL_DB_OR_TABLE_PATTERN = "Illegal database or table pattern. Detail: ";
  public static final String EVENT_NOT_SUPPORT_BINDING_PROGRESS_INDEX = "This event does not support binding progressIndex.";
  public static final String UNSUPPORTED_VERSION = "Unsupported version %s";

  // ===================== PipePluginAgent (additional) =====================

  public static final String FAILED_TO_CLOSE_PROCESSOR_AFTER_INIT =
      "Failed to close processor after failed to initialize processor. Ignore this exception.";

  // ===================== PipePluginExecutableManager (additional) =====================

  public static final String FAILED_TO_COMPUTE_MD5 =
      "Failed to registered function %s, because "
          + "error occurred when trying to compute md5 of jar file for function %s ";

  // ===================== PipeInclusionOptions (additional) =====================

  public static final String ILLEGAL_OPTIONS_CHECKING_PRESENCE =
      "Illegal options (inclusion: {}, exclusion: {}) parsed "
          + "when checking if at least one option is present: {}";
  public static final String ILLEGAL_OPTIONS_CHECKING_LEGAL =
      "Illegal options {} parsed when checking if all options are legal: {}";

  // ===================== PipeEventCommitMetrics (additional) =====================

  public static final String FAILED_TO_DEREGISTER_COMMIT_METRICS =
      "Failed to deregister pipe event commit metrics, PipeEventCommitter({}) does not exist";

  // ===================== IoTDBSyncClientManager (additional) =====================

  public static final String FAILED_TO_CLOSE_CLIENT_WITH_TARGET =
      "Failed to close client with target server ip: {}, port: {}, because: {}. Ignore it.";
  public static final String HANDSHAKE_ERROR_WITH_TARGET_RETRY =
      "Handshake error with target server ip: {}, port: {}, because: {}. "
          + "Retry to handshake by PipeTransferHandshakeV1Req.";
  public static final String HANDSHAKE_ERROR_WITH_TARGET_SERVER =
      "Handshake error with target server ip: {}, port: {}, because: {}.";
  public static final String HANDSHAKE_SUCCESS_TARGET =
      "Handshake success. Target server ip: {}, port: {}";
  public static final String ALL_CLIENTS_DEAD =
      "All clients are dead, please check the connection to the receiver.";
  public static final String ALL_SOCKETS_DEAD =
      "All sockets are dead, please check the connection to the receiver.";
  public static final String ALL_TARGET_SERVERS_NOT_AVAILABLE =
      "All target servers %s are not available.";

  // ===================== IoTDBAirGapSink (additional) =====================

  public static final String BATCH_MODE_NOT_SUPPORTED =
      "Batch mode is enabled by the given parameters. "
          + "IoTDBAirGapConnector does not support batch mode. "
          + "Disable batch mode.";
  public static final String FAILED_TO_RECONNECT =
      "Failed to reconnect to target server, because: {}. Try to reconnect later.";

  // ===================== IoTDBReceiverAgent (additional) =====================

  public static final String RECEIVER_VERSION_MISMATCH =
      "The receiver version {} is different from the sender version {},"
          + " the receiver will be reset to the sender version.";
  public static final String UNSUPPORTED_PIPE_VERSION = "Unsupported pipe version %d";

  // ===================== PipeEventCommitManager (additional) =====================

  public static final String FAILED_TO_MARK_COMMIT_RATE =
      "Failed to mark commit rate for pipe task: {}, stack trace: {}";
  public static final String STALE_PIPE_EVENT_COMMITTER =
      "stale PipeEventCommitter({}) when commit event: {}, current restart times {}";
  public static final String MISSING_PIPE_EVENT_COMMITTER =
      "missing PipeEventCommitter({}) when commit event: {}, stack trace: {}";

  // ===================== IoTDBSink (additional) =====================

  public static final String PARSE_URL_ERROR =
      "Exception occurred while parsing node urls from target servers: {}";
  public static final String PARSE_URL_ERROR_MESSAGE =
      "Error occurred while parsing node urls from target servers, please check the specified 'host':'port' or 'node-urls'";
  // ===================== SubscriptionConfig (printAllConfigs) =====================

  public static final String CONFIG_SUBSCRIPTION_CACHE_MEMORY_USAGE_PERCENTAGE =
      "SubscriptionCacheMemoryUsagePercentage: {}";
  public static final String CONFIG_SUBSCRIPTION_SUBTASK_EXECUTOR_MAX_THREAD_NUM =
      "SubscriptionSubtaskExecutorMaxThreadNum: {}";
  public static final String CONFIG_SUBSCRIPTION_PREFETCH_TABLET_BATCH_MAX_DELAY_IN_MS =
      "SubscriptionPrefetchTabletBatchMaxDelayInMs: {}";
  public static final String CONFIG_SUBSCRIPTION_PREFETCH_TABLET_BATCH_MAX_SIZE_IN_BYTES =
      "SubscriptionPrefetchTabletBatchMaxSizeInBytes: {}";
  public static final String CONFIG_SUBSCRIPTION_PREFETCH_TSFILE_BATCH_MAX_DELAY_IN_MS =
      "SubscriptionPrefetchTsFileBatchMaxDelayInMs: {}";
  public static final String CONFIG_SUBSCRIPTION_PREFETCH_TSFILE_BATCH_MAX_SIZE_IN_BYTES =
      "SubscriptionPrefetchTsFileBatchMaxSizeInBytes: {}";
  public static final String CONFIG_SUBSCRIPTION_POLL_MAX_BLOCKING_TIME_MS =
      "SubscriptionPollMaxBlockingTimeMs: {}";
  public static final String CONFIG_SUBSCRIPTION_DEFAULT_TIMEOUT_IN_MS =
      "SubscriptionDefaultTimeoutInMs: {}";
  public static final String CONFIG_SUBSCRIPTION_LAUNCH_RETRY_INTERVAL_MS =
      "SubscriptionLaunchRetryIntervalMs: {}";
  public static final String CONFIG_SUBSCRIPTION_RECYCLE_UNCOMMITTED_EVENT_INTERVAL_MS =
      "SubscriptionRecycleUncommittedEventIntervalMs: {}";
  public static final String CONFIG_SUBSCRIPTION_READ_FILE_BUFFER_SIZE =
      "SubscriptionReadFileBufferSize: {}";
  public static final String CONFIG_SUBSCRIPTION_READ_TABLET_BUFFER_SIZE =
      "SubscriptionReadTabletBufferSize: {}";
  public static final String CONFIG_SUBSCRIPTION_TSFILE_DEDUPLICATION_WINDOW_SECONDS =
      "SubscriptionTsFileDeduplicationWindowSeconds: {}";
  public static final String CONFIG_SUBSCRIPTION_CHECK_MEMORY_ENOUGH_INTERVAL_MS =
      "SubscriptionCheckMemoryEnoughIntervalMs: {}";
  public static final String CONFIG_SUBSCRIPTION_ESTIMATED_INSERT_NODE_TABLET_INSERTION_EVENT_SIZE =
      "SubscriptionEstimatedInsertNodeTabletInsertionEventSize: {}";
  public static final String CONFIG_SUBSCRIPTION_ESTIMATED_RAW_TABLET_INSERTION_EVENT_SIZE =
      "SubscriptionEstimatedRawTabletInsertionEventSize: {}";
  public static final String CONFIG_SUBSCRIPTION_MAX_ALLOWED_EVENT_COUNT_IN_TABLET_BATCH =
      "SubscriptionMaxAllowedEventCountInTabletBatch: {}";
  public static final String CONFIG_SUBSCRIPTION_LOG_MANAGER_WINDOW_SECONDS =
      "SubscriptionLogManagerWindowSeconds: {}";
  public static final String CONFIG_SUBSCRIPTION_LOG_MANAGER_BASE_INTERVAL_MS =
      "SubscriptionLogManagerBaseIntervalMs: {}";
  public static final String CONFIG_SUBSCRIPTION_PREFETCH_ENABLED =
      "SubscriptionPrefetchEnabled: {}";
  public static final String CONFIG_SUBSCRIPTION_PREFETCH_MEMORY_THRESHOLD =
      "SubscriptionPrefetchMemoryThreshold: {}";
  public static final String CONFIG_SUBSCRIPTION_PREFETCH_MISSING_RATE_THRESHOLD =
      "SubscriptionPrefetchMissingRateThreshold: {}";
  public static final String CONFIG_SUBSCRIPTION_PREFETCH_EVENT_LOCAL_COUNT_THRESHOLD =
      "SubscriptionPrefetchEventLocalCountThreshold: {}";
  public static final String CONFIG_SUBSCRIPTION_PREFETCH_EVENT_GLOBAL_COUNT_THRESHOLD =
      "SubscriptionPrefetchEventGlobalCountThreshold: {}";
  public static final String CONFIG_SUBSCRIPTION_META_SYNCER_INITIAL_SYNC_DELAY_MINUTES =
      "SubscriptionMetaSyncerInitialSyncDelayMinutes: {}";
  public static final String CONFIG_SUBSCRIPTION_META_SYNCER_SYNC_INTERVAL_MINUTES =
      "SubscriptionMetaSyncerSyncIntervalMinutes: {}";

  // ---------------------------------------------------------------------------
  // Additional auto-collected messages
  // ---------------------------------------------------------------------------
  public static final String EXCEPTION_UNSUPPORTED_PIPERUNTIMEEXCEPTION_TYPE_ARG_C5D5D84C = "Unsupported PipeRuntimeException type %s.";
  public static final String LOG_SUBSCRIPTIONENABLED_ARG_6F9EC0F9 = "SubscriptionEnabled: {}";
  public static final String LOG_SUBSCRIPTIONCONSENSUSPREFETCHEXECUTORMAXTHREADNUM_ARG_94D0BD76 = "SubscriptionConsensusPrefetchExecutorMaxThreadNum: {}";
  public static final String LOG_SUBSCRIPTIONCONSENSUSBATCHMAXDELAYINMS_ARG_38C2CB8B = "SubscriptionConsensusBatchMaxDelayInMs: {}";
  public static final String LOG_SUBSCRIPTIONCONSENSUSBATCHMAXSIZEINBYTES_ARG_F8D28441 = "SubscriptionConsensusBatchMaxSizeInBytes: {}";
  public static final String LOG_SUBSCRIPTIONCONSENSUSBATCHMAXTABLETCOUNT_ARG_60BB1D6A = "SubscriptionConsensusBatchMaxTabletCount: {}";
  public static final String LOG_SUBSCRIPTIONCONSENSUSBATCHMAXWALENTRIES_ARG_9BF1CAE4 = "SubscriptionConsensusBatchMaxWalEntries: {}";
  public static final String LOG_SUBSCRIPTIONCONSENSUSIDLESAFETIMEBARRIERINTERVALMS_ARG_A6944544 = "SubscriptionConsensusIdleSafeTimeBarrierIntervalMs: {}";
  public static final String EXCEPTION_UNEXPECTED_EOF_READING_REGION_PROGRESS_KEY_LENGTH_EBC10484 = "Unexpected EOF reading region progress key length";
  public static final String EXCEPTION_UNEXPECTED_EOF_READING_REGION_PROGRESS_KEY_C1532EAE = "Unexpected EOF reading region progress key";
  public static final String EXCEPTION_UNEXPECTED_EOF_READING_REGION_PROGRESS_VALUE_LENGTH_D95F9CE0 = "Unexpected EOF reading region progress value length";
  public static final String EXCEPTION_UNEXPECTED_EOF_READING_REGION_PROGRESS_VALUE_A459C521 = "Unexpected EOF reading region progress value";
  public static final String EXCEPTION_INVALID_REGION_PROGRESS_ENTRY_COUNT_B43DED2F = "Invalid region progress entry count: %d";
  public static final String EXCEPTION_INVALID_REGION_PROGRESS_KEY_LENGTH_7C3A3C98 = "Invalid region progress key length: %d";
  public static final String EXCEPTION_INVALID_REGION_PROGRESS_VALUE_LENGTH_6192D17F = "Invalid region progress value length: %d";
  public static final String EXCEPTION_FAILED_ADD_SUBSCRIPTION_CONSUMER_GROUP_META_CONSUMER_ARG_DOES_NOT_EF08EE87 =
      "Failed to add subscription to consumer group meta: consumer %s does not exist in consumer"
      + " group %s";
  public static final String EXCEPTION_FAILED_REMOVE_SUBSCRIPTION_CONSUMER_GROUP_META_CONSUMER_ARG_DOES_NOT_75C319C3 =
      "Failed to remove subscription from consumer group meta: consumer %s does not exist in"
      + " consumer group %s";
  public static final String EXCEPTION_FAILED_TO_CREATE_CONSUMER_ARG_BECAUSE_INCONSISTENT_SQL_DIALECT_UNDER_THE_SAME_CONSUMER_GROUP_EXPECTED_ARG_ACTUAL_ARG_A7DA3FB9 = "Failed to create consumer %s because inconsistent sql dialect under the same consumer group, expected %s, actual %s";
  public static final String EXCEPTION_PATH_PATTERN_ARG_NOT_VALID_SOURCE_ONLY_PREFIX_FULL_PATH_784778B8 = "The path pattern %s is not valid for the source. Only prefix or full path is allowed.";
  public static final String EXCEPTION_CAPTURE_TREE_CAN_NOT_SPECIFIED_FALSE_DOUBLE_LIVING_ENABLED_29A08445 = "capture.tree can not be specified to false when double living is enabled";
  public static final String EXCEPTION_CAPTURE_TABLE_CAN_NOT_SPECIFIED_FALSE_DOUBLE_LIVING_ENABLED_8AEB8F7B = "capture.table can not be specified to false when double living is enabled";
  public static final String EXCEPTION_FORWARDING_PIPE_REQUESTS_CAN_NOT_SPECIFIED_TRUE_DOUBLE_LIVING_ENABLED_B000E8A1 = "forwarding-pipe-requests can not be specified to true when double living is enabled";
  public static final String EXCEPTION_PARAMETERS_SET_ARG_NOT_ALLOWED_SKIPIF_2B9AA054 = "Parameters in set %s are not allowed in 'skipif'";
  public static final String LOG_USER_CONFLICT_EXCEPTION_DISCARDED_DATA_INFO_BECAUSE_ARG_DATA_ARG_CCE510A5 =
      "User conflict exception: discarded data info because {}. data: {}. receiver message: {}."
      + " status: {}";
  public static final String LOG_RE_INCREASE_REFERENCE_COUNT_EVENT_HAS_ALREADY_BEEN_RELEASED_ARG_B8DAAAEE = "re-increase reference count to event that has already been released: {}, stack trace: {}";
  public static final String LOG_INCREASE_REFERENCE_COUNT_FAILED_ENRICHEDEVENT_ARG_STACK_TRACE_ARG_94C472FC = "increase reference count failed, EnrichedEvent: {}, stack trace: {}";
  public static final String LOG_DECREASE_REFERENCE_COUNT_EVENT_HAS_ALREADY_BEEN_RELEASED_ARG_STACK_99FCAB8B = "decrease reference count to event that has already been released: {}, stack trace: {}";
  public static final String LOG_RESOURCE_REFERENCE_COUNT_DECREASED_0_BUT_FAILED_RELEASE_RESOURCE_ENRICHEDEVENT_A02A86AF =
      "resource reference count is decreased to 0, but failed to release the resource,"
      + " EnrichedEvent: {}, stack trace: {}";
  public static final String LOG_REFERENCE_COUNT_DECREASED_ARG_EVENT_ARG_STACK_TRACE_ARG_A4BF56FC = "reference count is decreased to {}, event: {}, stack trace: {}";
  public static final String LOG_DECREASE_REFERENCE_COUNT_FAILED_ENRICHEDEVENT_ARG_STACK_TRACE_ARG_6A2024AB = "decrease reference count failed, EnrichedEvent: {}, stack trace: {}";
  public static final String LOG_BROKEN_INVARIANT_DETECT_INVISIBLE_EXTRACTOR_PARAMETERS_ARG_ADAD3038 = "BROKEN INVARIANT: DETECT INVISIBLE EXTRACTOR PARAMETERS {}";
  public static final String LOG_UNKNOWN_PATTERN_FORMAT_ARG_USE_PREFIX_MATCHING_FORMAT_DEFAULT_E7B9EFEC = "Unknown pattern format: {}, use prefix matching format by default.";
  public static final String LOG_PIPE_LISTENING_QUEUE_SNAPSHOT_CACHE_UPDATED_ARG_414EE914 = "Pipe listening queue snapshot cache is updated: {}";
  public static final String LOG_FAILED_SERIALIZE_FILE_BECAUSE_FILE_ARG_ALREADY_EXIST_FACC5C4C = "Failed to serialize to file, because file {} is already exist.";
  public static final String LOG_FAILED_DESERIALIZE_FILE_FILE_ARG_DOES_NOT_EXIST_2356708C = "Failed to deserialize from file, file {} does not exist.";
  public static final String EXCEPTION_UNKNOWN_PIPE_RUNTIME_META_VERSION_C2F4B575 = "Unknown pipe runtime meta version: ";
  public static final String EXCEPTION_ROOT_CAUSE_A22E94DE = ", root cause: ";
  public static final String LOG_SUCCESSFULLY_EXECUTED_SUBTASK_ARG_ARG_AFTER_ARG_RETRIES_70972F07 = "Successfully executed subtask {}({}) after {} retries.";
  public static final String EXCEPTION_FAILED_REFLECT_PIPEPLUGIN_INSTANCE_BECAUSE_PIPEPLUGINMETAKEEPER_NULL_0C9BD2E2 = "Failed to reflect PipePlugin instance, because PipePluginMetaKeeper is null.";
  public static final String EXCEPTION_FAILED_REFLECT_PIPEPLUGIN_INSTANCE_BECAUSE_PLUGIN_NAME_NULL_416BD04D = "Failed to reflect PipePlugin instance, because plugin name is null.";
  public static final String LOG_IOTDBSINK_ARG_ARG_4E140C06 = "IoTDBSink {} = {}";
  public static final String EXCEPTION_SOCKET_ARG_CLOSED_WILL_TRY_HANDSHAKE_02562BF1 = "Socket %s is closed, will try to handshake";
  public static final String EXCEPTION_NETWORK_ERROR_TRANSFER_FILE_ARG_BECAUSE_ARG_BC25323C = "Network error when transfer file %s, because %s.";
  public static final String LOG_ORIGIN_REQUEST_TYPE_MISMATCH_EXPECTED_ARG_ACTUAL_ARG_D96D10AE = "Origin request type mismatch: expected {}, actual {}";
  public static final String LOG_ORIGIN_BODY_SIZE_MISMATCH_EXPECTED_ARG_ACTUAL_ARG_5D410B75 = "Origin body size mismatch: expected {}, actual {}";
  public static final String LOG_INVALID_SLICE_INDEX_EXPECTED_ARG_ACTUAL_ARG_2AC41628 = "Invalid slice index: expected {}, actual {}";
  public static final String LOG_PIPE_ARG_ARG_ENCOUNTERED_AN_UNEXPECTED_HYBRIDPROGRESSINDEX_IN_ARG_PROGRESS_INDEX_ARG_7C578B17 =
      "Pipe {}@{} encountered an unexpected HybridProgressIndex in {}. Progress index: {}.";
  public static final String EXCEPTION_DECOMPRESSED_LENGTH_SHOULD_BETWEEN_0_ARG_BUT_GOT_ARG_488B3073 = "Decompressed length should be between 0 and %d, but got %d.";
  public static final String MESSAGE_NESTED_COMPRESSED_PIPE_TRANSFER_REQUESTS_ARE_NOT_SUPPORTED_2DCE1889 = "Nested compressed pipe transfer requests are not supported.";
  public static final String MESSAGE_NESTED_PIPE_TRANSFER_REQUESTS_ARE_NOT_SUPPORTED_BD9FE947 = "Nested pipe transfer requests are not supported.";
  public static final String EXCEPTION_COMMA_50AD1C01 = ", ";
  public static final String MESSAGE_NO_DATAPARTITIONTABLE_GENERATION_TASK_FOUND_4414BE55 = "No DataPartitionTable generation task found";
  public static final String MESSAGE_DATAPARTITIONTABLE_GENERATION_IN_PROGRESS_ARGPCTPCT_F433CBA8 = "DataPartitionTable generation in progress: %.1f%%";
  public static final String MESSAGE_DATAPARTITIONTABLE_GENERATION_COMPLETED_SUCCESSFULLY_E076E3B2 = "DataPartitionTable generation completed successfully";
  public static final String MESSAGE_DATAPARTITIONTABLE_GENERATION_FAILED_D85CD23A = "DataPartitionTable generation failed: ";
  public static final String MESSAGE_UNKNOWN_TASK_STATUS_E05D98F0 = "Unknown task status: ";

  public static final String EXCEPTION_UDP_SEND_INTERVAL_MUST_BE_NON_NEGATIVE_BUT_GOT_ARG_36D41687 =
      "UDP send interval must be non-negative, but got %d.";
  public static final String
      EXCEPTION_PIPE_TRANSFER_BODY_INSUFFICIENT_BYTES_NEED_ARG_REMAINING_ARG_5D68E787 =
          "Pipe transfer body has insufficient bytes: need %d, remaining %d.";
  public static final String
      EXCEPTION_PIPE_TRANSFER_BODY_CONTAINS_A_NEGATIVE_SIZE_ARG_30D0111D =
          "Pipe transfer body contains a negative size: %d.";
  public static final String
      EXCEPTION_PIPE_TRANSFER_BODY_DECLARES_LENGTH_ARG_BUT_ONLY_ARG_BYTES_REMAIN_C54C2400 =
          "Pipe transfer body declares length %d, but only %d bytes remain.";
}
