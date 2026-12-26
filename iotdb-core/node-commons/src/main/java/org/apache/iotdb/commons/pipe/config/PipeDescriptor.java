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

package org.apache.iotdb.commons.pipe.config;

import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.ConfigurationFileUtils;
import org.apache.iotdb.commons.conf.TrimProperties;
import org.apache.iotdb.commons.enums.PipeRateAverage;

import java.io.IOException;
import java.util.Optional;

public class PipeDescriptor {

  public static void loadPipeProps(
      CommonConfig config, TrimProperties properties, boolean isHotModify) throws IOException {
    CommonConfig defaultConfig = isHotModify ? CommonConfig.createDefaultConfig() : config;
    if (!isHotModify) {
      loadPipeStaticConfig(config, properties);
    }

    loadPipeInternalConfig(config, properties, defaultConfig);

    loadPipeExternalConfig(config, properties, isHotModify, defaultConfig);
  }

  public static void loadPipeStaticConfig(CommonConfig config, TrimProperties properties) {
    config.setPipeHardlinkBaseDirName(
        properties.getProperty("pipe_hardlink_base_dir_name", config.getPipeHardlinkBaseDirName()));
    config.setPipeHardlinkTsFileDirName(
        properties.getProperty(
            "pipe_hardlink_tsfile_dir_name", config.getPipeHardlinkTsFileDirName()));
    int pipeSubtaskExecutorMaxThreadNum =
        Integer.parseInt(
            properties.getProperty(
                "pipe_subtask_executor_max_thread_num",
                Integer.toString(config.getPipeSubtaskExecutorMaxThreadNum())));
    if (pipeSubtaskExecutorMaxThreadNum > 0) {
      config.setPipeSubtaskExecutorMaxThreadNum(pipeSubtaskExecutorMaxThreadNum);
    }

    config.setPipeSubtaskExecutorCronHeartbeatEventIntervalSeconds(
        Long.parseLong(
            properties.getProperty(
                "pipe_subtask_executor_cron_heartbeat_event_interval_seconds",
                String.valueOf(config.getPipeSubtaskExecutorCronHeartbeatEventIntervalSeconds()))));
    config.setSeperatedPipeHeartbeatEnabled(
        Boolean.parseBoolean(
            properties.getProperty(
                "pipe_heartbeat_seperated_mode_enabled",
                String.valueOf(config.isSeperatedPipeHeartbeatEnabled()))));
    config.setPipeHeartbeatIntervalSecondsForCollectingPipeMeta(
        Integer.parseInt(
            properties.getProperty(
                "pipe_heartbeat_interval_seconds_for_collecting_pipe_meta",
                String.valueOf(config.getPipeHeartbeatIntervalSecondsForCollectingPipeMeta()))));

    config.setPipeMetaSyncerInitialSyncDelayMinutes(
        Long.parseLong(
            properties.getProperty(
                "pipe_meta_syncer_initial_sync_delay_minutes",
                String.valueOf(config.getPipeMetaSyncerInitialSyncDelayMinutes()))));
    config.setPipeMetaSyncerSyncIntervalMinutes(
        Long.parseLong(
            properties.getProperty(
                "pipe_meta_syncer_sync_interval_minutes",
                String.valueOf(config.getPipeMetaSyncerSyncIntervalMinutes()))));
    config.setPipeMetaSyncerAutoRestartPipeCheckIntervalRound(
        Long.parseLong(
            properties.getProperty(
                "pipe_meta_syncer_auto_restart_pipe_check_interval_round",
                String.valueOf(config.getPipeMetaSyncerAutoRestartPipeCheckIntervalRound()))));
    config.setPipeAutoRestartEnabled(
        Boolean.parseBoolean(
            properties.getProperty(
                "pipe_auto_restart_enabled", String.valueOf(config.getPipeAutoRestartEnabled()))));

    config.setPipeAirGapReceiverEnabled(
        Boolean.parseBoolean(
            properties.getProperty(
                "pipe_air_gap_receiver_enabled",
                Boolean.toString(config.getPipeAirGapReceiverEnabled()))));
    config.setPipeAirGapReceiverPort(
        Integer.parseInt(
            properties.getProperty(
                "pipe_air_gap_receiver_port",
                Integer.toString(config.getPipeAirGapReceiverPort()))));
    config.setPipeAirGapRetryLocalIntervalMs(
        Long.parseLong(
            properties.getProperty(
                "pipe_air_gap_retry_local_interval_ms",
                Long.toString(config.getPipeAirGapRetryLocalIntervalMs()))));
    config.setPipeAirGapRetryMaxMs(
        Long.parseLong(
            properties.getProperty(
                "pipe_air_gap_retry_max_ms", Long.toString(config.getPipeAirGapRetryMaxMs()))));

    config.setPipeMetaReportMaxLogNumPerRound(
        Double.parseDouble(
            properties.getProperty(
                "pipe_meta_report_max_log_num_per_round",
                String.valueOf(config.getPipeMetaReportMaxLogNumPerRound()))));
    config.setPipeMetaReportMaxLogIntervalRounds(
        Integer.parseInt(
            properties.getProperty(
                "pipe_meta_report_max_log_interval_rounds",
                String.valueOf(config.getPipeMetaReportMaxLogIntervalRounds()))));
    config.setPipeTsFilePinMaxLogNumPerRound(
        Integer.parseInt(
            properties.getProperty(
                "pipe_tsfile_pin_max_log_num_per_round",
                String.valueOf(config.getPipeTsFilePinMaxLogNumPerRound()))));
    config.setPipeTsFilePinMaxLogIntervalRounds(
        Integer.parseInt(
            properties.getProperty(
                "pipe_tsfile_pin_max_log_interval_rounds",
                String.valueOf(config.getPipeTsFilePinMaxLogIntervalRounds()))));
    config.setPipeMemoryManagementEnabled(
        Boolean.parseBoolean(
            properties.getProperty(
                "pipe_memory_management_enabled",
                String.valueOf(config.getPipeMemoryManagementEnabled()))));

    config.setTwoStageAggregateMaxCombinerLiveTimeInMs(
        Long.parseLong(
            properties.getProperty(
                "two_stage_aggregate_max_combiner_live_time_in_ms",
                String.valueOf(config.getTwoStageAggregateMaxCombinerLiveTimeInMs()))));
    config.setTwoStageAggregateDataRegionInfoCacheTimeInMs(
        Long.parseLong(
            properties.getProperty(
                "two_stage_aggregate_data_region_info_cache_time_in_ms",
                String.valueOf(config.getTwoStageAggregateDataRegionInfoCacheTimeInMs()))));
    config.setTwoStageAggregateSenderEndPointsCacheInMs(
        Long.parseLong(
            properties.getProperty(
                "two_stage_aggregate_sender_end_points_cache_in_ms",
                String.valueOf(config.getTwoStageAggregateSenderEndPointsCacheInMs()))));

    config.setPipeEventReferenceTrackingEnabled(
        Boolean.parseBoolean(
            properties.getProperty(
                "pipe_event_reference_tracking_enabled",
                String.valueOf(config.getPipeEventReferenceTrackingEnabled()))));
    config.setPipeEventReferenceEliminateIntervalSeconds(
        Long.parseLong(
            properties.getProperty(
                "pipe_event_reference_eliminate_interval_seconds",
                String.valueOf(config.getPipeEventReferenceEliminateIntervalSeconds()))));
    config.setPipeListeningQueueTransferSnapshotThreshold(
        Long.parseLong(
            properties.getProperty(
                "pipe_listening_queue_transfer_snapshot_threshold",
                String.valueOf(config.getPipeListeningQueueTransferSnapshotThreshold()))));

    config.setPipeSnapshotExecutionMaxBatchSize(
        Integer.parseInt(
            properties.getProperty(
                "pipe_snapshot_execution_max_batch_size",
                String.valueOf(config.getPipeSnapshotExecutionMaxBatchSize()))));
    config.setPipeRemainingTimeCommitRateAverageTime(
        PipeRateAverage.valueOf(
            properties
                .getProperty(
                    "pipe_remaining_time_commit_rate_average_time",
                    String.valueOf(config.getPipeRemainingTimeCommitRateAverageTime()))
                .trim()));
    config.setPipeRemainingInsertNodeCountEMAAlpha(
        Double.parseDouble(
            properties
                .getProperty(
                    "pipe_remaining_insert_node_count_ema_alpha",
                    String.valueOf(config.getPipeRemainingInsertNodeCountEMAAlpha()))
                .trim()));
  }

  public static void loadPipeInternalConfig(CommonConfig config, TrimProperties properties) {
    loadPipeInternalConfig(config, properties, config);
  }

  private static void loadPipeInternalConfig(
      CommonConfig config, TrimProperties properties, CommonConfig defaultConfig) {
    config.setPipeFileReceiverFsyncEnabled(
        Boolean.parseBoolean(
            properties.getProperty(
                "pipe_file_receiver_fsync_enabled",
                Boolean.toString(defaultConfig.getPipeFileReceiverFsyncEnabled()))));

    config.setPipeDataStructureTabletRowSize(
        Integer.parseInt(
            properties.getProperty(
                "pipe_data_structure_tablet_row_size",
                String.valueOf(defaultConfig.getPipeDataStructureTabletRowSize()))));
    config.setPipeDataStructureTabletSizeInBytes(
        Integer.parseInt(
            properties.getProperty(
                "pipe_data_structure_tablet_size_in_bytes",
                String.valueOf(defaultConfig.getPipeDataStructureTabletSizeInBytes()))));
    config.setPipeDataStructureTabletMemoryBlockAllocationRejectThreshold(
        Double.parseDouble(
            properties.getProperty(
                "pipe_data_structure_tablet_memory_block_allocation_reject_threshold",
                String.valueOf(
                    defaultConfig
                        .getPipeDataStructureTabletMemoryBlockAllocationRejectThreshold()))));
    config.setPipeDataStructureTsFileMemoryBlockAllocationRejectThreshold(
        Double.parseDouble(
            properties.getProperty(
                "pipe_data_structure_ts_file_memory_block_allocation_reject_threshold",
                String.valueOf(
                    defaultConfig
                        .getPipeDataStructureTsFileMemoryBlockAllocationRejectThreshold()))));
    config.setPipeTotalFloatingMemoryProportion(
        Double.parseDouble(
            properties.getProperty(
                "pipe_total_floating_memory_proportion",
                String.valueOf(defaultConfig.getPipeTotalFloatingMemoryProportion()))));

    config.setIsPipeEnableMemoryChecked(
        Boolean.parseBoolean(
            properties.getProperty(
                "pipe_enable_memory_checked",
                String.valueOf(defaultConfig.isPipeEnableMemoryChecked()))));
    config.setPipeInsertNodeQueueMemory(
        Long.parseLong(
            properties.getProperty(
                "pipe_insert_node_queue_memory",
                String.valueOf(defaultConfig.getPipeInsertNodeQueueMemory()))));
    config.setPipeTsFileParserMemory(
        Long.parseLong(
            properties.getProperty(
                "pipe_tsfile_parser_memory",
                String.valueOf(defaultConfig.getPipeTsFileParserMemory()))));
    config.setPipeTsFileParserInFlightMaxNum(
        Integer.parseInt(
            properties.getProperty(
                "pipe_tsfile_parser_in_flight_max_num",
                String.valueOf(defaultConfig.getPipeTsFileParserInFlightMaxNum()))));
    config.setPipeTsFileParserInFlightMaxNumPerPipeRegion(
        Integer.parseInt(
            properties.getProperty(
                "pipe_tsfile_parser_in_flight_max_num_per_pipe_region",
                String.valueOf(defaultConfig.getPipeTsFileParserInFlightMaxNumPerPipeRegion()))));
    config.setPipeSinkBatchMemoryInsertNode(
        Long.parseLong(
            properties.getProperty(
                "pipe_sink_batch_memory_insert_node",
                String.valueOf(defaultConfig.getPipeSinkBatchMemoryInsertNode()))));
    config.setPipeSinkBatchMemoryTsFile(
        Long.parseLong(
            properties.getProperty(
                "pipe_sink_batch_memory_ts_file",
                String.valueOf(defaultConfig.getPipeSinkBatchMemoryTsFile()))));
    config.setPipeSendTsFileReadBuffer(
        Long.parseLong(
            properties.getProperty(
                "pipe_send_tsfile_read_buffer",
                String.valueOf(defaultConfig.getPipeSendTsFileReadBuffer()))));
    config.setPipeReservedMemoryPercentage(
        Double.parseDouble(
            properties.getProperty(
                "pipe_reserved_memory_percentage",
                String.valueOf(defaultConfig.getPipeReservedMemoryPercentage()))));
    config.setPipeMinimumReceiverMemory(
        Long.parseLong(
            properties.getProperty(
                "pipe_minimum_receiver_memory",
                String.valueOf(defaultConfig.getPipeMinimumReceiverMemory()))));

    config.setPipeRealTimeQueuePollTsFileThreshold(
        Integer.parseInt(
            Optional.ofNullable(
                    properties.getProperty("pipe_realtime_queue_poll_history_threshold"))
                .orElse(
                    properties.getProperty(
                        "pipe_realtime_queue_poll_tsfile_threshold",
                        String.valueOf(defaultConfig.getPipeRealTimeQueuePollTsFileThreshold())))));
    config.setPipeRealTimeQueuePollHistoricalTsFileThreshold(
        Integer.parseInt(
            properties.getProperty(
                "pipe_realtime_queue_poll_historical_tsfile_threshold",
                String.valueOf(
                    defaultConfig.getPipeRealTimeQueuePollHistoricalTsFileThreshold()))));
    config.setPipeRealTimeQueueMaxWaitingTsFileSize(
        Integer.parseInt(
            properties.getProperty(
                "pipe_realTime_queue_max_waiting_tsFile_size",
                String.valueOf(defaultConfig.getPipeRealTimeQueueMaxWaitingTsFileSize()))));
    config.setPipeRealtimeForceDowngradingEnabled(
        Boolean.parseBoolean(
            properties.getProperty(
                "pipe_realtime_force_downgrading_enabled",
                String.valueOf(defaultConfig.getPipeRealtimeForceDowngradingEnabled()))));
    config.setPipeRealtimeForceDowngradingProportion(
        Double.parseDouble(
            properties.getProperty(
                "pipe_realtime_force_downgrading_proportion",
                String.valueOf(defaultConfig.getPipeRealtimeForceDowngradingProportion()))));
    config.setPipeSubtaskExecutorBasicCheckPointIntervalByConsumedEventCount(
        Integer.parseInt(
            properties.getProperty(
                "pipe_subtask_executor_basic_check_point_interval_by_consumed_event_count",
                String.valueOf(
                    defaultConfig
                        .getPipeSubtaskExecutorBasicCheckPointIntervalByConsumedEventCount()))));
    config.setPipeSubtaskExecutorBasicCheckPointIntervalByTimeDuration(
        Long.parseLong(
            properties.getProperty(
                "pipe_subtask_executor_basic_check_point_interval_by_time_duration",
                String.valueOf(
                    defaultConfig.getPipeSubtaskExecutorBasicCheckPointIntervalByTimeDuration()))));
    config.setPipeSubtaskExecutorPendingQueueMaxBlockingTimeMs(
        Long.parseLong(
            properties.getProperty(
                "pipe_subtask_executor_pending_queue_max_blocking_time_ms",
                String.valueOf(
                    defaultConfig.getPipeSubtaskExecutorPendingQueueMaxBlockingTimeMs()))));
    config.setPipeRetryLocallyForParallelOrUserConflict(
        Boolean.parseBoolean(
            properties.getProperty(
                "pipe_retry_locally_for_user_conflict",
                String.valueOf(defaultConfig.isPipeRetryLocallyForParallelOrUserConflict()))));

    config.setPipeSinkSubtaskSleepIntervalInitMs(
        Long.parseLong(
            properties.getProperty(
                "pipe_sink_subtask_sleep_interval_init_ms",
                String.valueOf(defaultConfig.getPipeSinkSubtaskSleepIntervalInitMs()))));
    config.setPipeSinkSubtaskSleepIntervalMaxMs(
        Long.parseLong(
            properties.getProperty(
                "pipe_sink_subtask_sleep_interval_max_ms",
                String.valueOf(defaultConfig.getPipeSinkSubtaskSleepIntervalMaxMs()))));

    config.setPipeSourceAssignerDisruptorRingBufferSize(
        Integer.parseInt(
            Optional.ofNullable(
                    properties.getProperty("pipe_source_assigner_disruptor_ring_buffer_size"))
                .orElse(
                    properties.getProperty(
                        "pipe_extractor_assigner_disruptor_ring_buffer_size",
                        String.valueOf(
                            defaultConfig.getPipeSourceAssignerDisruptorRingBufferSize())))));
    config.setPipeSourceAssignerDisruptorRingBufferEntrySizeInBytes( // 1MB
        Long.parseLong(
            Optional.ofNullable(
                    properties.getProperty(
                        "pipe_source_assigner_disruptor_ring_buffer_entry_size_in_bytes"))
                .orElse(
                    properties.getProperty(
                        "pipe_extractor_assigner_disruptor_ring_buffer_entry_size_in_bytes",
                        String.valueOf(
                            defaultConfig
                                .getPipeSourceAssignerDisruptorRingBufferEntrySizeInBytes())))));

    config.setPipeSinkHandshakeTimeoutMs(
        Long.parseLong(
            Optional.ofNullable(properties.getProperty("pipe_sink_handshake_timeout_ms"))
                .orElse(
                    properties.getProperty(
                        "pipe_connector_handshake_timeout_ms",
                        String.valueOf(defaultConfig.getPipeSinkHandshakeTimeoutMs())))));
    config.setPipeAirGapSinkTabletTimeoutMs(
        Long.parseLong(
            Optional.ofNullable(properties.getProperty("pipe_air_gap_sink_tablet_timeout_ms"))
                .orElse(
                    properties.getProperty(
                        "pipe_air_gap_connector_tablet_timeout_ms",
                        String.valueOf(defaultConfig.getPipeAirGapSinkTabletTimeoutMs())))));
    config.setPipeSinkReadFileBufferSize(
        Integer.parseInt(
            Optional.ofNullable(properties.getProperty("pipe_sink_read_file_buffer_size"))
                .orElse(
                    properties.getProperty(
                        "pipe_connector_read_file_buffer_size",
                        String.valueOf(defaultConfig.getPipeSinkReadFileBufferSize())))));
    config.setIsPipeSinkReadFileBufferMemoryControlEnabled(
        Boolean.parseBoolean(
            Optional.ofNullable(properties.getProperty("pipe_sink_read_file_buffer_memory_control"))
                .orElse(
                    properties.getProperty(
                        "pipe_connector_read_file_buffer_memory_control",
                        String.valueOf(
                            defaultConfig.isPipeSinkReadFileBufferMemoryControlEnabled())))));
    config.setPipeSinkRetryIntervalMs(
        Long.parseLong(
            Optional.ofNullable(properties.getProperty("pipe_sink_retry_interval_ms"))
                .orElse(
                    properties.getProperty(
                        "pipe_connector_retry_interval_ms",
                        String.valueOf(defaultConfig.getPipeSinkRetryIntervalMs())))));
    config.setPipeSinkRetryLocallyForConnectionError(
        Boolean.parseBoolean(
            Optional.ofNullable(
                    properties.getProperty("pipe_sink_retry_locally_for_connection_error"))
                .orElse(
                    properties.getProperty(
                        "pipe_connector_retry_locally_for_connection_error",
                        String.valueOf(
                            defaultConfig.isPipeSinkRetryLocallyForConnectionError())))));
    config.setPipeSinkRPCThriftCompressionEnabled(
        Boolean.parseBoolean(
            Optional.ofNullable(properties.getProperty("pipe_sink_rpc_thrift_compression_enabled"))
                .orElse(
                    properties.getProperty(
                        "pipe_connector_rpc_thrift_compression_enabled",
                        String.valueOf(defaultConfig.isPipeSinkRPCThriftCompressionEnabled())))));
    config.setPipeAsyncSinkMaxRetryExecutionTimeMsPerCall(
        Long.parseLong(
            Optional.ofNullable(
                    properties.getProperty("pipe_async_sink_max_retry_execution_time_ms_per_call"))
                .orElse(
                    properties.getProperty(
                        "pipe_async_connector_max_retry_execution_time_ms_per_call",
                        String.valueOf(
                            defaultConfig.getPipeAsyncSinkMaxRetryExecutionTimeMsPerCall())))));
    config.setPipeAsyncSinkRetryMaxDurationMs(
        Long.parseLong(
            Optional.ofNullable(properties.getProperty("pipe_async_sink_retry_max_duration_ms"))
                .orElse(
                    properties.getProperty(
                        "pipe_async_connector_retry_max_duration_ms",
                        String.valueOf(defaultConfig.getPipeAsyncSinkRetryMaxDurationMs())))));
    config.setPipeAsyncSinkRetryProbeIntervalMs(
        Long.parseLong(
            Optional.ofNullable(properties.getProperty("pipe_async_sink_retry_probe_interval_ms"))
                .orElse(
                    properties.getProperty(
                        "pipe_async_connector_retry_probe_interval_ms",
                        String.valueOf(defaultConfig.getPipeAsyncSinkRetryProbeIntervalMs())))));
    config.setPipeAsyncSinkForcedRetryTsFileEventQueueSize(
        Integer.parseInt(
            Optional.ofNullable(
                    properties.getProperty("pipe_async_sink_forced_retry_tsfile_event_queue_size"))
                .orElse(
                    properties.getProperty(
                        "pipe_async_connector_forced_retry_tsfile_event_queue_size",
                        String.valueOf(
                            defaultConfig.getPipeAsyncSinkForcedRetryTsFileEventQueueSize())))));
    config.setPipeAsyncSinkForcedRetryTabletEventQueueSize(
        Integer.parseInt(
            Optional.ofNullable(
                    properties.getProperty("pipe_async_sink_forced_retry_tablet_event_queue_size"))
                .orElse(
                    properties.getProperty(
                        "pipe_async_connector_forced_retry_tablet_event_queue_size",
                        String.valueOf(
                            defaultConfig.getPipeAsyncSinkForcedRetryTabletEventQueueSize())))));
    config.setPipeAsyncSinkForcedRetryTotalEventQueueSize(
        Integer.parseInt(
            Optional.ofNullable(
                    properties.getProperty("pipe_async_sink_forced_retry_total_event_queue_size"))
                .orElse(
                    properties.getProperty(
                        "pipe_async_connector_forced_retry_total_event_queue_size",
                        String.valueOf(
                            defaultConfig.getPipeAsyncSinkForcedRetryTotalEventQueueSize())))));
    config.setRateLimiterHotReloadCheckIntervalMs(
        Integer.parseInt(
            properties.getProperty(
                "rate_limiter_hot_reload_check_interval_ms",
                String.valueOf(defaultConfig.getRateLimiterHotReloadCheckIntervalMs()))));

    config.setPipeSinkRequestSliceThresholdBytes(
        Integer.parseInt(
            Optional.ofNullable(properties.getProperty("pipe_sink_request_slice_threshold_bytes"))
                .orElse(
                    properties.getProperty(
                        "pipe_connector_request_slice_threshold_bytes",
                        String.valueOf(defaultConfig.getPipeSinkRequestSliceThresholdBytes())))));

    config.setPipeReceiverLoginPeriodicVerificationIntervalMs(
        Long.parseLong(
            properties.getProperty(
                "pipe_receiver_login_periodic_verification_interval_ms",
                Long.toString(
                    defaultConfig.getPipeReceiverLoginPeriodicVerificationIntervalMs()))));
    config.setPipeReceiverActualToEstimatedMemoryRatio(
        Double.parseDouble(
            properties.getProperty(
                "pipe_receiver_actual_to_estimated_memory_ratio",
                Double.toString(defaultConfig.getPipeReceiverActualToEstimatedMemoryRatio()))));
    config.setPipeReceiverReqDecompressedMaxLengthInBytes(
        Integer.parseInt(
            properties.getProperty(
                "pipe_receiver_req_decompressed_max_length_in_bytes",
                String.valueOf(defaultConfig.getPipeReceiverReqDecompressedMaxLengthInBytes()))));
    config.setPipeAirGapReceiverMaxPayloadSizeInBytes(
        Integer.parseInt(
            properties.getProperty(
                "pipe_air_gap_receiver_max_payload_size_in_bytes",
                String.valueOf(defaultConfig.getPipeAirGapReceiverMaxPayloadSizeInBytes()))));
    config.setPipeAirGapReceiverPreAuthCompressedMaxDecompressedLengthInBytes(
        Integer.parseInt(
            properties.getProperty(
                "pipe_air_gap_receiver_pre_auth_compressed_max_decompressed_length_in_bytes",
                String.valueOf(
                    defaultConfig
                        .getPipeAirGapReceiverPreAuthCompressedMaxDecompressedLengthInBytes()))));
    config.setPipeAirGapReceiverUdpSocketBufferSizeInBytes(
        Integer.parseInt(
            properties.getProperty(
                "pipe_air_gap_receiver_udp_socket_buffer_size_in_bytes",
                Integer.toString(
                    defaultConfig.getPipeAirGapReceiverUdpSocketBufferSizeInBytes()))));
    config.setPipeAirGapReceiverUdpMaxPendingRequestCount(
        Integer.parseInt(
            properties.getProperty(
                "pipe_air_gap_receiver_udp_max_pending_request_count",
                Integer.toString(defaultConfig.getPipeAirGapReceiverUdpMaxPendingRequestCount()))));
    config.setPipeReceiverLoadConversionEnabled(
        Boolean.parseBoolean(
            properties.getProperty(
                "pipe_receiver_load_conversion_enabled",
                String.valueOf(defaultConfig.isPipeReceiverLoadConversionEnabled()))));
    config.setLoggerPeriodicalLogMinIntervalSeconds(
        Long.parseLong(
            properties.getProperty(
                "logger_periodical_log_min_interval_seconds",
                properties.getProperty(
                    "pipe_periodical_log_min_interval_seconds",
                    String.valueOf(config.getLoggerPeriodicalLogMinIntervalSeconds())))));
    config.setLoggerCacheMaxSizeInBytes(
        Long.parseLong(
            properties.getProperty(
                "logger_cache_max_size_in_bytes",
                properties.getProperty(
                    "pipe_logger_cache_max_size_in_bytes",
                    String.valueOf(config.getLoggerCacheMaxSizeInBytes())))));

    config.setPipeMemoryAllocateMaxRetries(
        Integer.parseInt(
            properties.getProperty(
                "pipe_memory_allocate_max_retries",
                String.valueOf(defaultConfig.getPipeMemoryAllocateMaxRetries()))));
    config.setPipeMemoryAllocateRetryIntervalInMs(
        Long.parseLong(
            properties.getProperty(
                "pipe_memory_allocate_retry_interval_in_ms",
                String.valueOf(defaultConfig.getPipeMemoryAllocateRetryIntervalInMs()))));
    config.setPipeMemoryAllocateMinSizeInBytes(
        Long.parseLong(
            properties.getProperty(
                "pipe_memory_allocate_min_size_in_bytes",
                String.valueOf(defaultConfig.getPipeMemoryAllocateMinSizeInBytes()))));
    config.setPipeMemoryAllocateForTsFileSequenceReaderInBytes(
        Long.parseLong(
            properties.getProperty(
                "pipe_memory_allocate_for_tsfile_sequence_reader_in_bytes",
                String.valueOf(
                    defaultConfig.getPipeMemoryAllocateForTsFileSequenceReaderInBytes()))));
    config.setPipeMemoryExpanderIntervalSeconds(
        Long.parseLong(
            properties.getProperty(
                "pipe_memory_expander_interval_seconds",
                String.valueOf(defaultConfig.getPipeMemoryExpanderIntervalSeconds()))));
    config.setPipeCheckMemoryEnoughIntervalMs(
        Long.parseLong(
            properties.getProperty(
                "pipe_check_memory_enough_interval_ms",
                String.valueOf(defaultConfig.getPipeCheckMemoryEnoughIntervalMs()))));
    config.setPipeLeaderCacheMemoryUsagePercentage(
        Float.parseFloat(
            properties.getProperty(
                "pipe_leader_cache_memory_usage_percentage",
                String.valueOf(defaultConfig.getPipeLeaderCacheMemoryUsagePercentage()))));
    config.setPipeMaxReaderChunkSize(
        Long.parseLong(
            properties.getProperty(
                "pipe_max_reader_chunk_size",
                String.valueOf(defaultConfig.getPipeMaxReaderChunkSize()))));
    config.setPipeParserInputBufferSize(
        Integer.parseInt(
            properties.getProperty(
                "pipe_parser_input_buffer_size",
                String.valueOf(defaultConfig.getPipeParserInputBufferSize()))));

    config.setPipeTransferTsFileSync(
        Boolean.parseBoolean(
            properties.getProperty(
                "pipe_transfer_tsfile_sync",
                String.valueOf(defaultConfig.getPipeTransferTsFileSync()))));
    config.setPipeCheckAllSyncClientLiveTimeIntervalMs(
        Long.parseLong(
            properties.getProperty(
                "pipe_check_all_sync_client_live_time_interval_ms",
                String.valueOf(defaultConfig.getPipeCheckAllSyncClientLiveTimeIntervalMs()))));
    config.setPipeTsFileResourceSegmentLockNum(
        Integer.parseInt(
            properties.getProperty(
                "pipe_tsfile_resource_segment_lock_num",
                String.valueOf(defaultConfig.getPipeTsFileResourceSegmentLockNum()))));

    config.setPipeRemainingTimeCommitRateAutoSwitchSeconds(
        Long.parseLong(
            properties.getProperty(
                "pipe_remaining_time_commit_rate_auto_switch_seconds",
                String.valueOf(defaultConfig.getPipeRemainingTimeCommitRateAutoSwitchSeconds()))));

    config.setPipeTsFileScanParsingThreshold(
        Double.parseDouble(
            properties.getProperty(
                "pipe_tsfile_scan_parsing_threshold",
                String.valueOf(defaultConfig.getPipeTsFileScanParsingThreshold()))));

    config.setPipeDynamicMemoryHistoryWeight(
        Double.parseDouble(
            properties.getProperty(
                "pipe_dynamic_memory_history_weight",
                String.valueOf(defaultConfig.getPipeDynamicMemoryHistoryWeight()))));

    config.setPipeDynamicMemoryAdjustmentThreshold(
        Double.parseDouble(
            properties.getProperty(
                "pipe_dynamic_memory_adjustment_threshold",
                String.valueOf(defaultConfig.getPipeDynamicMemoryAdjustmentThreshold()))));

    config.setPipeThresholdAllocationStrategyMaximumMemoryIncrementRatio(
        Double.parseDouble(
            properties.getProperty(
                "pipe_threshold_allocation_strategy_maximum_memory_increment_ratio",
                String.valueOf(
                    defaultConfig
                        .getPipeThresholdAllocationStrategyMaximumMemoryIncrementRatio()))));

    config.setPipeThresholdAllocationStrategyLowUsageThreshold(
        Double.parseDouble(
            properties.getProperty(
                "pipe_threshold_allocation_strategy_low_usage_threshold",
                String.valueOf(
                    defaultConfig.getPipeThresholdAllocationStrategyLowUsageThreshold()))));

    config.setPipeThresholdAllocationStrategyFixedMemoryHighUsageThreshold(
        Double.parseDouble(
            properties.getProperty(
                "pipe_threshold_allocation_strategy_high_usage_threshold",
                String.valueOf(
                    defaultConfig
                        .getPipeThresholdAllocationStrategyFixedMemoryHighUsageThreshold()))));

    config.setPipeMaxWaitFinishTime(
        Long.parseLong(
            properties.getProperty(
                "pipe_max_wait_finish_time",
                String.valueOf(defaultConfig.getPipeMaxWaitFinishTime()))));

    config.setPipeAutoSplitFullEnabled(
        Boolean.parseBoolean(
            properties.getProperty(
                "pipe_auto_split_full_enabled",
                String.valueOf(defaultConfig.getPipeAutoSplitFullEnabled()))));
  }

  public static void loadPipeExternalConfig(
      CommonConfig config, TrimProperties properties, boolean isHotModify) throws IOException {
    CommonConfig defaultConfig = isHotModify ? CommonConfig.createDefaultConfig() : config;
    loadPipeExternalConfig(config, properties, isHotModify, defaultConfig);
  }

  private static void loadPipeExternalConfig(
      CommonConfig config,
      TrimProperties properties,
      boolean isHotModify,
      CommonConfig defaultConfig)
      throws IOException {
    String value =
        parserPipeConfig(
            properties, "pipe_sink_timeout_ms", "pipe_connector_timeout_ms", isHotModify);
    if (value != null) {
      config.setPipeSinkTransferTimeoutMs(Long.parseLong(value));
    }

    value =
        parserPipeConfig(
            properties,
            "pipe_sink_selector_number",
            "pipe_async_connector_selector_number",
            isHotModify);
    if (value != null) {
      config.setPipeAsyncSinkSelectorNumber(Integer.parseInt(value));
    }

    value =
        parserPipeConfig(
            properties,
            "pipe_sink_max_client_number",
            "pipe_async_connector_max_client_number",
            isHotModify);
    if (value != null) {
      config.setPipeAsyncSinkMaxClientNumber(Integer.parseInt(value));
    }

    value =
        parserPipeConfig(
            properties,
            "pipe_sink_max_tsfile_client_number",
            "pipe_async_connector_max_tsfile_client_number",
            isHotModify);
    if (value != null) {
      config.setPipeAsyncSinkMaxTsFileClientNumber(Integer.parseInt(value));
    } else if (isHotModify) {
      config.setPipeAsyncSinkMaxTsFileClientNumber(
          defaultConfig.getPipeAsyncSinkMaxTsFileClientNumber());
    }

    value =
        parserPipeConfig(properties, "pipe_send_tsfile_rate_limit_bytes_per_second", isHotModify);
    if (value != null) {
      config.setPipeSendTsFileRateLimitBytesPerSecond(Double.parseDouble(value));
    } else if (isHotModify) {
      config.setPipeSendTsFileRateLimitBytesPerSecond(
          defaultConfig.getPipeSendTsFileRateLimitBytesPerSecond());
    }

    value = parserPipeConfig(properties, "pipe_all_sinks_rate_limit_bytes_per_second", isHotModify);
    if (value != null) {
      config.setPipeAllSinksRateLimitBytesPerSecond(Double.parseDouble(value));
    }

    value = parserPipeConfig(properties, "print_log_when_encounter_exception", isHotModify);
    if (value != null) {
      config.setPrintLogWhenEncounterException(Boolean.parseBoolean(value));
    }
  }

  private static String parserPipeConfig(
      final TrimProperties properties, final String key, final String otherKey, boolean isHotModify)
      throws IOException {

    String value =
        Optional.ofNullable(properties.getProperty(key)).orElse(properties.getProperty(otherKey));

    if (value == null && isHotModify) {
      value =
          Optional.ofNullable(ConfigurationFileUtils.getConfigurationDefaultValue(key))
              .orElse(ConfigurationFileUtils.getConfigurationDefaultValue(otherKey));
    }

    return value;
  }

  private static String parserPipeConfig(
      final TrimProperties properties, final String key, boolean isHotModify) throws IOException {
    return Optional.ofNullable(properties.getProperty(key))
        .orElse(isHotModify ? ConfigurationFileUtils.getConfigurationDefaultValue(key) : null);
  }
}
