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
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.TrimProperties;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;

public class PipeDescriptorTest {

  private final CommonConfig config = CommonDescriptor.getInstance().getConfig();

  private int originalRequestSliceThresholdBytes;
  private int originalPreAuthCompressedMaxDecompressedLengthInBytes;
  private int originalAirGapUdpSocketBufferSizeInBytes;
  private int originalPipeSinkTransferTimeoutMs;

  @Before
  public void setUp() {
    originalRequestSliceThresholdBytes = config.getPipeSinkRequestSliceThresholdBytes();
    originalPreAuthCompressedMaxDecompressedLengthInBytes =
        config.getPipeAirGapReceiverPreAuthCompressedMaxDecompressedLengthInBytes();
    originalAirGapUdpSocketBufferSizeInBytes =
        config.getPipeAirGapReceiverUdpSocketBufferSizeInBytes();
    originalPipeSinkTransferTimeoutMs = config.getPipeSinkTransferTimeoutMs();
  }

  @After
  public void tearDown() {
    config.setPipeSinkRequestSliceThresholdBytes(originalRequestSliceThresholdBytes);
    config.setPipeAirGapReceiverPreAuthCompressedMaxDecompressedLengthInBytes(
        originalPreAuthCompressedMaxDecompressedLengthInBytes);
    config.setPipeAirGapReceiverUdpSocketBufferSizeInBytes(
        originalAirGapUdpSocketBufferSizeInBytes);
    config.setPipeSinkTransferTimeoutMs(originalPipeSinkTransferTimeoutMs);
  }

  @Test
  public void testPipeRequestSliceThresholdSupportsSinkAndConnectorKeys() {
    final TrimProperties connectorProperties = new TrimProperties();
    connectorProperties.setProperty("pipe_connector_request_slice_threshold_bytes", "123");
    PipeDescriptor.loadPipeInternalConfig(config, connectorProperties);
    Assert.assertEquals(123, config.getPipeSinkRequestSliceThresholdBytes());

    final TrimProperties sinkProperties = new TrimProperties();
    sinkProperties.setProperty("pipe_sink_request_slice_threshold_bytes", "456");
    PipeDescriptor.loadPipeInternalConfig(config, sinkProperties);
    Assert.assertEquals(456, config.getPipeSinkRequestSliceThresholdBytes());

    final TrimProperties bothProperties = new TrimProperties();
    bothProperties.setProperty("pipe_connector_request_slice_threshold_bytes", "123");
    bothProperties.setProperty("pipe_sink_request_slice_threshold_bytes", "456");
    PipeDescriptor.loadPipeInternalConfig(config, bothProperties);
    Assert.assertEquals(456, config.getPipeSinkRequestSliceThresholdBytes());
  }

  @Test
  public void testAirGapReceiverUdpSocketBufferIsLoadedFromGlobalProperties() {
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("pipe_air_gap_receiver_udp_socket_buffer_size_in_bytes", "1048576");

    PipeDescriptor.loadPipeStaticConfig(config, properties);
    PipeDescriptor.loadPipeInternalConfig(config, properties);

    Assert.assertEquals(1048576, config.getPipeAirGapReceiverUdpSocketBufferSizeInBytes());
  }

  @Test
  public void testHotReloadDoesNotResetMissingPipeExternalSettings() throws IOException {
    config.setPipeSinkTransferTimeoutMs(1234);

    PipeDescriptor.loadPipeExternalConfig(config, new TrimProperties(), true);

    Assert.assertEquals(1234, config.getPipeSinkTransferTimeoutMs());
  }

  @Test
  public void testHardlinkDirectoryNamesCanBeRelative() {
    final String originalBaseDirName = config.getPipeHardlinkBaseDirName();
    final String originalTsFileDirName = config.getPipeHardlinkTsFileDirName();
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("pipe_hardlink_base_dir_name", "custom-pipe");
    properties.setProperty("pipe_hardlink_tsfile_dir_name", "custom-tsfile");

    try {
      PipeDescriptor.loadPipeStaticConfig(config, properties);
      Assert.assertEquals("custom-pipe", config.getPipeHardlinkBaseDirName());
      Assert.assertEquals("custom-tsfile", config.getPipeHardlinkTsFileDirName());

      final TrimProperties emptyNames = new TrimProperties();
      emptyNames.setProperty("pipe_hardlink_base_dir_name", "");
      emptyNames.setProperty("pipe_hardlink_tsfile_dir_name", "");
      PipeDescriptor.loadPipeStaticConfig(config, emptyNames);
      Assert.assertEquals("", config.getPipeHardlinkBaseDirName());
      Assert.assertEquals("", config.getPipeHardlinkTsFileDirName());
    } finally {
      config.setPipeHardlinkBaseDirName(originalBaseDirName);
      config.setPipeHardlinkTsFileDirName(originalTsFileDirName);
    }
  }

  @Test
  public void testLegacyNegativePipeValuesRemainEffective() throws IOException {
    final CommonConfig isolatedConfig = CommonConfig.createDefaultConfig();
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("pipe_air_gap_retry_max_ms", "-2");
    properties.setProperty("pipe_async_sink_retry_max_duration_ms", "-2");
    properties.setProperty("pipe_async_sink_retry_probe_interval_ms", "-2");
    properties.setProperty("pipe_receiver_login_periodic_verification_interval_ms", "-2");
    properties.setProperty("pipe_tsfile_resource_segment_lock_num", "-2");
    properties.setProperty("pipe_remaining_time_commit_rate_auto_switch_seconds", "-2");

    PipeDescriptor.loadPipeProps(isolatedConfig, properties, false);

    Assert.assertEquals(
        (long) (PipeConfig.getInstance().getPipeSinkTransferTimeoutMs() * 0.8),
        isolatedConfig.getPipeAirGapRetryMaxMs());
    Assert.assertEquals(-2, isolatedConfig.getPipeAsyncSinkRetryMaxDurationMs());
    Assert.assertEquals(1, isolatedConfig.getPipeAsyncSinkRetryProbeIntervalMs());
    Assert.assertEquals(-2, isolatedConfig.getPipeReceiverLoginPeriodicVerificationIntervalMs());
    Assert.assertEquals(-2, isolatedConfig.getPipeTsFileResourceSegmentLockNum());
    Assert.assertEquals(-2, isolatedConfig.getPipeRemainingTimeCommitRateAutoSwitchSeconds());
  }

  @Test
  public void testInvalidTwoStageAggregateValuesFallBackToCurrentConfig() {
    final long originalMaxCombinerLiveTimeInMs =
        config.getTwoStageAggregateMaxCombinerLiveTimeInMs();
    final long originalDataRegionInfoCacheTimeInMs =
        config.getTwoStageAggregateDataRegionInfoCacheTimeInMs();
    final long originalSenderEndPointsCacheInMs =
        config.getTwoStageAggregateSenderEndPointsCacheInMs();
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("two_stage_aggregate_max_combiner_live_time_in_ms", "invalid");
    properties.setProperty("two_stage_aggregate_data_region_info_cache_time_in_ms", "-1");
    properties.setProperty("two_stage_aggregate_sender_end_points_cache_in_ms", "invalid");

    PipeDescriptor.loadPipeStaticConfig(config, properties);

    Assert.assertEquals(
        originalMaxCombinerLiveTimeInMs, config.getTwoStageAggregateMaxCombinerLiveTimeInMs());
    Assert.assertEquals(
        originalDataRegionInfoCacheTimeInMs,
        config.getTwoStageAggregateDataRegionInfoCacheTimeInMs());
    Assert.assertEquals(
        originalSenderEndPointsCacheInMs, config.getTwoStageAggregateSenderEndPointsCacheInMs());
  }

  @Test
  public void testAirGapReceiverPreAuthCompressedLimitIsLogged() {
    final int configuredLimit = 4096;
    config.setPipeAirGapReceiverPreAuthCompressedMaxDecompressedLengthInBytes(configuredLimit);

    Assert.assertEquals(
        configuredLimit,
        PipeConfig.getInstance()
            .getPipeAirGapReceiverPreAuthCompressedMaxDecompressedLengthInBytes());
    PipeConfig.getInstance().printAllConfigs();
  }

  @Test
  public void testPipeSendTsFileRateLimitKeepsDefaultOnInitialLoad() throws Exception {
    final CommonConfig isolatedConfig = CommonConfig.createDefaultConfig();

    PipeDescriptor.loadPipeProps(isolatedConfig, new TrimProperties(), false);

    Assert.assertEquals(
        32 * 1024 * 1024, isolatedConfig.getPipeSendTsFileRateLimitBytesPerSecond(), 0.0);
  }

  @Test
  public void testPipeSendTsFileRateLimitUsesExplicitValueOnHotReload() throws Exception {
    final CommonConfig isolatedConfig = CommonConfig.createDefaultConfig();
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("pipe_send_tsfile_rate_limit_bytes_per_second", "1234");

    PipeDescriptor.loadPipeProps(isolatedConfig, properties, true);

    Assert.assertEquals(1234, isolatedConfig.getPipeSendTsFileRateLimitBytesPerSecond(), 0.0);
  }

  @Test
  public void testHiddenPipeConfigsResetToDefaultsWhenMissingOnHotReload() throws Exception {
    final CommonConfig isolatedConfig = CommonConfig.createDefaultConfig();
    final CommonConfig defaultConfig = CommonConfig.createDefaultConfig();

    isolatedConfig.setPipeSendTsFileRateLimitBytesPerSecond(1);
    isolatedConfig.setPipeDataStructureTabletRowSize(
        defaultConfig.getPipeDataStructureTabletRowSize() + 1);
    isolatedConfig.setPipeAsyncSinkMaxTsFileClientNumber(
        defaultConfig.getPipeAsyncSinkMaxTsFileClientNumber() + 1);
    isolatedConfig.setPipeTsFileParserInFlightMaxNum(
        defaultConfig.getPipeTsFileParserInFlightMaxNum() + 1);
    isolatedConfig.setPipeTsFileParserInFlightMaxNumPerPipeRegion(
        defaultConfig.getPipeTsFileParserInFlightMaxNumPerPipeRegion() + 1);
    isolatedConfig.setPipeAsyncSinkRetryMaxDurationMs(
        defaultConfig.getPipeAsyncSinkRetryMaxDurationMs() + 1);
    isolatedConfig.setPipeAsyncSinkRetryProbeIntervalMs(
        defaultConfig.getPipeAsyncSinkRetryProbeIntervalMs() + 1);
    isolatedConfig.setPipeAirGapReceiverUdpSocketBufferSizeInBytes(
        defaultConfig.getPipeAirGapReceiverUdpSocketBufferSizeInBytes() + 1);
    isolatedConfig.setPipeAllSinksRateLimitBytesPerSecond(1234);
    isolatedConfig.setLoggerPeriodicalLogMinIntervalSeconds(123);
    isolatedConfig.setLoggerCacheMaxSizeInBytes(456);
    isolatedConfig.setPrintLogWhenEncounterException(true);

    PipeDescriptor.loadPipeProps(isolatedConfig, new TrimProperties(), true);

    Assert.assertEquals(
        defaultConfig.getPipeSendTsFileRateLimitBytesPerSecond(),
        isolatedConfig.getPipeSendTsFileRateLimitBytesPerSecond(),
        0.0);
    Assert.assertEquals(
        defaultConfig.getPipeDataStructureTabletRowSize(),
        isolatedConfig.getPipeDataStructureTabletRowSize());
    Assert.assertEquals(
        defaultConfig.getPipeAsyncSinkMaxTsFileClientNumber(),
        isolatedConfig.getPipeAsyncSinkMaxTsFileClientNumber());
    Assert.assertEquals(
        defaultConfig.getPipeTsFileParserInFlightMaxNum(),
        isolatedConfig.getPipeTsFileParserInFlightMaxNum());
    Assert.assertEquals(
        defaultConfig.getPipeTsFileParserInFlightMaxNumPerPipeRegion(),
        isolatedConfig.getPipeTsFileParserInFlightMaxNumPerPipeRegion());
    Assert.assertEquals(
        defaultConfig.getPipeAsyncSinkRetryMaxDurationMs(),
        isolatedConfig.getPipeAsyncSinkRetryMaxDurationMs());
    Assert.assertEquals(
        defaultConfig.getPipeAsyncSinkRetryProbeIntervalMs(),
        isolatedConfig.getPipeAsyncSinkRetryProbeIntervalMs());
    Assert.assertEquals(
        defaultConfig.getPipeAirGapReceiverUdpSocketBufferSizeInBytes(),
        isolatedConfig.getPipeAirGapReceiverUdpSocketBufferSizeInBytes());
    Assert.assertEquals(-1, isolatedConfig.getPipeAllSinksRateLimitBytesPerSecond(), 0.0);
    Assert.assertEquals(123, isolatedConfig.getLoggerPeriodicalLogMinIntervalSeconds());
    Assert.assertEquals(456, isolatedConfig.getLoggerCacheMaxSizeInBytes());
    Assert.assertTrue(isolatedConfig.isPrintLogWhenEncounterException());
  }
}
