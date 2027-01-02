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

public class PipeDescriptorTest {

  private final CommonConfig config = CommonDescriptor.getInstance().getConfig();

  private int originalRequestSliceThresholdBytes;
  private int originalPreAuthCompressedMaxDecompressedLengthInBytes;
  private int originalAirGapUdpSocketBufferSizeInBytes;
  private double originalPipeMemoryMaxUsagePerPipePercentage;

  @Before
  public void setUp() {
    originalRequestSliceThresholdBytes = config.getPipeSinkRequestSliceThresholdBytes();
    originalPreAuthCompressedMaxDecompressedLengthInBytes =
        config.getPipeAirGapReceiverPreAuthCompressedMaxDecompressedLengthInBytes();
    originalAirGapUdpSocketBufferSizeInBytes =
        config.getPipeAirGapReceiverUdpSocketBufferSizeInBytes();
    originalPipeMemoryMaxUsagePerPipePercentage = config.getPipeMemoryMaxUsagePerPipePercentage();
  }

  @After
  public void tearDown() {
    config.setPipeSinkRequestSliceThresholdBytes(originalRequestSliceThresholdBytes);
    config.setPipeAirGapReceiverPreAuthCompressedMaxDecompressedLengthInBytes(
        originalPreAuthCompressedMaxDecompressedLengthInBytes);
    config.setPipeAirGapReceiverUdpSocketBufferSizeInBytes(
        originalAirGapUdpSocketBufferSizeInBytes);
    config.setPipeMemoryMaxUsagePerPipePercentage(originalPipeMemoryMaxUsagePerPipePercentage);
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
  public void testPerPipeMemoryWatermarkIsLoadedFromGlobalProperties() {
    final CommonConfig isolatedConfig = CommonConfig.createDefaultConfig();
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("pipe_memory_max_usage_per_pipe_percentage", "0.42");

    PipeDescriptor.loadPipeInternalConfig(isolatedConfig, properties);

    Assert.assertEquals(0.42, isolatedConfig.getPipeMemoryMaxUsagePerPipePercentage(), 0.0);
  }

  @Test
  public void testPerPipeMemoryWatermarkRejectsOutOfRangeValues() {
    final CommonConfig isolatedConfig = CommonConfig.createDefaultConfig();

    Assert.assertThrows(
        IllegalArgumentException.class,
        () -> isolatedConfig.setPipeMemoryMaxUsagePerPipePercentage(1.01));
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
    isolatedConfig.setPipeMemoryMaxUsagePerPipePercentage(0.42);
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
        defaultConfig.getPipeMemoryMaxUsagePerPipePercentage(),
        isolatedConfig.getPipeMemoryMaxUsagePerPipePercentage(),
        0.0);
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
