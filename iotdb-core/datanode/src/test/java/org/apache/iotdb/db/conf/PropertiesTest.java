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

package org.apache.iotdb.db.conf;

import org.apache.iotdb.calc.exception.QueryProcessException;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.ConfigurationFileUtils;
import org.apache.iotdb.commons.conf.TrimProperties;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.utils.RegionMigrationFileRemoveRateLimiter;
import org.apache.iotdb.db.conf.rest.IoTDBRestServiceConfig;
import org.apache.iotdb.db.conf.rest.IoTDBRestServiceDescriptor;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.junit.Assert;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import java.util.Properties;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

public class PropertiesTest {
  @Test
  public void testZstdCompressionLevelStartupAndHotReload() throws Exception {
    final String key = "zstd_compression_level";
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final TSFileConfig config = TSFileDescriptor.getInstance().getConfig();
    final int originalLevel = config.getZstdCompressionLevel();
    final TrimProperties properties = new TrimProperties();
    final Logger logger = (Logger) LoggerFactory.getLogger(CommonDescriptor.class);
    final Level originalLogLevel = logger.getLevel();
    final ListAppender<ILoggingEvent> warnings = new ListAppender<>();
    logger.setLevel(Level.WARN);
    warnings.start();
    logger.addAppender(warnings);
    try {
      Assert.assertEquals("22", ConfigurationFileUtils.getConfigurationDefaultValue(key));
      Assert.assertEquals(
          ConfigurationFileUtils.EffectiveModeType.HOT_RELOAD,
          ConfigurationFileUtils.getConfigurationItemsFromTemplate(false).get(key).effectiveMode);

      config.setZstdCompressionLevel(22);
      properties.setProperty(key, "abc");
      descriptor.loadProperties(properties);
      Assert.assertEquals(22, config.getZstdCompressionLevel());
      Assert.assertEquals("22", ConfigurationFileUtils.getAppliedProperties().get(key));
      Assert.assertEquals(1, warnings.list.size());
      Assert.assertEquals(Level.WARN, warnings.list.get(0).getLevel());

      properties.setProperty(key, " 5 ");
      descriptor.loadProperties(properties);
      Assert.assertEquals(5, config.getZstdCompressionLevel());

      properties.setProperty(key, "3");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(3, config.getZstdCompressionLevel());
      Assert.assertEquals("3", ConfigurationFileUtils.getAppliedProperties().get(key));

      for (String invalid : new String[] {"23", "-131073", "abc", "2147483648"}) {
        warnings.list.clear();
        properties.setProperty(key, invalid);
        descriptor.loadHotModifiedProps(properties);
        Assert.assertEquals(1, warnings.list.size());
        final ILoggingEvent warning = warnings.list.get(0);
        Assert.assertEquals(Level.WARN, warning.getLevel());
        Assert.assertTrue(warning.getFormattedMessage().contains(key));
        Assert.assertTrue(warning.getFormattedMessage().contains(invalid));
        Assert.assertEquals(3, config.getZstdCompressionLevel());
        Assert.assertEquals("3", ConfigurationFileUtils.getAppliedProperties().get(key));
      }

      properties.setProperty(key, "7");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(7, config.getZstdCompressionLevel());
      properties.remove(key);
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(22, config.getZstdCompressionLevel());
      Assert.assertEquals("22", ConfigurationFileUtils.getAppliedProperties().get(key));
    } finally {
      logger.detachAppender(warnings);
      logger.setLevel(originalLogLevel);
      warnings.stop();
      config.setZstdCompressionLevel(originalLevel);
      ConfigurationFileUtils.updateAppliedProperties(key, Integer.toString(originalLevel));
    }
  }

  /** The MQTT TsFile topic prefix is off (empty) by default and loaded trimmed. */
  @Test
  public void testMqttTsFileTopicPrefixConfiguration() throws Exception {
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final String originalValue = descriptor.getConfig().getMqttTsFileTopicPrefix();
    final TrimProperties properties = new TrimProperties();

    try {
      Assert.assertEquals("", new IoTDBConfig().getMqttTsFileTopicPrefix());
      Assert.assertEquals(
          "", ConfigurationFileUtils.getConfigurationDefaultValue("mqtt_tsfile_topic_prefix"));

      properties.setProperty("mqtt_tsfile_topic_prefix", " tsfile ");
      descriptor.loadProperties(properties);
      Assert.assertEquals("tsfile", descriptor.getConfig().getMqttTsFileTopicPrefix());
    } finally {
      descriptor.getConfig().setMqttTsFileTopicPrefix(originalValue);
    }
  }

  /** The tablet conversion threshold for MQTT TsFiles is off (-1) by default and loaded. */
  @Test
  public void testMqttTsFileTabletConversionThresholdConfiguration() throws Exception {
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final long originalValue = descriptor.getConfig().getMqttTsFileTabletConversionThresholdBytes();
    final TrimProperties properties = new TrimProperties();

    try {
      Assert.assertEquals(-1L, new IoTDBConfig().getMqttTsFileTabletConversionThresholdBytes());
      Assert.assertEquals(
          "-1",
          ConfigurationFileUtils.getConfigurationDefaultValue(
              "mqtt_tsfile_tablet_conversion_threshold_bytes"));

      properties.setProperty("mqtt_tsfile_tablet_conversion_threshold_bytes", " 65536 ");
      descriptor.loadProperties(properties);
      Assert.assertEquals(
          65536L, descriptor.getConfig().getMqttTsFileTabletConversionThresholdBytes());
    } finally {
      descriptor.getConfig().setMqttTsFileTabletConversionThresholdBytes(originalValue);
    }
  }

  /**
   * Verifies that WAL file-list caching defaults on, supports startup override, and is
   * restart-only.
   */
  @Test
  public void testWalFileListCacheConfiguration() throws Exception {
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final boolean originalValue = descriptor.getConfig().isWalFileListCacheEnabled();
    final TrimProperties properties = new TrimProperties();

    try {
      Assert.assertTrue(new IoTDBConfig().isWalFileListCacheEnabled());
      Assert.assertTrue(
          Boolean.parseBoolean(
              ConfigurationFileUtils.getConfigurationDefaultValue("wal_file_list_cache_enabled")));

      properties.setProperty("wal_file_list_cache_enabled", "false");
      descriptor.loadProperties(properties);
      Assert.assertFalse(descriptor.getConfig().isWalFileListCacheEnabled());

      properties.setProperty("wal_file_list_cache_enabled", "true");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertFalse(descriptor.getConfig().isWalFileListCacheEnabled());
    } finally {
      descriptor.getConfig().setWalFileListCacheEnabled(originalValue);
    }
  }

  /** The pre-allocation switch and EWMA weight default on and are hot reloadable. */
  @Test
  public void testTVListBlockPreallocationConfiguration() throws Exception {
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final boolean originalValue = descriptor.getConfig().isEnableTVListBlockPreallocation();
    final double originalWeight = descriptor.getConfig().getTvListPreallocationEwmaWeight();
    final TrimProperties properties = new TrimProperties();

    try {
      Assert.assertTrue(new IoTDBConfig().isEnableTVListBlockPreallocation());
      Assert.assertEquals(0.25d, new IoTDBConfig().getTvListPreallocationEwmaWeight(), 1e-9);
      Assert.assertEquals(
          "true",
          ConfigurationFileUtils.getConfigurationDefaultValue("enable_tvlist_block_preallocation"));
      Assert.assertEquals(
          "0.25",
          ConfigurationFileUtils.getConfigurationDefaultValue("tvlist_preallocation_ewma_weight"));

      properties.setProperty("enable_tvlist_block_preallocation", "false");
      properties.setProperty("tvlist_preallocation_ewma_weight", "0.5");
      descriptor.loadProperties(properties);
      Assert.assertFalse(descriptor.getConfig().isEnableTVListBlockPreallocation());
      Assert.assertEquals(0.5d, descriptor.getConfig().getTvListPreallocationEwmaWeight(), 1e-9);

      properties.setProperty("enable_tvlist_block_preallocation", "true");
      properties.setProperty("tvlist_preallocation_ewma_weight", "0.1");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertTrue(descriptor.getConfig().isEnableTVListBlockPreallocation());
      Assert.assertEquals(0.1d, descriptor.getConfig().getTvListPreallocationEwmaWeight(), 1e-9);

      // Out-of-range weights are ignored, the previous value stays.
      properties.setProperty("tvlist_preallocation_ewma_weight", "1.5");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(0.1d, descriptor.getConfig().getTvListPreallocationEwmaWeight(), 1e-9);

      // Removing the keys from the file restores the template defaults on hot reload.
      properties.remove("enable_tvlist_block_preallocation");
      properties.remove("tvlist_preallocation_ewma_weight");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertTrue(descriptor.getConfig().isEnableTVListBlockPreallocation());
      Assert.assertEquals(0.25d, descriptor.getConfig().getTvListPreallocationEwmaWeight(), 1e-9);
    } finally {
      descriptor.getConfig().setEnableTVListBlockPreallocation(originalValue);
      descriptor.getConfig().setTvListPreallocationEwmaWeight(originalWeight);
    }
  }

  /**
   * The memory budget of a parser and the tablet estimate cap of a pipe are hot reloadable: a
   * running parse reads them at the beginning of every chunk group, so a change applies to the next
   * group without a restart.
   */
  @Test
  public void testPipeParserMemoryBudgetDefaultsAndReloads() throws Exception {
    final CommonConfig commonConfig = CommonDescriptor.getInstance().getConfig();
    final long originalReaderChunkSize = commonConfig.getPipeMaxReaderChunkSize();
    final int originalTabletSize = commonConfig.getPipeDataStructureTabletSizeInBytes();

    try {
      // The code defaults of the two budgets, which the shipped template repeats
      Assert.assertEquals(16L * 1024 * 1024, commonConfig.getPipeMaxReaderChunkSize());
      Assert.assertEquals(16 * 1024 * 1024, commonConfig.getPipeDataStructureTabletSizeInBytes());

      final TrimProperties properties = new TrimProperties();
      properties.setProperty("pipe_max_reader_chunk_size", "33554432");
      properties.setProperty("pipe_data_structure_tablet_size_in_bytes", "8388608");
      IoTDBDescriptor.getInstance().loadHotModifiedProps(properties);

      Assert.assertEquals(32L * 1024 * 1024, PipeConfig.getInstance().getPipeMaxReaderChunkSize());
      Assert.assertEquals(
          8 * 1024 * 1024, PipeConfig.getInstance().getPipeDataStructureTabletSizeInBytes());
    } finally {
      commonConfig.setPipeMaxReaderChunkSize(originalReaderChunkSize);
      commonConfig.setPipeDataStructureTabletSizeInBytes(originalTabletSize);
    }
  }

  /** The LOAD write buffer defaults to 1 MiB, can be overridden, and must stay positive. */
  @Test
  public void testLoadTsFileWriteBufferSizeDefaultsAndReloads() throws Exception {
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final int originalValue = descriptor.getConfig().getLoadTsFileWriteBufferSize();

    try {
      Assert.assertEquals(1024 * 1024, new IoTDBConfig().getLoadTsFileWriteBufferSize());

      final TrimProperties properties = new TrimProperties();
      properties.setProperty("load_tsfile_write_buffer_size_in_byte", "4096");
      descriptor.loadProperties(properties);
      Assert.assertEquals(4096, descriptor.getConfig().getLoadTsFileWriteBufferSize());

      properties.setProperty("load_tsfile_write_buffer_size_in_byte", "8192");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(8192, descriptor.getConfig().getLoadTsFileWriteBufferSize());

      properties.setProperty("load_tsfile_write_buffer_size_in_byte", "0");
      Assert.assertThrows(
          QueryProcessException.class, () -> descriptor.loadHotModifiedProps(properties));
      Assert.assertEquals(
          "an invalid value keeps the current one",
          8192,
          descriptor.getConfig().getLoadTsFileWriteBufferSize());
    } finally {
      final TrimProperties properties = new TrimProperties();
      properties.setProperty(
          "load_tsfile_write_buffer_size_in_byte", Integer.toString(originalValue));
      descriptor.loadHotModifiedProps(properties);
    }
  }

  @Test
  public void testDeviceEntryBatchSizeIsCappedByThriftFrameSizeOnStartup() throws Exception {
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final IoTDBConfig config = descriptor.getConfig();
    final int originalFrameSize = config.getThriftMaxFrameSize();
    final long originalBatchSize =
        descriptor.getMemoryConfig().getTableQueryDeviceEntryBatchSizeInBytes();

    try {
      final TrimProperties properties = new TrimProperties();
      properties.setProperty("dn_thrift_max_frame_size", "4096");
      properties.setProperty("table_query_device_entry_batch_size_in_bytes", "8192");
      descriptor.loadProperties(properties);

      Assert.assertEquals(4096, config.getThriftMaxFrameSize());
      Assert.assertEquals(
          3072, descriptor.getMemoryConfig().getTableQueryDeviceEntryBatchSizeInBytes());
      Assert.assertEquals(
          "3072",
          ConfigurationFileUtils.getAppliedProperties()
              .get("table_query_device_entry_batch_size_in_bytes"));
    } finally {
      final TrimProperties properties = new TrimProperties();
      properties.setProperty("dn_thrift_max_frame_size", Integer.toString(originalFrameSize));
      properties.setProperty(
          "table_query_device_entry_batch_size_in_bytes", Long.toString(originalBatchSize));
      descriptor.loadProperties(properties);
    }
  }

  @Test
  public void testDeviceEntryBatchSizeIsCappedByThriftFrameSizeOnHotReload() throws Exception {
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final IoTDBConfig config = descriptor.getConfig();
    final int originalFrameSize = config.getThriftMaxFrameSize();
    final long originalBatchSize =
        descriptor.getMemoryConfig().getTableQueryDeviceEntryBatchSizeInBytes();

    try {
      config.setThriftMaxFrameSize(4096);
      final TrimProperties properties = new TrimProperties();
      properties.setProperty("table_query_device_entry_batch_size_in_bytes", "4096");
      descriptor.loadHotModifiedProps(properties);

      Assert.assertEquals(
          3072, descriptor.getMemoryConfig().getTableQueryDeviceEntryBatchSizeInBytes());
      Assert.assertEquals(
          "3072",
          ConfigurationFileUtils.getAppliedProperties()
              .get("table_query_device_entry_batch_size_in_bytes"));

      properties.setProperty("table_query_device_entry_batch_size_in_bytes", "512");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(
          512, descriptor.getMemoryConfig().getTableQueryDeviceEntryBatchSizeInBytes());
    } finally {
      config.setThriftMaxFrameSize(originalFrameSize);
      final TrimProperties properties = new TrimProperties();
      properties.setProperty(
          "table_query_device_entry_batch_size_in_bytes", Long.toString(originalBatchSize));
      descriptor.loadHotModifiedProps(properties);
    }
  }

  @Test
  public void testHotReloadNegativeWalThrottleThresholdUsesDefault() throws Exception {
    final String key = "wal_throttle_threshold_in_byte";
    final long configuredThreshold = 1024 * 1024 * 1024L;
    final long defaultThreshold =
        Long.parseLong(ConfigurationFileUtils.getConfigurationDefaultValue(key));
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final long originalThreshold = descriptor.getConfig().getThrottleThreshold();

    try {
      final TrimProperties properties = new TrimProperties();
      properties.setProperty(key, Long.toString(configuredThreshold));
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(configuredThreshold, descriptor.getConfig().getThrottleThreshold());

      properties.setProperty(key, "-1");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(defaultThreshold, descriptor.getConfig().getThrottleThreshold());
      Assert.assertEquals(
          Long.toString(defaultThreshold), ConfigurationFileUtils.getAppliedProperties().get(key));
    } finally {
      final TrimProperties properties = new TrimProperties();
      properties.setProperty(key, Long.toString(originalThreshold));
      descriptor.loadHotModifiedProps(properties);
    }
  }

  @Test
  public void testHotReloadCopyToAllowedExportDirsRestoresDefaultWhenMissing() throws Exception {
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final String[] originalDirs = descriptor.getConfig().getCopyToAllowedExportDirs().clone();
    final TrimProperties properties = new TrimProperties();

    try {
      properties.setProperty("copy_to_allowed_export_dirs", "copy-to-allowed");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(1, descriptor.getConfig().getCopyToAllowedExportDirs().length);

      properties.remove("copy_to_allowed_export_dirs");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(0, descriptor.getConfig().getCopyToAllowedExportDirs().length);
    } finally {
      descriptor.getConfig().setCopyToAllowedExportDirs(originalDirs);
    }
  }

  @Test
  public void testHotReloadReadTsFileAllowedDirs() throws Exception {
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final String[] originalDirs = descriptor.getConfig().getReadTsFileAllowedDirs().clone();
    final TrimProperties properties = new TrimProperties();

    try {
      Assert.assertEquals(0, new IoTDBConfig().getReadTsFileAllowedDirs().length);

      properties.setProperty("read_tsfile_allowed_dirs", " read-tsfile-a , ,read-tsfile-b, ");
      descriptor.loadHotModifiedProps(properties);
      final String[] reloadedDirs = descriptor.getConfig().getReadTsFileAllowedDirs();
      Assert.assertEquals(2, reloadedDirs.length);
      Assert.assertTrue(reloadedDirs[0], reloadedDirs[0].endsWith("read-tsfile-a"));
      Assert.assertTrue(reloadedDirs[1], reloadedDirs[1].endsWith("read-tsfile-b"));

      properties.setProperty("read_tsfile_allowed_dirs", "");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(0, descriptor.getConfig().getReadTsFileAllowedDirs().length);

      properties.remove("read_tsfile_allowed_dirs");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(0, descriptor.getConfig().getReadTsFileAllowedDirs().length);
    } finally {
      descriptor.getConfig().setReadTsFileAllowedDirs(originalDirs);
    }
  }

  @Test
  public void testHotReloadTsFileParserInFlightLimits() throws Exception {
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final CommonConfig commonConfig = CommonDescriptor.getInstance().getConfig();
    final int originalGlobalLimit = commonConfig.getPipeTsFileParserInFlightMaxNum();
    final int originalPerPipeRegionLimit =
        commonConfig.getPipeTsFileParserInFlightMaxNumPerPipeRegion();

    try {
      final TrimProperties properties = new TrimProperties();
      properties.setProperty("pipe_tsfile_parser_in_flight_max_num", "3");
      properties.setProperty("pipe_tsfile_parser_in_flight_max_num_per_pipe_region", "2");
      descriptor.loadHotModifiedProps(properties);

      Assert.assertEquals(3, commonConfig.getPipeTsFileParserInFlightMaxNum());
      Assert.assertEquals(2, commonConfig.getPipeTsFileParserInFlightMaxNumPerPipeRegion());
    } finally {
      final TrimProperties properties = new TrimProperties();
      properties.setProperty(
          "pipe_tsfile_parser_in_flight_max_num", Integer.toString(originalGlobalLimit));
      properties.setProperty(
          "pipe_tsfile_parser_in_flight_max_num_per_pipe_region",
          Integer.toString(originalPerPipeRegionLimit));
      descriptor.loadHotModifiedProps(properties);
    }
  }

  @Test
  public void testHotReloadRegionMigrationFileRemoveSpeedLimit() throws Exception {
    IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    long originalLimit =
        descriptor.getConfig().getRegionMigrationFileRemoveSpeedLimitBytesPerSecond();
    try {
      TrimProperties properties = new TrimProperties();
      properties.setProperty("region_migration_file_remove_speed_limit_bytes_per_second", "65536");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(
          65536, descriptor.getConfig().getRegionMigrationFileRemoveSpeedLimitBytesPerSecond());
      Assert.assertEquals(
          65536.0, RegionMigrationFileRemoveRateLimiter.getInstance().getRate(), 0.0);

      properties.setProperty("region_migration_file_remove_speed_limit_bytes_per_second", "0");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(
          0, descriptor.getConfig().getRegionMigrationFileRemoveSpeedLimitBytesPerSecond());
      Assert.assertEquals(
          Double.MAX_VALUE, RegionMigrationFileRemoveRateLimiter.getInstance().getRate(), 0.0);
    } finally {
      TrimProperties properties = new TrimProperties();
      properties.setProperty(
          "region_migration_file_remove_speed_limit_bytes_per_second",
          Long.toString(originalLimit));
      descriptor.loadHotModifiedProps(properties);
    }
  }

  @Test
  public void testHotReloadRestRuntimeLimitProperties() throws Exception {
    IoTDBRestServiceConfig restConfig = IoTDBRestServiceDescriptor.getInstance().getConfig();
    int originalQueryDefaultRowSizeLimit = restConfig.getRestQueryDefaultRowSizeLimit();
    long originalMaxRequestBodySizeInBytes = restConfig.getRestMaxRequestBodySizeInBytes();
    long originalMaxTotalConcurrentRequestBodySizeInBytes =
        restConfig.getRestMaxTotalConcurrentRequestBodySizeInBytes();
    int originalMaxInsertRows = restConfig.getRestMaxInsertRows();
    int originalMaxInsertColumns = restConfig.getRestMaxInsertColumns();
    long originalMaxInsertValues = restConfig.getRestMaxInsertValues();
    int originalRestServicePort = restConfig.getRestServicePort();
    boolean originalEnableHttps = restConfig.isEnableHttps();
    try {
      TrimProperties properties = new TrimProperties();
      properties.setProperty("rest_query_default_row_size_limit", "123");
      properties.setProperty("rest_max_request_body_size_in_bytes", "456");
      properties.setProperty("rest_max_total_concurrent_request_body_size_in_bytes", "789");
      properties.setProperty("rest_max_insert_rows", "11");
      properties.setProperty("rest_max_insert_columns", "12");
      properties.setProperty("rest_max_insert_values", "13");
      properties.setProperty("rest_service_port", Integer.toString(originalRestServicePort + 1));
      properties.setProperty("enable_https", Boolean.toString(!originalEnableHttps));

      IoTDBDescriptor.getInstance().loadHotModifiedProps(properties);

      Assert.assertEquals(123, restConfig.getRestQueryDefaultRowSizeLimit());
      Assert.assertEquals(456, restConfig.getRestMaxRequestBodySizeInBytes());
      Assert.assertEquals(789, restConfig.getRestMaxTotalConcurrentRequestBodySizeInBytes());
      Assert.assertEquals(11, restConfig.getRestMaxInsertRows());
      Assert.assertEquals(12, restConfig.getRestMaxInsertColumns());
      Assert.assertEquals(13, restConfig.getRestMaxInsertValues());
      Assert.assertEquals(originalRestServicePort, restConfig.getRestServicePort());
      Assert.assertEquals(originalEnableHttps, restConfig.isEnableHttps());

      properties.setProperty("rest_max_total_concurrent_request_body_size_in_bytes", "0");
      properties.setProperty("datanode_memory_proportion", "1:1:1:1:1:5");

      IoTDBDescriptor.getInstance().loadHotModifiedProps(properties);

      Assert.assertEquals(
          Runtime.getRuntime().maxMemory() / 4,
          restConfig.getRestMaxTotalConcurrentRequestBodySizeInBytes());
      Assert.assertEquals(
          Long.toString(Runtime.getRuntime().maxMemory() / 4),
          ConfigurationFileUtils.getAppliedProperties()
              .get("rest_max_total_concurrent_request_body_size_in_bytes"));
    } finally {
      restConfig.setRestQueryDefaultRowSizeLimit(originalQueryDefaultRowSizeLimit);
      restConfig.setRestMaxRequestBodySizeInBytes(originalMaxRequestBodySizeInBytes);
      restConfig.setRestMaxTotalConcurrentRequestBodySizeInBytes(
          originalMaxTotalConcurrentRequestBodySizeInBytes);
      restConfig.setRestMaxInsertRows(originalMaxInsertRows);
      restConfig.setRestMaxInsertColumns(originalMaxInsertColumns);
      restConfig.setRestMaxInsertValues(originalMaxInsertValues);
      restConfig.setRestServicePort(originalRestServicePort);
      restConfig.setEnableHttps(originalEnableHttps);
      IoTDBRestServiceDescriptor.getInstance().overwriteAppliedRuntimeLimitProperties();
    }
  }

  @Test
  public void testMppDataExchangeMaxPayloadSizeHotReload() throws Exception {
    IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    int originalPayloadSize = descriptor.getConfig().getMppDataExchangeMaxPayloadSizeInBytes();
    try {
      TrimProperties properties = new TrimProperties();

      properties.setProperty("mpp_data_exchange_max_payload_size_in_bytes", "0");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(
          4 * 1024 * 1024, descriptor.getConfig().getMppDataExchangeMaxPayloadSizeInBytes());

      properties.setProperty("mpp_data_exchange_max_payload_size_in_bytes", "1");
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(
          128 * 1024, descriptor.getConfig().getMppDataExchangeMaxPayloadSizeInBytes());

      int maximumPayloadSize = descriptor.getConfig().getThriftMaxFrameSize() - 1024;
      properties.setProperty(
          "mpp_data_exchange_max_payload_size_in_bytes", Integer.toString(Integer.MAX_VALUE));
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(
          maximumPayloadSize, descriptor.getConfig().getMppDataExchangeMaxPayloadSizeInBytes());
    } finally {
      descriptor.getConfig().setMppDataExchangeMaxPayloadSizeInBytes(originalPayloadSize);
    }
  }

  @Test
  public void PropertiesWithSpace() {
    IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    TrimProperties properties = new TrimProperties();
    properties.setProperty("load_active_listening_max_thread_num", "8 "); // data type: int
    properties.setProperty("load_active_listening_enable", "true "); // data type: Boolean
    properties.setProperty("into_operation_buffer_size_in_byte", "104857600 "); // data type: long
    properties.setProperty("iot_consensus_v2_mode", "batch "); // data type: String
    properties.setProperty("wal_min_effective_info_ratio", "0.1 "); // data type: Double
    properties.setProperty("floating_string_infer_type", "DOUBLE "); // data type: TSDataType
    properties.setProperty("default_boolean_encoding", "RLE "); // data type: TSEncoding
    properties.setProperty("expired_data_ratio", "0.3 "); // data type: float

    try {
      descriptor.loadProperties(properties);
      Assert.assertEquals(8, descriptor.getConfig().getLoadActiveListeningMaxThreadNum());
      Assert.assertTrue(descriptor.getConfig().getLoadActiveListeningEnable());
      Assert.assertEquals(104857600, descriptor.getConfig().getIntoOperationBufferSizeInByte());
      Assert.assertEquals("batch", descriptor.getConfig().getIotConsensusV2Mode());
      Assert.assertEquals(0.1, descriptor.getConfig().getWalMinEffectiveInfoRatio(), 0.000001);
      Assert.assertEquals(TSDataType.DOUBLE, descriptor.getConfig().getFloatingStringInferType());
      Assert.assertEquals(TSEncoding.RLE, descriptor.getConfig().getDefaultBooleanEncoding());
      Assert.assertEquals(0.3, descriptor.getConfig().getExpiredDataRatio(), 0.000001);
    } catch (Exception e) {
      Assert.fail(e.getMessage());
    }

    properties.setProperty("load_active_listening_max_thread_num", " 8 ");
    properties.setProperty("load_active_listening_enable", " true ");
    properties.setProperty("into_operation_buffer_size_in_byte", " 104857600 ");
    properties.setProperty("iot_consensus_v2_mode", " batch ");
    properties.setProperty("wal_min_effective_info_ratio", " 0.1 ");
    properties.setProperty("floating_string_infer_type", " DOUBLE ");
    properties.setProperty("default_boolean_encoding", " RLE ");
    properties.setProperty("expired_data_ratio", " 0.3 ");

    try {
      descriptor.loadHotModifiedProps(properties);
      Assert.assertEquals(8, descriptor.getConfig().getLoadActiveListeningMaxThreadNum());
      Assert.assertTrue(descriptor.getConfig().getLoadActiveListeningEnable());
      Assert.assertEquals(104857600, descriptor.getConfig().getIntoOperationBufferSizeInByte());
      Assert.assertEquals("batch", descriptor.getConfig().getIotConsensusV2Mode());
      Assert.assertEquals(0.1, descriptor.getConfig().getWalMinEffectiveInfoRatio(), 0.000001);
      Assert.assertEquals(TSDataType.DOUBLE, descriptor.getConfig().getFloatingStringInferType());
      Assert.assertEquals(TSEncoding.RLE, descriptor.getConfig().getDefaultBooleanEncoding());
      Assert.assertEquals(0.3, descriptor.getConfig().getExpiredDataRatio(), 0.000001);
    } catch (Exception e) {
      Assert.fail(e.getMessage());
    }
  }

  @Test
  public void TrimPropertiesOnly() {
    try {
      JavaClasses allClasses =
          new ClassFileImporter()
              .withImportOption(new ImportOption.DoNotIncludeTests())
              .importPackages("org.apache.iotdb");

      ArchRule rule =
          noClasses()
              .that()
              .areAssignableTo("org.apache.iotdb.db.conf.IoTDBDescriptor")
              .or()
              .areAssignableTo("org.apache.iotdb.db.conf.rest.IoTDBRestServiceDescriptor")
              .or()
              .areAssignableTo("org.apache.iotdb.commons.conf.CommonDescriptor")
              .should()
              .callMethod(Properties.class, "getProperty", String.class)
              .orShould()
              .callMethod(Properties.class, "getProperty", String.class, String.class);

      rule.check(allClasses);
    } catch (OutOfMemoryError ignore) {
    }
  }
}
