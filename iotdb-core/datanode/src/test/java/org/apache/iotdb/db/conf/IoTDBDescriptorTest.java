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

import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.ConfigurationFileUtils;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.conf.TrimProperties;

import org.junit.After;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.net.URL;
import java.net.URLConnection;
import java.net.URLStreamHandler;
import java.net.URLStreamHandlerFactory;
import java.util.HashMap;
import java.util.Map;

public class IoTDBDescriptorTest {
  private final String confPath = System.getProperty(IoTDBConstant.IOTDB_CONF, null);

  @BeforeClass
  public static void init() {
    URL.setURLStreamHandlerFactory(
        new ConfigurableStreamHandlerFactory(
            "classpath",
            new URLStreamHandler() {
              @Override
              protected URLConnection openConnection(URL u) {
                // Well ... we actually don't even need to do anything ... just need to provide a
                // handler...
                throw new RuntimeException("This shouldn't have been called");
              }
            }));
  }

  @After
  public void clear() {
    if (confPath != null) {
      System.setProperty(IoTDBConstant.IOTDB_CONF, confPath);
    } else {
      System.clearProperty(IoTDBConstant.IOTDB_CONF);
    }
  }

  @Test
  public void testConfigURLWithFileProtocol() {
    IoTDBDescriptor desc = IoTDBDescriptor.getInstance();
    String pathString = "file:/usr/local/bin";

    System.setProperty(IoTDBConstant.IOTDB_CONF, pathString);
    URL confURL = desc.getPropsUrl(IoTDBConfig.CONFIG_NAME);
    Assert.assertTrue(confURL.toString().startsWith(pathString));
  }

  @Test
  public void testConfigURLWithClasspathProtocol() {
    IoTDBDescriptor desc = IoTDBDescriptor.getInstance();

    String pathString = "classpath:/root/path";
    System.setProperty(IoTDBConstant.IOTDB_CONF, pathString);
    URL confURL = desc.getPropsUrl(IoTDBConfig.CONFIG_NAME);
    Assert.assertTrue(confURL.toString().startsWith(pathString));
  }

  @Test
  public void testConfigURLWithPlainFilePath() {
    IoTDBDescriptor desc = IoTDBDescriptor.getInstance();
    URL path = IoTDBConfig.class.getResource("/" + IoTDBConfig.CONFIG_NAME);
    // filePath is a plain path string
    String filePath = path.getFile();
    System.setProperty(IoTDBConstant.IOTDB_CONF, filePath);
    URL confURL = desc.getPropsUrl(IoTDBConfig.CONFIG_NAME);
    Assert.assertEquals(confURL.toString(), path.toString());
  }

  @Test
  public void testInvalidWriteDeleteLoadAndMetadataValuesFallBack() throws Exception {
    IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    IoTDBConfig config = descriptor.getConfig();
    long originalSyncMlogPeriodInMs = config.getSyncMlogPeriodInMs();
    boolean originalEnablePartialInsert = config.isEnablePartialInsert();
    long originalCacheLastValuesMemoryBudgetInByte = config.getCacheLastValuesMemoryBudgetInByte();
    long originalLoadActiveListeningFailDirMaxSizeInBytes =
        config.getLoadActiveListeningFailDirMaxSizeInBytes();

    config.setSyncMlogPeriodInMs(101);
    config.setEnablePartialInsert(true);
    config.setCacheLastValuesMemoryBudgetInByte(103);
    config.setLoadActiveListeningFailDirMaxSizeInBytes(104);

    TrimProperties properties = new TrimProperties();
    properties.setProperty("sync_mlog_period_in_ms", "invalid");
    properties.setProperty("enable_partial_insert", "invalid");
    properties.setProperty("cache_last_values_memory_budget_in_byte", "-1");
    properties.setProperty("load_active_listening_fail_dir_max_size_in_bytes", "-1");

    try {
      descriptor.loadProperties(properties);

      Assert.assertEquals(101, config.getSyncMlogPeriodInMs());
      Assert.assertTrue(config.isEnablePartialInsert());
      Assert.assertEquals(103, config.getCacheLastValuesMemoryBudgetInByte());
      Assert.assertEquals(0, config.getLoadActiveListeningFailDirMaxSizeInBytes());
    } finally {
      config.setSyncMlogPeriodInMs(originalSyncMlogPeriodInMs);
      config.setEnablePartialInsert(originalEnablePartialInsert);
      config.setCacheLastValuesMemoryBudgetInByte(originalCacheLastValuesMemoryBudgetInByte);
      config.setLoadActiveListeningFailDirMaxSizeInBytes(
          originalLoadActiveListeningFailDirMaxSizeInBytes);
    }
  }

  @Test
  public void testSchemaCacheEvictionPolicyRequiresExactCase() throws Exception {
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final IoTDBConfig config = descriptor.getConfig();
    final String originalPolicy = config.getDataNodeSchemaCacheEvictionPolicy();
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("datanode_schema_cache_eviction_policy", "lru");

    try {
      descriptor.loadProperties(properties);

      Assert.assertEquals(originalPolicy, config.getDataNodeSchemaCacheEvictionPolicy());
    } finally {
      config.setDataNodeSchemaCacheEvictionPolicy(originalPolicy);
    }
  }

  @Test
  public void testInvalidWalWriteValuesFallBack() throws Exception {
    IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    IoTDBConfig config = descriptor.getConfig();
    long originalWalAsyncModeFsyncDelayInMs = config.getWalAsyncModeFsyncDelayInMs();
    long originalWalSyncModeFsyncDelayInMs = config.getWalSyncModeFsyncDelayInMs();
    int originalMaxWalNodesNum = config.getMaxWalNodesNum();
    int originalWalBufferSize = config.getWalBufferSize();
    long originalWalFileSizeThresholdInByte = config.getWalFileSizeThresholdInByte();
    double originalWalMinEffectiveInfoRatio = config.getWalMinEffectiveInfoRatio();
    long originalWalMemTableSnapshotThreshold = config.getWalMemTableSnapshotThreshold();
    int originalMaxWalMemTableSnapshotNum = config.getMaxWalMemTableSnapshotNum();
    long originalDeleteWalFilesPeriodInMs = config.getDeleteWalFilesPeriodInMs();
    final int defaultMaxWalNodesNum =
        Integer.parseInt(ConfigurationFileUtils.getConfigurationDefaultValue("max_wal_nodes_num"));
    final int defaultWalBufferSize =
        Integer.parseInt(
            ConfigurationFileUtils.getConfigurationDefaultValue("wal_buffer_size_in_byte"));
    final String[] validatedWalKeys = {
      "max_wal_nodes_num",
      "wal_buffer_size_in_byte",
      "wal_file_size_threshold_in_byte",
      "wal_min_effective_info_ratio",
      "wal_entry_size_limit_in_byte"
    };
    final Map<String, String> originalAppliedProperties =
        new HashMap<>(ConfigurationFileUtils.getAppliedProperties());

    config.setWalAsyncModeFsyncDelayInMs(101);
    config.setWalSyncModeFsyncDelayInMs(102);
    config.setMaxWalNodesNum(103);
    config.setWalBufferSize(104);
    config.setWalFileSizeThresholdInByte(103);
    config.setWalMinEffectiveInfoRatio(0.2);
    config.setWalMemTableSnapshotThreshold(104);
    config.setMaxWalMemTableSnapshotNum(105);
    config.setDeleteWalFilesPeriodInMs(106);

    TrimProperties properties = new TrimProperties();
    properties.setProperty("wal_async_mode_fsync_delay_in_ms", "invalid");
    properties.setProperty("wal_sync_mode_fsync_delay_in_ms", "-1");
    properties.setProperty("max_wal_nodes_num", "-1");
    properties.setProperty("wal_buffer_size_in_byte", "0");
    properties.setProperty("wal_file_size_threshold_in_byte", "-1");
    properties.setProperty("wal_min_effective_info_ratio", "99");
    properties.setProperty("wal_entry_size_limit_in_byte", "-2");
    properties.setProperty("wal_memtable_snapshot_threshold_in_byte", "-1");
    properties.setProperty("max_wal_memtable_snapshot_num", "0");
    properties.setProperty("delete_wal_files_period_in_ms", "-1");

    try {
      descriptor.loadProperties(properties);

      Assert.assertEquals(defaultMaxWalNodesNum, config.getMaxWalNodesNum());
      Assert.assertEquals(defaultWalBufferSize, config.getWalBufferSize());
      Assert.assertEquals(
          Integer.toString(defaultMaxWalNodesNum),
          ConfigurationFileUtils.getAppliedProperties().get("max_wal_nodes_num"));
      Assert.assertEquals(
          Integer.toString(defaultWalBufferSize),
          ConfigurationFileUtils.getAppliedProperties().get("wal_buffer_size_in_byte"));
      Assert.assertEquals(
          ConfigurationFileUtils.getConfigurationDefaultValue("wal_file_size_threshold_in_byte"),
          ConfigurationFileUtils.getAppliedProperties().get("wal_file_size_threshold_in_byte"));
      Assert.assertEquals(
          ConfigurationFileUtils.getConfigurationDefaultValue("wal_min_effective_info_ratio"),
          ConfigurationFileUtils.getAppliedProperties().get("wal_min_effective_info_ratio"));
      Assert.assertEquals(
          Long.parseLong(
              ConfigurationFileUtils.getConfigurationDefaultValue(
                  "wal_async_mode_fsync_delay_in_ms")),
          config.getWalAsyncModeFsyncDelayInMs());
      Assert.assertEquals(
          Long.parseLong(
              ConfigurationFileUtils.getConfigurationDefaultValue(
                  "wal_sync_mode_fsync_delay_in_ms")),
          config.getWalSyncModeFsyncDelayInMs());
      Assert.assertEquals(
          Long.parseLong(
              ConfigurationFileUtils.getConfigurationDefaultValue(
                  "wal_file_size_threshold_in_byte")),
          config.getWalFileSizeThresholdInByte());
      Assert.assertEquals(
          Double.parseDouble(
              ConfigurationFileUtils.getConfigurationDefaultValue("wal_min_effective_info_ratio")),
          config.getWalMinEffectiveInfoRatio(),
          0.0);
      Assert.assertEquals(
          "-2", ConfigurationFileUtils.getAppliedProperties().get("wal_entry_size_limit_in_byte"));
      Assert.assertEquals(
          Long.parseLong(
              ConfigurationFileUtils.getConfigurationDefaultValue(
                  "wal_memtable_snapshot_threshold_in_byte")),
          config.getWalMemTableSnapshotThreshold());
      Assert.assertEquals(
          Integer.parseInt(
              ConfigurationFileUtils.getConfigurationDefaultValue("max_wal_memtable_snapshot_num")),
          config.getMaxWalMemTableSnapshotNum());
      Assert.assertEquals(
          Long.parseLong(
              ConfigurationFileUtils.getConfigurationDefaultValue("delete_wal_files_period_in_ms")),
          config.getDeleteWalFilesPeriodInMs());
    } finally {
      config.setWalAsyncModeFsyncDelayInMs(originalWalAsyncModeFsyncDelayInMs);
      config.setWalSyncModeFsyncDelayInMs(originalWalSyncModeFsyncDelayInMs);
      config.setMaxWalNodesNum(originalMaxWalNodesNum);
      config.setWalBufferSize(originalWalBufferSize);
      config.setWalFileSizeThresholdInByte(originalWalFileSizeThresholdInByte);
      config.setWalMinEffectiveInfoRatio(originalWalMinEffectiveInfoRatio);
      config.setWalMemTableSnapshotThreshold(originalWalMemTableSnapshotThreshold);
      config.setMaxWalMemTableSnapshotNum(originalMaxWalMemTableSnapshotNum);
      config.setDeleteWalFilesPeriodInMs(originalDeleteWalFilesPeriodInMs);
      final Map<String, String> appliedProperties = ConfigurationFileUtils.getAppliedProperties();
      for (final String key : validatedWalKeys) {
        if (originalAppliedProperties.containsKey(key)) {
          appliedProperties.put(key, originalAppliedProperties.get(key));
        } else {
          appliedProperties.remove(key);
        }
      }
    }
  }

  @Test
  public void testEmptyPipeDirectoriesKeepLegacyHomeRelativeValue() throws Exception {
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final IoTDBConfig config = descriptor.getConfig();
    final String originalPipeLibDir = config.getPipeLibDir();
    final String originalExtPipeDir = config.getExtPipeDir();
    final Map<String, String> appliedProperties = ConfigurationFileUtils.getAppliedProperties();
    final String originalPipeLibAppliedValue = appliedProperties.get("pipe_lib_dir");
    final String originalExtPipeAppliedValue = appliedProperties.get("ext_pipe_dir");
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("pipe_lib_dir", "");
    properties.setProperty("ext_pipe_dir", "");

    try {
      descriptor.loadProperties(properties);

      Assert.assertEquals("", config.getPipeLibDir());
      Assert.assertEquals("", config.getExtPipeDir());
    } finally {
      config.setPipeLibDir(originalPipeLibDir);
      config.setExtPipeDir(originalExtPipeDir);
      restoreAppliedProperty(appliedProperties, "pipe_lib_dir", originalPipeLibAppliedValue);
      restoreAppliedProperty(appliedProperties, "ext_pipe_dir", originalExtPipeAppliedValue);
    }
  }

  @Test
  public void testLegacyNegativeDataNodeThresholdsRemainEffective() throws Exception {
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final IoTDBConfig config = descriptor.getConfig();
    final long originalThreshold = config.getLoadTabletConversionThresholdBytes();
    final long originalFailDirMaxSize = config.getLoadActiveListeningFailDirMaxSizeInBytes();
    final int originalTvListSortThreshold = config.getTvListSortThreshold();
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("load_tablet_conversion_threshold_bytes", "-2");
    properties.setProperty("load_active_listening_fail_dir_max_size_in_bytes", "-2");
    properties.setProperty("tvlist_sort_threshold", "-2");

    try {
      config.setLoadActiveListeningFailDirMaxSizeInBytes(1024);
      descriptor.loadProperties(properties);
      Assert.assertEquals(-2, config.getLoadTabletConversionThresholdBytes());
      Assert.assertEquals(0, config.getLoadActiveListeningFailDirMaxSizeInBytes());
      Assert.assertEquals(-2, config.getTvListSortThreshold());
    } finally {
      config.setLoadTabletConversionThresholdBytes(originalThreshold);
      config.setLoadActiveListeningFailDirMaxSizeInBytes(originalFailDirMaxSize);
      config.setTVListSortThreshold(originalTvListSortThreshold);
    }
  }

  @Test
  public void testZeroPartitionCacheSizeKeepsLegacyDisabledCache() throws Exception {
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final IoTDBConfig config = descriptor.getConfig();
    final int originalPartitionCacheSize = config.getPartitionCacheSize();
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("partition_cache_size", "0");

    try {
      descriptor.loadProperties(properties);

      Assert.assertEquals(0, config.getPartitionCacheSize());
    } finally {
      config.setPartitionCacheSize(originalPartitionCacheSize);
    }
  }

  private static void restoreAppliedProperty(
      final Map<String, String> appliedProperties, final String key, final String value) {
    if (value == null) {
      appliedProperties.remove(key);
    } else {
      appliedProperties.put(key, value);
    }
  }

  @Test
  public void testShowConfigurationReflectsEffectiveRuntimeLimits() throws Exception {
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final IoTDBConfig config = descriptor.getConfig();
    final CommonConfig commonConfig = CommonDescriptor.getInstance().getConfig();
    final DataNodeMemoryConfig memoryConfig = descriptor.getMemoryConfig();
    final long originalSortBufferSize = commonConfig.getSortBufferSize();
    final long originalModsCacheSize = config.getModsCacheSizeLimitPerFI();
    final long originalCteBufferSize = commonConfig.getCteBufferSize();
    final int originalMaxRowsInCteBuffer = commonConfig.getMaxRowsInCteBuffer();
    final int originalMaxSubTaskNum = config.getMaxSubTaskNumForInformationTableScan();
    final int originalMppPayloadSize = config.getMppDataExchangeMaxPayloadSizeInBytes();
    final long originalTableQueryBatchSize =
        memoryConfig.getTableQueryDeviceEntryBatchSizeInBytes();
    final long originalThrottleThreshold = config.getThrottleThreshold();
    final Map<String, String> originalAppliedProperties =
        new HashMap<>(ConfigurationFileUtils.getAppliedProperties());
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("sort_buffer_size_in_bytes", "0");
    properties.setProperty("mods_cache_size_limit_per_fi_in_bytes", "0");
    properties.setProperty("cte_buffer_size_in_bytes", "0");
    properties.setProperty("max_rows_in_cte_buffer", "0");
    properties.setProperty("max_sub_task_num_for_information_table_scan", "0");
    properties.setProperty("mpp_data_exchange_max_payload_size_in_bytes", "0");
    properties.setProperty("table_query_device_entry_batch_size_in_bytes", "0");
    properties.setProperty("wal_throttle_threshold_in_byte", "-1");

    try {
      descriptor.loadProperties(properties);

      final Map<String, String> appliedProperties = ConfigurationFileUtils.getAppliedProperties();
      Assert.assertEquals(
          Long.toString(commonConfig.getSortBufferSize()),
          appliedProperties.get("sort_buffer_size_in_bytes"));
      Assert.assertEquals(
          Long.toString(config.getModsCacheSizeLimitPerFI()),
          appliedProperties.get("mods_cache_size_limit_per_fi_in_bytes"));
      Assert.assertEquals(
          Long.toString(commonConfig.getCteBufferSize()),
          appliedProperties.get("cte_buffer_size_in_bytes"));
      Assert.assertEquals(
          Integer.toString(commonConfig.getMaxRowsInCteBuffer()),
          appliedProperties.get("max_rows_in_cte_buffer"));
      Assert.assertEquals(
          Integer.toString(config.getMaxSubTaskNumForInformationTableScan()),
          appliedProperties.get("max_sub_task_num_for_information_table_scan"));
      Assert.assertEquals(
          Integer.toString(config.getMppDataExchangeMaxPayloadSizeInBytes()),
          appliedProperties.get("mpp_data_exchange_max_payload_size_in_bytes"));
      Assert.assertEquals(
          Long.toString(memoryConfig.getTableQueryDeviceEntryBatchSizeInBytes()),
          appliedProperties.get("table_query_device_entry_batch_size_in_bytes"));
      Assert.assertEquals(
          Long.toString(config.getThrottleThreshold()),
          appliedProperties.get("wal_throttle_threshold_in_byte"));
    } finally {
      commonConfig.setSortBufferSize(originalSortBufferSize);
      config.setModsCacheSizeLimitPerFI(originalModsCacheSize);
      commonConfig.setCteBufferSize(originalCteBufferSize);
      commonConfig.setMaxRowsInCteBuffer(originalMaxRowsInCteBuffer);
      config.setMaxSubTaskNumForInformationTableScan(originalMaxSubTaskNum);
      config.setMppDataExchangeMaxPayloadSizeInBytes(originalMppPayloadSize);
      memoryConfig.setTableQueryDeviceEntryBatchSizeInBytes(originalTableQueryBatchSize);
      config.setThrottleThreshold(originalThrottleThreshold);
      ConfigurationFileUtils.getAppliedProperties().clear();
      ConfigurationFileUtils.getAppliedProperties().putAll(originalAppliedProperties);
    }
  }

  static class ConfigurableStreamHandlerFactory implements URLStreamHandlerFactory {
    private final Map<String, URLStreamHandler> protocolHandlers;

    public ConfigurableStreamHandlerFactory(String protocol, URLStreamHandler urlHandler) {
      protocolHandlers = new HashMap<>();
      addHandler(protocol, urlHandler);
    }

    public void addHandler(String protocol, URLStreamHandler urlHandler) {
      protocolHandlers.put(protocol, urlHandler);
    }

    public URLStreamHandler createURLStreamHandler(String protocol) {
      return protocolHandlers.get(protocol);
    }
  }
}
