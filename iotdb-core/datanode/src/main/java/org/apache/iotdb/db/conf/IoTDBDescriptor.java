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
import org.apache.iotdb.calc.utils.TypeServices;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.ConfigurationFileUtils;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.conf.TrimProperties;
import org.apache.iotdb.commons.exception.BadNodeUrlException;
import org.apache.iotdb.commons.log.LoggerPeriodicalLogReducer;
import org.apache.iotdb.commons.memory.MemoryManager;
import org.apache.iotdb.commons.pipe.config.PipeDescriptor;
import org.apache.iotdb.commons.schema.SchemaConstant;
import org.apache.iotdb.commons.service.metric.MetricService;
import org.apache.iotdb.commons.utils.JVMCommonUtils;
import org.apache.iotdb.commons.utils.NodeUrlUtils;
import org.apache.iotdb.commons.utils.RegionMigrationFileRemoveRateLimiter;
import org.apache.iotdb.commons.utils.RegionMigrationRateLimiter;
import org.apache.iotdb.confignode.rpc.thrift.TCQConfig;
import org.apache.iotdb.confignode.rpc.thrift.TGlobalConfig;
import org.apache.iotdb.confignode.rpc.thrift.TRatisConfig;
import org.apache.iotdb.consensus.config.IoTConsensusV2Config;
import org.apache.iotdb.db.conf.rest.IoTDBRestServiceDescriptor;
import org.apache.iotdb.db.consensus.DataRegionConsensusImpl;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.LastCacheLoadStrategy;
import org.apache.iotdb.db.service.metrics.IoTDBInternalLocalReporter;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.performer.constant.CrossCompactionPerformer;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.performer.constant.InnerSeqCompactionPerformer;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.performer.constant.InnerUnseqCompactionPerformer;
import org.apache.iotdb.db.storageengine.dataregion.compaction.schedule.CompactionScheduleTaskManager;
import org.apache.iotdb.db.storageengine.dataregion.compaction.schedule.CompactionTaskManager;
import org.apache.iotdb.db.storageengine.dataregion.compaction.schedule.constant.CompactionPriority;
import org.apache.iotdb.db.storageengine.dataregion.compaction.selector.constant.CrossCompactionSelector;
import org.apache.iotdb.db.storageengine.dataregion.compaction.selector.constant.InnerSequenceCompactionSelector;
import org.apache.iotdb.db.storageengine.dataregion.compaction.selector.constant.InnerUnsequenceCompactionSelector;
import org.apache.iotdb.db.storageengine.dataregion.wal.WALManager;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALMode;
import org.apache.iotdb.db.storageengine.load.disk.ILoadDiskSelector;
import org.apache.iotdb.db.storageengine.rescon.disk.TierManager;
import org.apache.iotdb.db.storageengine.rescon.memory.SystemInfo;
import org.apache.iotdb.db.utils.DataNodeDateTimeUtils;
import org.apache.iotdb.db.utils.datastructure.TVListSortAlgorithm;
import org.apache.iotdb.external.api.IPropertiesLoader;
import org.apache.iotdb.metrics.config.MetricConfigDescriptor;
import org.apache.iotdb.metrics.config.ReloadLevel;
import org.apache.iotdb.metrics.metricsets.system.SystemMetrics;
import org.apache.iotdb.metrics.reporter.iotdb.IoTDBInternalMemoryReporter;
import org.apache.iotdb.metrics.reporter.iotdb.IoTDBInternalReporter;
import org.apache.iotdb.metrics.utils.InternalReporterType;
import org.apache.iotdb.metrics.utils.NodeType;
import org.apache.iotdb.rpc.DeepCopyRpcTransportFactory;
import org.apache.iotdb.rpc.ZeroCopyRpcTransportFactory;

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.fileSystem.FSType;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.FilePathUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.MalformedURLException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileStore;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;
import java.util.regex.Pattern;

import static org.apache.iotdb.commons.conf.ConfigValidation.BOOLEAN;
import static org.apache.iotdb.commons.conf.ConfigValidation.DOUBLE;
import static org.apache.iotdb.commons.conf.ConfigValidation.INT;
import static org.apache.iotdb.commons.conf.ConfigValidation.LONG;
import static org.apache.iotdb.commons.conf.ConfigValidation.STRING;
import static org.apache.iotdb.commons.conf.ConfigValidation.database;
import static org.apache.iotdb.commons.conf.ConfigValidation.databaseAlias;
import static org.apache.iotdb.commons.conf.ConfigValidation.databaseText;
import static org.apache.iotdb.commons.conf.ConfigValidation.directories;
import static org.apache.iotdb.commons.conf.ConfigValidation.directory;
import static org.apache.iotdb.commons.conf.ConfigValidation.enumType;
import static org.apache.iotdb.commons.conf.ConfigValidation.nonNegative;
import static org.apache.iotdb.commons.conf.ConfigValidation.oneOf;
import static org.apache.iotdb.commons.conf.ConfigValidation.positive;
import static org.apache.iotdb.commons.conf.ConfigValidation.range;
import static org.apache.iotdb.commons.conf.ConfigValidation.unrestricted;

public class IoTDBDescriptor {

  private static final Logger LOGGER = LoggerFactory.getLogger(IoTDBDescriptor.class);

  private static final CommonDescriptor commonDescriptor = CommonDescriptor.getInstance();
  private static final CommonConfig commonConfig = commonDescriptor.getConfig();

  private static final IoTDBConfig conf = new IoTDBConfig();
  private static final DataNodeMemoryConfig memoryConfig = new DataNodeMemoryConfig();

  private static final long MAX_THROTTLE_THRESHOLD = 600 * 1024 * 1024 * 1024L;

  private static final long MIN_THROTTLE_THRESHOLD = 50 * 1024 * 1024 * 1024L;

  private static final double MAX_DIR_USE_PROPORTION = 0.8;

  private static final double MIN_DIR_USE_PROPORTION = 0.5;

  private static final int DEFAULT_MPP_DATA_EXCHANGE_MAX_PAYLOAD_SIZE_IN_BYTES = 4 * 1024 * 1024;

  private static final int MIN_MPP_DATA_EXCHANGE_MAX_PAYLOAD_SIZE_IN_BYTES = 128 * 1024;

  private static final String[] DEFAULT_WAL_THRESHOLD_NAME = {
    "iot_consensus_throttle_threshold_in_byte", "wal_throttle_threshold_in_byte"
  };

  static {
    URL systemConfigUrl = getPropsUrl(CommonConfig.SYSTEM_CONFIG_NAME);
    URL configNodeUrl = getPropsUrl(CommonConfig.OLD_CONFIG_NODE_CONFIG_NAME);
    URL dataNodeUrl = getPropsUrl(CommonConfig.OLD_DATA_NODE_CONFIG_NAME);
    URL commonConfigUrl = getPropsUrl(CommonConfig.OLD_COMMON_CONFIG_NAME);
    try {
      ConfigurationFileUtils.checkAndMayUpdate(
          systemConfigUrl, configNodeUrl, dataNodeUrl, commonConfigUrl);
    } catch (Exception e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      LOGGER.error(DataNodeMiscMessages.FAILED_UPDATE_CONFIG_FILE, e);
    }
  }

  protected IoTDBDescriptor() {
    boolean hasLoadedProperties = loadProps();
    ServiceLoader<IPropertiesLoader> propertiesLoaderServiceLoader =
        ServiceLoader.load(IPropertiesLoader.class);
    boolean hasProperties = false;
    for (IPropertiesLoader loader : propertiesLoaderServiceLoader) {
      LOGGER.info(DataNodeMiscMessages.WILL_RELOAD_PROPERTIES, loader.getClass().getName());
      hasProperties = true;
      Properties properties = loader.loadProperties();
      TrimProperties trimProperties = new TrimProperties();
      trimProperties.putAll(properties);
      try {
        loadProperties(trimProperties);
      } catch (Exception e) {
        LOGGER.error(
            DataNodeMiscMessages
                .MISC_LOG_FAILED_TO_RELOAD_PROPERTIES_FROM_REJECT_DATANODE_STARTUP_74E66EEC,
            loader.getClass().getName(),
            e);
        System.exit(-1);
      }
      conf.setCustomizedProperties(loader.getCustomizedProperties());
      TSFileDescriptor.getInstance().overwriteConfigByCustomSettings(properties);
      TSFileDescriptor.getInstance()
          .getConfig()
          .setCustomizedProperties(loader.getCustomizedProperties());
    }
    // If no configuration source initialized the memory config, initialize it with defaults.
    if (!hasLoadedProperties && !hasProperties) {
      memoryConfig.init(new TrimProperties(), conf.getThriftMaxFrameSize(), LOGGER);
    }
  }

  public static IoTDBDescriptor getInstance() {
    return IoTDBDescriptorHolder.INSTANCE;
  }

  public IoTDBConfig getConfig() {
    return conf;
  }

  public DataNodeMemoryConfig getMemoryConfig() {
    return memoryConfig;
  }

  /**
   * get props url location
   *
   * @return url object if location exit, otherwise null.
   */
  public static URL getPropsUrl(String configFileName) {
    String urlString = commonDescriptor.getConfDir();
    if (urlString == null) {
      // If urlString wasn't provided, try to find a default config in the root of the classpath.
      URL uri = IoTDBConfig.class.getResource("/" + configFileName);
      if (uri != null) {
        return uri;
      }
      LOGGER.warn(
          DataNodeMiscMessages
              .MISC_LOG_CANNOT_FIND_IOTDB_HOME_OR_IOTDB_CONF_ENVIRONMENT_VARIABLE_BE01B2FE,
          configFileName);
      // update all data seriesPath
      conf.updatePath();
      return null;
    }
    // If a config location was provided, but it doesn't end with a properties file,
    // append the default location.
    else if (!urlString.endsWith(".properties")) {
      urlString += (File.separatorChar + configFileName);
    }

    // If the url doesn't start with "file:" or "classpath:", it's provided as a no path.
    // So we need to add it to make it a real URL.
    if (!urlString.startsWith("file:") && !urlString.startsWith("classpath:")) {
      urlString = "file:" + urlString;
    }
    try {
      return new URL(urlString);
    } catch (MalformedURLException e) {
      LOGGER.warn(DataNodeMiscMessages.GET_URL_FAILED, e);
      return null;
    }
  }

  /** load a property file and set TsfileDBConfig variables. */
  @SuppressWarnings("squid:S3776") // Suppress high Cognitive Complexity warning
  private boolean loadProps() {
    TrimProperties commonProperties = new TrimProperties(true);
    // if new properties file exist, skip old properties files
    URL url = getPropsUrl(CommonConfig.SYSTEM_CONFIG_NAME);
    if (url != null) {
      try (InputStream inputStream = url.openStream()) {
        LOGGER.info(DataNodeMiscMessages.START_READ_CONFIG_FILE, url);
        Properties properties = new Properties();
        properties.load(new InputStreamReader(inputStream, StandardCharsets.UTF_8));
        commonProperties.putAll(properties);
        loadProperties(commonProperties);
      } catch (FileNotFoundException e) {
        LOGGER.error(DataNodeMiscMessages.FAIL_FIND_CONFIG_FILE, url, e);
        System.exit(-1);
      } catch (IOException e) {
        LOGGER.error(DataNodeMiscMessages.CANNOT_LOAD_CONFIG_FILE, e);
        System.exit(-1);
      } catch (Exception e) {
        LOGGER.error(DataNodeMiscMessages.INCORRECT_FORMAT_CONFIG_FILE, e);
        System.exit(-1);
      } finally {
        // update all data seriesPath
        conf.updatePath();
        commonDescriptor.getConfig().updatePath(System.getProperty(IoTDBConstant.IOTDB_HOME, null));
        MetricConfigDescriptor.getInstance().loadProps(commonProperties, false);
        MetricConfigDescriptor.getInstance()
            .getMetricConfig()
            .updateRpcInstance(NodeType.DATANODE, SchemaConstant.SYSTEM_DATABASE);
      }
      ConfigurationFileUtils.warnUnknownConfigurationKeys(commonProperties);
      return true;
    } else {
      LOGGER.warn(
          DataNodeMiscMessages
              .MISC_LOG_COULDN_T_LOAD_THE_CONFIGURATION_FROM_ANY_OF_THE_KNOWN_SOURCES_EE3ED103,
          CommonConfig.SYSTEM_CONFIG_NAME);
      return false;
    }
  }

  public void loadProperties(TrimProperties properties) throws BadNodeUrlException, IOException {
    ConfigurationFileUtils.updateAppliedProperties(properties, false);
    conf.setClusterName(properties.getProperty(IoTDBConstant.CLUSTER_NAME, conf.getClusterName()));

    conf.setRpcAddress(properties.getProperty(IoTDBConstant.DN_RPC_ADDRESS, conf.getRpcAddress()));

    conf.setRpcThriftCompressionEnable(
        Boolean.parseBoolean(
            properties.getProperty(
                "dn_rpc_thrift_compression_enable",
                Boolean.toString(conf.isRpcThriftCompressionEnable()))));

    conf.setRpcAdvancedCompressionEnable(
        Boolean.parseBoolean(
            properties.getProperty(
                "dn_rpc_advanced_compression_enable",
                Boolean.toString(conf.isRpcAdvancedCompressionEnable()))));

    conf.setConnectionTimeoutInMS(
        Integer.parseInt(
            properties.getProperty(
                "dn_connection_timeout_ms", String.valueOf(conf.getConnectionTimeoutInMS()))));

    if (properties.getProperty("dn_max_connection_for_internal_service", null) != null) {
      conf.setMaxClientNumForEachNode(
          Integer.parseInt(properties.getProperty("dn_max_connection_for_internal_service")));
      LOGGER.warn(
          DataNodeMiscMessages
              .MISC_LOG_THE_PARAMETER_DN_MAX_CONNECTION_FOR_INTERNAL_SERVICE_IS_D2F24BEB);
    }
    conf.setMaxClientNumForEachNode(
        Integer.parseInt(
            properties.getProperty(
                "dn_max_client_count_for_each_node_in_client_manager",
                String.valueOf(conf.getMaxClientNumForEachNode()))));

    int dnMaxIdleClientNumForEachNode =
        Integer.parseInt(
            properties.getProperty(
                "dn_max_idle_client_count_for_each_node_in_client_manager",
                String.valueOf(conf.getMaxIdleClientNumForEachNode())));
    if (dnMaxIdleClientNumForEachNode >= 0) {
      conf.setMaxIdleClientNumForEachNode(dnMaxIdleClientNumForEachNode);
    }

    int dnSelectorNumOfClientManager =
        Integer.parseInt(
            properties.getProperty(
                "dn_selector_thread_nums_of_client_manager",
                String.valueOf(conf.getSelectorNumOfClientManager())));
    if (dnSelectorNumOfClientManager > 0) {
      conf.setSelectorNumOfClientManager(dnSelectorNumOfClientManager);
    }

    conf.setRpcPort(
        Integer.parseInt(
            properties.getProperty(
                IoTDBConstant.DN_RPC_PORT, Integer.toString(conf.getRpcPort()))));

    conf.setFlushProportion(
        Double.parseDouble(
            properties.getProperty(
                "flush_proportion", Double.toString(conf.getFlushProportion()))));

    conf.setWriteMemoryVariationReportProportion(
        database(
            properties,
            "write_memory_variation_report_proportion",
            conf.getWriteMemoryVariationReportProportion(),
            DOUBLE,
            range(0.0, true, 1.0, true)));

    conf.setThriftMaxFrameSize(
        Integer.parseInt(
            properties.getProperty(
                "dn_thrift_max_frame_size", String.valueOf(conf.getThriftMaxFrameSize()))));
    memoryConfig.init(properties, conf.getThriftMaxFrameSize(), LOGGER);

    String systemDir = properties.getProperty("dn_system_dir");
    if (systemDir == null) {
      systemDir = properties.getProperty("base_dir");
      if (systemDir != null) {
        systemDir = FilePathUtils.regularizePath(systemDir) + IoTDBConstant.SYSTEM_FOLDER_NAME;
      } else {
        systemDir = conf.getSystemDir();
      }
    }
    conf.setSystemDir(systemDir);

    conf.setSchemaDir(
        FilePathUtils.regularizePath(conf.getSystemDir()) + IoTDBConstant.SCHEMA_FOLDER_NAME);

    conf.setQueryDir(
        FilePathUtils.regularizePath(conf.getSystemDir() + IoTDBConstant.QUERY_FOLDER_NAME));

    String[] defaultTierDirs = new String[conf.getTierDataDirs().length];
    for (int i = 0; i < defaultTierDirs.length; ++i) {
      defaultTierDirs[i] = String.join(",", conf.getTierDataDirs()[i]);
    }
    conf.setTierDataDirs(
        parseDataDirs(
            properties.getProperty(
                "dn_data_dirs", String.join(IoTDBConstant.TIER_SEPARATOR, defaultTierDirs))));

    conf.setConsensusDir(properties.getProperty("dn_consensus_dir", conf.getConsensusDir()));

    long forceMlogPeriodInMs =
        database(
            properties,
            "sync_mlog_period_in_ms",
            conf.getSyncMlogPeriodInMs(),
            LONG,
            nonNegative());
    if (forceMlogPeriodInMs > 0) {
      conf.setSyncMlogPeriodInMs(forceMlogPeriodInMs);
    }

    String oldMultiDirStrategyClassName = conf.getMultiDirStrategyClassName();
    conf.setMultiDirStrategyClassName(
        properties.getProperty("dn_multi_dir_strategy", conf.getMultiDirStrategyClassName()));
    try {
      conf.checkMultiDirStrategyClassName();
    } catch (Exception e) {
      conf.setMultiDirStrategyClassName(
          oldMultiDirStrategyClassName == null ? null : oldMultiDirStrategyClassName.trim());
      throw e;
    }

    conf.setBatchSize(
        Integer.parseInt(
            properties.getProperty("batch_size", Integer.toString(conf.getBatchSize()))));

    conf.setTvListSortAlgorithm(
        databaseText(
            properties,
            "tvlist_sort_algorithm",
            conf.getTvListSortAlgorithm().toString(),
            enumType(TVListSortAlgorithm.class),
            unrestricted()));

    conf.setTVListSortThreshold(
        database(
            properties,
            "tvlist_sort_threshold",
            conf.getTvListSortThreshold(),
            INT,
            unrestricted()));

    conf.setCheckPeriodWhenInsertBlocked(
        database(
            properties,
            "check_period_when_insert_blocked",
            conf.getCheckPeriodWhenInsertBlocked(),
            INT,
            nonNegative()));

    conf.setMaxWaitingTimeWhenInsertBlocked(
        database(
            properties,
            "max_waiting_time_when_insert_blocked",
            conf.getMaxWaitingTimeWhenInsertBlocked(),
            INT,
            nonNegative()));

    conf.setIoTaskQueueSizeForFlushing(
        database(
            properties,
            "io_task_queue_size_for_flushing",
            conf.getIoTaskQueueSizeForFlushing(),
            INT,
            positive()));

    boolean enableWALCompression =
        databaseText(properties, "enable_wal_compression", "true", BOOLEAN, unrestricted());
    conf.setWALCompressionAlgorithm(
        enableWALCompression ? CompressionType.LZ4 : CompressionType.UNCOMPRESSED);

    conf.setCompactionScheduleIntervalInMs(
        Long.parseLong(
            properties.getProperty(
                "compaction_schedule_interval_in_ms",
                Long.toString(conf.getCompactionScheduleIntervalInMs()))));

    conf.setEnableAutoRepairCompaction(
        Boolean.parseBoolean(
            properties.getProperty(
                "enable_auto_repair_compaction",
                Boolean.toString(conf.isEnableAutoRepairCompaction()))));

    conf.setEnableCrossSpaceCompaction(
        Boolean.parseBoolean(
            properties.getProperty(
                "enable_cross_space_compaction",
                Boolean.toString(conf.isEnableCrossSpaceCompaction()))));

    conf.setEnableSeqSpaceCompaction(
        Boolean.parseBoolean(
            properties.getProperty(
                "enable_seq_space_compaction",
                Boolean.toString(conf.isEnableSeqSpaceCompaction()))));

    conf.setEnableUnseqSpaceCompaction(
        Boolean.parseBoolean(
            properties.getProperty(
                "enable_unseq_space_compaction",
                Boolean.toString(conf.isEnableUnseqSpaceCompaction()))));

    conf.setCrossCompactionSelector(
        CrossCompactionSelector.getCrossCompactionSelector(
            properties.getProperty(
                "cross_selector", conf.getCrossCompactionSelector().toString())));

    conf.setInnerSequenceCompactionSelector(
        InnerSequenceCompactionSelector.getInnerSequenceCompactionSelector(
            properties.getProperty(
                "inner_seq_selector", conf.getInnerSequenceCompactionSelector().toString())));

    conf.setInnerUnsequenceCompactionSelector(
        InnerUnsequenceCompactionSelector.getInnerUnsequenceCompactionSelector(
            properties.getProperty(
                "inner_unseq_selector", conf.getInnerUnsequenceCompactionSelector().toString())));

    conf.setInnerSeqCompactionPerformer(
        InnerSeqCompactionPerformer.getInnerSeqCompactionPerformer(
            properties.getProperty(
                "inner_seq_performer", conf.getInnerSeqCompactionPerformer().toString())));

    conf.setInnerUnseqCompactionPerformer(
        InnerUnseqCompactionPerformer.getInnerUnseqCompactionPerformer(
            properties.getProperty(
                "inner_unseq_performer", conf.getInnerUnseqCompactionPerformer().toString())));

    conf.setCrossCompactionPerformer(
        CrossCompactionPerformer.getCrossCompactionPerformer(
            properties.getProperty(
                "cross_performer", conf.getCrossCompactionPerformer().toString())));

    conf.setCompactionPriority(
        CompactionPriority.valueOf(
            properties.getProperty(
                "compaction_priority", conf.getCompactionPriority().toString())));

    int subtaskNum =
        Integer.parseInt(
            properties.getProperty(
                "sub_compaction_thread_count", Integer.toString(conf.getSubCompactionTaskNum())));

    subtaskNum = subtaskNum <= 0 ? 1 : subtaskNum;
    conf.setSubCompactionTaskNum(subtaskNum);

    int compactionScheduleThreadNum =
        Integer.parseInt(
            properties.getProperty(
                "compaction_schedule_thread_num",
                Integer.toString(conf.getCompactionScheduleThreadNum())));

    compactionScheduleThreadNum =
        compactionScheduleThreadNum <= 0 ? 1 : compactionScheduleThreadNum;
    conf.setCompactionScheduleThreadNum(compactionScheduleThreadNum);

    conf.setQueryTimeoutThreshold(
        Long.parseLong(
            properties.getProperty(
                "query_timeout_threshold", Long.toString(conf.getQueryTimeoutThreshold()))));

    conf.setCopyToAllowedExportDirs(
        Arrays.stream(
                properties
                    .getProperty(
                        "copy_to_allowed_export_dirs",
                        String.join(",", conf.getCopyToAllowedExportDirs()))
                    .trim()
                    .split(","))
            .map(String::trim)
            .filter(dir -> !dir.isEmpty())
            .toArray(String[]::new));

    conf.setReadTsFileAllowedDirs(
        Arrays.stream(
                properties
                    .getProperty(
                        "read_tsfile_allowed_dirs",
                        String.join(",", conf.getReadTsFileAllowedDirs()))
                    .trim()
                    .split(","))
            .map(String::trim)
            .filter(dir -> !dir.isEmpty())
            .toArray(String[]::new));

    conf.setSessionTimeoutThreshold(
        Integer.parseInt(
            properties.getProperty(
                "dn_session_timeout_threshold",
                Integer.toString(conf.getSessionTimeoutThreshold()))));

    conf.setFlushThreadCount(
        database(
            properties, "flush_thread_count", conf.getFlushThreadCount(), INT, unrestricted()));

    if (conf.getFlushThreadCount() <= 0) {
      conf.setFlushThreadCount(Runtime.getRuntime().availableProcessors());
    }

    // start: index parameter setting
    conf.setIndexRootFolder(properties.getProperty("index_root_dir", conf.getIndexRootFolder()));

    conf.setEnableIndex(
        Boolean.parseBoolean(
            properties.getProperty("enable_index", Boolean.toString(conf.isEnableIndex()))));

    conf.setConcurrentIndexBuildThread(
        Integer.parseInt(
            properties.getProperty(
                "concurrent_index_build_thread",
                Integer.toString(conf.getConcurrentIndexBuildThread()))));

    if (conf.getConcurrentIndexBuildThread() <= 0) {
      conf.setConcurrentIndexBuildThread(Runtime.getRuntime().availableProcessors());
    }

    conf.setDefaultIndexWindowRange(
        Integer.parseInt(
            properties.getProperty(
                "default_index_window_range",
                Integer.toString(conf.getDefaultIndexWindowRange()))));

    conf.setDegreeOfParallelism(
        Integer.parseInt(
            properties.getProperty(
                "degree_of_query_parallelism", Integer.toString(conf.getDegreeOfParallelism()))));

    if (conf.getDegreeOfParallelism() <= 0) {
      conf.setDegreeOfParallelism(Math.max(1, Runtime.getRuntime().availableProcessors() / 2));
    }

    conf.setMergeThresholdOfExplainAnalyze(
        Integer.parseInt(
            properties.getProperty(
                "merge_threshold_of_explain_analyze",
                Integer.toString(conf.getMergeThresholdOfExplainAnalyze()))));

    commonConfig.setModeMapSizeThreshold(
        Integer.parseInt(
            properties.getProperty(
                "mode_map_size_threshold",
                Integer.toString(commonConfig.getModeMapSizeThreshold()))));

    if (commonConfig.getModeMapSizeThreshold() <= 0) {
      commonConfig.setModeMapSizeThreshold(10000);
    }

    conf.setMaxAllowedConcurrentQueries(
        Integer.parseInt(
            properties.getProperty(
                "max_allowed_concurrent_queries",
                Integer.toString(conf.getMaxAllowedConcurrentQueries()))));

    if (conf.getMaxAllowedConcurrentQueries() <= 0) {
      conf.setMaxAllowedConcurrentQueries(1000);
    }

    conf.setmRemoteSchemaCacheSize(
        database(
            properties,
            "remote_schema_cache_size",
            conf.getmRemoteSchemaCacheSize(),
            INT,
            nonNegative()));

    conf.setLanguageVersion(properties.getProperty("language_version", conf.getLanguageVersion()));

    if (properties.containsKey("chunk_buffer_pool_enable")) {
      conf.setChunkBufferPoolEnable(
          Boolean.parseBoolean(properties.getProperty("chunk_buffer_pool_enable").trim()));
    }
    conf.setMergeIntervalSec(
        Long.parseLong(
            properties.getProperty(
                "merge_interval_sec", Long.toString(conf.getMergeIntervalSec()))));

    int compactionThreadCount =
        Integer.parseInt(
            properties.getProperty(
                "compaction_thread_count", Integer.toString(conf.getCompactionThreadCount())));

    conf.setCompactionThreadCount(compactionThreadCount <= 0 ? 1 : compactionThreadCount);
    int maxConcurrentAlignedSeriesInCompaction =
        Integer.parseInt(
            properties.getProperty(
                "compaction_max_aligned_series_num_in_one_batch",
                Integer.toString(conf.getCompactionMaxAlignedSeriesNumInOneBatch())));

    conf.setCompactionMaxAlignedSeriesNumInOneBatch(
        maxConcurrentAlignedSeriesInCompaction <= 0
            ? Integer.MAX_VALUE
            : maxConcurrentAlignedSeriesInCompaction);
    conf.setChunkMetadataSizeProportion(
        Double.parseDouble(
            properties.getProperty(
                "chunk_metadata_size_proportion",
                Double.toString(conf.getChunkMetadataSizeProportion()))));

    conf.setTargetCompactionFileSize(
        Long.parseLong(
            properties.getProperty(
                "target_compaction_file_size", Long.toString(conf.getTargetCompactionFileSize()))));

    conf.setInnerCompactionTotalFileSizeThresholdInByte(
        Long.parseLong(
            properties.getProperty(
                "inner_compaction_total_file_size_threshold",
                Long.toString(conf.getInnerCompactionTotalFileSizeThresholdInByte()))));

    conf.setInnerCompactionTotalFileNumThreshold(
        Integer.parseInt(
            properties.getProperty(
                "inner_compaction_total_file_num_threshold",
                Integer.toString(conf.getInnerCompactionTotalFileNumThreshold()))));

    conf.setMaxLevelGapInInnerCompaction(
        Integer.parseInt(
            properties.getProperty(
                "max_level_gap_in_inner_compaction",
                Integer.toString(conf.getMaxLevelGapInInnerCompaction()))));

    conf.setTargetChunkSize(
        database(properties, "target_chunk_size", conf.getTargetChunkSize(), LONG, nonNegative()));

    conf.setTargetChunkPointNum(
        database(
            properties,
            "target_chunk_point_num",
            conf.getTargetChunkPointNum(),
            LONG,
            nonNegative()));

    conf.setChunkPointNumLowerBoundInCompaction(
        Long.parseLong(
            properties.getProperty(
                "chunk_point_num_lower_bound_in_compaction",
                Long.toString(conf.getChunkPointNumLowerBoundInCompaction()))));

    conf.setChunkSizeLowerBoundInCompaction(
        Long.parseLong(
            properties.getProperty(
                "chunk_size_lower_bound_in_compaction",
                Long.toString(conf.getChunkSizeLowerBoundInCompaction()))));

    conf.setInnerCompactionCandidateFileNum(
        Integer.parseInt(
            properties.getProperty(
                "inner_compaction_candidate_file_num",
                Integer.toString(conf.getInnerCompactionCandidateFileNum()))));

    conf.setFileLimitPerCrossTask(
        Integer.parseInt(
            properties.getProperty(
                "max_cross_compaction_candidate_file_num",
                Integer.toString(conf.getFileLimitPerCrossTask()))));

    conf.setMaxCrossCompactionCandidateFileSize(
        Long.parseLong(
            properties.getProperty(
                "max_cross_compaction_candidate_file_size",
                Long.toString(conf.getMaxCrossCompactionCandidateFileSize()))));

    conf.setMinCrossCompactionUnseqFileLevel(
        Integer.parseInt(
            properties.getProperty(
                "min_cross_compaction_unseq_file_level",
                Integer.toString(conf.getMinCrossCompactionUnseqFileLevel()))));

    conf.setCompactionWriteThroughputMbPerSec(
        Integer.parseInt(
            properties.getProperty(
                "compaction_write_throughput_mb_per_sec",
                Integer.toString(conf.getCompactionWriteThroughputMbPerSec()))));

    conf.setCompactionReadThroughputMbPerSec(
        Integer.parseInt(
            properties.getProperty(
                "compaction_read_throughput_mb_per_sec",
                Integer.toString(conf.getCompactionReadThroughputMbPerSec()))));

    conf.setCompactionReadOperationPerSec(
        Integer.parseInt(
            properties.getProperty(
                "compaction_read_operation_per_sec",
                Integer.toString(conf.getCompactionReadOperationPerSec()))));

    conf.setEnableTsFileValidation(
        database(
            properties,
            "enable_tsfile_validation",
            conf.isEnableTsFileValidation(),
            BOOLEAN,
            unrestricted()));

    conf.setEnableTopKRuntimeFilter(
        Boolean.parseBoolean(
            properties.getProperty(
                "enable_topk_runtime_filter", String.valueOf(conf.isEnableTopKRuntimeFilter()))));

    conf.setCandidateCompactionTaskQueueSize(
        Integer.parseInt(
            properties.getProperty(
                "candidate_compaction_task_queue_size",
                Integer.toString(conf.getCandidateCompactionTaskQueueSize()))));

    conf.setInnerCompactionTaskSelectionDiskRedundancy(
        Double.parseDouble(
            properties.getProperty(
                "inner_compaction_task_selection_disk_redundancy",
                Double.toString(conf.getInnerCompactionTaskSelectionDiskRedundancy()))));

    conf.setInnerCompactionTaskSelectionModsFileThreshold(
        Long.parseLong(
            properties.getProperty(
                "inner_compaction_task_selection_mods_file_threshold",
                Long.toString(conf.getInnerCompactionTaskSelectionModsFileThreshold()))));

    conf.setMaxExpiredTime(
        Long.parseLong(
            properties.getProperty("max_expired_time", Long.toString(conf.getMaxExpiredTime()))));

    conf.setExpiredDataRatio(
        Float.parseFloat(
            properties.getProperty(
                "expired_data_ratio", Float.toString(conf.getExpiredDataRatio()))));

    conf.setEnablePartialInsert(
        database(
            properties,
            "enable_partial_insert",
            conf.isEnablePartialInsert(),
            BOOLEAN,
            unrestricted()));

    conf.setEnable13DataInsertAdapt(
        Boolean.parseBoolean(
            properties.getProperty(
                "0.13_data_insert_adapt", String.valueOf(conf.isEnable13DataInsertAdapt()))));

    int maxConcurrentClientNum =
        Integer.parseInt(
            properties.getProperty(
                "dn_rpc_max_concurrent_client_num",
                Integer.toString(conf.getRpcMaxConcurrentClientNum())));
    if (maxConcurrentClientNum <= 0) {
      maxConcurrentClientNum = 1000;
    }

    conf.setRpcMaxConcurrentClientNum(maxConcurrentClientNum);

    boolean startUp = true;
    loadAutoCreateSchemaProps(properties, startUp);

    conf.setTsFileStorageFs(
        properties.getProperty("tsfile_storage_fs", conf.getTsFileStorageFs().toString()));
    conf.setEnableHDFS(
        Boolean.parseBoolean(
            properties.getProperty("enable_hdfs", String.valueOf(conf.isEnableHDFS()))));
    conf.setCoreSitePath(properties.getProperty("core_site_path", conf.getCoreSitePath()));
    conf.setHdfsSitePath(properties.getProperty("hdfs_site_path", conf.getHdfsSitePath()));
    conf.setHdfsIp(
        Optional.ofNullable(properties.getProperty("hdfs_ip", conf.getRawHDFSIp()))
            .map(value -> value.split(","))
            .orElse(new String[0]));
    conf.setHdfsPort(properties.getProperty("hdfs_port", conf.getHdfsPort()));
    conf.setDfsNameServices(properties.getProperty("dfs_nameservices", conf.getDfsNameServices()));
    conf.setDfsHaNamenodes(
        Optional.ofNullable(properties.getProperty("dfs_ha_namenodes", conf.getRawDfsHaNamenodes()))
            .map(value -> value.split(","))
            .orElse(new String[0]));
    conf.setDfsHaAutomaticFailoverEnabled(
        Boolean.parseBoolean(
            properties.getProperty(
                "dfs_ha_automatic_failover_enabled",
                String.valueOf(conf.isDfsHaAutomaticFailoverEnabled()))));
    conf.setDfsClientFailoverProxyProvider(
        properties.getProperty(
            "dfs_client_failover_proxy_provider", conf.getDfsClientFailoverProxyProvider()));
    conf.setUseKerberos(
        Boolean.parseBoolean(
            properties.getProperty("hdfs_use_kerberos", String.valueOf(conf.isUseKerberos()))));
    conf.setKerberosKeytabFilePath(
        properties.getProperty("kerberos_keytab_file_path", conf.getKerberosKeytabFilePath()));
    conf.setKerberosPrincipal(
        properties.getProperty("kerberos_principal", conf.getKerberosPrincipal()));

    // The default fill interval in LinearFill and PreviousFill
    conf.setDefaultFillInterval(
        Integer.parseInt(
            properties.getProperty(
                "default_fill_interval", String.valueOf(conf.getDefaultFillInterval()))));

    conf.setTagAttributeFlushInterval(
        database(
            properties,
            "tag_attribute_flush_interval",
            conf.getTagAttributeFlushInterval(),
            INT,
            nonNegative()));

    conf.setPrimitiveArraySize(
        (database(
            properties, "primitive_array_size", conf.getPrimitiveArraySize(), INT, nonNegative())));

    conf.setThriftDefaultBufferSize(
        Integer.parseInt(
            properties.getProperty(
                "dn_thrift_init_buffer_size", String.valueOf(conf.getThriftDefaultBufferSize()))));

    conf.setSlowQueryThreshold(
        Long.parseLong(
            properties.getProperty(
                "slow_query_threshold", String.valueOf(conf.getSlowQueryThreshold()))));

    conf.setQueryCostStatWindow(
        Integer.parseInt(
            properties.getProperty(
                "query_cost_stat_window", String.valueOf(conf.getQueryCostStatWindow()))));

    conf.setDataRegionNum(
        Integer.parseInt(
            properties.getProperty("data_region_num", String.valueOf(conf.getDataRegionNum()))));

    conf.setRecoveryLogIntervalInMs(
        Long.parseLong(
            properties.getProperty(
                "recovery_log_interval_in_ms", String.valueOf(conf.getRecoveryLogIntervalInMs()))));

    conf.setEnableSeparateData(
        Boolean.parseBoolean(
            properties.getProperty(
                "enable_separate_data", Boolean.toString(conf.isEnableSeparateData()))));

    conf.setWindowEvaluationThreadCount(
        Integer.parseInt(
            properties.getProperty(
                "window_evaluation_thread_count",
                Integer.toString(conf.getWindowEvaluationThreadCount()))));
    if (conf.getWindowEvaluationThreadCount() <= 0) {
      conf.setWindowEvaluationThreadCount(Runtime.getRuntime().availableProcessors());
    }

    conf.setMaxPendingWindowEvaluationTasks(
        Integer.parseInt(
            properties.getProperty(
                "max_pending_window_evaluation_tasks",
                Integer.toString(conf.getMaxPendingWindowEvaluationTasks()))));
    if (conf.getMaxPendingWindowEvaluationTasks() <= 0) {
      conf.setMaxPendingWindowEvaluationTasks(64);
    }

    conf.setCachedMNodeSizeInPBTreeMode(
        Integer.parseInt(
            properties.getProperty(
                "cached_mnode_size_in_pbtree_mode",
                String.valueOf(conf.getCachedMNodeSizeInPBTreeMode()))));

    conf.setMinimumSegmentInPBTree(
        Short.parseShort(
            properties.getProperty(
                "minimum_pbtree_segment_in_bytes",
                String.valueOf(conf.getMinimumSegmentInPBTree()))));

    conf.setPageCacheSizeInPBTree(
        Integer.parseInt(
            properties.getProperty(
                "page_cache_in_pbtree", String.valueOf(conf.getPageCacheSizeInPBTree()))));

    conf.setPBTreeLogSize(
        Integer.parseInt(
            properties.getProperty("pbtree_log_size", String.valueOf(conf.getPBTreeLogSize()))));

    conf.setMaxMeasurementNumOfInternalRequest(
        database(
            properties,
            "max_measurement_num_of_internal_request",
            conf.getMaxMeasurementNumOfInternalRequest(),
            INT,
            nonNegative()));

    // mqtt
    loadMqttProps(properties);

    conf.setIntoOperationBufferSizeInByte(
        Long.parseLong(
            properties.getProperty(
                "into_operation_buffer_size_in_byte",
                String.valueOf(conf.getIntoOperationBufferSizeInByte()))));
    conf.setSelectIntoInsertTabletPlanRowLimit(
        Integer.parseInt(
            properties.getProperty(
                "select_into_insert_tablet_plan_row_limit",
                String.valueOf(conf.getSelectIntoInsertTabletPlanRowLimit()))));
    conf.setIntoOperationExecutionThreadCount(
        Integer.parseInt(
            properties.getProperty(
                "into_operation_execution_thread_count",
                String.valueOf(conf.getIntoOperationExecutionThreadCount()))));
    if (conf.getIntoOperationExecutionThreadCount() <= 0) {
      conf.setIntoOperationExecutionThreadCount(2);
    }

    conf.setExtPipeDir(
        database(properties, "ext_pipe_dir", conf.getExtPipeDir(), STRING, directory(true)).trim());

    conf.setPipeTaskThreadCount(
        databaseText(
            properties,
            "pipe_task_thread_count",
            Integer.toString(conf.getPipeTaskThreadCount()).trim(),
            INT,
            nonNegative()));

    // At the same time, set TSFileConfig
    List<FSType> fsTypes = new ArrayList<>();
    fsTypes.add(FSType.LOCAL);
    if (Boolean.parseBoolean(
        properties.getProperty("enable_hdfs", String.valueOf(conf.isEnableHDFS())))) {
      fsTypes.add(FSType.HDFS);
    }
    TSFileDescriptor.getInstance().getConfig().setTSFileStorageFs(fsTypes.toArray(new FSType[0]));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setCoreSitePath(properties.getProperty("core_site_path", conf.getCoreSitePath()));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setHdfsSitePath(properties.getProperty("hdfs_site_path", conf.getHdfsSitePath()));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setHdfsIp(
            Optional.ofNullable(properties.getProperty("hdfs_ip", conf.getRawHDFSIp()))
                .map(value -> value.split(","))
                .orElse(new String[0]));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setHdfsPort(properties.getProperty("hdfs_port", conf.getHdfsPort()));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setDfsNameServices(properties.getProperty("dfs_nameservices", conf.getDfsNameServices()));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setDfsHaNamenodes(
            Optional.ofNullable(
                    properties.getProperty("dfs_ha_namenodes", conf.getRawDfsHaNamenodes()))
                .map(value -> value.split(","))
                .orElse(new String[0]));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setDfsHaAutomaticFailoverEnabled(
            Boolean.parseBoolean(
                properties.getProperty(
                    "dfs_ha_automatic_failover_enabled",
                    String.valueOf(conf.isDfsHaAutomaticFailoverEnabled()))));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setDfsClientFailoverProxyProvider(
            properties.getProperty(
                "dfs_client_failover_proxy_provider", conf.getDfsClientFailoverProxyProvider()));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setPatternMatchingThreshold(
            Integer.parseInt(
                properties.getProperty(
                    "pattern_matching_threshold",
                    String.valueOf(conf.getPatternMatchingThreshold()))));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setUseKerberos(
            Boolean.parseBoolean(
                properties.getProperty("hdfs_use_kerberos", String.valueOf(conf.isUseKerberos()))));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setKerberosKeytabFilePath(
            properties.getProperty("kerberos_keytab_file_path", conf.getKerberosKeytabFilePath()));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setKerberosPrincipal(
            properties.getProperty("kerberos_principal", conf.getKerberosPrincipal()));
    TSFileDescriptor.getInstance().getConfig().setBatchSize(conf.getBatchSize());

    conf.setCoordinatorReadExecutorSize(
        Integer.parseInt(
            properties.getProperty(
                "coordinator_read_executor_size",
                Integer.toString(conf.getCoordinatorReadExecutorSize()))));
    conf.setCoordinatorScheduledExecutorSize(
        Integer.parseInt(
            properties.getProperty(
                "coordinator_scheduled_executor_size",
                Integer.toString(conf.getCoordinatorScheduledExecutorSize()))));
    conf.setFragmentInstanceNotificationThreadCount(
        Integer.parseInt(
            properties.getProperty(
                "fragment_instance_notification_thread_count",
                Integer.toString(conf.getFragmentInstanceNotificationThreadCount()))));
    conf.setDriverTaskSchedulerNotificationThreadCount(
        Integer.parseInt(
            properties.getProperty(
                "driver_task_scheduler_notification_thread_count",
                Integer.toString(conf.getDriverTaskSchedulerNotificationThreadCount()))));
    conf.setFragmentInstanceDispatchThreadCount(
        Integer.parseInt(
            properties.getProperty(
                "fragment_instance_dispatch_thread_count",
                Integer.toString(conf.getFragmentInstanceDispatchThreadCount()))));
    conf.setDataNodeTableSchemaCacheSize(
        database(
            properties,
            "data_node_table_schema_cache_max_size_in_bytes",
            conf.getDataNodeTableSchemaCacheSize(),
            LONG,
            nonNegative()));

    conf.setDeviceSchemaRequestCacheMaxSize(
        database(
            properties,
            "device_schema_request_cache_max_size",
            conf.getDeviceSchemaRequestCacheMaxSize(),
            INT,
            nonNegative()));

    conf.setDeviceSchemaRequestCacheWaitTimeMs(
        database(
            properties,
            "device_schema_request_cache_wait_time_ms",
            conf.getDeviceSchemaRequestCacheWaitTimeMs(),
            INT,
            nonNegative()));

    conf.setCheckDnLeaseStatusIntervalMs(
        Long.parseLong(
            properties.getProperty(
                "check_dn_lease_status_interval_ms",
                String.valueOf(conf.getCheckDnLeaseStatusIntervalMs()))));

    // Commons
    commonDescriptor.loadCommonProps(properties);
    commonDescriptor.initCommonConfigDir(conf.getSystemDir());

    loadWALProps(properties);

    // Timed flush memtable
    loadTimedService(properties);

    // TVList block container pre-allocation
    loadTVListProps(properties);

    // Set tsfile-format config
    loadTsFileProps(properties);

    // Make RPCTransportFactory taking effect.
    ZeroCopyRpcTransportFactory.reInit();
    DeepCopyRpcTransportFactory.reInit();

    // UDF
    loadUDFProps(properties);

    // Thrift ssl
    commonDescriptor.initThriftSSL(properties);

    // Trigger
    loadTriggerProps(properties);

    // CQ
    loadCQProps(properties);

    // Load TsFile
    loadLoadTsFileProps(properties);

    // Pipe
    loadPipeProps(properties);

    // Cluster
    loadClusterProps(properties);

    // Shuffle
    loadShuffleProps(properties);

    // Author cache
    loadAuthorCache(properties);

    conf.setQuotaEnable(
        Boolean.parseBoolean(
            properties.getProperty("quota_enable", String.valueOf(conf.isQuotaEnable()))));

    // The buffer for sort operator to calculate
    loadFixedSizeLimitForQuery(
        properties,
        "sort_buffer_size_in_bytes",
        (v) -> {
          commonDescriptor.getConfig().setSortBufferSize(v);
        });

    // The buffer for cte materialization.
    long cteBufferSizeInBytes =
        Long.parseLong(
            properties.getProperty(
                "cte_buffer_size_in_bytes", Long.toString(commonConfig.getCteBufferSize())));
    if (cteBufferSizeInBytes > 0) {
      commonConfig.setCteBufferSize(cteBufferSizeInBytes);
    }

    // max number of rows for cte materialization
    int maxRowsInCteBuffer =
        Integer.parseInt(
            properties.getProperty(
                "max_rows_in_cte_buffer", Integer.toString(commonConfig.getMaxRowsInCteBuffer())));
    if (maxRowsInCteBuffer > 0) {
      commonConfig.setMaxRowsInCteBuffer(maxRowsInCteBuffer);
    }

    loadPivotConfiguration(properties);

    loadFixedSizeLimitForQuery(
        properties, "mods_cache_size_limit_per_fi_in_bytes", conf::setModsCacheSizeLimitPerFI);

    // tmp filePath for sort operator
    conf.setSortTmpDir(properties.getProperty("sort_tmp_dir", conf.getSortTmpDir()));

    conf.setRateLimiterType(properties.getProperty("rate_limiter_type", conf.getRateLimiterType()));

    conf.setDataNodeSchemaCacheEvictionPolicy(
        database(
            properties,
            "datanode_schema_cache_eviction_policy",
            conf.getDataNodeSchemaCacheEvictionPolicy(),
            STRING,
            oneOf(false, "FIFO", "LRU")));

    conf.setCacheEvictionMemoryComputationThreshold(
        Integer.parseInt(
            properties.getProperty(
                "cache_eviction_memory_computation_threshold",
                String.valueOf(conf.getCacheEvictionMemoryComputationThreshold()))));

    conf.setDataNodeTableCacheSemaphorePermitNum(
        Integer.parseInt(
            properties.getProperty(
                "datanode_table_cache_semaphore_permit_num",
                String.valueOf(conf.getDataNodeTableCacheSemaphorePermitNum()))));

    conf.setGeneralRegionAttributeSecurityServiceIntervalSeconds(
        Long.parseLong(
            properties.getProperty(
                "general_region_attribute_security_service_interval_seconds",
                String.valueOf(conf.getGeneralRegionAttributeSecurityServiceIntervalSeconds()))));

    conf.setGeneralRegionAttributeSecurityServiceTimeoutSeconds(
        Long.parseLong(
            properties.getProperty(
                "general_region_attribute_security_service_timeout_seconds",
                String.valueOf(conf.getGeneralRegionAttributeSecurityServiceTimeoutSeconds()))));

    conf.setGeneralRegionAttributeSecurityServiceFailureDurationSecondsToFetch(
        Long.parseLong(
            properties.getProperty(
                "general_region_attribute_security_service_failure_duration_seconds_to_fetch",
                String.valueOf(
                    conf
                        .getGeneralRegionAttributeSecurityServiceFailureDurationSecondsToFetch()))));

    conf.setGeneralRegionAttributeSecurityServiceFailureTimesToFetch(
        Integer.parseInt(
            properties.getProperty(
                "general_region_attribute_security_service_failure_times_to_fetch",
                String.valueOf(
                    conf.getGeneralRegionAttributeSecurityServiceFailureTimesToFetch()))));

    conf.setDetailContainerMinDegradeMemoryInBytes(
        Long.parseLong(
            properties.getProperty(
                "detail_container_min_degrade_memory_in_bytes",
                String.valueOf(conf.getDetailContainerMinDegradeMemoryInBytes()))));
    conf.setSchemaThreadCount(
        database(
            properties, "schema_thread_count", conf.getSchemaThreadCount(), INT, nonNegative()));

    // Sending policy is a startup setting. Decoding is always available for in-flight requests.
    String compression = properties.getProperty("data_region_iot_log_compression", "NONE").trim();
    try {
      String normalizedCompression = compression.toUpperCase(Locale.ROOT);
      switch (normalizedCompression) {
        case "NONE":
          conf.setIotLogCompressionType(CompressionType.UNCOMPRESSED);
          break;
        case "LZ4":
        case "SNAPPY":
        case "ZSTD":
          conf.setIotLogCompressionType(CompressionType.valueOf(normalizedCompression));
          break;
        default:
          throw new IllegalArgumentException();
      }
    } catch (IllegalArgumentException e) {
      throw new IOException(
          String.format(
              DataNodeMiscMessages
                  .EXCEPTION_INVALID_IOTCONSENSUS_LOG_COMPRESSION_CODEC_ARG_2B9C27F7,
              compression),
          e);
    }
    loadIoTConsensusProps(properties);
    loadIoTConsensusV2Props(properties);

    // update query_sample_throughput_bytes_per_sec
    loadQuerySampleThroughput(properties);
    // update trusted_uri_pattern
    loadTrustedUriPattern(properties);

    int partitionTableRecoverWorkerNum =
        Integer.parseInt(
            properties.getProperty(
                "partition_table_recover_worker_num",
                String.valueOf(conf.getPartitionTableRecoverWorkerNum())));
    if (partitionTableRecoverWorkerNum <= 0) {
      LOGGER.warn(
          DataNodeMiscMessages
              .MISC_LOG_PARTITION_TABLE_RECOVER_WORKER_NUM_SHOULD_BE_GREATER_THAN_74A2512B,
          partitionTableRecoverWorkerNum,
          conf.getPartitionTableRecoverWorkerNum());
      partitionTableRecoverWorkerNum = conf.getPartitionTableRecoverWorkerNum();
    }
    conf.setPartitionTableRecoverWorkerNum(partitionTableRecoverWorkerNum);
    int partitionTableRecoverMaxReadMBsPerSecond =
        Integer.parseInt(
            properties.getProperty(
                "partition_table_recover_max_read_mb_per_sec",
                String.valueOf(conf.getPartitionTableRecoverMaxReadMBsPerSecond())));
    if (partitionTableRecoverMaxReadMBsPerSecond <= 0) {
      LOGGER.warn(
          DataNodeMiscMessages.MISC_LOG_PARTITION_TABLE_RECOVER_MAX_READ_MB_PER_SEC_SHOULD_42BCDFBC,
          partitionTableRecoverMaxReadMBsPerSecond,
          conf.getPartitionTableRecoverMaxReadMBsPerSecond());
      partitionTableRecoverMaxReadMBsPerSecond = conf.getPartitionTableRecoverMaxReadMBsPerSecond();
    }
    conf.setPartitionTableRecoverMaxReadMBsPerSecond(partitionTableRecoverMaxReadMBsPerSecond);

    conf.setIncludeNullValueInWriteThroughputMetric(
        Boolean.parseBoolean(
            properties.getProperty(
                "include_null_value_in_write_throughput_metric",
                String.valueOf(conf.isIncludeNullValueInWriteThroughputMetric()))));

    conf.setEnableDelayAnalyzer(
        Boolean.parseBoolean(
            properties.getProperty(
                "enable_delay_analyzer",
                ConfigurationFileUtils.getConfigurationDefaultValue("enable_delay_analyzer"))));

    int delayAnalyzerWindowSize =
        Integer.parseInt(
            properties.getProperty(
                "delay_analyzer_window_size",
                ConfigurationFileUtils.getConfigurationDefaultValue("delay_analyzer_window_size")));
    if (delayAnalyzerWindowSize > 0) {
      LOGGER.info(DataNodeMiscMessages.SET_DELAY_ANALYZER_WINDOW_SIZE, delayAnalyzerWindowSize);
      conf.setDelayAnalyzerWindowSize(delayAnalyzerWindowSize);
    }

    int delayAnalyzerMinWindowSize =
        Integer.parseInt(
            properties.getProperty(
                "delay_analyzer_min_window_size",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "delay_analyzer_min_window_size")));
    if (delayAnalyzerMinWindowSize > 0) {
      conf.setDelayAnalyzerMinWindowSize(delayAnalyzerMinWindowSize);
    }

    int delayAnalyzerMaxWindowSize =
        Integer.parseInt(
            properties.getProperty(
                "delay_analyzer_max_window_size",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "delay_analyzer_max_window_size")));
    if (delayAnalyzerMaxWindowSize > 0) {
      conf.setDelayAnalyzerMaxWindowSize(delayAnalyzerMaxWindowSize);
    }

    double delayAnalyzerConfidenceLevel =
        Double.parseDouble(
            properties.getProperty(
                "delay_analyzer_confidence_level",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "delay_analyzer_confidence_level")));
    if (delayAnalyzerConfidenceLevel > 0 && delayAnalyzerConfidenceLevel <= 1) {
      conf.setDelayAnalyzerConfidenceLevel(delayAnalyzerConfidenceLevel);
    }

    // max sub-task num for information table scan
    int maxSubTaskNumForInformationTableScan =
        Integer.parseInt(
            properties.getProperty(
                "max_sub_task_num_for_information_table_scan",
                Integer.toString(conf.getMaxSubTaskNumForInformationTableScan())));
    if (maxSubTaskNumForInformationTableScan > 0) {
      conf.setMaxSubTaskNumForInformationTableScan(maxSubTaskNumForInformationTableScan);
    }

    overlayEffectiveConfigurationValues();
  }

  private void loadFixedSizeLimitForQuery(
      TrimProperties properties, String name, LongConsumer setFunction) {
    long defaultValue =
        Math.min(
            32 * 1024 * 1024L,
            memoryConfig.getOperatorsMemoryManager().getTotalMemorySizeInBytes()
                / memoryConfig.getQueryThreadCount()
                / 2);
    long size = Long.parseLong(properties.getProperty(name, Long.toString(defaultValue)));
    if (size <= 0) {
      size = defaultValue;
    }
    setFunction.accept(size);
  }

  private void reloadConsensusProps(TrimProperties properties) throws IOException {
    loadIoTConsensusProps(properties);
    loadIoTConsensusV2Props(properties);
    DataRegionConsensusImpl.reloadConsensusConfig();
  }

  private void loadIoTConsensusProps(TrimProperties properties) throws IOException {
    conf.setMaxLogEntriesNumPerBatch(
        Integer.parseInt(
            properties.getProperty(
                "data_region_iot_max_log_entries_num_per_batch",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "data_region_iot_max_log_entries_num_per_batch"))));
    conf.setMaxSizePerBatch(
        Integer.parseInt(
            properties.getProperty(
                "data_region_iot_max_size_per_batch",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "data_region_iot_max_size_per_batch"))));
    conf.setMaxPendingBatchesNum(
        Integer.parseInt(
            properties.getProperty(
                "data_region_iot_max_pending_batches_num",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "data_region_iot_max_pending_batches_num"))));
    conf.setMaxMemoryRatioForQueue(
        Double.parseDouble(
            properties.getProperty(
                "data_region_iot_max_memory_ratio_for_queue",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "data_region_iot_max_memory_ratio_for_queue"))));
    conf.setRegionMigrationSpeedLimitBytesPerSecond(
        Long.parseLong(
            properties.getProperty(
                "region_migration_speed_limit_bytes_per_second",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "region_migration_speed_limit_bytes_per_second"))));
    RegionMigrationRateLimiter.getInstance()
        .init(conf.getRegionMigrationSpeedLimitBytesPerSecond());
    conf.setRegionMigrationFileRemoveSpeedLimitBytesPerSecond(
        Long.parseLong(
            properties.getProperty(
                "region_migration_file_remove_speed_limit_bytes_per_second",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "region_migration_file_remove_speed_limit_bytes_per_second"))));
    RegionMigrationFileRemoveRateLimiter.getInstance()
        .init(conf.getRegionMigrationFileRemoveSpeedLimitBytesPerSecond());
    conf.setDataRegionIotSnapshotTransmissionProgressLogIntervalMs(
        Long.parseLong(
            properties.getProperty(
                "data_region_iot_snapshot_transmission_progress_log_interval_ms",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "data_region_iot_snapshot_transmission_progress_log_interval_ms"))));
    conf.setKeepSameDiskWhenLoadingSnapshot(
        Boolean.parseBoolean(
            properties.getProperty(
                "keep_same_disk_when_loading_snapshot",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "keep_same_disk_when_loading_snapshot"))));
  }

  private void loadIoTConsensusV2Props(TrimProperties properties) throws IOException {
    conf.setIotConsensusV2PipelineSize(
        Integer.parseInt(
            properties.getProperty(
                "iot_consensus_v2_pipeline_size",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "iot_consensus_v2_pipeline_size"))));
    if (conf.getIotConsensusV2PipelineSize() <= 0) {
      conf.setIotConsensusV2PipelineSize(5);
    }
    conf.setIotConsensusV2Mode(
        properties.getProperty(
            "iot_consensus_v2_mode", IoTConsensusV2Config.ReplicateMode.BATCH.getValue()));
    int deletionAheadLogBufferQueueCapacity =
        database(
            properties,
            "deletion_ahead_log_buffer_queue_capacity",
            conf.getDeletionAheadLogBufferQueueCapacity(),
            INT,
            positive());
    if (deletionAheadLogBufferQueueCapacity > 0) {
      conf.setDeletionAheadLogBufferQueueCapacity(deletionAheadLogBufferQueueCapacity);
    }
    conf.setTsFileWriterCheckInterval(
        Integer.parseInt(
            properties.getProperty(
                "zombie_tsfile_writer_check_interval",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "zombie_tsfile_writer_check_interval"))));
    if (conf.getTsFileWriterCheckInterval() <= 0) {
      conf.setTsFileWriterCheckInterval(TimeUnit.MINUTES.toMillis(5));
    }
    conf.setTsFileWriterZombieThreshold(
        Integer.parseInt(
            properties.getProperty(
                "zombie_tsfile_writer_threshold",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "zombie_tsfile_writer_threshold"))));
    if (conf.getTsFileWriterZombieThreshold() <= 0) {
      conf.setTsFileWriterZombieThreshold(TimeUnit.MINUTES.toMillis(10));
    }
  }

  private void loadAuthorCache(TrimProperties properties) {
    conf.setAuthorCacheSize(
        Integer.parseInt(
            properties.getProperty(
                "author_cache_size", String.valueOf(conf.getAuthorCacheSize()))));
    conf.setAuthorCacheExpireTime(
        Integer.parseInt(
            properties.getProperty(
                "author_cache_expire_time", String.valueOf(conf.getAuthorCacheExpireTime()))));
  }

  private void loadWALProps(TrimProperties properties) throws IOException {
    conf.setWalMode(
        databaseText(
            properties,
            "wal_mode",
            conf.getWalMode().toString(),
            enumType(WALMode.class),
            unrestricted()));

    conf.setMaxWalNodesNum(
        databaseText(
            properties,
            "max_wal_nodes_num",
            ConfigurationFileUtils.getConfigurationDefaultValue("max_wal_nodes_num"),
            INT,
            nonNegative()));

    conf.setWalBufferSize(
        databaseText(
            properties,
            "wal_buffer_size_in_byte",
            ConfigurationFileUtils.getConfigurationDefaultValue("wal_buffer_size_in_byte"),
            INT,
            positive()));

    conf.setWalEntrySizeLimitInByte(
        databaseText(properties, "wal_entry_size_limit_in_byte", "-1", INT, unrestricted()));

    boolean WALInsertNodeCacheShrinkClearEnabled =
        database(
            properties,
            "wal_cache_shrink_clear_enabled",
            conf.getWALCacheShrinkClearEnabled(),
            BOOLEAN,
            unrestricted());
    if (conf.getWALCacheShrinkClearEnabled() != WALInsertNodeCacheShrinkClearEnabled) {
      conf.setWALCacheShrinkClearEnabled(WALInsertNodeCacheShrinkClearEnabled);
    }

    conf.setWalFileListCacheEnabled(
        database(
            properties,
            "wal_file_list_cache_enabled",
            conf.isWalFileListCacheEnabled(),
            BOOLEAN,
            unrestricted()));

    loadWALHotModifiedProps(properties);
  }

  private void loadCompactionHotModifiedProps(TrimProperties properties)
      throws InterruptedException, IOException {
    boolean compactionTaskConfigHotModified = loadCompactionTaskHotModifiedProps(properties);
    if (compactionTaskConfigHotModified) {
      CompactionTaskManager.getInstance().incrCompactionConfigVersion();
    }
    // hot load compaction schedule task manager configurations
    int compactionScheduleThreadNum =
        Integer.parseInt(
            properties.getProperty(
                "compaction_schedule_thread_num",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "compaction_schedule_thread_num")));
    compactionScheduleThreadNum =
        compactionScheduleThreadNum <= 0 ? 1 : compactionScheduleThreadNum;
    conf.setCompactionScheduleThreadNum(compactionScheduleThreadNum);

    CompactionScheduleTaskManager.getInstance().checkAndMayApplyConfigurationChange();
    // hot load compaction task manager configurations
    boolean restartCompactionTaskManager = loadCompactionIsEnabledHotModifiedProps(properties);
    restartCompactionTaskManager |= loadCompactionThreadCountHotModifiedProps(properties);
    restartCompactionTaskManager |= loadCompactionSubTaskCountHotModifiedProps(properties);
    if (restartCompactionTaskManager) {
      CompactionTaskManager.getInstance().restart();
    }

    // hot load compaction rate limit configurations
    CompactionTaskManager.getInstance()
        .setCompactionReadOperationRate(conf.getCompactionReadOperationPerSec());
    CompactionTaskManager.getInstance()
        .setCompactionReadThroughputRate(conf.getCompactionReadThroughputMbPerSec());
    CompactionTaskManager.getInstance()
        .setWriteMergeRate(conf.getCompactionWriteThroughputMbPerSec());

    conf.setEnableAutoRepairCompaction(
        Boolean.parseBoolean(
            properties.getProperty(
                "enable_auto_repair_compaction",
                Boolean.toString(conf.isEnableAutoRepairCompaction()))));
  }

  private boolean loadCompactionTaskHotModifiedProps(TrimProperties properties) throws IOException {
    boolean configModified = false;
    // update merge_write_throughput_mb_per_sec
    int compactionWriteThroughput = conf.getCompactionWriteThroughputMbPerSec();
    conf.setCompactionWriteThroughputMbPerSec(
        Integer.parseInt(
            properties.getProperty(
                "compaction_write_throughput_mb_per_sec",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "compaction_write_throughput_mb_per_sec"))));
    configModified |= compactionWriteThroughput != conf.getCompactionWriteThroughputMbPerSec();

    // update compaction_read_operation_per_sec
    int compactionReadOperation = conf.getCompactionReadOperationPerSec();
    conf.setCompactionReadOperationPerSec(
        Integer.parseInt(
            properties.getProperty(
                "compaction_read_operation_per_sec",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "compaction_read_operation_per_sec"))));
    configModified |= compactionReadOperation != conf.getCompactionReadOperationPerSec();

    // update compaction_read_throughput_mb_per_sec
    int compactionReadThroughput = conf.getCompactionReadThroughputMbPerSec();
    conf.setCompactionReadThroughputMbPerSec(
        Integer.parseInt(
            properties.getProperty(
                "compaction_read_throughput_mb_per_sec",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "compaction_read_throughput_mb_per_sec"))));
    configModified |= compactionReadThroughput != conf.getCompactionReadThroughputMbPerSec();

    // update inner_compaction_candidate_file_num
    int maxInnerCompactionCandidateFileNum = conf.getInnerCompactionCandidateFileNum();
    conf.setInnerCompactionCandidateFileNum(
        Integer.parseInt(
            properties.getProperty(
                "inner_compaction_candidate_file_num",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "inner_compaction_candidate_file_num"))));
    configModified |=
        maxInnerCompactionCandidateFileNum != conf.getInnerCompactionCandidateFileNum();

    // update target_compaction_file_size
    long targetCompactionFilesize = conf.getTargetCompactionFileSize();
    conf.setTargetCompactionFileSize(
        Long.parseLong(
            properties.getProperty(
                "target_compaction_file_size",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "target_compaction_file_size"))));
    configModified |= targetCompactionFilesize != conf.getTargetCompactionFileSize();

    // update max_cross_compaction_candidate_file_num
    int maxCrossCompactionCandidateFileNum = conf.getFileLimitPerCrossTask();
    conf.setFileLimitPerCrossTask(
        Integer.parseInt(
            properties.getProperty(
                "max_cross_compaction_candidate_file_num",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "max_cross_compaction_candidate_file_num"))));
    configModified |= maxCrossCompactionCandidateFileNum != conf.getFileLimitPerCrossTask();

    // update max_cross_compaction_candidate_file_size
    long maxCrossCompactionCandidateFileSize = conf.getMaxCrossCompactionCandidateFileSize();
    conf.setMaxCrossCompactionCandidateFileSize(
        Long.parseLong(
            properties.getProperty(
                "max_cross_compaction_candidate_file_size",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "max_cross_compaction_candidate_file_size"))));
    configModified |=
        maxCrossCompactionCandidateFileSize != conf.getMaxCrossCompactionCandidateFileSize();

    // update min_cross_compaction_unseq_file_level
    int minCrossCompactionCandidateFileNum = conf.getMinCrossCompactionUnseqFileLevel();
    conf.setMinCrossCompactionUnseqFileLevel(
        Integer.parseInt(
            properties.getProperty(
                "min_cross_compaction_unseq_file_level",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "min_cross_compaction_unseq_file_level"))));
    configModified |=
        minCrossCompactionCandidateFileNum != conf.getMinCrossCompactionUnseqFileLevel();

    // update inner_compaction_task_selection_disk_redundancy
    double innerCompactionTaskSelectionDiskRedundancy =
        conf.getInnerCompactionTaskSelectionDiskRedundancy();
    conf.setInnerCompactionTaskSelectionDiskRedundancy(
        Double.parseDouble(
            properties.getProperty(
                "inner_compaction_task_selection_disk_redundancy",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "inner_compaction_task_selection_disk_redundancy"))));
    configModified |=
        (Math.abs(
                innerCompactionTaskSelectionDiskRedundancy
                    - conf.getInnerCompactionTaskSelectionDiskRedundancy())
            > 0.001);

    // update inner_compaction_task_selection_mods_file_threshold
    long innerCompactionTaskSelectionModsFileThreshold =
        conf.getInnerCompactionTaskSelectionModsFileThreshold();
    conf.setInnerCompactionTaskSelectionModsFileThreshold(
        Long.parseLong(
            properties.getProperty(
                "inner_compaction_task_selection_mods_file_threshold",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "inner_compaction_task_selection_mods_file_threshold"))));
    configModified |=
        innerCompactionTaskSelectionModsFileThreshold
            != conf.getInnerCompactionTaskSelectionModsFileThreshold();

    // update inner_seq_selector
    InnerSequenceCompactionSelector innerSequenceCompactionSelector =
        conf.getInnerSequenceCompactionSelector();
    conf.setInnerSequenceCompactionSelector(
        InnerSequenceCompactionSelector.getInnerSequenceCompactionSelector(
            properties.getProperty(
                "inner_seq_selector",
                ConfigurationFileUtils.getConfigurationDefaultValue("inner_seq_selector"))));
    configModified |= innerSequenceCompactionSelector != conf.getInnerSequenceCompactionSelector();

    // update inner_unseq_selector
    InnerUnsequenceCompactionSelector innerUnsequenceCompactionSelector =
        conf.getInnerUnsequenceCompactionSelector();
    conf.setInnerUnsequenceCompactionSelector(
        InnerUnsequenceCompactionSelector.getInnerUnsequenceCompactionSelector(
            properties.getProperty(
                "inner_unseq_selector",
                ConfigurationFileUtils.getConfigurationDefaultValue("inner_unseq_selector"))));
    configModified |=
        innerUnsequenceCompactionSelector != conf.getInnerUnsequenceCompactionSelector();

    conf.setInnerSeqCompactionPerformer(
        InnerSeqCompactionPerformer.getInnerSeqCompactionPerformer(
            properties.getProperty(
                "inner_seq_performer", conf.getInnerSeqCompactionPerformer().toString())));

    conf.setInnerUnseqCompactionPerformer(
        InnerUnseqCompactionPerformer.getInnerUnseqCompactionPerformer(
            properties.getProperty(
                "inner_unseq_performer", conf.getInnerUnseqCompactionPerformer().toString())));

    conf.setCrossCompactionPerformer(
        CrossCompactionPerformer.getCrossCompactionPerformer(
            properties.getProperty(
                "cross_performer", conf.getCrossCompactionPerformer().toString())));

    // update inner_compaction_total_file_size_threshold
    long innerCompactionFileSizeThresholdInByte =
        conf.getInnerCompactionTotalFileSizeThresholdInByte();
    conf.setInnerCompactionTotalFileSizeThresholdInByte(
        Long.parseLong(
            properties.getProperty(
                "inner_compaction_total_file_size_threshold",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "inner_compaction_total_file_size_threshold"))));
    configModified |=
        innerCompactionFileSizeThresholdInByte
            != conf.getInnerCompactionTotalFileSizeThresholdInByte();

    // update inner_compaction_total_file_num_threshold
    int innerCompactionTotalFileNumThreshold = conf.getInnerCompactionTotalFileNumThreshold();
    conf.setInnerCompactionTotalFileNumThreshold(
        Integer.parseInt(
            properties.getProperty(
                "inner_compaction_total_file_num_threshold",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "inner_compaction_total_file_num_threshold"))));
    configModified |=
        innerCompactionTotalFileNumThreshold != conf.getInnerCompactionTotalFileNumThreshold();

    // update max_level_gap_in_inner_compaction
    int maxLevelGapInInnerCompaction = conf.getMaxLevelGapInInnerCompaction();
    conf.setMaxLevelGapInInnerCompaction(
        Integer.parseInt(
            properties.getProperty(
                "max_level_gap_in_inner_compaction",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "max_level_gap_in_inner_compaction"))));
    configModified |= maxLevelGapInInnerCompaction != conf.getMaxLevelGapInInnerCompaction();

    // update compaction_max_aligned_series_num_in_one_batch
    int compactionMaxAlignedSeriesNumInOneBatch = conf.getCompactionMaxAlignedSeriesNumInOneBatch();
    int newCompactionMaxAlignedSeriesNumInOneBatch =
        Integer.parseInt(
            properties.getProperty(
                "compaction_max_aligned_series_num_in_one_batch",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "compaction_max_aligned_series_num_in_one_batch")));
    conf.setCompactionMaxAlignedSeriesNumInOneBatch(
        newCompactionMaxAlignedSeriesNumInOneBatch > 0
            ? newCompactionMaxAlignedSeriesNumInOneBatch
            : Integer.MAX_VALUE);
    configModified |=
        compactionMaxAlignedSeriesNumInOneBatch
            != conf.getCompactionMaxAlignedSeriesNumInOneBatch();
    return configModified;
  }

  private boolean loadCompactionThreadCountHotModifiedProps(TrimProperties properties)
      throws IOException {
    int newConfigCompactionThreadCount =
        Integer.parseInt(
            properties.getProperty(
                "compaction_thread_count",
                ConfigurationFileUtils.getConfigurationDefaultValue("compaction_thread_count")));
    if (newConfigCompactionThreadCount <= 0) {
      newConfigCompactionThreadCount = 1;
    }
    if (newConfigCompactionThreadCount == conf.getCompactionThreadCount()) {
      return false;
    }
    conf.setCompactionThreadCount(newConfigCompactionThreadCount);
    return true;
  }

  private boolean loadCompactionSubTaskCountHotModifiedProps(TrimProperties properties)
      throws IOException {
    int newConfigSubtaskNum =
        Integer.parseInt(
            properties.getProperty(
                "sub_compaction_thread_count",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "sub_compaction_thread_count")));
    if (newConfigSubtaskNum <= 0) {
      newConfigSubtaskNum = 1;
    }
    if (newConfigSubtaskNum == conf.getSubCompactionTaskNum()) {
      return false;
    }
    conf.setSubCompactionTaskNum(newConfigSubtaskNum);
    return true;
  }

  private boolean loadCompactionIsEnabledHotModifiedProps(TrimProperties properties)
      throws IOException {
    boolean isCompactionEnabled =
        conf.isEnableSeqSpaceCompaction()
            || conf.isEnableUnseqSpaceCompaction()
            || conf.isEnableCrossSpaceCompaction();
    boolean newConfigEnableCrossSpaceCompaction =
        Boolean.parseBoolean(
            properties.getProperty(
                "enable_cross_space_compaction",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "enable_cross_space_compaction")));
    boolean newConfigEnableSeqSpaceCompaction =
        Boolean.parseBoolean(
            properties.getProperty(
                "enable_seq_space_compaction",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "enable_seq_space_compaction")));
    boolean newConfigEnableUnseqSpaceCompaction =
        Boolean.parseBoolean(
            properties.getProperty(
                "enable_unseq_space_compaction",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "enable_unseq_space_compaction")));
    boolean compactionEnabledInNewConfig =
        newConfigEnableCrossSpaceCompaction
            || newConfigEnableSeqSpaceCompaction
            || newConfigEnableUnseqSpaceCompaction;

    conf.setEnableCrossSpaceCompaction(newConfigEnableCrossSpaceCompaction);
    conf.setEnableSeqSpaceCompaction(newConfigEnableSeqSpaceCompaction);
    conf.setEnableUnseqSpaceCompaction(newConfigEnableUnseqSpaceCompaction);
    return !isCompactionEnabled && compactionEnabledInNewConfig;
  }

  private void loadWALHotModifiedProps(TrimProperties properties) throws IOException {
    long walAsyncModeFsyncDelayInMs =
        databaseText(
            properties,
            "wal_async_mode_fsync_delay_in_ms",
            ConfigurationFileUtils.getConfigurationDefaultValue("wal_async_mode_fsync_delay_in_ms"),
            LONG,
            positive());
    if (walAsyncModeFsyncDelayInMs > 0) {
      conf.setWalAsyncModeFsyncDelayInMs(walAsyncModeFsyncDelayInMs);
    }

    long walSyncModeFsyncDelayInMs =
        databaseText(
            properties,
            "wal_sync_mode_fsync_delay_in_ms",
            ConfigurationFileUtils.getConfigurationDefaultValue("wal_sync_mode_fsync_delay_in_ms"),
            LONG,
            positive());
    if (walSyncModeFsyncDelayInMs > 0) {
      conf.setWalSyncModeFsyncDelayInMs(walSyncModeFsyncDelayInMs);
    }

    long walFileSizeThreshold =
        databaseText(
            properties,
            "wal_file_size_threshold_in_byte",
            ConfigurationFileUtils.getConfigurationDefaultValue("wal_file_size_threshold_in_byte"),
            LONG,
            positive());
    conf.setWalFileSizeThresholdInByte(walFileSizeThreshold);

    double walMinEffectiveInfoRatio =
        databaseText(
            properties,
            "wal_min_effective_info_ratio",
            ConfigurationFileUtils.getConfigurationDefaultValue("wal_min_effective_info_ratio"),
            DOUBLE,
            range(0.0, false, 1.0, true));
    conf.setWalMinEffectiveInfoRatio(walMinEffectiveInfoRatio);

    long walMemTableSnapshotThreshold =
        databaseText(
            properties,
            "wal_memtable_snapshot_threshold_in_byte",
            ConfigurationFileUtils.getConfigurationDefaultValue(
                "wal_memtable_snapshot_threshold_in_byte"),
            LONG,
            positive());
    if (walMemTableSnapshotThreshold > 0) {
      conf.setWalMemTableSnapshotThreshold(walMemTableSnapshotThreshold);
    }

    int maxWalMemTableSnapshotNum =
        databaseText(
            properties,
            "max_wal_memtable_snapshot_num",
            ConfigurationFileUtils.getConfigurationDefaultValue("max_wal_memtable_snapshot_num"),
            INT,
            positive());
    if (maxWalMemTableSnapshotNum > 0) {
      conf.setMaxWalMemTableSnapshotNum(maxWalMemTableSnapshotNum);
    }

    long deleteWalFilesPeriod =
        databaseText(
            properties,
            "delete_wal_files_period_in_ms",
            ConfigurationFileUtils.getConfigurationDefaultValue("delete_wal_files_period_in_ms"),
            LONG,
            positive());
    if (deleteWalFilesPeriod > 0) {
      conf.setDeleteWalFilesPeriodInMs(deleteWalFilesPeriod);
    }

    long throttleDownThresholdInByte = Long.parseLong(getWalThrottleThreshold(properties));
    if (throttleDownThresholdInByte < 0) {
      throttleDownThresholdInByte =
          Long.parseLong(
              ConfigurationFileUtils.getConfigurationDefaultValue(DEFAULT_WAL_THRESHOLD_NAME[1]));
    }
    if (throttleDownThresholdInByte > 0) {
      conf.setThrottleThreshold(throttleDownThresholdInByte);
    }

    long cacheWindowInMs =
        Long.parseLong(
            properties.getProperty(
                "iot_consensus_cache_window_time_in_ms",
                ConfigurationFileUtils.getConfigurationDefaultValue(
                    "iot_consensus_cache_window_time_in_ms")));
    if (cacheWindowInMs > 0) {
      conf.setCacheWindowTimeInMs(cacheWindowInMs);
    }
  }

  private String getWalThrottleThreshold(TrimProperties prop) throws IOException {
    String old_throttleThreshold = prop.getProperty(DEFAULT_WAL_THRESHOLD_NAME[0], null);
    if (old_throttleThreshold != null) {
      LOGGER.warn(
          DataNodeMiscMessages
              .MISC_LOG_THE_THROTTLE_THRESHOLD_PARAMS_IS_DEPRECATED_PLEASE_USE_AA0E8EC7,
          DEFAULT_WAL_THRESHOLD_NAME[0],
          DEFAULT_WAL_THRESHOLD_NAME[1]);
      return old_throttleThreshold;
    }
    return prop.getProperty(
        DEFAULT_WAL_THRESHOLD_NAME[1],
        ConfigurationFileUtils.getConfigurationDefaultValue(DEFAULT_WAL_THRESHOLD_NAME[1]));
  }

  public long getThrottleThresholdWithDirs() {
    ArrayList<String> dataDiskDirs = new ArrayList<>(Arrays.asList(conf.getDataDirs()));
    ArrayList<String> walDiskDirs =
        new ArrayList<>(Arrays.asList(commonDescriptor.getConfig().getWalDirs()));
    Set<FileStore> dataFileStores = SystemMetrics.getFileStores(dataDiskDirs);
    Set<FileStore> walFileStores = SystemMetrics.getFileStores(walDiskDirs);
    double dirUseProportion = 0;
    dataFileStores.retainAll(walFileStores);
    // if there is no common disk between data and wal, use more usableSpace.
    if (dataFileStores.isEmpty()) {
      dirUseProportion = MAX_DIR_USE_PROPORTION;
    } else {
      dirUseProportion = MIN_DIR_USE_PROPORTION;
    }
    long newThrottleThreshold = Long.MAX_VALUE;
    for (FileStore fileStore : walFileStores) {
      try {
        newThrottleThreshold = Math.min(newThrottleThreshold, fileStore.getUsableSpace());
      } catch (IOException e) {
        LOGGER.error(DataNodeMiscMessages.FAILED_GET_FILE_SIZE, fileStore, e);
      }
    }
    newThrottleThreshold = (long) (newThrottleThreshold * dirUseProportion * walFileStores.size());
    // the new throttle threshold should between MIN_THROTTLE_THRESHOLD and MAX_THROTTLE_THRESHOLD
    return Math.max(Math.min(newThrottleThreshold, MAX_THROTTLE_THRESHOLD), MIN_THROTTLE_THRESHOLD);
  }

  private void loadAutoCreateSchemaProps(TrimProperties properties, boolean startUp)
      throws IOException {
    conf.setAutoCreateSchemaEnabled(
        databaseText(
            properties,
            "enable_auto_create_schema",
            ConfigurationFileUtils.getConfigurationDefaultValue("enable_auto_create_schema"),
            BOOLEAN,
            unrestricted()));
    conf.setBooleanStringInferType(
        databaseText(
            properties,
            "boolean_string_infer_type",
            ConfigurationFileUtils.getConfigurationDefaultValue("boolean_string_infer_type"),
            enumType(TSDataType.class),
            unrestricted()));
    conf.setIntegerStringInferType(
        databaseText(
            properties,
            "integer_string_infer_type",
            ConfigurationFileUtils.getConfigurationDefaultValue("integer_string_infer_type"),
            enumType(TSDataType.class),
            unrestricted()));
    conf.setFloatingStringInferType(
        databaseText(
            properties,
            "floating_string_infer_type",
            ConfigurationFileUtils.getConfigurationDefaultValue("floating_string_infer_type"),
            enumType(TSDataType.class),
            unrestricted()));
    conf.setNanStringInferType(
        databaseText(
            properties,
            "nan_string_infer_type",
            ConfigurationFileUtils.getConfigurationDefaultValue("nan_string_infer_type"),
            enumType(TSDataType.class),
            unrestricted()));
    int defaultDatabaseLevel;
    if (properties.isStrictlyValidated("default_database_level")) {
      defaultDatabaseLevel = Integer.parseInt(properties.getProperty("default_database_level"));
    } else if (properties.isStrictlyValidated("default_storage_group_level")) {
      defaultDatabaseLevel =
          Integer.parseInt(properties.getProperty("default_storage_group_level"));
    } else {
      defaultDatabaseLevel =
          databaseAlias(
              properties,
              "default_database_level",
              "default_storage_group_level",
              Integer.valueOf(
                  ConfigurationFileUtils.getConfigurationDefaultValue("default_database_level")),
              INT,
              positive());
    }
    conf.setDefaultDatabaseLevel(defaultDatabaseLevel, startUp);
    conf.setDefaultBooleanEncoding(
        databaseText(
            properties,
            "default_boolean_encoding",
            ConfigurationFileUtils.getConfigurationDefaultValue("default_boolean_encoding"),
            enumType(TSEncoding.class),
            unrestricted()));
    conf.setDefaultInt32Encoding(
        databaseText(
            properties,
            "default_int32_encoding",
            ConfigurationFileUtils.getConfigurationDefaultValue("default_int32_encoding"),
            enumType(TSEncoding.class),
            unrestricted()));
    conf.setDefaultInt64Encoding(
        databaseText(
            properties,
            "default_int64_encoding",
            ConfigurationFileUtils.getConfigurationDefaultValue("default_int64_encoding"),
            enumType(TSEncoding.class),
            unrestricted()));
    conf.setDefaultFloatEncoding(
        databaseText(
            properties,
            "default_float_encoding",
            ConfigurationFileUtils.getConfigurationDefaultValue("default_float_encoding"),
            enumType(TSEncoding.class),
            unrestricted()));
    conf.setDefaultDoubleEncoding(
        databaseText(
            properties,
            "default_double_encoding",
            ConfigurationFileUtils.getConfigurationDefaultValue("default_double_encoding"),
            enumType(TSEncoding.class),
            unrestricted()));
    conf.setDefaultTextEncoding(
        databaseText(
            properties,
            "default_text_encoding",
            ConfigurationFileUtils.getConfigurationDefaultValue("default_text_encoding"),
            enumType(TSEncoding.class),
            unrestricted()));
  }

  private void loadTsFileProps(TrimProperties properties) throws IOException {
    TSFileDescriptor.getInstance()
        .getConfig()
        .setGroupSizeInByte(
            databaseText(
                properties,
                "group_size_in_byte",
                ConfigurationFileUtils.getConfigurationDefaultValue("group_size_in_byte"),
                INT,
                nonNegative()));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setPageSizeInByte(
            databaseText(
                properties,
                "page_size_in_byte",
                ConfigurationFileUtils.getConfigurationDefaultValue("page_size_in_byte"),
                INT,
                nonNegative()));
    if (TSFileDescriptor.getInstance().getConfig().getPageSizeInByte()
        > TSFileDescriptor.getInstance().getConfig().getGroupSizeInByte()) {
      LOGGER.warn(DataNodeMiscMessages.PAGE_SIZE_GREATER_THAN_GROUP_SIZE);
      TSFileDescriptor.getInstance()
          .getConfig()
          .setPageSizeInByte(TSFileDescriptor.getInstance().getConfig().getGroupSizeInByte());
    }
    TSFileDescriptor.getInstance()
        .getConfig()
        .setMaxNumberOfPointsInPage(
            databaseText(
                properties,
                "max_number_of_points_in_page",
                ConfigurationFileUtils.getConfigurationDefaultValue("max_number_of_points_in_page"),
                INT,
                nonNegative()));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setFloatPrecision(
            Integer.parseInt(
                properties.getProperty(
                    "float_precision",
                    ConfigurationFileUtils.getConfigurationDefaultValue("float_precision"))));

    TSFileDescriptor.getInstance()
        .getConfig()
        .setValueEncoder(
            properties.getProperty(
                "value_encoder",
                ConfigurationFileUtils.getConfigurationDefaultValue("value_encoder")));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setCompressor(
            properties.getProperty(
                "compressor", ConfigurationFileUtils.getConfigurationDefaultValue("compressor")));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setMaxTsBlockSizeInBytes(
            Integer.parseInt(
                properties.getProperty(
                    "max_tsblock_size_in_bytes",
                    ConfigurationFileUtils.getConfigurationDefaultValue(
                        "max_tsblock_size_in_bytes"))));

    // min(default_size, maxBytesForQuery)
    TSFileDescriptor.getInstance()
        .getConfig()
        .setMaxTsBlockSizeInBytes(
            (int)
                Math.min(
                    TSFileDescriptor.getInstance().getConfig().getMaxTsBlockSizeInBytes(),
                    memoryConfig.getMaxBytesPerFragmentInstance()));

    TSFileDescriptor.getInstance()
        .getConfig()
        .setMaxTsBlockLineNumber(
            Integer.parseInt(
                properties.getProperty(
                    "max_tsblock_line_number",
                    ConfigurationFileUtils.getConfigurationDefaultValue(
                        "max_tsblock_line_number"))));
    TSFileDescriptor.getInstance()
        .getConfig()
        .setEncryptType(properties.getProperty("encrypt_type", "UNENCRYPTED"));

    String booleanCompressor = properties.getProperty("boolean_compressor");
    if (booleanCompressor != null) {
      TSFileDescriptor.getInstance().getConfig().setBooleanCompression(booleanCompressor);
    }
    String int32Compressor = properties.getProperty("int32_compressor");
    if (int32Compressor != null) {
      TSFileDescriptor.getInstance().getConfig().setInt32Compression(int32Compressor);
    }
    String int64Compressor = properties.getProperty("int64_compressor");
    if (int64Compressor != null) {
      TSFileDescriptor.getInstance().getConfig().setInt64Compression(int64Compressor);
    }
    String floatCompressor = properties.getProperty("float_compressor");
    if (floatCompressor != null) {
      TSFileDescriptor.getInstance().getConfig().setFloatCompression(floatCompressor);
    }
    String doubleCompressor = properties.getProperty("double_compressor");
    if (doubleCompressor != null) {
      TSFileDescriptor.getInstance().getConfig().setDoubleCompression(doubleCompressor);
    }
    String textCompressor = properties.getProperty("text_compressor");
    if (textCompressor != null) {
      TSFileDescriptor.getInstance().getConfig().setTextCompression(textCompressor);
    }
  }

  // Mqtt related
  private void loadMqttProps(TrimProperties properties) {
    conf.setMqttDir(properties.getProperty("mqtt_root_dir", conf.getMqttDir()));

    if (properties.getProperty(IoTDBConstant.MQTT_HOST_NAME) != null) {
      conf.setMqttHost(properties.getProperty(IoTDBConstant.MQTT_HOST_NAME).trim());
    } else {
      LOGGER.info(DataNodeMiscMessages.MQTT_HOST_NOT_CONFIGURED);
      conf.setMqttHost(properties.getProperty(IoTDBConstant.DN_RPC_ADDRESS, conf.getRpcAddress()));
    }

    if (properties.getProperty(IoTDBConstant.MQTT_PORT_NAME) != null) {
      conf.setMqttPort(
          Integer.parseInt(properties.getProperty(IoTDBConstant.MQTT_PORT_NAME).trim()));
    }

    if (properties.getProperty(IoTDBConstant.MQTT_HANDLER_POOL_SIZE_NAME) != null) {
      conf.setMqttHandlerPoolSize(
          Integer.parseInt(
              properties.getProperty(IoTDBConstant.MQTT_HANDLER_POOL_SIZE_NAME).trim()));
    }

    if (properties.getProperty(IoTDBConstant.MQTT_PAYLOAD_FORMATTER_NAME) != null) {
      conf.setMqttPayloadFormatter(
          properties.getProperty(IoTDBConstant.MQTT_PAYLOAD_FORMATTER_NAME).trim());
    }

    if (properties.getProperty(IoTDBConstant.MQTT_DATA_PATH) != null) {
      conf.setMqttDataPath(properties.getProperty(IoTDBConstant.MQTT_DATA_PATH).trim());
    }

    if (properties.getProperty(IoTDBConstant.ENABLE_MQTT) != null) {
      conf.setEnableMQTTService(
          Boolean.parseBoolean(properties.getProperty(IoTDBConstant.ENABLE_MQTT).trim()));
    }

    if (properties.getProperty(IoTDBConstant.MQTT_MAX_MESSAGE_SIZE) != null) {
      conf.setMqttMaxMessageSize(
          Integer.parseInt(properties.getProperty(IoTDBConstant.MQTT_MAX_MESSAGE_SIZE).trim()));
    }

    if (properties.getProperty(IoTDBConstant.MQTT_TSFILE_TOPIC_PREFIX) != null) {
      conf.setMqttTsFileTopicPrefix(
          properties.getProperty(IoTDBConstant.MQTT_TSFILE_TOPIC_PREFIX).trim());
    }

    if (properties.getProperty(IoTDBConstant.MQTT_TSFILE_TABLET_CONVERSION_THRESHOLD_BYTES)
        != null) {
      conf.setMqttTsFileTabletConversionThresholdBytes(
          Long.parseLong(
              properties
                  .getProperty(IoTDBConstant.MQTT_TSFILE_TABLET_CONVERSION_THRESHOLD_BYTES)
                  .trim()));
    }
  }

  /** Loads the pre-allocation switch; read on every list creation for hot reload. */
  private void loadTVListProps(TrimProperties properties) {
    String enableBlockPreallocation = properties.getProperty("enable_tvlist_block_preallocation");
    if (enableBlockPreallocation == null) {
      enableBlockPreallocation = "true";
    }
    conf.setEnableTVListBlockPreallocation(Boolean.parseBoolean(enableBlockPreallocation.trim()));

    String ewmaWeight = properties.getProperty("tvlist_preallocation_ewma_weight");
    if (ewmaWeight == null) {
      ewmaWeight = "0.25";
    }
    conf.setTvListPreallocationEwmaWeight(Double.parseDouble(ewmaWeight.trim()));
  }

  // timed flush memtable
  private void loadTimedService(TrimProperties properties) throws IOException {
    conf.setEnableTimedFlushSeqMemtable(
        databaseText(
            properties,
            "enable_timed_flush_seq_memtable",
            ConfigurationFileUtils.getConfigurationDefaultValue("enable_timed_flush_seq_memtable"),
            BOOLEAN,
            unrestricted()));

    long seqMemTableFlushInterval =
        databaseText(
            properties,
            "seq_memtable_flush_interval_in_ms",
            ConfigurationFileUtils.getConfigurationDefaultValue(
                "seq_memtable_flush_interval_in_ms"),
            LONG,
            positive());
    if (seqMemTableFlushInterval > 0) {
      conf.setSeqMemtableFlushInterval(seqMemTableFlushInterval);
    }

    long seqMemTableFlushCheckInterval =
        databaseText(
            properties,
            "seq_memtable_flush_check_interval_in_ms",
            ConfigurationFileUtils.getConfigurationDefaultValue(
                "seq_memtable_flush_check_interval_in_ms"),
            LONG,
            positive());
    if (seqMemTableFlushCheckInterval > 0) {
      conf.setSeqMemtableFlushCheckInterval(seqMemTableFlushCheckInterval);
    }

    conf.setEnableTimedFlushUnseqMemtable(
        databaseText(
            properties,
            "enable_timed_flush_unseq_memtable",
            ConfigurationFileUtils.getConfigurationDefaultValue(
                "enable_timed_flush_unseq_memtable"),
            BOOLEAN,
            unrestricted()));

    long unseqMemTableFlushInterval =
        databaseText(
            properties,
            "unseq_memtable_flush_interval_in_ms",
            ConfigurationFileUtils.getConfigurationDefaultValue(
                "unseq_memtable_flush_interval_in_ms"),
            LONG,
            positive());
    if (unseqMemTableFlushInterval > 0) {
      conf.setUnseqMemtableFlushInterval(unseqMemTableFlushInterval);
    }

    long unseqMemTableFlushCheckInterval =
        databaseText(
            properties,
            "unseq_memtable_flush_check_interval_in_ms",
            ConfigurationFileUtils.getConfigurationDefaultValue(
                "unseq_memtable_flush_check_interval_in_ms"),
            LONG,
            positive());
    if (unseqMemTableFlushCheckInterval > 0) {
      conf.setUnseqMemtableFlushCheckInterval(unseqMemTableFlushCheckInterval);
    }
  }

  public static String[][] parseDataDirs(String dataDirs) {
    String[] tiers = dataDirs.split(IoTDBConstant.TIER_SEPARATOR);
    String[][] tierDataDirs = new String[tiers.length][];
    for (int i = 0; i < tiers.length; ++i) {
      // keep the last empty string if the last tier is empty, so use split(",", -1)
      // String[] tiers = "hot,;cold".split(";", -1); // ["hot,", "cold"]
      // String[] firstTier = tiers[0].split(",", -1); // ["hot", ""]
      // empty string means using IOTDB_HOME
      tierDataDirs[i] = tiers[i].split(",", -1);
      for (int j = 0; j < tierDataDirs[i].length; j++) {
        tierDataDirs[i][j] = tierDataDirs[i][j].trim();
      }
    }
    return tierDataDirs;
  }

  public synchronized void loadHotModifiedProps(TrimProperties properties)
      throws QueryProcessException, IOException {
    try {
      // update data dirs
      String dataDirs = properties.getProperty("dn_data_dirs", null);
      if (dataDirs != null) {
        conf.reloadDataDirs(parseDataDirs(dataDirs));
      }

      // update dir strategy
      String multiDirStrategyClassName =
          properties.getProperty(
              "dn_multi_dir_strategy",
              ConfigurationFileUtils.getConfigurationDefaultValue("dn_multi_dir_strategy"));
      if (multiDirStrategyClassName != null
          && !multiDirStrategyClassName.equals(conf.getMultiDirStrategyClassName())) {
        conf.setMultiDirStrategyClassName(multiDirStrategyClassName.trim());
        conf.confirmMultiDirStrategy();
      }

      TierManager.getInstance().resetFolders();

      // update timed flush & close conf
      loadTimedService(properties);
      StorageEngine.getInstance().rebootTimedService();
      // update TVList block container pre-allocation
      loadTVListProps(properties);
      // update params of creating schema automatically
      boolean startUp = false;
      loadAutoCreateSchemaProps(properties, startUp);

      // update tsfile-format config
      loadTsFileProps(properties);
      // update cluster name
      conf.setClusterName(
          properties.getProperty(
              IoTDBConstant.CLUSTER_NAME,
              ConfigurationFileUtils.getConfigurationDefaultValue(IoTDBConstant.CLUSTER_NAME)));
      // update slow_query_threshold
      conf.setSlowQueryThreshold(
          Long.parseLong(
              properties.getProperty(
                  "slow_query_threshold",
                  ConfigurationFileUtils.getConfigurationDefaultValue("slow_query_threshold"))));
      // update query_cost_stat_window
      conf.setQueryCostStatWindow(
          Integer.parseInt(
              properties.getProperty(
                  "query_cost_stat_window",
                  ConfigurationFileUtils.getConfigurationDefaultValue("query_cost_stat_window"))));
      // update select into operation max buffer size
      conf.setIntoOperationBufferSizeInByte(
          Long.parseLong(
              properties.getProperty(
                  "into_operation_buffer_size_in_byte",
                  ConfigurationFileUtils.getConfigurationDefaultValue(
                      "into_operation_buffer_size_in_byte"))));
      // update insert-tablet-plan's row limit for select-into
      conf.setSelectIntoInsertTabletPlanRowLimit(
          Integer.parseInt(
              properties.getProperty(
                  "select_into_insert_tablet_plan_row_limit",
                  ConfigurationFileUtils.getConfigurationDefaultValue(
                      "select_into_insert_tablet_plan_row_limit"))));

      // update enable query memory estimation for memory control
      memoryConfig.setEnableQueryMemoryEstimation(
          Boolean.parseBoolean(
              properties.getProperty(
                  "enable_query_memory_estimation",
                  ConfigurationFileUtils.getConfigurationDefaultValue(
                      "enable_query_memory_estimation"))));

      conf.setEnableTsFileValidation(
          databaseText(
              properties,
              "enable_tsfile_validation",
              ConfigurationFileUtils.getConfigurationDefaultValue("enable_tsfile_validation"),
              BOOLEAN,
              unrestricted()));

      conf.setEnableTopKRuntimeFilter(
          Boolean.parseBoolean(
              properties.getProperty(
                  "enable_topk_runtime_filter",
                  ConfigurationFileUtils.getConfigurationDefaultValue(
                      "enable_topk_runtime_filter"))));

      memoryConfig.loadTableQueryDeviceEntryBatchSize(
          properties, conf.getThriftMaxFrameSize(), LOGGER);

      loadMppDataExchangeMaxPayloadSize(properties);

      // update wal config
      long prevDeleteWalFilesPeriodInMs = conf.getDeleteWalFilesPeriodInMs();
      loadWALHotModifiedProps(properties);
      if (prevDeleteWalFilesPeriodInMs != conf.getDeleteWalFilesPeriodInMs()) {
        WALManager.getInstance().rebootWALDeleteThread();
      }

      // update compaction config
      loadCompactionHotModifiedProps(properties);

      // update load config
      loadLoadTsFileHotModifiedProp(properties);

      // update CQ semantic-check config pushed from ConfigNode
      loadCqMinEveryIntervalInMs(properties);

      // update query routing consistency config pushed from ConfigNode
      loadReadConsistencyLevel(properties);

      // update pipe config
      loadPipeHotModifiedProp(properties);

      // update merge_threshold_of_explain_analyze
      conf.setMergeThresholdOfExplainAnalyze(
          Integer.parseInt(
              properties.getProperty(
                  "merge_threshold_of_explain_analyze",
                  ConfigurationFileUtils.getConfigurationDefaultValue(
                      "merge_threshold_of_explain_analyze"))));
      boolean enableWALCompression =
          databaseText(
              properties,
              "enable_wal_compression",
              ConfigurationFileUtils.getConfigurationDefaultValue("enable_wal_compression"),
              BOOLEAN,
              unrestricted());
      conf.setWALCompressionAlgorithm(
          enableWALCompression ? CompressionType.LZ4 : CompressionType.UNCOMPRESSED);

      // update subscription consensus config:
      // - batching properties take effect on running queues because they are read dynamically
      // - retention defaults only affect queues created after reload
      commonDescriptor.loadHotModifiedSubscriptionConsensusProps(properties);

      // update Consensus config
      reloadConsensusProps(properties);

      // update retry config
      commonDescriptor.loadRetryProperties(properties);

      // update disk_space_warning_threshold; also refresh the static copy in JVMCommonUtils that
      // the ReadOnly disk guard reads, otherwise the new threshold would not take effect until
      // restart. Parsing / validation is shared with the ConfigNode hot-reload path.
      JVMCommonUtils.setDiskSpaceWarningThreshold(
          commonDescriptor.loadHotModifiedDiskSpaceWarningThreshold(properties));

      commonDescriptor
          .getConfig()
          .setTimestampPrecisionCheckEnabled(
              databaseText(
                  properties,
                  "timestamp_precision_check_enabled",
                  ConfigurationFileUtils.getConfigurationDefaultValue(
                      "timestamp_precision_check_enabled"),
                  BOOLEAN,
                  unrestricted()));

      conf.setEnablePartialInsert(
          databaseText(
              properties,
              "enable_partial_insert",
              Boolean.toString(conf.isEnablePartialInsert()),
              BOOLEAN,
              unrestricted()));

      // update query_sample_throughput_bytes_per_sec
      loadQuerySampleThroughput(properties);
      // update trusted_uri_pattern
      loadTrustedUriPattern(properties);

      // update REST runtime limit config
      IoTDBRestServiceDescriptor.getInstance().loadHotModifiedProps(properties);

      // update cache_eviction_memory_computation_threshold
      conf.setCacheEvictionMemoryComputationThreshold(
          Integer.parseInt(
              properties.getProperty(
                  "cache_eviction_memory_computation_threshold",
                  String.valueOf(conf.getCacheEvictionMemoryComputationThreshold()))));

      // tvlist_sort_threshold
      conf.setTVListSortThreshold(
          databaseText(
              properties,
              "tvlist_sort_threshold",
              ConfigurationFileUtils.getConfigurationDefaultValue("tvlist_sort_threshold"),
              INT,
              unrestricted()));

      // sort_buffer_size_in_bytes
      loadFixedSizeLimitForQuery(
          properties,
          "sort_buffer_size_in_bytes",
          v -> commonDescriptor.getConfig().setSortBufferSize(v));

      loadFixedSizeLimitForQuery(
          properties, "mods_cache_size_limit_per_fi_in_bytes", conf::setModsCacheSizeLimitPerFI);

      conf.setIncludeNullValueInWriteThroughputMetric(
          Boolean.parseBoolean(
              properties.getProperty(
                  "include_null_value_in_write_throughput_metric",
                  ConfigurationFileUtils.getConfigurationDefaultValue(
                      "include_null_value_in_write_throughput_metric"))));

      // The buffer for cte materialization.
      long cteBufferSizeInBytes =
          Long.parseLong(
              properties.getProperty(
                  "cte_buffer_size_in_bytes", Long.toString(commonConfig.getCteBufferSize())));
      if (cteBufferSizeInBytes > 0) {
        commonConfig.setCteBufferSize(cteBufferSizeInBytes);
      }
      // max number of rows for cte materialization
      int maxRowsInCteBuffer =
          Integer.parseInt(
              properties.getProperty(
                  "max_rows_in_cte_buffer",
                  Integer.toString(commonConfig.getMaxRowsInCteBuffer())));
      if (maxRowsInCteBuffer > 0) {
        commonConfig.setMaxRowsInCteBuffer(maxRowsInCteBuffer);
      }

      loadPivotConfiguration(properties);

      // max sub-task num for information table scan
      int maxSubTaskNumForInformationTableScan =
          Integer.parseInt(
              properties.getProperty(
                  "max_sub_task_num_for_information_table_scan",
                  Integer.toString(conf.getMaxSubTaskNumForInformationTableScan())));
      if (maxSubTaskNumForInformationTableScan > 0) {
        conf.setMaxSubTaskNumForInformationTableScan(maxSubTaskNumForInformationTableScan);
      }

      ConfigurationFileUtils.updateAppliedProperties(properties, true);
      // Overwrite the keys whose setters above may have rewritten, so `show configuration`
      // displays the effective values rather than the raw file values.
      IoTDBRestServiceDescriptor.getInstance().overwriteAppliedRuntimeLimitProperties();
      overlayEffectiveConfigurationValues();
    } catch (Exception e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new QueryProcessException(
          String.format(DataNodeMiscMessages.FAIL_RELOAD_CONFIGURATION_FMT, e));
    }
  }

  private void loadPivotConfiguration(Properties properties) {
    commonConfig.setPivotLimit(
        parsePositivePivotInt(properties, "pivot_limit", commonConfig.getPivotLimit()));
    commonConfig.setPivotInputBufferSizeInBytes(
        parsePositivePivotLong(
            properties,
            "pivot_input_buffer_size_in_bytes",
            commonConfig.getPivotInputBufferSizeInBytes()));
    commonConfig.setPivotInputMaxRows(
        parsePositivePivotInt(
            properties, "pivot_input_max_rows", commonConfig.getPivotInputMaxRows()));
  }

  private int parsePositivePivotInt(Properties properties, String key, int previous) {
    String value = properties.getProperty(key);
    if (value == null) {
      return previous;
    }
    try {
      int parsed = Integer.parseInt(value.trim());
      if (parsed > 0) {
        return parsed;
      }
    } catch (NumberFormatException ignored) {
      // A malformed or overflowing value does not replace the current effective value.
    }
    LOGGER.warn(
        DataNodeMiscMessages.LOG_INVALID_PIVOT_CONFIGURATION_VALUE_FOR_ARG_ARG_KEEPING_ARG_FCB21FF0,
        key,
        value,
        previous);
    return previous;
  }

  private long parsePositivePivotLong(Properties properties, String key, long previous) {
    String value = properties.getProperty(key);
    if (value == null) {
      return previous;
    }
    try {
      long parsed = Long.parseLong(value.trim());
      if (parsed > 0) {
        return parsed;
      }
    } catch (NumberFormatException ignored) {
      // A malformed or overflowing value does not replace the current effective value.
    }
    LOGGER.warn(
        DataNodeMiscMessages.LOG_INVALID_PIVOT_CONFIGURATION_VALUE_FOR_ARG_ARG_KEEPING_ARG_FCB21FF0,
        key,
        value,
        previous);
    return previous;
  }

  private void overlayEffectiveConfigurationValues() {
    ConfigurationFileUtils.updateAppliedProperties(
        "cte_buffer_size_in_bytes", Long.toString(commonConfig.getCteBufferSize()));
    ConfigurationFileUtils.updateAppliedProperties(
        "max_rows_in_cte_buffer", Integer.toString(commonConfig.getMaxRowsInCteBuffer()));
    ConfigurationFileUtils.updateAppliedProperties(
        "pivot_limit", Integer.toString(commonConfig.getPivotLimit()));
    ConfigurationFileUtils.updateAppliedProperties(
        "pivot_input_buffer_size_in_bytes",
        Long.toString(commonConfig.getPivotInputBufferSizeInBytes()));
    ConfigurationFileUtils.updateAppliedProperties(
        "pivot_input_max_rows", Integer.toString(commonConfig.getPivotInputMaxRows()));
    ConfigurationFileUtils.updateAppliedProperties(
        "max_sub_task_num_for_information_table_scan",
        Integer.toString(conf.getMaxSubTaskNumForInformationTableScan()));
    ConfigurationFileUtils.updateAppliedProperties(
        "sort_buffer_size_in_bytes",
        Long.toString(commonDescriptor.getConfig().getSortBufferSize()));
    ConfigurationFileUtils.updateAppliedProperties(
        "mods_cache_size_limit_per_fi_in_bytes", Long.toString(conf.getModsCacheSizeLimitPerFI()));
    ConfigurationFileUtils.updateAppliedProperties(
        "table_query_device_entry_batch_size_in_bytes",
        Long.toString(memoryConfig.getTableQueryDeviceEntryBatchSizeInBytes()));
    ConfigurationFileUtils.updateAppliedProperties(
        "mpp_data_exchange_max_payload_size_in_bytes",
        Integer.toString(conf.getMppDataExchangeMaxPayloadSizeInBytes()));
    ConfigurationFileUtils.updateAppliedProperties(
        DEFAULT_WAL_THRESHOLD_NAME[1], Long.toString(conf.getThrottleThreshold()));
    ConfigurationFileUtils.updateAppliedProperties(
        "enable_tvlist_block_preallocation",
        Boolean.toString(conf.isEnableTVListBlockPreallocation()));
    ConfigurationFileUtils.updateAppliedProperties(
        "tvlist_preallocation_ewma_weight",
        Double.toString(conf.getTvListPreallocationEwmaWeight()));
  }

  private void loadQuerySampleThroughput(TrimProperties properties) throws IOException {
    String querySamplingRateLimitNumber =
        properties.getProperty(
            "query_sample_throughput_bytes_per_sec",
            ConfigurationFileUtils.getConfigurationDefaultValue(
                "query_sample_throughput_bytes_per_sec"));
    if (querySamplingRateLimitNumber != null) {
      try {
        int rateLimit = Integer.parseInt(querySamplingRateLimitNumber);
        commonDescriptor.getConfig().setQuerySamplingRateLimit(rateLimit);
      } catch (Exception e) {
        LOGGER.warn(
            DataNodeMiscMessages
                .MISC_LOG_FAILED_TO_PARSE_QUERY_SAMPLE_THROUGHPUT_BYTES_PER_SEC_TO_00144244,
            querySamplingRateLimitNumber);
      }
    }
  }

  private void loadTrustedUriPattern(TrimProperties properties) throws IOException {
    String trustedUriPattern =
        properties.getProperty(
            "trusted_uri_pattern",
            ConfigurationFileUtils.getConfigurationDefaultValue("trusted_uri_pattern"));
    Pattern pattern;
    if (trustedUriPattern != null) {
      try {
        pattern = Pattern.compile(trustedUriPattern);
      } catch (Exception e) {
        LOGGER.warn(DataNodeMiscMessages.FAILED_PARSE_TRUSTED_URI, trustedUriPattern);
        pattern = commonDescriptor.getConfig().getTrustedUriPattern();
      }
    } else {
      pattern = commonDescriptor.getConfig().getTrustedUriPattern();
    }
    commonDescriptor.getConfig().setTrustedUriPattern(pattern);
  }

  public synchronized void loadHotModifiedProps() throws QueryProcessException {
    URL url = getPropsUrl(CommonConfig.SYSTEM_CONFIG_NAME);
    if (url == null) {
      LOGGER.warn(DataNodeMiscMessages.COULD_NOT_LOAD_CONFIG);
      return;
    }

    TrimProperties commonProperties = new TrimProperties();
    try (InputStream inputStream = url.openStream()) {
      LOGGER.info(DataNodeMiscMessages.START_RELOAD_CONFIG_FILE, url);
      commonProperties.load(new InputStreamReader(inputStream, StandardCharsets.UTF_8));
      ConfigurationFileUtils.loadConfigurationDefaultValueFromTemplate();
      loadHotModifiedProps(commonProperties);
    } catch (Exception e) {
      LOGGER.warn(DataNodeMiscMessages.FAIL_RELOAD_CONFIG_FILE, url, e);
      throw new QueryProcessException(
          String.format(
              DataNodeMiscMessages.MISC_EXCEPTION_FAIL_TO_RELOAD_CONFIG_FILE_S_BECAUSE_S_93CCAB8D,
              url,
              e.getMessage()));
    } finally {
      ConfigurationFileUtils.releaseDefault();
    }
    reloadMetricProperties(commonProperties);
  }

  public void reloadMetricProperties(TrimProperties properties) {
    ReloadLevel reloadLevel = MetricConfigDescriptor.getInstance().loadHotProps(properties, false);
    LOGGER.info(DataNodeMiscMessages.RELOAD_METRIC_SERVICE, reloadLevel);
    if (reloadLevel == ReloadLevel.RESTART_INTERNAL_REPORTER) {
      IoTDBInternalReporter internalReporter;
      if (MetricConfigDescriptor.getInstance().getMetricConfig().getInternalReportType()
          == InternalReporterType.IOTDB) {
        internalReporter = new IoTDBInternalLocalReporter();
      } else {
        internalReporter = new IoTDBInternalMemoryReporter();
      }
      MetricService.getInstance().reloadInternalReporter(internalReporter);
    } else {
      MetricService.getInstance().reloadService(reloadLevel);
    }
  }

  private void loadLoadTsFileProps(TrimProperties properties) {
    conf.setMaxAllocateMemoryRatioForLoad(
        database(
            properties,
            "max_allocate_memory_ratio_for_load",
            conf.getMaxAllocateMemoryRatioForLoad(),
            DOUBLE,
            range(0.0, true, 1.0, true)));
    conf.setLoadTsFileAnalyzeSchemaBatchReadTimeSeriesMetadataCount(
        database(
            properties,
            "load_tsfile_analyze_schema_batch_read_time_series_metadata_count",
            conf.getLoadTsFileAnalyzeSchemaBatchReadTimeSeriesMetadataCount(),
            INT,
            nonNegative()));
    conf.setLoadTsFileAnalyzeSchemaBatchFlushTimeSeriesNumber(
        database(
            properties,
            "load_tsfile_analyze_schema_batch_flush_time_series_number",
            conf.getLoadTsFileAnalyzeSchemaBatchFlushTimeSeriesNumber(),
            INT,
            nonNegative()));
    conf.setLoadTsFileAnalyzeSchemaBatchFlushTableDeviceNumber(
        database(
            properties,
            "load_tsfile_analyze_schema_batch_flush_table_device_number",
            conf.getLoadTsFileAnalyzeSchemaBatchFlushTableDeviceNumber(),
            INT,
            nonNegative()));
    conf.setLoadTsFileAnalyzeSchemaMemorySizeInBytes(
        database(
            properties,
            "load_tsfile_analyze_schema_memory_size_in_bytes",
            conf.getLoadTsFileAnalyzeSchemaMemorySizeInBytes(),
            LONG,
            nonNegative()));
    conf.setLoadTsFileTabletConversionBatchMemorySizeInBytes(
        database(
            properties,
            "load_tsfile_tablet_conversion_batch_memory_size_in_bytes",
            conf.getLoadTsFileTabletConversionBatchMemorySizeInBytes(),
            LONG,
            nonNegative()));
    conf.setLoadTsFileTabletConversionThreadCount(
        database(
            properties,
            "load_tsfile_tablet_conversion_thread_count",
            conf.getLoadTsFileTabletConversionThreadCount(),
            INT,
            positive()));
    conf.setLoadTsFileMaxDeviceCountToUseDeviceTimeIndex(
        database(
            properties,
            "load_tsfile_max_device_count_to_use_device_index",
            conf.getLoadTsFileMaxDeviceCountToUseDeviceTimeIndex(),
            INT,
            nonNegative()));
    conf.setLoadChunkMetadataMemorySizeInBytes(
        database(
            properties,
            "load_chunk_metadata_memory_size_in_bytes",
            conf.getLoadChunkMetadataMemorySizeInBytes(),
            LONG,
            nonNegative()));
    conf.setLoadCleanupTaskExecutionDelayTimeSeconds(
        database(
            properties,
            "load_clean_up_task_execution_delay_time_seconds",
            conf.getLoadCleanupTaskExecutionDelayTimeSeconds(),
            LONG,
            nonNegative()));
    conf.setLoadCleanupTaskIdleTimeoutSeconds(
        database(
            properties,
            "load_clean_up_task_idle_timeout_seconds",
            conf.getLoadCleanupTaskIdleTimeoutSeconds(),
            LONG,
            unrestricted()));
    conf.setLoadTsFileRetryCountOnRegionChange(
        database(
            properties,
            "load_tsfile_retry_count_on_region_change",
            conf.getLoadTsFileRetryCountOnRegionChange(),
            INT,
            nonNegative()));
    conf.setLoadWriteThroughputBytesPerSecond(
        database(
            properties,
            "load_write_throughput_bytes_per_second",
            conf.getLoadWriteThroughputBytesPerSecond(),
            DOUBLE,
            unrestricted()));

    conf.setLoadTsFileWriteBufferSize(
        database(
            properties,
            "load_tsfile_write_buffer_size_in_byte",
            conf.getLoadTsFileWriteBufferSize(),
            INT,
            positive()));

    conf.setLoadTsFileAllowedDirs(
        Arrays.stream(
                database(properties, "load_tsfile_allowed_dirs", "", STRING, directories(",", true))
                    .trim()
                    .split(","))
            .filter(dir -> !dir.isEmpty())
            .toArray(String[]::new));
    conf.setLoadTsFileSourcePathCheckEnabled(
        database(
            properties,
            "load_tsfile_source_path_check_enable",
            conf.isLoadTsFileSourcePathCheckEnabled(),
            BOOLEAN,
            unrestricted()));

    conf.setLoadTabletConversionThresholdBytes(
        database(
            properties,
            "load_tablet_conversion_threshold_bytes",
            conf.getLoadTabletConversionThresholdBytes(),
            LONG,
            unrestricted()));

    conf.setLoadActiveListeningEnable(
        database(
            properties,
            "load_active_listening_enable",
            conf.getLoadActiveListeningEnable(),
            BOOLEAN,
            unrestricted()));
    conf.setLoadActiveListeningDirs(
        Arrays.stream(
                database(
                        properties,
                        "load_active_listening_dirs",
                        String.join(",", conf.getLoadActiveListeningDirs()),
                        STRING,
                        directories(",", true))
                    .trim()
                    .split(","))
            .filter(dir -> !dir.isEmpty())
            .toArray(String[]::new));
    conf.setLoadActiveListeningFailDir(
        database(
            properties,
            "load_active_listening_fail_dir",
            conf.getLoadActiveListeningFailDir(),
            STRING,
            directory(true)));
    conf.setLoadActiveListeningFailDirMaxSizeInBytes(
        database(
            properties,
            "load_active_listening_fail_dir_max_size_in_bytes",
            conf.getLoadActiveListeningFailDirMaxSizeInBytes(),
            LONG,
            unrestricted()));
    conf.setLoadActiveListeningPipeDir(
        database(
            properties,
            "load_active_listening_pipe_dir",
            conf.getLoadActiveListeningPipeDir(),
            STRING,
            directory(true)));

    conf.setCopyToAllowedExportDirs(
        Arrays.stream(
                properties
                    .getProperty(
                        "copy_to_allowed_export_dirs",
                        String.join(",", conf.getCopyToAllowedExportDirs()))
                    .trim()
                    .split(","))
            .map(String::trim)
            .filter(dir -> !dir.isEmpty())
            .toArray(String[]::new));

    conf.setReadTsFileAllowedDirs(
        Arrays.stream(
                properties
                    .getProperty(
                        "read_tsfile_allowed_dirs",
                        String.join(",", conf.getReadTsFileAllowedDirs()))
                    .trim()
                    .split(","))
            .map(String::trim)
            .filter(dir -> !dir.isEmpty())
            .toArray(String[]::new));

    final long loadActiveListeningCheckIntervalSeconds =
        database(
            properties,
            "load_active_listening_check_interval_seconds",
            conf.getLoadActiveListeningCheckIntervalSeconds(),
            LONG,
            positive());
    conf.setLoadActiveListeningCheckIntervalSeconds(
        loadActiveListeningCheckIntervalSeconds <= 0
            ? conf.getLoadActiveListeningCheckIntervalSeconds()
            : loadActiveListeningCheckIntervalSeconds);

    conf.setLoadMeasurementIdCacheSizeInBytes(
        database(
            properties,
            "load_measurement_id_cache_size_in_bytes",
            conf.getLoadMeasurementIdCacheSizeInBytes(),
            LONG,
            nonNegative()));

    conf.setLoadActiveListeningMaxThreadNum(
        database(
            properties,
            "load_active_listening_max_thread_num",
            conf.getLoadActiveListeningMaxThreadNum(),
            INT,
            unrestricted()));

    if (conf.getLoadActiveListeningMaxThreadNum() <= 0) {
      conf.setLoadActiveListeningMaxThreadNum(Runtime.getRuntime().availableProcessors());
    }

    conf.setLoadActiveListeningVerifyEnable(
        database(
            properties,
            "load_active_listening_verify_enable",
            conf.isLoadActiveListeningVerifyEnable(),
            BOOLEAN,
            unrestricted()));

    conf.setLoadRequireUserIdentity(
        database(
            properties,
            "load_require_user_identity",
            conf.isLoadRequireUserIdentity(),
            BOOLEAN,
            unrestricted()));

    conf.setPipeReceiverRequireUserIdentity(
        database(
            properties,
            "pipe_receiver_require_user_identity",
            conf.isPipeReceiverRequireUserIdentity(),
            BOOLEAN,
            unrestricted()));

    conf.setLoadDiskSelectStrategy(
        database(
            properties,
            "load_disk_select_strategy",
            ILoadDiskSelector.LoadDiskSelectorType.MIN_IO_FIRST.getValue(),
            STRING,
            oneOf(
                true,
                "MIN_IO_FIRST",
                "INHERIT_SYSTEM_MULTI_DISKS_SELECT_STRATEGY",
                "INHERIT_LOAD")));

    conf.setLoadDiskSelectStrategyForIoTV2AndPipe(
        database(
            properties,
            "load_disk_select_strategy_for_pipe_and_iotv2",
            ILoadDiskSelector.LoadDiskSelectorType.INHERIT_LOAD.getValue(),
            STRING,
            oneOf(
                true,
                "MIN_IO_FIRST",
                "INHERIT_SYSTEM_MULTI_DISKS_SELECT_STRATEGY",
                "INHERIT_LOAD")));

    conf.setLastCacheLoadStrategy(
        databaseText(
            properties,
            "last_cache_operation_on_load",
            LastCacheLoadStrategy.UPDATE.name(),
            enumType(LastCacheLoadStrategy.class),
            unrestricted()));

    conf.setCacheLastValuesForLoad(
        database(
            properties,
            "cache_last_values_for_load",
            conf.isCacheLastValuesForLoad(),
            BOOLEAN,
            unrestricted()));

    conf.setCacheLastValuesMemoryBudgetInByte(
        database(
            properties,
            "cache_last_values_memory_budget_in_byte",
            conf.getCacheLastValuesMemoryBudgetInByte(),
            LONG,
            nonNegative()));

    conf.setSkipFailedTableSchemaCheck(
        database(
            properties,
            "skip_failed_table_schema_check",
            conf.isSkipFailedTableSchemaCheck(),
            BOOLEAN,
            unrestricted()));

    conf.setLoadTsFileStatementSplitThreshold(
        database(
            properties,
            "load_tsfile_statement_split_threshold",
            conf.getLoadTsFileStatementSplitThreshold(),
            INT,
            positive()));

    conf.setLoadTsFileSubStatementBatchSize(
        database(
            properties,
            "load_tsfile_sub_statement_batch_size",
            conf.getLoadTsFileSubStatementBatchSize(),
            INT,
            positive()));
  }

  private void loadLoadTsFileHotModifiedProp(TrimProperties properties) throws IOException {
    conf.setLoadCleanupTaskExecutionDelayTimeSeconds(
        databaseText(
            properties,
            "load_clean_up_task_execution_delay_time_seconds",
            ConfigurationFileUtils.getConfigurationDefaultValue(
                "load_clean_up_task_execution_delay_time_seconds"),
            LONG,
            nonNegative()));

    conf.setLoadCleanupTaskIdleTimeoutSeconds(
        databaseText(
            properties,
            "load_clean_up_task_idle_timeout_seconds",
            ConfigurationFileUtils.getConfigurationDefaultValue(
                "load_clean_up_task_idle_timeout_seconds"),
            LONG,
            unrestricted()));

    conf.setLoadWriteThroughputBytesPerSecond(
        databaseText(
            properties,
            "load_write_throughput_bytes_per_second",
            ConfigurationFileUtils.getConfigurationDefaultValue(
                "load_write_throughput_bytes_per_second"),
            DOUBLE,
            unrestricted()));

    conf.setLoadTsFileWriteBufferSize(
        database(
            properties,
            "load_tsfile_write_buffer_size_in_byte",
            conf.getLoadTsFileWriteBufferSize(),
            INT,
            positive()));

    conf.setLoadTsFileAllowedDirs(
        Arrays.stream(
                database(
                        properties,
                        "load_tsfile_allowed_dirs",
                        ConfigurationFileUtils.getConfigurationDefaultValue(
                            "load_tsfile_allowed_dirs"),
                        STRING,
                        directories(",", true))
                    .trim()
                    .split(","))
            .filter(dir -> !dir.isEmpty())
            .toArray(String[]::new));
    conf.setLoadTsFileSourcePathCheckEnabled(
        database(
            properties,
            "load_tsfile_source_path_check_enable",
            conf.isLoadTsFileSourcePathCheckEnabled(),
            BOOLEAN,
            unrestricted()));

    conf.setLoadActiveListeningEnable(
        databaseText(
            properties,
            "load_active_listening_enable",
            ConfigurationFileUtils.getConfigurationDefaultValue("load_active_listening_enable"),
            BOOLEAN,
            unrestricted()));

    conf.setLoadActiveListeningDirs(
        Arrays.stream(
                database(
                        properties,
                        "load_active_listening_dirs",
                        String.join(
                            ",",
                            ConfigurationFileUtils.getConfigurationDefaultValue(
                                "load_active_listening_dirs")),
                        STRING,
                        directories(",", true))
                    .trim()
                    .split(","))
            .filter(dir -> !dir.isEmpty())
            .toArray(String[]::new));
    conf.setLoadActiveListeningFailDir(
        database(
            properties,
            "load_active_listening_fail_dir",
            ConfigurationFileUtils.getConfigurationDefaultValue("load_active_listening_fail_dir"),
            STRING,
            directory(true)));
    conf.setLoadActiveListeningFailDirMaxSizeInBytes(
        database(
            properties,
            "load_active_listening_fail_dir_max_size_in_bytes",
            conf.getLoadActiveListeningFailDirMaxSizeInBytes(),
            LONG,
            unrestricted()));
    conf.setLoadActiveListeningPipeDir(
        database(
            properties,
            "load_active_listening_pipe_dir",
            conf.getLoadActiveListeningPipeDir(),
            STRING,
            directory(true)));

    conf.setCopyToAllowedExportDirs(
        Arrays.stream(
                properties
                    .getProperty(
                        "copy_to_allowed_export_dirs",
                        ConfigurationFileUtils.getConfigurationDefaultValue(
                            "copy_to_allowed_export_dirs"))
                    .trim()
                    .split(","))
            .map(String::trim)
            .filter(dir -> !dir.isEmpty())
            .toArray(String[]::new));
    conf.setReadTsFileAllowedDirs(
        Arrays.stream(
                properties
                    .getProperty(
                        "read_tsfile_allowed_dirs",
                        ConfigurationFileUtils.getConfigurationDefaultValue(
                            "read_tsfile_allowed_dirs"))
                    .trim()
                    .split(","))
            .map(String::trim)
            .filter(dir -> !dir.isEmpty())
            .toArray(String[]::new));
    conf.setLoadTsFileSpiltPartitionMaxSize(
        database(
            properties,
            "load_tsfile_split_partition_max_size",
            conf.getLoadTsFileSpiltPartitionMaxSize(),
            INT,
            nonNegative()));

    conf.setLoadTsFileStatementSplitThreshold(
        database(
            properties,
            "load_tsfile_statement_split_threshold",
            conf.getLoadTsFileStatementSplitThreshold(),
            INT,
            positive()));

    conf.setLoadTsFileSubStatementBatchSize(
        database(
            properties,
            "load_tsfile_sub_statement_batch_size",
            conf.getLoadTsFileSubStatementBatchSize(),
            INT,
            positive()));

    conf.setSkipFailedTableSchemaCheck(
        database(
            properties,
            "skip_failed_table_schema_check",
            conf.isSkipFailedTableSchemaCheck(),
            BOOLEAN,
            unrestricted()));
  }

  private void loadPipeHotModifiedProp(TrimProperties properties) throws IOException {
    PipeDescriptor.loadPipeProps(commonDescriptor.getConfig(), properties, true);
    PipeDataNodeResourceManager.memory().notifyNextTsFileParserMemoryReservation();
    LoggerPeriodicalLogReducer.update();
  }

  @SuppressWarnings("squid:S3518") // "proportionSum" can't be zero
  private void loadUDFProps(TrimProperties properties) {
    String initialByteArrayLengthForMemoryControl =
        properties.getProperty("udf_initial_byte_array_length_for_memory_control");
    if (initialByteArrayLengthForMemoryControl != null) {
      commonDescriptor
          .getConfig()
          .setUdfInitialByteArrayLengthForMemoryControl(
              Integer.parseInt(initialByteArrayLengthForMemoryControl.trim()));
    }

    conf.setUdfDir(properties.getProperty("udf_lib_dir", conf.getUdfDir()));

    String memoryBudgetInMb = properties.getProperty("udf_memory_budget_in_mb");
    if (memoryBudgetInMb != null) {
      conf.setUdfMemoryBudgetInMB(
          (float)
              Math.min(
                  Float.parseFloat(memoryBudgetInMb.trim()),
                  0.2 * memoryConfig.getQueryEngineMemoryManager().getTotalMemorySizeInBytes()));
    }

    String readerTransformerCollectorMemoryProportion =
        properties.getProperty("udf_reader_transformer_collector_memory_proportion");
    String[] proportions;
    if (readerTransformerCollectorMemoryProportion != null) {
      proportions = readerTransformerCollectorMemoryProportion.split(":");
    } else {
      // Make the default proportion is 1:1:1
      proportions = new String[] {"1", "1", "1"};
    }
    int proportionSum = 0;
    for (String proportion : proportions) {
      proportionSum += Integer.parseInt(proportion.trim());
    }
    float maxMemoryAvailable = conf.getUdfMemoryBudgetInMB();
    try {
      conf.setUdfReaderMemoryBudgetInMB(
          maxMemoryAvailable * Integer.parseInt(proportions[0].trim()) / proportionSum);
      conf.setUdfTransformerMemoryBudgetInMB(
          maxMemoryAvailable * Integer.parseInt(proportions[1].trim()) / proportionSum);
      conf.setUdfCollectorMemoryBudgetInMB(
          maxMemoryAvailable * Integer.parseInt(proportions[2].trim()) / proportionSum);
    } catch (Exception e) {
      throw new RuntimeException(
          String.format(
              DataNodeMiscMessages
                  .MISC_EXCEPTION_EACH_SUBSECTION_OF_CONFIGURATION_ITEM_UDF_READER_TRANSFORMER_97CA8962,
              readerTransformerCollectorMemoryProportion),
          e);
    }
  }

  private void loadTriggerProps(TrimProperties properties) {
    conf.setTriggerDir(properties.getProperty("trigger_lib_dir", conf.getTriggerDir()).trim());
    conf.setRetryNumToFindStatefulTrigger(
        Integer.parseInt(
            properties.getProperty(
                "stateful_trigger_retry_num_when_not_found",
                Integer.toString(conf.getRetryNumToFindStatefulTrigger()))));

    int tlogBufferSize =
        Integer.parseInt(
            properties.getProperty("tlog_buffer_size", Integer.toString(conf.getTlogBufferSize())));
    if (tlogBufferSize > 0) {
      conf.setTlogBufferSize(tlogBufferSize);
    }

    conf.setTriggerForwardMaxQueueNumber(
        Integer.parseInt(
            properties.getProperty(
                "trigger_forward_max_queue_number",
                Integer.toString(conf.getTriggerForwardMaxQueueNumber()))));
    conf.setTriggerForwardMaxSizePerQueue(
        Integer.parseInt(
            properties.getProperty(
                "trigger_forward_max_size_per_queue",
                Integer.toString(conf.getTriggerForwardMaxSizePerQueue()))));
    conf.setTriggerForwardBatchSize(
        Integer.parseInt(
            properties.getProperty(
                "trigger_forward_batch_size",
                Integer.toString(conf.getTriggerForwardBatchSize()))));
    conf.setTriggerForwardHTTPPoolSize(
        Integer.parseInt(
            properties.getProperty(
                "trigger_forward_http_pool_size",
                Integer.toString(conf.getTriggerForwardHTTPPoolSize()))));
    conf.setTriggerForwardHTTPPOOLMaxPerRoute(
        Integer.parseInt(
            properties.getProperty(
                "trigger_forward_http_pool_max_per_route",
                Integer.toString(conf.getTriggerForwardHTTPPOOLMaxPerRoute()))));
    conf.setTriggerForwardMQTTPoolSize(
        Integer.parseInt(
            properties.getProperty(
                "trigger_forward_mqtt_pool_size",
                Integer.toString(conf.getTriggerForwardMQTTPoolSize()))));
  }

  private void loadPipeProps(TrimProperties properties) {
    conf.setPipeLibDir(
        database(properties, "pipe_lib_dir", conf.getPipeLibDir(), STRING, directory(true)));

    conf.setPipeReceiverFileDirs(
        Arrays.stream(
                databaseAlias(
                        properties,
                        "dn_pipe_receiver_file_dirs",
                        "pipe_receiver_file_dirs",
                        String.join(",", conf.getPipeReceiverFileDirs()),
                        STRING,
                        directories(",", true))
                    .split(","))
            .filter(dir -> !dir.isEmpty())
            .toArray(String[]::new));

    conf.setIotConsensusV2ReceiverFileDirs(
        Arrays.stream(
                properties
                    .getProperty(
                        "iot_consensus_v2_receiver_file_dirs",
                        String.join(",", conf.getIotConsensusV2ReceiverFileDirs()))
                    .trim()
                    .split(","))
            .filter(dir -> !dir.isEmpty())
            .toArray(String[]::new));

    conf.setIotConsensusV2DeletionFileDir(
        database(
            properties,
            "iot_consensus_v2_deletion_file_dir",
            conf.getIotConsensusV2DeletionFileDir(),
            STRING,
            directory(true)));
  }

  private void loadCQProps(TrimProperties properties) {
    conf.setContinuousQueryThreadNum(
        Integer.parseInt(
            properties.getProperty(
                "continuous_query_thread_num",
                Integer.toString(conf.getContinuousQueryThreadNum()))));
    if (conf.getContinuousQueryThreadNum() <= 0) {
      conf.setContinuousQueryThreadNum(Math.max(1, Runtime.getRuntime().availableProcessors() / 2));
    }

    conf.setContinuousQueryMinimumEveryInterval(
        DataNodeDateTimeUtils.convertDurationStrToLong(
            properties.getProperty("continuous_query_minimum_every_interval", "1s").trim(),
            CommonDescriptor.getInstance().getConfig().getTimestampPrecision(),
            false));
  }

  private void loadCqMinEveryIntervalInMs(TrimProperties properties) throws IOException {
    long cqMinEveryIntervalInMs =
        Long.parseLong(
            properties.getProperty(
                "continuous_query_min_every_interval_in_ms",
                String.valueOf(conf.getCqMinEveryIntervalInMs())));
    if (cqMinEveryIntervalInMs <= 0) {
      throw new IOException(
          DataNodeMiscMessages
                  .EXCEPTION_CONTINUOUS_QUERY_MIN_EVERY_INTERVAL_IN_MS_SHOULD_BE_GREATER_THAN_0_BUT_CURRENT_VALUE_IS_F9A1BEC4
              + cqMinEveryIntervalInMs
              + ".");
    }
    conf.setCqMinEveryIntervalInMs(cqMinEveryIntervalInMs);
  }

  private void loadReadConsistencyLevel(TrimProperties properties) throws IOException {
    String readConsistencyLevel =
        properties.getProperty(
            "read_consistency_level", conf.getReadConsistencyLevel().name().toLowerCase());
    if (!"strong".equals(readConsistencyLevel) && !"weak".equals(readConsistencyLevel)) {
      throw new IOException(
          String.format(
              DataNodeMiscMessages
                  .EXCEPTION_UNKNOWN_READ_CONSISTENCY_LEVEL_ARG_PLEASE_SET_TO_STRONG_OR_WEAK_8CF29949,
              readConsistencyLevel));
    }
    conf.setReadConsistencyLevel(readConsistencyLevel);
  }

  public void loadClusterProps(TrimProperties properties) throws IOException {
    String configNodeUrls = properties.getProperty(IoTDBConstant.DN_SEED_CONFIG_NODE);
    if (configNodeUrls == null) {
      configNodeUrls = properties.getProperty(IoTDBConstant.DN_TARGET_CONFIG_NODE_LIST);
      LOGGER.warn(
          DataNodeMiscMessages
              .MISC_LOG_THE_PARAMETER_DN_TARGET_CONFIG_NODE_LIST_HAS_BEEN_ABANDONED_6C0DE50B);
    }
    if (configNodeUrls != null) {
      try {
        configNodeUrls = configNodeUrls.trim();
        conf.setSeedConfigNode(NodeUrlUtils.parseTEndPointUrls(configNodeUrls).get(0));
      } catch (BadNodeUrlException e) {
        LOGGER.error(
            DataNodeMiscMessages
                .MISC_LOG_CONFIGNODES_ARE_SET_IN_WRONG_FORMAT_PLEASE_SET_THEM_LIKE_18E97679,
            e);
      }
    }

    conf.setInternalAddress(
        properties.getProperty(IoTDBConstant.DN_INTERNAL_ADDRESS, conf.getInternalAddress()));

    conf.setInternalPort(
        Integer.parseInt(
            properties.getProperty(
                IoTDBConstant.DN_INTERNAL_PORT, Integer.toString(conf.getInternalPort()))));

    conf.setDataRegionConsensusPort(
        Integer.parseInt(
            properties.getProperty(
                "dn_data_region_consensus_port",
                Integer.toString(conf.getDataRegionConsensusPort()))));

    conf.setSchemaRegionConsensusPort(
        Integer.parseInt(
            properties.getProperty(
                "dn_schema_region_consensus_port",
                Integer.toString(conf.getSchemaRegionConsensusPort()))));
    conf.setJoinClusterRetryIntervalMs(
        Long.parseLong(
            properties.getProperty(
                "dn_join_cluster_retry_interval_ms",
                Long.toString(conf.getJoinClusterRetryIntervalMs()))));
  }

  public void loadShuffleProps(TrimProperties properties) {
    conf.setMppDataExchangePort(
        Integer.parseInt(
            properties.getProperty(
                "dn_mpp_data_exchange_port", Integer.toString(conf.getMppDataExchangePort()))));
    conf.setMppDataExchangeCorePoolSize(
        Integer.parseInt(
            properties.getProperty(
                "mpp_data_exchange_core_pool_size",
                Integer.toString(conf.getMppDataExchangeCorePoolSize()))));
    conf.setMppDataExchangeMaxPoolSize(
        Integer.parseInt(
            properties.getProperty(
                "mpp_data_exchange_max_pool_size",
                Integer.toString(conf.getMppDataExchangeMaxPoolSize()))));
    conf.setMppDataExchangeKeepAliveTimeInMs(
        Integer.parseInt(
            properties.getProperty(
                "mpp_data_exchange_keep_alive_time_in_ms",
                Integer.toString(conf.getMppDataExchangeKeepAliveTimeInMs()))));

    loadMppDataExchangeMaxPayloadSize(properties);

    conf.setPartitionCacheSize(
        database(
            properties, "partition_cache_size", conf.getPartitionCacheSize(), INT, nonNegative()));

    commonConfig.setDriverTaskExecutionTimeSliceInMs(
        Integer.parseInt(
            properties.getProperty(
                "driver_task_execution_time_slice_in_ms",
                Integer.toString(commonConfig.getDriverTaskExecutionTimeSliceInMs()))));
  }

  private void loadMppDataExchangeMaxPayloadSize(TrimProperties properties) {
    int configuredSize =
        Integer.parseInt(
            properties.getProperty(
                "mpp_data_exchange_max_payload_size_in_bytes",
                Integer.toString(conf.getMppDataExchangeMaxPayloadSizeInBytes())));
    if (configuredSize <= 0) {
      LOGGER.warn(
          String.format(
              DataNodeMiscMessages
                  .LOG_MPP_DATA_EXCHANGE_MAX_PAYLOAD_SIZE_ARG_IS_NOT_POSITIVE_USING_DEFAULT_VALUE_ARG_1AA821B2,
              configuredSize,
              DEFAULT_MPP_DATA_EXCHANGE_MAX_PAYLOAD_SIZE_IN_BYTES));
      configuredSize = DEFAULT_MPP_DATA_EXCHANGE_MAX_PAYLOAD_SIZE_IN_BYTES;
    } else if (configuredSize < MIN_MPP_DATA_EXCHANGE_MAX_PAYLOAD_SIZE_IN_BYTES) {
      LOGGER.warn(
          String.format(
              DataNodeMiscMessages
                  .LOG_MPP_DATA_EXCHANGE_MAX_PAYLOAD_SIZE_ARG_IS_BELOW_MINIMUM_ALLOWED_VALUE_ARG_USING_ARG_794ABC76,
              configuredSize,
              MIN_MPP_DATA_EXCHANGE_MAX_PAYLOAD_SIZE_IN_BYTES,
              MIN_MPP_DATA_EXCHANGE_MAX_PAYLOAD_SIZE_IN_BYTES));
      configuredSize = MIN_MPP_DATA_EXCHANGE_MAX_PAYLOAD_SIZE_IN_BYTES;
    }
    int maxAllowedSize = conf.getThriftMaxFrameSize() - 1024;
    if (configuredSize > maxAllowedSize) {
      LOGGER.warn(
          String.format(
              DataNodeMiscMessages
                  .LOG_MPP_DATA_EXCHANGE_MAX_PAYLOAD_SIZE_ARG_EXCEEDS_MAXIMUM_ALLOWED_VALUE_ARG_USING_ARG_D9BF0BBC,
              configuredSize,
              maxAllowedSize,
              maxAllowedSize));
      configuredSize = maxAllowedSize;
    }
    conf.setMppDataExchangeMaxPayloadSizeInBytes(configuredSize);
  }

  /** Get default encode algorithm by data type */
  public TSEncoding getDefaultEncodingByType(TSDataType dataType) {
    return TypeServices.DEFAULT_ENCODING_BY_TYPE_SERVICE
        .call(Type.fromTsDataType(dataType))
        .apply(conf);
  }

  // These configurations are received from config node when registering
  public void loadGlobalConfig(TGlobalConfig globalConfig) {
    conf.setSeriesPartitionExecutorClass(globalConfig.getSeriesPartitionExecutorClass());
    conf.setSeriesPartitionSlotNum(globalConfig.getSeriesPartitionSlotNum());
    conf.setReadConsistencyLevel(globalConfig.getReadConsistencyLevel());
  }

  public void loadRatisConfig(TRatisConfig ratisConfig) {
    conf.setDataRatisConsensusLogAppenderBufferSizeMax(ratisConfig.getDataAppenderBufferSize());
    conf.setSchemaRatisConsensusLogAppenderBufferSizeMax(ratisConfig.getSchemaAppenderBufferSize());

    conf.setDataRatisConsensusSnapshotTriggerThreshold(
        ratisConfig.getDataSnapshotTriggerThreshold());
    conf.setSchemaRatisConsensusSnapshotTriggerThreshold(
        ratisConfig.getSchemaSnapshotTriggerThreshold());

    conf.setDataRatisConsensusLogUnsafeFlushEnable(ratisConfig.isDataLogUnsafeFlushEnable());
    conf.setSchemaRatisConsensusLogUnsafeFlushEnable(ratisConfig.isSchemaLogUnsafeFlushEnable());

    conf.setDataRatisConsensusLogForceSyncNum(ratisConfig.getDataRegionLogForceSyncNum());
    conf.setSchemaRatisConsensusLogForceSyncNum(ratisConfig.getSchemaRegionLogForceSyncNum());

    conf.setDataRatisConsensusLogSegmentSizeMax(ratisConfig.getDataLogSegmentSizeMax());
    conf.setSchemaRatisConsensusLogSegmentSizeMax(ratisConfig.getSchemaLogSegmentSizeMax());

    conf.setDataRatisConsensusGrpcFlowControlWindow(ratisConfig.getDataGrpcFlowControlWindow());
    conf.setSchemaRatisConsensusGrpcFlowControlWindow(ratisConfig.getSchemaGrpcFlowControlWindow());

    conf.setDataRatisConsensusGrpcLeaderOutstandingAppendsMax(
        ratisConfig.getDataRegionGrpcLeaderOutstandingAppendsMax());
    conf.setSchemaRatisConsensusGrpcLeaderOutstandingAppendsMax(
        ratisConfig.getSchemaRegionGrpcLeaderOutstandingAppendsMax());

    conf.setDataRatisConsensusLeaderElectionTimeoutMinMs(
        ratisConfig.getDataLeaderElectionTimeoutMin());
    conf.setSchemaRatisConsensusLeaderElectionTimeoutMinMs(
        ratisConfig.getSchemaLeaderElectionTimeoutMin());

    conf.setDataRatisConsensusLeaderElectionTimeoutMaxMs(
        ratisConfig.getDataLeaderElectionTimeoutMax());
    conf.setSchemaRatisConsensusLeaderElectionTimeoutMaxMs(
        ratisConfig.getSchemaLeaderElectionTimeoutMax());

    conf.setDataRatisConsensusRequestTimeoutMs(ratisConfig.getDataRequestTimeout());
    conf.setSchemaRatisConsensusRequestTimeoutMs(ratisConfig.getSchemaRequestTimeout());

    conf.setDataRatisConsensusMaxRetryAttempts(ratisConfig.getDataMaxRetryAttempts());
    conf.setDataRatisConsensusInitialSleepTimeMs(ratisConfig.getDataInitialSleepTime());
    conf.setDataRatisConsensusMaxSleepTimeMs(ratisConfig.getDataMaxSleepTime());

    conf.setSchemaRatisConsensusMaxRetryAttempts(ratisConfig.getSchemaMaxRetryAttempts());
    conf.setSchemaRatisConsensusInitialSleepTimeMs(ratisConfig.getSchemaInitialSleepTime());
    conf.setSchemaRatisConsensusMaxSleepTimeMs(ratisConfig.getSchemaMaxSleepTime());

    // Optional fields: an old ConfigNode (rolling upgrade) will not set them, in which case the
    // DataNode keeps its local default instead of overwriting it with 0.
    if (ratisConfig.isSetDataReconfigurationMaxRetryAttempts()) {
      conf.setDataRatisConsensusReconfigurationMaxRetryAttempts(
          ratisConfig.getDataReconfigurationMaxRetryAttempts());
    }
    if (ratisConfig.isSetSchemaReconfigurationMaxRetryAttempts()) {
      conf.setSchemaRatisConsensusReconfigurationMaxRetryAttempts(
          ratisConfig.getSchemaReconfigurationMaxRetryAttempts());
    }

    conf.setDataRatisConsensusPreserveWhenPurge(ratisConfig.getDataPreserveWhenPurge());
    conf.setSchemaRatisConsensusPreserveWhenPurge(ratisConfig.getSchemaPreserveWhenPurge());

    conf.setRatisFirstElectionTimeoutMinMs(ratisConfig.getFirstElectionTimeoutMin());
    conf.setRatisFirstElectionTimeoutMaxMs(ratisConfig.getFirstElectionTimeoutMax());

    conf.setSchemaRatisLogMax(ratisConfig.getSchemaRegionRatisLogMax());
    conf.setDataRatisLogMax(ratisConfig.getDataRegionRatisLogMax());

    conf.setSchemaRatisPeriodicSnapshotInterval(
        ratisConfig.getSchemaRegionPeriodicSnapshotInterval());
    conf.setDataRatisPeriodicSnapshotInterval(ratisConfig.getDataRegionPeriodicSnapshotInterval());

    conf.setRatisTransferLeaderTimeoutMs(ratisConfig.getRatisTransferLeaderTimeoutMs());
  }

  public void loadCQConfig(TCQConfig cqConfig) {
    conf.setCqMinEveryIntervalInMs(cqConfig.getCqMinEveryIntervalInMs());
  }

  public void reclaimConsensusMemory() {
    // first we need to release the memory allocated for consensus
    MemoryManager storageEngineMemoryManager = memoryConfig.getStorageEngineMemoryManager();
    MemoryManager consensusMemoryManager = memoryConfig.getConsensusMemoryManager();
    long newSize =
        storageEngineMemoryManager.getTotalMemorySizeInBytes()
            + consensusMemoryManager.getTotalMemorySizeInBytes();
    consensusMemoryManager.setTotalMemorySizeInBytes(0);
    storageEngineMemoryManager.setTotalMemorySizeInBytesWithReload(newSize);
    SystemInfo.getInstance().loadWriteMemory();
  }

  private static class IoTDBDescriptorHolder {

    private static final IoTDBDescriptor INSTANCE = new IoTDBDescriptor();

    private IoTDBDescriptorHolder() {}
  }
}
