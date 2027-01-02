/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.storageengine.dataregion;

import org.apache.iotdb.calc.exception.QueryProcessException;
import org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils;
import org.apache.iotdb.calc.utils.ObjectTypeUtils;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.common.rpc.thrift.TTimePartitionSlot;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.concurrent.IoTDBThreadPoolFactory;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.commons.exception.DiskSpaceInsufficientException;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.exception.MetadataLeaseFencedException;
import org.apache.iotdb.commons.exception.MetadataLeaseFencedException.LeaseFencedRetryPolicy;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.external.caffeine.cache.Cache;
import org.apache.iotdb.commons.external.caffeine.cache.Caffeine;
import org.apache.iotdb.commons.file.SystemFileFactory;
import org.apache.iotdb.commons.i18n.CommonMessages;
import org.apache.iotdb.commons.path.IFullPath;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.utils.DateTimeUtils;
import org.apache.iotdb.commons.schema.SchemaConstant;
import org.apache.iotdb.commons.schema.table.Audit;
import org.apache.iotdb.commons.schema.table.InformationSchema;
import org.apache.iotdb.commons.schema.table.TsFileTableSchemaUtil;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.service.metric.MetricService;
import org.apache.iotdb.commons.service.metric.PerformanceOverviewMetrics;
import org.apache.iotdb.commons.service.metric.enums.Metric;
import org.apache.iotdb.commons.service.metric.enums.Tag;
import org.apache.iotdb.commons.utils.RegionMigrationFileRemoveRateLimiter;
import org.apache.iotdb.commons.utils.RetryUtils;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.commons.utils.TimePartitionUtils;
import org.apache.iotdb.confignode.rpc.thrift.TDescTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TTableInfo;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.consensus.iot.IoTConsensus;
import org.apache.iotdb.consensus.iot.IoTConsensusServerImpl;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.consensus.DataRegionConsensusImpl;
import org.apache.iotdb.db.exception.BatchProcessException;
import org.apache.iotdb.db.exception.DataRegionException;
import org.apache.iotdb.db.exception.DataTypeInconsistentException;
import org.apache.iotdb.db.exception.DirectBufferMemoryAllocationException;
import org.apache.iotdb.db.exception.TsFileProcessorException;
import org.apache.iotdb.db.exception.WriteProcessException;
import org.apache.iotdb.db.exception.WriteProcessRejectException;
import org.apache.iotdb.db.exception.load.LoadFileException;
import org.apache.iotdb.db.exception.query.OutOfTTLException;
import org.apache.iotdb.db.exception.quota.ExceedQuotaException;
import org.apache.iotdb.db.exception.runtime.TableLostRuntimeException;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.pipe.consensus.deletion.DeletionResource;
import org.apache.iotdb.db.pipe.consensus.deletion.DeletionResource.Status;
import org.apache.iotdb.db.pipe.consensus.deletion.DeletionResourceManager;
import org.apache.iotdb.db.pipe.consensus.deletion.persist.PageCacheDeletionBuffer;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.listener.PipeInsertionDataNodeListener;
import org.apache.iotdb.db.protocol.client.ConfigNodeClient;
import org.apache.iotdb.db.protocol.client.ConfigNodeClientManager;
import org.apache.iotdb.db.protocol.client.ConfigNodeInfo;
import org.apache.iotdb.db.queryengine.common.DeviceContext;
import org.apache.iotdb.db.queryengine.execution.fragment.QueryContext;
import org.apache.iotdb.db.queryengine.metric.QueryResourceMetricSet;
import org.apache.iotdb.db.queryengine.plan.analyze.cache.schema.DataNodeTTLCache;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.load.LoadTsFileConsensusNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.ContinuousSameSearchIndexSeparatorNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.DeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertMultiTabletsNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowsNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowsOfOneDeviceNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalDeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.SearchNode;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.LastCacheLoadStrategy;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TreeDeviceSchemaCacheManager;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.db.schemaengine.table.ITableCache;
import org.apache.iotdb.db.service.SettleService;
import org.apache.iotdb.db.service.metrics.CompactionMetrics;
import org.apache.iotdb.db.service.metrics.DataNodeExceptionMetrics;
import org.apache.iotdb.db.service.metrics.FileMetrics;
import org.apache.iotdb.db.service.metrics.WritingMetrics;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.buffer.BloomFilterCache;
import org.apache.iotdb.db.storageengine.buffer.ChunkCache;
import org.apache.iotdb.db.storageengine.buffer.TimeSeriesMetadataCache;
import org.apache.iotdb.db.storageengine.dataregion.compaction.constant.CompactionTaskType;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.adaptor.CompactionComponentFactory;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.recover.CompactionRecoverManager;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.AbstractCompactionTask;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.RepairUnsortedFileCompactionTask;
import org.apache.iotdb.db.storageengine.dataregion.compaction.schedule.CompactionScheduleContext;
import org.apache.iotdb.db.storageengine.dataregion.compaction.schedule.CompactionScheduleTaskManager;
import org.apache.iotdb.db.storageengine.dataregion.compaction.schedule.CompactionScheduler;
import org.apache.iotdb.db.storageengine.dataregion.compaction.schedule.CompactionTaskManager;
import org.apache.iotdb.db.storageengine.dataregion.flush.CloseFileListener;
import org.apache.iotdb.db.storageengine.dataregion.flush.FlushListener;
import org.apache.iotdb.db.storageengine.dataregion.flush.FlushStatus;
import org.apache.iotdb.db.storageengine.dataregion.flush.TsFileFlushPolicy;
import org.apache.iotdb.db.storageengine.dataregion.memtable.IMemTable;
import org.apache.iotdb.db.storageengine.dataregion.memtable.ResidentSeriesCounter;
import org.apache.iotdb.db.storageengine.dataregion.memtable.TsFileProcessor;
import org.apache.iotdb.db.storageengine.dataregion.memtable.TsFileProcessorInfo;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.modification.SchemaDeletionModProgress;
import org.apache.iotdb.db.storageengine.dataregion.modification.TableDeletionEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.TagPredicate;
import org.apache.iotdb.db.storageengine.dataregion.modification.TreeDeletionEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.v1.ModificationFileV1;
import org.apache.iotdb.db.storageengine.dataregion.read.IQueryDataSource;
import org.apache.iotdb.db.storageengine.dataregion.read.QueryDataSource;
import org.apache.iotdb.db.storageengine.dataregion.read.QueryDataSourceForRegionScan;
import org.apache.iotdb.db.storageengine.dataregion.read.control.FileReaderManager;
import org.apache.iotdb.db.storageengine.dataregion.read.filescan.IFileScanHandle;
import org.apache.iotdb.db.storageengine.dataregion.read.filescan.impl.ClosedFileScanHandleImpl;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileID;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileManager;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResourceStatus;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.generator.TsFileNameGenerator;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex.ArrayDeviceTimeIndex;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex.FileTimeIndex;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex.FileTimeIndexCacheRecorder;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex.ITimeIndex;
import org.apache.iotdb.db.storageengine.dataregion.utils.fileTimeIndexCache.FileTimeIndexCacheReader;
import org.apache.iotdb.db.storageengine.dataregion.utils.tableDiskUsageIndex.TableDiskUsageIndex;
import org.apache.iotdb.db.storageengine.dataregion.utils.validate.TsFileValidator;
import org.apache.iotdb.db.storageengine.dataregion.wal.WALManager;
import org.apache.iotdb.db.storageengine.dataregion.wal.node.IWALNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.node.WALNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.recover.WALRecoverManager;
import org.apache.iotdb.db.storageengine.dataregion.wal.recover.file.SealedTsFileRecoverPerformer;
import org.apache.iotdb.db.storageengine.dataregion.wal.recover.file.UnsealedTsFileRecoverPerformer;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALMode;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.listener.WALFlushListener;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.listener.WALRecoverListener;
import org.apache.iotdb.db.storageengine.load.LoadTsFileManager;
import org.apache.iotdb.db.storageengine.load.disk.ILoadDiskSelector;
import org.apache.iotdb.db.storageengine.load.limiter.LoadTsFileRateLimiter;
import org.apache.iotdb.db.storageengine.load.util.LoadUtil;
import org.apache.iotdb.db.storageengine.rescon.disk.TierManager;
import org.apache.iotdb.db.storageengine.rescon.memory.SystemInfo;
import org.apache.iotdb.db.storageengine.rescon.memory.TimePartitionInfo;
import org.apache.iotdb.db.storageengine.rescon.memory.TimePartitionManager;
import org.apache.iotdb.db.storageengine.rescon.memory.TsFileResourceManager;
import org.apache.iotdb.db.storageengine.rescon.quotas.DataNodeSpaceQuotaManager;
import org.apache.iotdb.db.tools.DelayAnalyzer;
import org.apache.iotdb.db.tools.settle.TsFileAndModSettleTool;
import org.apache.iotdb.db.utils.CommonUtils;
import org.apache.iotdb.db.utils.EncryptDBUtils;
import org.apache.iotdb.db.utils.ModificationUtils;
import org.apache.iotdb.metrics.utils.MetricLevel;
import org.apache.iotdb.mpp.rpc.thrift.TDropTableModProgress;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.io.BaseEncoding;
import org.apache.thrift.TException;
import org.apache.tsfile.exception.write.PageException;
import org.apache.tsfile.external.commons.io.FileUtils;
import org.apache.tsfile.external.commons.lang3.tuple.Triple;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.IDeviceID.Factory;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.fileSystem.FSFactoryProducer;
import org.apache.tsfile.fileSystem.FSType;
import org.apache.tsfile.fileSystem.fsFactory.FSFactory;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.read.reader.TsFileLastReader;
import org.apache.tsfile.utils.FSUtils;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.writer.RestorableTsFileIOWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.iotdb.commons.conf.IoTDBConstant.FILE_NAME_SEPARATOR;
import static org.apache.iotdb.commons.utils.PathUtils.isTableModelDatabase;
import static org.apache.iotdb.db.queryengine.metric.QueryResourceMetricSet.SEQUENCE_TSFILE;
import static org.apache.iotdb.db.queryengine.metric.QueryResourceMetricSet.UNSEQUENCE_TSFILE;
import static org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource.BROKEN_SUFFIX;
import static org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource.RESOURCE_SUFFIX;
import static org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource.TEMP_SUFFIX;
import static org.apache.tsfile.common.constant.TsFileConstant.TSFILE_SUFFIX;

/**
 * For sequence data, a {@link DataRegion} has some {@link TsFileProcessor}s, in which there is only
 * one {@link TsFileProcessor} in the working status. <br>
 *
 * <p>There are two situations to set the working {@link TsFileProcessor} to closing status:<br>
 *
 * <p>(1) when inserting data into the {@link TsFileProcessor}, and the {@link TsFileProcessor}
 * shouldFlush() (or shouldClose())<br>
 *
 * <p>(2) someone calls syncCloseAllWorkingTsFileProcessors(). (up to now, only flush command from
 * cli will call this method)<br>
 *
 * <p>UnSequence data has the similar process as above.
 *
 * <p>When a sequence {@link TsFileProcessor} is submitted to be flushed, the
 * updateLatestFlushTimeCallback() method will be called as a callback.<br>
 *
 * <p>When a {@link TsFileProcessor} is closed, the closeUnsealedTsFileProcessorCallBack() method
 * will be called as a callback.
 */
public class DataRegion implements IDataRegionForQuery {
  private static final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
  private static final Logger DEBUG_LOGGER = LoggerFactory.getLogger("QUERY_DEBUG");

  /**
   * All newly generated chunks after merge have version number 0, so we set merged Modification
   * file version to 1 to take effect.
   */
  private static final int MERGE_MOD_START_VERSION_NUM = 1;

  private static final Logger logger = LoggerFactory.getLogger(DataRegion.class);
  private static final String LOAD_PENDING_SUFFIX = ".load-pending";

  /**
   * A read write lock for guaranteeing concurrent safety when accessing all fields in this class
   * (i.e., schema, (un)sequenceFileList, work(un)SequenceTsFileProcessor,
   * closing(Un)SequenceTsFileProcessor, latestTimeForEachDevice, and
   * partitionLatestFlushedTimeForEachDevice)
   */
  private final ReentrantReadWriteLock insertLock = new ReentrantReadWriteLock();

  // Accessed only under insertLock's write lock; stopping permanently closes write admission.
  private boolean ioTConsensusWritesStopped;
  // Table deletions release insertLock while updating sealed files. Drain that work, including
  // its WAL separator, without extending the insert critical section over mod-file I/O.
  private int ongoingIoTConsensusDeletions;
  private final Condition ioTConsensusDeletionsDrained = insertLock.writeLock().newCondition();

  /** Condition to safely delete data region. */
  private final Condition deletedCondition = insertLock.writeLock().newCondition();

  /** Data region has been deleted or not. */
  private volatile boolean deleted = false;

  private final Map<Long, SchemaDeletionModProgress> modFileDeletionProgress =
      new ConcurrentHashMap<>();

  /** closeStorageGroupCondition is used to wait for all currently closing TsFiles to be done. */
  private final Object closeDatabaseCondition = new Object();

  /** time partition id in the database -> {@link TsFileProcessor} for this time partition. */
  private final TreeMap<Long, TsFileProcessor> workSequenceTsFileProcessors = new TreeMap<>();

  /** time partition id in the database -> {@link TsFileProcessor} for this time partition. */
  private final TreeMap<Long, TsFileProcessor> workUnsequenceTsFileProcessors = new TreeMap<>();

  /** sequence {@link TsFileProcessor}s which are closing. */
  private final Set<TsFileProcessor> closingSequenceTsFileProcessor = ConcurrentHashMap.newKeySet();

  /** unsequence {@link TsFileProcessor}s which are closing. */
  private final Set<TsFileProcessor> closingUnSequenceTsFileProcessor =
      ConcurrentHashMap.newKeySet();

  /** data region id. */
  private final String dataRegionIdString;

  private final DataRegionId dataRegionId;

  /** database name. */
  private final String databaseName;

  /** data region system directory. */
  private File dataRegionSysDir;

  /** manage seqFileList and unSeqFileList. */
  private final TsFileManager tsFileManager;

  /** LOAD state is isolated by DataRegion and initialized only when this Region handles LOAD. */
  private volatile LoadTsFileManager loadTsFileManager;

  /** manage tsFileResource degrade. */
  private final TsFileResourceManager tsFileResourceManager = TsFileResourceManager.getInstance();

  /** file system factory (local or hdfs). */
  private final FSFactory fsFactory = FSFactoryProducer.getFSFactory();

  /** File flush policy. */
  private TsFileFlushPolicy fileFlushPolicy;

  /**
   * The max file versions in each partition. By recording this, if several IoTDB instances have the
   * same policy of closing file and their ingestion is identical, then files of the same version in
   * different IoTDB instance will have identical data, providing convenience for data comparison
   * across different instances. partition number -> max version number
   */
  private Map<Long, Long> partitionMaxFileVersions = new ConcurrentHashMap<>();

  private static final Cache<TableSchemaCacheKey, Triple<Long, Long, TableSchema>>
      TABLE_SCHEMA_CACHE =
          Caffeine.newBuilder()
              .maximumWeight(
                  IoTDBDescriptor.getInstance().getConfig().getDataNodeTableSchemaCacheSize())
              .weigher(
                  (TableSchemaCacheKey k, Triple<Long, Long, TableSchema> v) ->
                      (int)
                          (PipeMemoryWeightUtil.calculateTableSchemaBytesUsed(v.getRight())
                              + 2 * Long.BYTES))
              .build();

  private static final int TABLE_SCHEMA_RESOLUTION_MAX_ATTEMPTS = 3;

  /** database info for mem control. */
  private final DataRegionInfo dataRegionInfo;

  /** whether it's ready from recovery. */
  private boolean isReady = false;

  private List<Callable<Void>> asyncTsFileResourceRecoverTaskList;

  /** close file listeners. */
  private List<CloseFileListener> customCloseFileListeners = Collections.emptyList();

  /** flush listeners. */
  private List<FlushListener> customFlushListeners = Collections.emptyList();

  private final ILastFlushTimeMap lastFlushTimeMap;

  // Known design trade-off: retain a version for every partition that has had a flush-time
  // change for the lifetime of this DataRegion. TimePartitionManager may remove or degrade the
  // watermark entry while an in-flight write still compares its version snapshot. Retaining the
  // counter prevents the observed version from resetting and hiding a later change. The
  // per-partition metadata cost is accepted and released with the DataRegion.
  private final Map<Long, Long> lastFlushTimeVersionByPartition = new ConcurrentHashMap<>();
  private final AtomicLong lastFlushTimeVersionEpoch = new AtomicLong();
  private final Set<Long> pendingFlushTimeMapDegradations = ConcurrentHashMap.newKeySet();

  /**
   * Record the insertWriteLock in SG is being hold by which method, it will be empty string if no
   * one holds the insertWriteLock.
   */
  private String insertWriteLockHolder = "";

  private volatile long directBufferMemoryCost = 0;

  private final AtomicBoolean isCompactionSelecting = new AtomicBoolean(false);

  private static final QueryResourceMetricSet QUERY_RESOURCE_METRIC_SET =
      QueryResourceMetricSet.getInstance();

  private static final PerformanceOverviewMetrics PERFORMANCE_OVERVIEW_METRICS =
      PerformanceOverviewMetrics.getInstance();
  private final ExecutorService upgradeModFileThreadPool;

  private final ResidentSeriesCounter residentSeriesCounter =
      new ResidentSeriesCounter(insertLock.readLock());

  private final DataRegionMetrics metrics;

  private ILoadDiskSelector ordinaryLoadDiskSelector;
  private ILoadDiskSelector pipeAndIoTV2LoadDiskSelector;

  private final boolean isTableModel;

  /** Delay analyzer for tracking data arrival delays and calculating safe watermarks */
  private final DelayAnalyzer delayAnalyzer;

  /**
   * Construct a database processor.
   *
   * @param systemDir system dir path
   * @param dataRegionIdString data region id e.g. 1
   * @param fileFlushPolicy file flush policy
   * @param databaseName database name e.g. root.sg1
   */
  public DataRegion(
      String systemDir,
      String dataRegionIdString,
      TsFileFlushPolicy fileFlushPolicy,
      String databaseName)
      throws DataRegionException {
    this.dataRegionIdString = dataRegionIdString;
    this.dataRegionId = new DataRegionId(Integer.parseInt(dataRegionIdString));
    this.databaseName = databaseName;
    this.dataRegionInfo = new DataRegionInfo(this);
    this.fileFlushPolicy = fileFlushPolicy;
    this.isTableModel = isTableModelDatabase(databaseName);
    this.delayAnalyzer =
        config.isEnableDelayAnalyzer()
            ? new DelayAnalyzer(
                config.getDelayAnalyzerWindowSize(),
                config.getDelayAnalyzerMinWindowSize(),
                config.getDelayAnalyzerMaxWindowSize(),
                config.getDelayAnalyzerConfidenceLevel())
            : null;
    acquireDirectBufferMemory();
    ExecutorService createdUpgradeModFileThreadPool = null;
    boolean tableDiskUsageIndexRegistered = false;
    try {
      dataRegionSysDir = SystemFileFactory.INSTANCE.getFile(systemDir, dataRegionIdString);
      this.tsFileManager =
          new TsFileManager(databaseName, dataRegionIdString, dataRegionSysDir.getPath());
      if (dataRegionSysDir.mkdirs()) {
        logger.info(
            StorageEngineMessages
                .STORAGE_LOG_DATABASE_SYSTEM_DIRECTORY_DOESN_T_EXIST_CREATE_IT_9C0E7C68,
            dataRegionSysDir.getPath());
      } else if (!dataRegionSysDir.exists()) {
        logger.error(StorageEngineMessages.CREATE_DB_SYSTEM_DIR_FAILED, dataRegionSysDir.getPath());
      }

      // Must be initialized before recover(): during recovery, `this` is published to
      // TimePartitionManager through TimePartitionInfo (before this region is registered in
      // StorageEngine), and other threads may call degradeFlushTimeMap() on it.
      // TimePartitionManager
      // synchronizes registration and degradation on the same monitor, and lastFlushTimeMap is
      // final, so those threads always see a fully initialized map.
      lastFlushTimeMap = new HashLastFlushTimeMap();
      createdUpgradeModFileThreadPool =
          IoTDBThreadPoolFactory.newSingleThreadExecutor(
              databaseName + "-" + dataRegionIdString + "-UpgradeMod");
      upgradeModFileThreadPool = createdUpgradeModFileThreadPool;

      tableDiskUsageIndexRegistered = isTableModel;
      TableDiskUsageIndex.getInstance().registerRegion(this);

      // recover tsfiles unless consensus protocol is ratis and storage engine is not ready
      if (config.getDataRegionConsensusProtocolClass().equals(ConsensusFactory.RATIS_CONSENSUS)
          && !StorageEngine.getInstance().isReadyForReadAndWrite()) {
        logger.debug(
            StorageEngineMessages
                .STORAGE_LOG_SKIP_RECOVERING_DATA_REGION_WHEN_CONSENSUS_PROTOCOL_IS_RATIS_43A6A699,
            databaseName,
            dataRegionIdString);
        for (String fileFolder : TierManager.getInstance().getAllFilesFolders()) {
          File dataRegionFolder =
              fsFactory.getFile(fileFolder, databaseName + File.separator + dataRegionIdString);
          try {
            fsFactory.deleteDirectory(dataRegionFolder.getPath());
          } catch (IOException e) {
            logger.error(
                StorageEngineMessages
                    .STORAGE_LOG_EXCEPTION_OCCURS_WHEN_DELETING_DATA_REGION_FOLDER_FOR_8ABCF5D1,
                databaseName,
                dataRegionIdString,
                e);
          }
          if (FSUtils.getFSType(dataRegionFolder) == FSType.LOCAL) {
            if (dataRegionFolder.mkdirs()) {
              logger.info(
                  StorageEngineMessages
                      .STORAGE_LOG_DATA_REGION_DIRECTORY_DOESN_T_EXIST_CREATE_IT_EFB0AE77,
                  dataRegionFolder.getPath());
            } else if (!dataRegionFolder.exists()) {
              logger.error(
                  StorageEngineMessages.CREATE_DATA_REGION_DIR_FAILED, dataRegionFolder.getPath());
            }
          }
        }
      } else {
        asyncTsFileResourceRecoverTaskList = new ArrayList<>();
        recover();
      }

      initDiskSelector();

      this.metrics = new DataRegionMetrics(this);
      MetricService.getInstance().addMetricSet(metrics);
    } catch (DataRegionException | RuntimeException | Error e) {
      if (tableDiskUsageIndexRegistered) {
        try {
          TableDiskUsageIndex.getInstance().remove(databaseName, dataRegionId.getId());
        } catch (RuntimeException | Error cleanupException) {
          if (cleanupException != e) {
            e.addSuppressed(cleanupException);
          }
        }
      }
      try {
        FileTimeIndexCacheRecorder.getInstance().removeFileTimeIndexCache(dataRegionId.getId());
      } catch (RuntimeException | Error cleanupException) {
        if (cleanupException != e) {
          e.addSuppressed(cleanupException);
        }
      }
      try {
        FileTimeIndexCacheRecorder.getInstance().removeFileTimeIndexCache(dataRegionId.getId());
      } catch (RuntimeException | Error cleanupException) {
        if (cleanupException != e) {
          e.addSuppressed(cleanupException);
        }
      }
      try {
        FileMetrics.getInstance().deleteRegion(databaseName, dataRegionIdString);
      } catch (RuntimeException | Error cleanupException) {
        if (cleanupException != e) {
          e.addSuppressed(cleanupException);
        }
      }
      try {
        CompactionScheduleTaskManager.getInstance().unregisterDataRegion(this);
      } catch (RuntimeException | Error cleanupException) {
        if (cleanupException != e) {
          e.addSuppressed(cleanupException);
        }
      }
      if (createdUpgradeModFileThreadPool != null) {
        try {
          createdUpgradeModFileThreadPool.shutdownNow();
        } catch (RuntimeException | Error cleanupException) {
          if (cleanupException != e) {
            e.addSuppressed(cleanupException);
          }
        }
      }
      try {
        releaseDirectBufferMemory();
      } catch (RuntimeException | Error cleanupException) {
        if (cleanupException != e) {
          e.addSuppressed(cleanupException);
        }
      }
      throw e;
    }
  }

  @TestOnly
  public DataRegion(String databaseName, String dataRegionIdString) {
    this.databaseName = databaseName;
    this.isTableModel = isTableModelDatabase(databaseName);
    this.dataRegionIdString = dataRegionIdString;
    this.dataRegionId = new DataRegionId(Integer.parseInt(this.dataRegionIdString));
    this.dataRegionInfo = new DataRegionInfo(this);
    this.tsFileManager = new TsFileManager(databaseName, dataRegionIdString, "");
    this.lastFlushTimeMap = new HashLastFlushTimeMap();
    this.partitionMaxFileVersions = new HashMap<>();
    partitionMaxFileVersions.put(0L, 0L);
    upgradeModFileThreadPool = null;
    this.metrics = new DataRegionMetrics(this);
    this.delayAnalyzer =
        config.isEnableDelayAnalyzer()
            ? new DelayAnalyzer(
                config.getDelayAnalyzerWindowSize(),
                config.getDelayAnalyzerMinWindowSize(),
                config.getDelayAnalyzerMaxWindowSize(),
                config.getDelayAnalyzerConfidenceLevel())
            : null;

    initDiskSelector();
  }

  private void initDiskSelector() {
    final ILoadDiskSelector.DiskDirectorySelector selector =
        (sourceDirectory, fileName, tierLevel) -> {
          try {
            return TierManager.getInstance()
                .getFolderManager(tierLevel, false)
                .getNextWithRetry(folder -> fsFactory.getFile(folder, fileName));
          } catch (DiskSpaceInsufficientException e) {
            throw e;
          } catch (Exception e) {
            throw new LoadFileException(
                String.format(
                    StorageEngineMessages
                        .STORAGE_EXCEPTION_STORAGE_ALLOCATION_FAILED_FOR_S_TIER_D_E2C94F74,
                    fileName,
                    tierLevel),
                e);
          }
        };

    final String[] dirs =
        Arrays.stream(config.getTierDataDirs()[0])
            .map(v -> fsFactory.getFile(v, IoTDBConstant.UNSEQUENCE_FOLDER_NAME).getPath())
            .toArray(String[]::new);
    ordinaryLoadDiskSelector =
        ILoadDiskSelector.initDiskSelector(config.getLoadDiskSelectStrategy(), dirs, selector);
    pipeAndIoTV2LoadDiskSelector =
        ILoadDiskSelector.initDiskSelector(
            config.getLoadDiskSelectStrategyForIoTV2AndPipe(), dirs, selector);
  }

  @Override
  public String getDatabaseName() {
    return databaseName;
  }

  public LoadTsFileManager getLoadTsFileManager() {
    LoadTsFileManager manager = loadTsFileManager;
    if (manager == null) {
      synchronized (this) {
        manager = loadTsFileManager;
        if (manager == null) {
          manager = new LoadTsFileManager(this);
          loadTsFileManager = manager;
        }
      }
    }
    if (deleted) {
      // The region went away: it takes no LOAD work, and the manager is stopped for good. A manager
      // created in this window stops itself here, the one stopLoadTsFileManager saw was stopped by
      // it.
      manager.stop();
      throw new IllegalStateException(
          String.format(
              StorageEngineMessages
                  .STORAGE_EXCEPTION_REGION_ARG_IS_DELETED_SO_IT_TAKES_NO_LOAD_WORK_6E05108F,
              databaseName + "-" + dataRegionIdString));
    }
    return manager;
  }

  public Optional<LoadTsFileManager> getLoadTsFileManagerIfPresent() {
    return Optional.ofNullable(loadTsFileManager);
  }

  /** Stops the LOAD manager of this region for good. The manager stays published. */
  public void stopLoadTsFileManager() {
    final LoadTsFileManager manager = loadTsFileManager;
    if (manager != null) {
      manager.stop();
    }
  }

  public List<LoadTsFileConsensusNode.PieceRef> writeLoadTsFilePiece(
      final LoadTsFileConsensusNode node) throws IOException, PageException {
    return getLoadTsFileManager().writePiece(node);
  }

  public boolean writeLoadTsFilePrepare(
      final LoadTsFileConsensusNode node,
      final Map<TTimePartitionSlot, ProgressIndex> timePartitionProgressIndexMap)
      throws IOException, LoadFileException {
    return getLoadTsFileManager().prepare(node, timePartitionProgressIndexMap);
  }

  public boolean writeLoadTsFileCommit(
      final LoadTsFileConsensusNode node,
      final Map<TTimePartitionSlot, ProgressIndex> timePartitionProgressIndexMap)
      throws IOException, LoadFileException {
    return getLoadTsFileManager().loadAll(node, timePartitionProgressIndexMap);
  }

  public void writeLoadTsFileAbort(final LoadTsFileConsensusNode node) throws IOException {
    getLoadTsFileManager().deleteAll(node);
  }

  public boolean isTableModel() {
    return isTableModel;
  }

  public boolean isReady() {
    return isReady;
  }

  public List<Callable<Void>> getAsyncTsFileResourceRecoverTaskList() {
    return asyncTsFileResourceRecoverTaskList;
  }

  public void clearAsyncTsFileResourceRecoverTaskList() {
    asyncTsFileResourceRecoverTaskList.clear();
  }

  /** this class is used to store recovering context. */
  private class DataRegionRecoveryContext {

    /** number of files to be recovered. */
    private final long numOfFilesToRecover;

    /** number of already recovered files. */
    private long recoveredFilesNum;

    /** last recovery log time. */
    private long lastLogTime;

    /**
     * If the node stops after recording MemTable flushes in the WAL checkpoint but before writing
     * the {@code .resource} files, two time partitions of this region can both have unsealed
     * TsFiles with no WAL to replay. {@code WALRecoverManager.asyncRecoverLeftTsFiles()} submits
     * one task per such file, so their completion callbacks can append here concurrently. A lost
     * append would leave a recovered file out of {@link TsFileManager} even if its listener reports
     * success.
     */
    private final List<UnsealedTsFileRecoverPerformer> recoverPerformers =
        Collections.synchronizedList(new ArrayList<>());

    public DataRegionRecoveryContext(long numOfFilesToRecover) {
      this.numOfFilesToRecover = numOfFilesToRecover;
      this.recoveredFilesNum = 0;
      this.lastLogTime = System.currentTimeMillis();
    }

    public void incrementRecoveredFilesNum() {
      recoveredFilesNum++;
      if (recoveredFilesNum < numOfFilesToRecover) {
        if (System.currentTimeMillis() - lastLogTime > config.getRecoveryLogIntervalInMs()) {
          logger.info(
              StorageEngineMessages.STORAGE_LOG_THE_TSFILES_OF_DATA_REGION_HAS_RECOVERED_E17384CF,
              databaseName,
              dataRegionIdString,
              recoveredFilesNum,
              numOfFilesToRecover);
          lastLogTime = System.currentTimeMillis();
        }
      } else {
        logger.info(
            StorageEngineMessages
                .STORAGE_LOG_THE_TSFILES_OF_DATA_REGION_HAS_RECOVERED_COMPLETELY_0D79FC83,
            databaseName,
            dataRegionIdString,
            numOfFilesToRecover,
            numOfFilesToRecover);
      }
    }
  }

  /** recover from file */
  @SuppressWarnings({"squid:S3776", "squid:S6541"}) // Suppress high Cognitive Complexity warning
  private void recover() throws DataRegionException {
    try {
      recoverCompaction();
    } catch (Exception e) {
      throw new DataRegionException(e);
    }

    try {
      // collect candidate TsFiles from sequential and unsequential data directory
      // split by partition so that we can find the last file of each partition and decide to
      // close it or not
      Map<Long, List<TsFileResource>> partitionTmpSeqTsFiles =
          getAllFiles(TierManager.getInstance().getAllLocalSequenceFileFolders());
      Map<Long, List<TsFileResource>> partitionTmpUnseqTsFiles =
          getAllFiles(TierManager.getInstance().getAllLocalUnSequenceFileFolders());
      DataRegionRecoveryContext dataRegionRecoveryContext =
          new DataRegionRecoveryContext(
              partitionTmpSeqTsFiles.values().stream().mapToLong(List::size).sum()
                  + partitionTmpUnseqTsFiles.values().stream().mapToLong(List::size).sum());
      // submit unsealed TsFiles to recover
      List<WALRecoverListener> recoverListeners = new ArrayList<>();
      for (List<TsFileResource> value : partitionTmpSeqTsFiles.values()) {
        // tsFiles without resource file are unsealed
        for (TsFileResource resource : value) {
          if (resource.resourceFileExists()) {
            FileMetrics.getInstance().addTsFile(resource);
            if (ModificationFile.getExclusiveMods(resource.getTsFile()).exists()) {
              // update mods file metrics
              resource.getExclusiveModFile();
            } else {
              resource.upgradeModFile(upgradeModFileThreadPool);
            }
          }
        }
        while (!value.isEmpty()) {
          TsFileResource tsFileResource = value.get(value.size() - 1);
          if (tsFileResource.resourceFileExists()) {
            break;
          } else {
            value.remove(value.size() - 1);
            WALRecoverListener recoverListener =
                recoverUnsealedTsFile(tsFileResource, dataRegionRecoveryContext, true);
            if (recoverListener != null) {
              recoverListeners.add(recoverListener);
            }
          }
        }
      }
      for (List<TsFileResource> unseqTsFiles : partitionTmpUnseqTsFiles.values()) {
        List<TsFileResource> unsealedTsFiles = new ArrayList<>();
        // tsFiles without resource file are unsealed
        for (TsFileResource resource : unseqTsFiles) {
          if (resource.resourceFileExists()) {
            FileMetrics.getInstance().addTsFile(resource);
          } else {
            WALRecoverListener recoverListener =
                recoverUnsealedTsFile(resource, dataRegionRecoveryContext, false);
            if (recoverListener != null) {
              recoverListeners.add(recoverListener);
            }
            unsealedTsFiles.add(resource);
          }
          if (ModificationFile.getExclusiveMods(resource.getTsFile()).exists()) {
            // update mods file metrics
            resource.getExclusiveModFile();
          } else {
            resource.upgradeModFile(upgradeModFileThreadPool);
          }
        }
        unseqTsFiles.removeAll(unsealedTsFiles);
      }
      // signal wal recover manager to recover this region's files
      WALRecoverManager.getInstance().getAllDataRegionScannedLatch().countDown();
      // recover sealed TsFiles
      if (!partitionTmpSeqTsFiles.isEmpty() || !partitionTmpUnseqTsFiles.isEmpty()) {
        File logFile = SystemFileFactory.INSTANCE.getFile(dataRegionSysDir, "FileTimeIndexCache_0");
        Map<TsFileID, FileTimeIndex> fileTimeIndexMap = new HashMap<>();
        if (logFile.exists()) {
          try {
            FileTimeIndexCacheReader logReader =
                new FileTimeIndexCacheReader(logFile, dataRegionIdString);
            logReader.read(fileTimeIndexMap);
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        }
        for (Entry<Long, List<TsFileResource>> partitionFiles : partitionTmpSeqTsFiles.entrySet()) {
          Callable<Void> asyncRecoverTask =
              recoverFilesInPartition(
                  partitionFiles.getKey(),
                  dataRegionRecoveryContext,
                  partitionFiles.getValue(),
                  fileTimeIndexMap,
                  true);
          if (asyncRecoverTask != null) {
            asyncTsFileResourceRecoverTaskList.add(asyncRecoverTask);
          }
        }
        for (Entry<Long, List<TsFileResource>> partitionFiles :
            partitionTmpUnseqTsFiles.entrySet()) {
          Callable<Void> asyncRecoverTask =
              recoverFilesInPartition(
                  partitionFiles.getKey(),
                  dataRegionRecoveryContext,
                  partitionFiles.getValue(),
                  fileTimeIndexMap,
                  false);
          if (asyncRecoverTask != null) {
            asyncTsFileResourceRecoverTaskList.add(asyncRecoverTask);
          }
        }
      }
      // wait until all unsealed TsFiles have been recovered
      for (WALRecoverListener recoverListener : recoverListeners) {
        if (recoverListener.waitForResult() == WALRecoverListener.Status.FAILURE) {
          logger.error(
              StorageEngineMessages.STORAGE_LOG_FAIL_TO_RECOVER_UNSEALED_TSFILE_SKIP_IT_CA576205,
              recoverListener.getFilePath(),
              recoverListener.getCause());
        }
        // update VSGRecoveryContext
        dataRegionRecoveryContext.incrementRecoveredFilesNum();
      }
      // toArray() holds the list lock only while copying references. Sort the snapshot so older
      // files update flush times first, and run file validation and registration outside the lock.
      UnsealedTsFileRecoverPerformer[] recoveredPerformers =
          dataRegionRecoveryContext.recoverPerformers.toArray(
              new UnsealedTsFileRecoverPerformer[0]);
      Arrays.sort(
          recoveredPerformers,
          (p1, p2) ->
              compareFileName(
                  p1.getTsFileResource().getTsFile(), p2.getTsFileResource().getTsFile()));
      for (UnsealedTsFileRecoverPerformer recoverPerformer : recoveredPerformers) {
        recoverUnsealedTsFileCallBack(recoverPerformer);
      }
      for (TsFileResource resource : tsFileManager.getTsFileList(true)) {
        long partitionNum = resource.getTimePartition();
        updatePartitionFileVersion(partitionNum, resource.getVersion());
      }
      for (TsFileResource resource : tsFileManager.getTsFileList(false)) {
        long partitionNum = resource.getTimePartition();
        updatePartitionFileVersion(partitionNum, resource.getVersion());
      }
    } catch (IOException e) {
      throw new DataRegionException(e);
    }

    if (asyncTsFileResourceRecoverTaskList.isEmpty()) {
      initCompactionSchedule();
    }

    if (StorageEngine.getInstance().isReadyForReadAndWrite()) {
      if (config.getDataRegionConsensusProtocolClass().equals(ConsensusFactory.IOT_CONSENSUS_V2)) {
        IWALNode walNode =
            WALManager.getInstance()
                .applyForWALNode(databaseName + FILE_NAME_SEPARATOR + dataRegionIdString);
        if (walNode instanceof WALNode) {
          walNode.setSafelyDeletedSearchIndex(Long.MAX_VALUE);
        }
      }
      logger.info(
          StorageEngineMessages.STORAGE_LOG_THE_DATA_REGION_IS_CREATED_SUCCESSFULLY_B991F1D4,
          databaseName,
          dataRegionIdString);
    }
  }

  private void updatePartitionLastFlushTime(TsFileResource resource) {
    if (config.isEnableSeparateData()) {
      lastFlushTimeMap.updatePartitionFlushedTime(
          resource.getTimePartition(), resource.getTimeIndex().getMaxEndTime());
    }
  }

  protected void updateDeviceLastFlushTime(TsFileResource resource) {
    long timePartitionId = resource.getTimePartition();
    Map<IDeviceID, Long> endTimeMap = new HashMap<>();
    for (IDeviceID deviceId : resource.getDevices()) {
      @SuppressWarnings("OptionalGetWithoutIsPresent") // checked above
      long endTime = resource.getEndTime(deviceId).get();
      endTimeMap.put(deviceId, endTime);
    }
    if (config.isEnableSeparateData()) {
      lastFlushTimeMap.updateMultiDeviceFlushedTime(timePartitionId, endTimeMap);
    }
  }

  private void updateAndRegisterDeviceLastFlushTime(TsFileResource resource) {
    if (!config.isEnableSeparateData()) {
      return;
    }
    long timePartitionId = resource.getTimePartition();
    if (!lastFlushTimeMap.checkAndCreateFlushedTimePartition(timePartitionId, true)) {
      TimePartitionManager.getInstance()
          .registerTimePartitionInfo(
              new TimePartitionInfo(dataRegionId, timePartitionId, false, Long.MAX_VALUE, 0, this));
    }
    updateDeviceLastFlushTime(resource);
    TimePartitionManager.getInstance()
        .updateAfterFlushing(
            dataRegionId,
            timePartitionId,
            System.currentTimeMillis(),
            lastFlushTimeMap.getMemSize(timePartitionId),
            false);
  }

  protected void upgradeAndUpdateDeviceLastFlushTime(
      long timePartitionId, List<TsFileResource> resources) {
    if (!config.isEnableSeparateData()) {
      return;
    }
    if (lastFlushTimeMap.isPartitionLastFlushTime(timePartitionId)) {
      updatePartitionMaxEndTime(timePartitionId, resources);
      return;
    }
    Map<IDeviceID, Long> endTimeMap = new HashMap<>();
    for (TsFileResource resource : resources) {
      if (resource.isDeleted()) {
        continue;
      }
      for (IDeviceID deviceId : resource.getDevices()) {
        // checked above
        //noinspection OptionalGetWithoutIsPresent
        long endTime = resource.getEndTime(deviceId).get();
        endTimeMap.merge(deviceId, endTime, Math::max);
      }
    }
    if (endTimeMap.isEmpty()) {
      return;
    }
    writeLock("upgradeAndUpdateDeviceLastFlushTime");
    try {
      lastFlushTimeMap.upgradeAndUpdateMultiDeviceFlushedTime(timePartitionId, endTimeMap);
      TimePartitionManager.getInstance()
          .updateAfterFlushing(
              dataRegionId,
              timePartitionId,
              System.currentTimeMillis(),
              lastFlushTimeMap.getMemSize(timePartitionId),
              workSequenceTsFileProcessors.get(timePartitionId) != null);
    } finally {
      writeUnlock();
    }
  }

  private void updatePartitionMaxEndTime(long timePartitionId, List<TsFileResource> resources) {
    long maxEndTime = Long.MIN_VALUE;
    for (TsFileResource resource : resources) {
      if (!resource.isDeleted() && resource.getTimeIndex() != null) {
        maxEndTime = Math.max(maxEndTime, resource.getTimeIndex().getMaxEndTime());
      }
    }
    if (maxEndTime != Long.MIN_VALUE) {
      lastFlushTimeMap.updatePartitionFlushedTime(timePartitionId, maxEndTime);
    }
  }

  public void initCompactionSchedule() {
    RepairUnsortedFileCompactionTask.recoverAllocatedFileTimestamp(
        tsFileManager.getMaxFileTimestampOfUnSequenceFile());
    CompactionScheduleTaskManager.getInstance().registerDataRegion(this);
  }

  private void recoverCompaction() {
    CompactionRecoverManager compactionRecoverManager =
        new CompactionRecoverManager(tsFileManager, databaseName, dataRegionIdString);
    compactionRecoverManager.recoverCompaction();
  }

  public void updatePartitionFileVersion(long partitionNum, long fileVersion) {
    partitionMaxFileVersions.compute(
        partitionNum,
        (key, oldVersion) ->
            (oldVersion == null || fileVersion > oldVersion) ? fileVersion : oldVersion);
  }

  @SuppressWarnings("squid:S3776") // Suppress high Cognitive Complexity warning
  private Map<Long, List<TsFileResource>> getAllFiles(List<String> folders)
      throws IOException, DataRegionException {
    // "{partition id}/{tsfile name}" -> tsfile file, remove duplicate files in one time partition
    Map<String, File> tsFilePartitionPath2File = new HashMap<>();
    for (String baseDir : folders) {
      File fileFolder =
          fsFactory.getFile(baseDir + File.separator + databaseName, dataRegionIdString);
      if (!fileFolder.exists()) {
        continue;
      }
      // some TsFileResource may be being persisted when the system crashed, try recovering such
      // resources
      continueFailedRenames(fileFolder, TEMP_SUFFIX);

      File[] subFiles = fileFolder.listFiles();
      if (subFiles != null) {
        for (File partitionFolder : subFiles) {
          if (!partitionFolder.isDirectory()) {
            logger.warn(
                StorageEngineMessages.IS_NOT_A_DIRECTORY, partitionFolder.getAbsolutePath());
          } else {
            // some TsFileResource may be being persisted when the system crashed, try recovering
            // such resources
            final File[] pendingLoads =
                fsFactory.listFilesBySuffix(
                    partitionFolder.getAbsolutePath(), TSFILE_SUFFIX + LOAD_PENDING_SUFFIX);
            if (pendingLoads != null) {
              for (File pendingLoad : pendingLoads) {
                deleteUnpublishedLoad(pendingLoad);
              }
            }
            continueFailedRenames(partitionFolder, TEMP_SUFFIX);
            String partitionName = partitionFolder.getName();
            File[] tsFilesInThisFolder =
                fsFactory.listFilesBySuffix(partitionFolder.getAbsolutePath(), TSFILE_SUFFIX);
            for (File f : tsFilesInThisFolder) {
              String tsFilePartitionPath = partitionName + File.separator + f.getName();
              tsFilePartitionPath2File.put(tsFilePartitionPath, f);
            }
          }
        }
      }
    }

    List<File> sortedFiles = new ArrayList<>(tsFilePartitionPath2File.values());
    sortedFiles.sort(this::compareFileName);

    long currentTime = System.currentTimeMillis();
    Map<Long, List<TsFileResource>> ret = new TreeMap<>();
    for (File f : sortedFiles) {
      checkTsFileTime(f, currentTime);
      TsFileResource resource = new TsFileResource(f);
      ret.computeIfAbsent(resource.getTsFileID().timePartitionId, l -> new ArrayList<>())
          .add(resource);
    }
    return ret;
  }

  private void continueFailedRenames(File fileFolder, String suffix) throws IOException {
    File[] files = fsFactory.listFilesBySuffix(fileFolder.getAbsolutePath(), suffix);
    if (files != null) {
      for (File tempResource : files) {
        File originResource = fsFactory.getFile(tempResource.getPath().replace(suffix, ""));
        if (originResource.exists()) {
          Files.delete(tempResource.toPath());
        } else {
          Files.move(tempResource.toPath(), originResource.toPath());
        }
      }
    }
  }

  private void deleteUnpublishedLoad(File pendingFile) throws IOException {
    final File targetFile =
        new File(
            pendingFile
                .getPath()
                .substring(0, pendingFile.getPath().length() - LOAD_PENDING_SUFFIX.length()));
    if (!targetFile.exists()) {
      Files.deleteIfExists(new File(targetFile + RESOURCE_SUFFIX).toPath());
      Files.deleteIfExists(ModificationFileV1.getNormalMods(targetFile).toPath());
      Files.deleteIfExists(ModificationFile.getExclusiveMods(targetFile).toPath());
    }
    // Keep the pending file until all sidecars are removed, so interrupted cleanup is retryable.
    Files.deleteIfExists(pendingFile.toPath());
  }

  /** check if the tsfile's time is smaller than system current time. */
  private void checkTsFileTime(File tsFile, long currentTime) throws DataRegionException {
    String[] items = tsFile.getName().replace(TSFILE_SUFFIX, "").split(FILE_NAME_SEPARATOR);
    long fileTime = Long.parseLong(items[0]);
    // skip files generated by repair compaction task
    long version = Long.parseLong(items[1]);
    if (version > 0
        && fileTime > currentTime
        && fileTime < RepairUnsortedFileCompactionTask.getInitialAllocatedFileTimestamp()) {
      throw new DataRegionException(
          String.format(
              StorageEngineMessages
                  .STORAGE_EXCEPTION_DATA_REGION_S_S_IS_DOWN_BECAUSE_THE_TIME_OF_TSFILE_S_IS_1F732E71,
              databaseName,
              dataRegionIdString,
              tsFile.getAbsolutePath(),
              fileTime,
              currentTime));
    }
  }

  /** submit unsealed TsFile to WALRecoverManager. */
  private WALRecoverListener recoverUnsealedTsFile(
      TsFileResource unsealedTsFile, DataRegionRecoveryContext context, boolean isSeq) {
    UnsealedTsFileRecoverPerformer recoverPerformer =
        new UnsealedTsFileRecoverPerformer(
            unsealedTsFile, isSeq, isTableModel, context.recoverPerformers::add);
    // remember to close UnsealedTsFileRecoverPerformer
    return WALRecoverManager.getInstance().addRecoverPerformer(recoverPerformer);
  }

  private void recoverUnsealedTsFileCallBack(UnsealedTsFileRecoverPerformer recoverPerformer) {
    try {
      TsFileResource tsFileResource = recoverPerformer.getTsFileResource();
      boolean isSeq = recoverPerformer.isSequence();
      if (!recoverPerformer.canWrite()) {
        // cannot write, just close it
        try {
          tsFileResource.close();
        } catch (IOException e) {
          logger.error(
              StorageEngineMessages.FAIL_TO_CLOSE_TSFILE_WHEN_RECOVERING,
              tsFileResource.getTsFile(),
              e);
        }
        if (!TsFileValidator.getInstance().validateTsFile(tsFileResource)) {
          tsFileResource.remove();
          return;
        }
        updateAndRegisterDeviceLastFlushTime(tsFileResource);
        tsFileResourceManager.registerSealedTsFileResource(tsFileResource);
        FileMetrics.getInstance().addTsFile(tsFileResource);
      } else {
        // the last file is not closed, continue writing to it
        RestorableTsFileIOWriter writer = recoverPerformer.getWriter();
        long timePartitionId = tsFileResource.getTimePartition();
        initFlushTimeMap(timePartitionId);
        TimePartitionManager.getInstance()
            .updateAfterOpeningTsFileProcessor(dataRegionId, timePartitionId);
        TsFileProcessor tsFileProcessor =
            new TsFileProcessor(
                dataRegionIdString,
                dataRegionInfo,
                tsFileResource,
                this::closeUnsealedTsFileProcessorCallBack,
                this::flushCallback,
                isSeq,
                writer);
        if (workSequenceTsFileProcessors.get(tsFileProcessor.getTimeRangeId()) == null
            && workUnsequenceTsFileProcessors.get(tsFileProcessor.getTimeRangeId()) == null) {
          WritingMetrics.getInstance().recordActiveTimePartitionCount(1);
        }
        if (isSeq) {
          workSequenceTsFileProcessors.put(timePartitionId, tsFileProcessor);
        } else {
          workUnsequenceTsFileProcessors.put(timePartitionId, tsFileProcessor);
        }
        tsFileResource.setProcessor(tsFileProcessor);
        tsFileResource.removeResourceFile();
        tsFileProcessor.setTimeRangeId(timePartitionId);
        writer.makeMetadataVisible();
        TsFileProcessorInfo tsFileProcessorInfo =
            new TsFileProcessorInfo(
                dataRegionInfo, tsFileProcessor.getTsFileResource().getTsFilePath());
        tsFileProcessor.setTsFileProcessorInfo(tsFileProcessorInfo);
        this.dataRegionInfo.initTsFileProcessorInfo(tsFileProcessor);
        // get chunkMetadata size
        long chunkMetadataSize = 0;
        for (Map<String, List<ChunkMetadata>> metaMap : writer.getMetadatasForQuery().values()) {
          for (List<ChunkMetadata> metadataList : metaMap.values()) {
            for (ChunkMetadata chunkMetadata : metadataList) {
              chunkMetadataSize += chunkMetadata.getRetainedSizeInBytes();
            }
          }
        }
        tsFileProcessorInfo.addTSPMemCost(chunkMetadataSize);
      }
      tsFileManager.add(tsFileResource, recoverPerformer.isSequence());
    } catch (Throwable e) {
      logger.error(
          StorageEngineMessages.STORAGE_LOG_FAIL_TO_RECOVER_UNSEALED_TSFILE_SKIP_IT_CA576205,
          recoverPerformer.getTsFileAbsolutePath(),
          e);
    }
  }

  /** recover sealed TsFile. */
  private void recoverSealedTsFiles(
      TsFileResource sealedTsFile, DataRegionRecoveryContext context) {
    try (SealedTsFileRecoverPerformer recoverPerformer =
        new SealedTsFileRecoverPerformer(sealedTsFile)) {
      recoverPerformer.recover();
      sealedTsFile.close();
      if (!TsFileValidator.getInstance().validateTsFile(sealedTsFile)) {
        sealedTsFile.remove();
        tsFileManager.remove(sealedTsFile, sealedTsFile.isSeq());
      } else {
        tsFileResourceManager.registerSealedTsFileResource(sealedTsFile);
      }
    } catch (Throwable e) {
      logger.error(
          StorageEngineMessages.FAIL_TO_RECOVER_SEALED_TSFILE_SKIP,
          sealedTsFile.getTsFilePath(),
          e);
    } finally {
      // update recovery context
      context.incrementRecoveredFilesNum();
    }
  }

  private Callable<Void> recoverFilesInPartition(
      long partitionId,
      DataRegionRecoveryContext context,
      List<TsFileResource> resourceList,
      Map<TsFileID, FileTimeIndex> fileTimeIndexMap,
      boolean isSeq) {
    List<TsFileResource> resourceListForAsyncRecover = new ArrayList<>();
    List<TsFileResource> resourceListForSyncRecover = new ArrayList<>();
    Callable<Void> asyncRecoverTask = null;
    for (TsFileResource tsFileResource : resourceList) {
      tsFileManager.add(tsFileResource, isSeq);
      if (fileTimeIndexMap.containsKey(tsFileResource.getTsFileID())
          && tsFileResource.resourceFileExists()) {
        tsFileResource.setTimeIndex(fileTimeIndexMap.get(tsFileResource.getTsFileID()));
        tsFileResource.toNormalStatus();
        resourceListForAsyncRecover.add(tsFileResource);
      } else {
        resourceListForSyncRecover.add(tsFileResource);
      }
    }
    if (!resourceListForAsyncRecover.isEmpty()) {
      asyncRecoverTask =
          asyncRecoverFilesInPartition(partitionId, context, resourceListForAsyncRecover);
    }
    if (!resourceListForSyncRecover.isEmpty()) {
      syncRecoverFilesInPartition(partitionId, context, resourceListForSyncRecover);
    }
    return asyncRecoverTask;
  }

  private Callable<Void> asyncRecoverFilesInPartition(
      long partitionId, DataRegionRecoveryContext context, List<TsFileResource> resourceList) {
    if (config.isEnableSeparateData()) {
      if (!lastFlushTimeMap.checkAndCreateFlushedTimePartition(partitionId, false)) {
        TimePartitionManager.getInstance()
            .registerTimePartitionInfo(
                new TimePartitionInfo(dataRegionId, partitionId, false, Long.MAX_VALUE, 0, this));
      }
      for (TsFileResource tsFileResource : resourceList) {
        updatePartitionLastFlushTime(tsFileResource);
      }
      TimePartitionManager.getInstance()
          .updateAfterFlushing(
              dataRegionId,
              partitionId,
              System.currentTimeMillis(),
              lastFlushTimeMap.getMemSize(partitionId),
              false);
    }
    for (TsFileResource tsFileResource : resourceList) {
      if (tsFileResource.isUseSharedModFile()) {
        // set a future so that other may know when the mod file is recovered
        tsFileResource.setSharedModFilePathFuture(new CompletableFuture<>());
      }
    }
    return () -> {
      for (TsFileResource tsFileResource : resourceList) {
        try (SealedTsFileRecoverPerformer recoverPerformer =
            new SealedTsFileRecoverPerformer(tsFileResource)) {
          recoverPerformer.recover();
          tsFileResourceManager.registerSealedTsFileResource(tsFileResource);
        } catch (Throwable e) {
          logger.error(
              StorageEngineMessages.FAIL_TO_RECOVER_SEALED_TSFILE_SKIP,
              tsFileResource.getTsFilePath(),
              e);
        } finally {
          // update recovery context
          context.incrementRecoveredFilesNum();
        }
      }
      // After recover, replace partition last flush time with device last flush time
      if (config.isEnableSeparateData()) {
        upgradeAndUpdateDeviceLastFlushTime(partitionId, resourceList);
      }

      return null;
    };
  }

  private void syncRecoverFilesInPartition(
      long partitionId, DataRegionRecoveryContext context, List<TsFileResource> resourceList) {
    for (TsFileResource tsFileResource : resourceList) {
      recoverSealedTsFiles(tsFileResource, context);
    }
    FileTimeIndexCacheRecorder.getInstance()
        .logFileTimeIndex(resourceList.toArray(new TsFileResource[0]));
    if (config.isEnableSeparateData()) {
      if (!lastFlushTimeMap.checkAndCreateFlushedTimePartition(partitionId, true)) {
        TimePartitionManager.getInstance()
            .registerTimePartitionInfo(
                new TimePartitionInfo(dataRegionId, partitionId, false, Long.MAX_VALUE, 0, this));
      }
      for (TsFileResource tsFileResource : resourceList) {
        if (!tsFileResource.isDeleted()) {
          updateDeviceLastFlushTime(tsFileResource);
        }
      }
      TimePartitionManager.getInstance()
          .updateAfterFlushing(
              dataRegionId,
              partitionId,
              System.currentTimeMillis(),
              lastFlushTimeMap.getMemSize(partitionId),
              false);
    }
  }

  // ({systemTime}-{versionNum}-{mergeNum}.tsfile)
  private int compareFileName(File o1, File o2) {
    String[] items1 = o1.getName().replace(TSFILE_SUFFIX, "").split(FILE_NAME_SEPARATOR);
    String[] items2 = o2.getName().replace(TSFILE_SUFFIX, "").split(FILE_NAME_SEPARATOR);
    long ver1 = Long.parseLong(items1[0]);
    long ver2 = Long.parseLong(items2[0]);
    int cmp = Long.compare(ver1, ver2);
    if (cmp == 0) {
      return Long.compare(Long.parseLong(items1[1]), Long.parseLong(items2[1]));
    } else {
      return cmp;
    }
  }

  /**
   * insert one row of data.
   *
   * @param insertRowNode one row of data
   */
  public void insert(InsertRowNode insertRowNode) throws WriteProcessException {
    // reject insertions that are out of ttl
    long ttl = getTTL(insertRowNode);
    if (!CommonUtils.isAlive(insertRowNode.getTime(), ttl)) {
      throw new OutOfTTLException(insertRowNode.getTime(), CommonUtils.getTTLLowerBound(ttl));
    }
    StorageEngine.blockInsertionIfReject();
    long startTime = System.nanoTime();
    writeLock("InsertRow");
    PERFORMANCE_OVERVIEW_METRICS.recordScheduleLockCost(System.nanoTime() - startTime);
    try {
      checkIoTConsensusWriteAllowed();
      if (deleted) {
        return;
      }
      if (delayAnalyzer != null) {
        long arrivalTime = System.currentTimeMillis();
        long generationTime = insertRowNode.getTime();
        delayAnalyzer.update(generationTime, arrivalTime);
      }

      // init map
      long timePartitionId = TimePartitionUtils.getTimePartitionId(insertRowNode.getTime());
      initFlushTimeMap(timePartitionId);
      flushMarkedProcessorsForTimePartition(timePartitionId);
      insertRowNode.setLastFragment(true);

      boolean isSequence =
          config.isEnableSeparateData()
              && insertRowNode.getTime()
                  > lastFlushTimeMap.getFlushedTime(timePartitionId, insertRowNode.getDeviceID());

      // insert to sequence or unSequence file
      TsFileProcessor tsFileProcessor;
      try {
        tsFileProcessor = insertToTsFileProcessor(insertRowNode, isSequence, timePartitionId);
      } catch (DataTypeInconsistentException e) {
        // flush both MemTables so that the new type can be inserted into a new MemTable
        TsFileProcessor workSequenceProcessor = workSequenceTsFileProcessors.get(timePartitionId);
        if (workSequenceProcessor != null) {
          fileFlushPolicy.apply(this, workSequenceProcessor, workSequenceProcessor.isSequence());
        }
        TsFileProcessor workUnsequenceProcessor =
            workUnsequenceTsFileProcessors.get(timePartitionId);
        if (workUnsequenceProcessor != null) {
          fileFlushPolicy.apply(
              this, workUnsequenceProcessor, workUnsequenceProcessor.isSequence());
        }

        isSequence =
            config.isEnableSeparateData()
                && insertRowNode.getTime()
                    > lastFlushTimeMap.getFlushedTime(timePartitionId, insertRowNode.getDeviceID());
        tsFileProcessor = insertToTsFileProcessor(insertRowNode, isSequence, timePartitionId);
      }

      // check memtable size and may asyncTryToFlush the work memtable
      if (tsFileProcessor != null && tsFileProcessor.shouldFlush()) {
        fileFlushPolicy.apply(this, tsFileProcessor, tsFileProcessor.isSequence());
      }
      if (CommonDescriptor.getInstance().getConfig().isLastCacheEnable()
          && (!insertRowNode.isGeneratedByRemoteConsensusLeader())) {
        // disable updating last cache on follower
        startTime = System.nanoTime();
        tryToUpdateInsertRowLastCache(insertRowNode);
        PERFORMANCE_OVERVIEW_METRICS.recordScheduleUpdateLastCacheCost(
            System.nanoTime() - startTime);
      }
      logSeparatorToWAL(insertRowNode);
    } finally {
      writeUnlock();
    }
  }

  private long getLastFlushTime(long timePartitionID, IDeviceID deviceID) {
    return config.isEnableSeparateData()
        ? lastFlushTimeMap.getFlushedTime(timePartitionID, deviceID)
        : Long.MAX_VALUE;
  }

  private long getLastFlushTimeVersion(final long timePartitionId) {
    return lastFlushTimeVersionByPartition.getOrDefault(timePartitionId, 0L);
  }

  private void incrementLastFlushTimeVersion(final long timePartitionId) {
    lastFlushTimeVersionByPartition.merge(timePartitionId, 1L, Long::sum);
    lastFlushTimeVersionEpoch.incrementAndGet();
  }

  private Map<Long, Long> snapshotLastFlushTimeVersions(final Collection<Long> timePartitionIds) {
    final Map<Long, Long> versions = new HashMap<>(timePartitionIds.size());
    for (final long timePartitionId : timePartitionIds) {
      versions.put(timePartitionId, getLastFlushTimeVersion(timePartitionId));
    }
    return versions;
  }

  private Set<Long> updateChangedFlushTimeVersions(final Map<Long, Long> versions) {
    final Set<Long> changedPartitions = new HashSet<>();
    for (final Entry<Long, Long> entry : versions.entrySet()) {
      final long currentVersion = getLastFlushTimeVersion(entry.getKey());
      if (entry.getValue() != currentVersion) {
        entry.setValue(currentVersion);
        changedPartitions.add(entry.getKey());
      }
    }
    return changedPartitions;
  }

  private void flushMarkedProcessorsForTimePartition(final long timePartitionId) {
    if (!config.isEnableSeparateData()) {
      return;
    }
    TsFileProcessor sequenceProcessor = workSequenceTsFileProcessors.get(timePartitionId);
    if (sequenceProcessor != null && sequenceProcessor.shouldFlush()) {
      fileFlushPolicy.apply(this, sequenceProcessor, sequenceProcessor.isSequence());
    }
    TsFileProcessor unsequenceProcessor = workUnsequenceTsFileProcessors.get(timePartitionId);
    if (unsequenceProcessor != null && unsequenceProcessor.shouldFlush()) {
      fileFlushPolicy.apply(this, unsequenceProcessor, unsequenceProcessor.isSequence());
    }
  }

  private Map<Long, TabletPartitionRanges> splitTablet(
      final long[] times, int start, final List<Pair<IDeviceID, Integer>> deviceEndOffsetPairs) {
    final Map<Long, TabletPartitionRanges> partitions = new HashMap<>();
    for (final Pair<IDeviceID, Integer> device : deviceEndOffsetPairs) {
      final int deviceEnd = device.getRight();
      while (start < deviceEnd) {
        final long partitionId = TimePartitionUtils.getTimePartitionId(times[start]);
        int end = start + 1;
        while (end < deviceEnd
            && TimePartitionUtils.getTimePartitionId(times[end]) == partitionId) {
          end++;
        }
        final TabletPartitionRanges ranges =
            partitions.computeIfAbsent(
                partitionId,
                id -> {
                  flushMarkedProcessorsForTimePartition(id);
                  initFlushTimeMap(id);
                  return new TabletPartitionRanges(id, getLastFlushTimeVersion(id));
                });
        ranges.addDeviceRange(times, start, end, getLastFlushTime(partitionId, device.getLeft()));
        start = end;
      }
    }
    return partitions;
  }

  // Each list contains ordered, disjoint [start, end) row ranges for one partition. Adjacent
  // ranges can share a single WAL write even when they belong to different devices.
  static final class TabletPartitionRanges {
    private static final int LINEAR_SEARCH_MAX_ROWS = 128;
    private static final int FULL_RECLASSIFY_MAX_ROWS = 4096;

    private final long partitionId;
    private long flushTimeVersion;
    private int rowCount;
    // A full-table reclassification is safe only before any range from this partition was written.
    // Once a range is detached after a successful write, rebuilding from all device rows would
    // submit that completed range again.
    private boolean hasProcessedRows;
    private boolean hasWriteFailure;
    List<int[]> sequence = new ArrayList<>();
    List<int[]> unsequence = new ArrayList<>();

    TabletPartitionRanges(final long partitionId, final long flushTimeVersion) {
      this.partitionId = partitionId;
      this.flushTimeVersion = flushTimeVersion;
    }

    void addDeviceRange(final long[] times, final int start, final int end, final long flushTime) {
      rowCount += end - start;
      addSequenceRange(times, start, end, flushTime);
    }

    private void addSequenceRange(
        final long[] times, final int start, final int end, final long flushTime) {
      final int boundary = firstSequenceRow(times, start, end, flushTime);
      appendRange(unsequence, start, boundary);
      appendRange(sequence, boundary, end);
    }

    private static int firstSequenceRow(
        final long[] times, final int start, final int end, final long flushTime) {
      // Device rows are time-ordered, so this boundary separates the unsequence prefix from the
      // sequence suffix for both initial splitting and reclassification.
      // Most device ranges are entirely on one side of the watermark.
      if (times[start] > flushTime) {
        return start;
      }
      if (times[end - 1] <= flushTime) {
        return end;
      }
      // A short linear scan is cheaper than setting up binary search.
      if (end - start < LINEAR_SEARCH_MAX_ROWS) {
        int boundary = start + 1;
        while (boundary < end && times[boundary] <= flushTime) {
          boundary++;
        }
        return boundary;
      }
      // All duplicates equal to the watermark are unsequence.
      int low = start + 1;
      int high = end - 1;
      while (low < high) {
        final int middle = (low + high) >>> 1;
        if (times[middle] <= flushTime) {
          low = middle + 1;
        } else {
          high = middle;
        }
      }
      return low;
    }

    private static void appendRange(final List<int[]> ranges, final int start, final int end) {
      if (start == end) {
        return;
      }
      if (!ranges.isEmpty()) {
        final int[] last = ranges.get(ranges.size() - 1);
        if (last[1] == start) {
          last[1] = end;
          return;
        }
      }
      ranges.add(new int[] {start, end});
    }

    TabletPartitionRanges reclassify(
        final long[] times,
        final int tabletStart,
        final List<Pair<IDeviceID, Integer>> deviceEndOffsetPairs,
        final ILastFlushTimeMap flushTimes,
        final long currentVersion,
        final boolean singlePartitionTablet) {
      if (singlePartitionTablet
          && !hasProcessedRows
          && !hasWriteFailure
          && rowCount <= FULL_RECLASSIFY_MAX_ROWS) {
        return reclassifySmallSinglePartitionTablet(
            times, tabletStart, deviceEndOffsetPairs, flushTimes, currentVersion);
      }
      final TabletPartitionRanges updated = new TabletPartitionRanges(partitionId, currentVersion);
      updated.rowCount = rowCount;
      updated.hasProcessedRows = hasProcessedRows;
      updated.hasWriteFailure = hasWriteFailure;
      int unsequenceIndex = 0;
      int deviceIndex = 0;
      for (final int[] range : sequence) {
        // Watermarks only advance. Merge existing unsequence ranges in row order without
        // looking up their timestamps again.
        while (unsequenceIndex < unsequence.size()
            && unsequence.get(unsequenceIndex)[1] <= range[0]) {
          final int[] previous = unsequence.get(unsequenceIndex++);
          appendRange(updated.unsequence, previous[0], previous[1]);
        }
        // A merged range can cross devices, where timestamps may restart and watermarks differ.
        int start = range[0];
        while (start < range[1]) {
          while (deviceEndOffsetPairs.get(deviceIndex).getRight() <= start) {
            deviceIndex++;
          }
          final Pair<IDeviceID, Integer> device = deviceEndOffsetPairs.get(deviceIndex);
          final int end = Math.min(range[1], device.getRight());
          updated.addSequenceRange(
              times, start, end, flushTimes.getFlushedTime(partitionId, device.getLeft()));
          start = end;
        }
      }
      while (unsequenceIndex < unsequence.size()) {
        final int[] previous = unsequence.get(unsequenceIndex++);
        appendRange(updated.unsequence, previous[0], previous[1]);
      }
      return updated;
    }

    private TabletPartitionRanges reclassifySmallSinglePartitionTablet(
        final long[] times,
        final int tabletStart,
        final List<Pair<IDeviceID, Integer>> deviceEndOffsetPairs,
        final ILastFlushTimeMap flushTimes,
        final long currentVersion) {
      final TabletPartitionRanges updated = new TabletPartitionRanges(partitionId, currentVersion);
      updated.rowCount = rowCount;
      int deviceStart = tabletStart;
      for (final Pair<IDeviceID, Integer> device : deviceEndOffsetPairs) {
        final int deviceEnd = device.getRight();
        final int boundary =
            firstSequenceRow(
                times,
                deviceStart,
                deviceEnd,
                flushTimes.getFlushedTime(partitionId, device.getLeft()));
        appendRange(updated.unsequence, deviceStart, boundary);
        appendRange(updated.sequence, boundary, deviceEnd);
        deviceStart = deviceEnd;
      }
      return updated;
    }
  }

  /**
   * Insert a tablet into this database.
   *
   * @throws BatchProcessException if some of the rows failed to be inserted
   */
  @SuppressWarnings({"squid:S3776", "squid:S6541"}) // Suppress high Cognitive Complexity warning
  public void insertTablet(InsertTabletNode insertTabletNode)
      throws BatchProcessException, WriteProcessException {
    StorageEngine.blockInsertionIfReject();
    long startTime = System.nanoTime();
    writeLock("insertTablet");
    PERFORMANCE_OVERVIEW_METRICS.recordScheduleLockCost(System.nanoTime() - startTime);
    try {
      checkIoTConsensusWriteAllowed();
      if (deleted) {
        logger.info(
            StorageEngineMessages
                .STORAGE_LOG_WON_T_INSERT_TABLET_BECAUSE_REGION_IS_DELETED_34D893A7,
            insertTabletNode.getSearchIndex());
        return;
      }
      if (delayAnalyzer != null) {
        long arrivalTime = System.currentTimeMillis();
        long[] times = insertTabletNode.getTimes();
        for (long generationTime : times) {
          delayAnalyzer.update(generationTime, arrivalTime);
        }
      }
      TSStatus[] results = new TSStatus[insertTabletNode.getRowCount()];
      Arrays.fill(results, RpcUtils.SUCCESS_STATUS);
      long[] infoForMetrics = new long[5];
      // infoForMetrics[0]: CreateMemtableBlockTimeCost
      // infoForMetrics[1]: ScheduleMemoryBlockTimeCost
      // infoForMetrics[2]: ScheduleWalTimeCost
      // infoForMetrics[3]: ScheduleMemTableTimeCost
      // infoForMetrics[4]: InsertedPointsNumber
      boolean noFailure = executeInsertTablet(insertTabletNode, results, infoForMetrics, true);
      updateTsFileProcessorMetric(insertTabletNode, infoForMetrics);

      if (!noFailure) {
        throw new BatchProcessException(results);
      }
      logSeparatorToWAL(insertTabletNode);
    } finally {
      writeUnlock();
    }
  }

  private boolean splitAndInsert(
      int start,
      InsertTabletNode insertTabletNode,
      TSStatus[] results,
      long[] infoForMetrics,
      List<Pair<IDeviceID, Integer>> deviceEndOffsetPairs,
      boolean markLastFragmentOnFinalWrite) {
    final long[] times = insertTabletNode.getTimes();
    final Map<Long, TabletPartitionRanges> partitions =
        splitTablet(times, start, deviceEndOffsetPairs);
    boolean noFailure = true;
    boolean retried = false;
    int remainingPartitions = partitions.size();
    for (final Entry<Long, TabletPartitionRanges> entry : partitions.entrySet()) {
      remainingPartitions--;
      TabletPartitionRanges ranges = entry.getValue();
      while (!ranges.sequence.isEmpty() || !ranges.unsequence.isEmpty()) {
        // An earlier write or a type conflict may have flushed this partition. Only its
        // pending sequence rows can change classification, even on retry.
        if (!ranges.sequence.isEmpty()) {
          final long version = getLastFlushTimeVersion(ranges.partitionId);
          if (version != ranges.flushTimeVersion) {
            ranges =
                ranges.reclassify(
                    times,
                    start,
                    deviceEndOffsetPairs,
                    lastFlushTimeMap,
                    version,
                    partitions.size() == 1);
            entry.setValue(ranges);
          }
        }
        final boolean sequence = !ranges.sequence.isEmpty();
        insertTabletNode.setLastFragment(
            markLastFragmentOnFinalWrite
                && remainingPartitions == 0
                && (!sequence || ranges.unsequence.isEmpty()));
        try {
          final boolean succeeded =
              insertTabletToTsFileProcessor(
                  insertTabletNode,
                  sequence ? ranges.sequence : ranges.unsequence,
                  sequence,
                  results,
                  ranges.partitionId,
                  noFailure,
                  infoForMetrics);
          noFailure = noFailure && succeeded;
          // Detach the completed fragment so a retry never replays it or changes its WAL ranges.
          if (sequence) {
            ranges.sequence = Collections.emptyList();
          } else {
            ranges.unsequence = Collections.emptyList();
          }
          ranges.hasProcessedRows = true;
        } catch (DataTypeInconsistentException ex) {
          if (retried) {
            logger.error(StorageEngineMessages.DATA_INCONSISTENT_NOT_TRIGGER_TWICE, ex);
            final TSStatus failure = RpcUtils.getStatus(ex.getErrorCode(), ex.getMessage());
            for (final TabletPartitionRanges pending : partitions.values()) {
              markInsertTabletRangesFailed(pending.sequence, results, failure);
              markInsertTabletRangesFailed(pending.unsequence, results, failure);
            }
            return false;
          }
          retried = true;
          ranges.hasWriteFailure = true;
        }
      }
    }
    return noFailure;
  }

  private boolean executeInsertTablet(
      InsertTabletNode insertTabletNode,
      TSStatus[] results,
      long[] infoForMetrics,
      boolean markLastFragmentOnFinalWrite)
      throws OutOfTTLException {
    boolean noFailure;
    int loc =
        insertTabletNode.shouldCheckTTL()
            ? insertTabletNode.checkTTL(results, getTTL(insertTabletNode))
            : 0;
    noFailure = loc == 0;
    List<Pair<IDeviceID, Integer>> deviceEndOffsetPairs =
        insertTabletNode.splitByDevice(loc, insertTabletNode.getRowCount());
    noFailure =
        splitAndInsert(
                loc,
                insertTabletNode,
                results,
                infoForMetrics,
                deviceEndOffsetPairs,
                markLastFragmentOnFinalWrite)
            && noFailure;

    if (CommonDescriptor.getInstance().getConfig().isLastCacheEnable()
        && !insertTabletNode.isGeneratedByRemoteConsensusLeader()) {
      // disable updating last cache on follower
      long startTime = System.nanoTime();
      tryToUpdateInsertTabletLastCache(insertTabletNode, results);
      PERFORMANCE_OVERVIEW_METRICS.recordScheduleUpdateLastCacheCost(System.nanoTime() - startTime);
    }
    return noFailure;
  }

  private int findLastInsertTabletIndexToMark(final InsertMultiTabletsNode insertMultiTabletsNode) {
    for (int i = insertMultiTabletsNode.getInsertTabletNodeList().size() - 1; i >= 0; i--) {
      final InsertTabletNode insertTabletNode =
          insertMultiTabletsNode.getInsertTabletNodeList().get(i);
      if (insertTabletNode.getRowCount() <= 0 || insertTabletNode.shouldSkipWrite()) {
        continue;
      }
      if (!insertTabletNode.shouldCheckTTL()) {
        return i;
      }
      final long[] times = insertTabletNode.getTimes();
      if (times.length > 0
          && CommonUtils.isAlive(times[times.length - 1], getTTL(insertTabletNode))) {
        return i;
      }
    }
    return -1;
  }

  private void initFlushTimeMap(long timePartitionId) {
    if (config.isEnableSeparateData()
        && !lastFlushTimeMap.checkAndCreateFlushedTimePartition(timePartitionId, true)) {
      TimePartitionManager.getInstance()
          .registerTimePartitionInfo(
              new TimePartitionInfo(
                  new DataRegionId(Integer.parseInt(dataRegionIdString)),
                  timePartitionId,
                  true,
                  Long.MAX_VALUE,
                  0,
                  this));
    }
  }

  /**
   * insert batch to tsfile processor thread-safety that the caller need to guarantee The rows to be
   * inserted are in the range [start, end) Null value in each column values will be replaced by the
   * subsequent non-null value, e.g., {1, null, 3, null, 5} will be {1, 3, 5, null, 5}
   *
   * @param insertTabletNode insert a tablet of a device
   * @param sequence whether is sequence
   * @param rangeList start and end index list of rows to be inserted in insertTabletPlan
   * @param results result array
   * @param timePartitionId time partition id
   * @return false if any failure occurs when inserting the tablet, true otherwise
   */
  private boolean insertTabletToTsFileProcessor(
      InsertTabletNode insertTabletNode,
      List<int[]> rangeList,
      boolean sequence,
      TSStatus[] results,
      long timePartitionId,
      boolean noFailure,
      long[] infoForMetrics)
      throws DataTypeInconsistentException {
    if (insertTabletNode.shouldSkipWrite()) {
      if (logger.isDebugEnabled()) {
        logger.debug(
            StorageEngineMessages.STORAGE_LOG_WON_T_INSERT_TABLET_BECAUSE_C2DC8032,
            insertTabletNode.getSearchIndex(),
            StorageEngineMessages.MESSAGE_INSERTTABLETNODE_ALLMEASUREMENTFAILED_A147C989);
      }
      return true;
    }

    final TsFileProcessor tsFileProcessor;
    try {
      tsFileProcessor = getOrCreateTsFileProcessor(timePartitionId, sequence);
    } catch (WriteProcessException e) {
      markInsertTabletRangesFailed(
          rangeList, results, RpcUtils.getStatus(e.getErrorCode(), e.getMessage()));
      return false;
    }

    try {
      registerToTsFile(insertTabletNode, tsFileProcessor);
    } catch (SemanticException | TableLostRuntimeException e) {
      markInsertTabletRangesFailed(
          rangeList, results, RpcUtils.getStatus(e.getErrorCode(), e.getMessage()));
      return false;
    }

    try {
      tsFileProcessor.insertTablet(insertTabletNode, rangeList, results, noFailure, infoForMetrics);
    } catch (DataTypeInconsistentException e) {
      // flush all MemTables so that the new type can be inserted into a new MemTable
      // cannot just flush the current TsFileProcessor, because the new type may be inserted into
      // other TsFileProcessors of this region
      asyncCloseAllWorkingTsFileProcessors();
      throw e;
    } catch (WriteProcessRejectException e) {
      logger.warn(StorageEngineMessages.INSERT_TO_TSFILE_PROCESSOR_REJECTED, e.getMessage());
      markInsertTabletRangesFailed(
          rangeList, results, RpcUtils.getStatus(e.getErrorCode(), e.getMessage()));
      return false;
    } catch (WriteProcessException e) {
      logger.error(StorageEngineMessages.INSERT_TO_TSFILE_PROCESSOR_ERROR, e);
      return false;
    }

    // check memtable size and may async try to flush the work memtable
    if (tsFileProcessor.shouldFlush()) {
      fileFlushPolicy.apply(this, tsFileProcessor, sequence);
    }
    return true;
  }

  private void markInsertTabletRangesFailed(
      final List<int[]> rangeList, final TSStatus[] results, final TSStatus failureStatus) {
    for (int[] rangePair : rangeList) {
      for (int i = rangePair[0]; i < rangePair[1]; i++) {
        results[i] = failureStatus;
      }
    }
  }

  private TableSchema getTableSchemaFromCache(
      final String database, final String tableName, final Pair<Long, Long> currentVersion) {
    final TableSchemaCacheKey key = new TableSchemaCacheKey(database, tableName);
    final Triple<Long, Long, TableSchema> cached = TABLE_SCHEMA_CACHE.getIfPresent(key);
    if (cached == null) {
      return null;
    }
    if (cached.getLeft().equals(currentVersion.getLeft())
        && cached.getMiddle().equals(currentVersion.getRight())) {
      return cached.getRight();
    } else {
      // remove stale entry to avoid unbounded growth (only on version mismatch)
      TABLE_SCHEMA_CACHE.invalidate(key);
      return null;
    }
  }

  private void cacheTableSchema(
      final String database,
      final String tableName,
      final Pair<Long, Long> version,
      final TableSchema tableSchema) {
    if (tableSchema == null) {
      TABLE_SCHEMA_CACHE.invalidate(new TableSchemaCacheKey(database, tableName));
      return;
    }
    TABLE_SCHEMA_CACHE.put(
        new TableSchemaCacheKey(database, tableName),
        Triple.of(version.getLeft(), version.getRight(), tableSchema));
  }

  private static final class TableSchemaCacheKey {
    private final String database;
    private final String tableName;

    private TableSchemaCacheKey(final String database, final String tableName) {
      this.database = database;
      this.tableName = tableName;
    }

    @Override
    public boolean equals(final Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof TableSchemaCacheKey)) {
        return false;
      }
      final TableSchemaCacheKey that = (TableSchemaCacheKey) o;
      return Objects.equals(database, that.database) && Objects.equals(tableName, that.tableName);
    }

    @Override
    public int hashCode() {
      return Objects.hash(database, tableName);
    }
  }

  private TsFileProcessor insertTabletWithTypeConsistencyCheck(
      TsFileProcessor tsFileProcessor,
      InsertTabletNode insertTabletNode,
      List<int[]> rangeList,
      TSStatus[] results,
      boolean noFailure,
      long[] infoForMetrics)
      throws WriteProcessException {

    return tsFileProcessor;
  }

  TableSchema resolveTableSchemaForTsFileWrite(
      final String database,
      final String tableName,
      final ITableCache tableCache,
      final boolean generatedByRemoteConsensusLeader) {
    for (int attempt = 0; attempt < TABLE_SCHEMA_RESOLUTION_MAX_ATTEMPTS; attempt++) {
      TsTable tsTable =
          tableCache.getTable(
              database, tableName, false, LeaseFencedRetryPolicy.RETRY_UNTIL_SUCCESS);
      if (tsTable == null) {
        final TableSchema schema;
        try {
          schema =
              fetchTableSchemaFromConfigNode(database, tableName, generatedByRemoteConsensusLeader);
        } catch (SemanticException | TableLostRuntimeException e) {
          if (tableCache.getTableInCache(database, tableName) != null) {
            continue;
          }
          throw e;
        }
        tsTable = tableCache.getTableInCache(database, tableName);
        if (tsTable == null) {
          return schema;
        }
      }

      final Pair<Long, Long> tableVersion = tsTable.getInstanceVersion();
      final TableSchema schema = resolveSchemaFromCache(database, tableName, tsTable);
      if (schema != null
          && tableVersion.equals(tsTable.getInstanceVersion())
          && tsTable == tableCache.getTableInCache(database, tableName)) {
        return schema;
      }
    }

    throw new MetadataLeaseFencedException(
        StorageEngineMessages
            .EXCEPTION_FAILED_TO_OBTAIN_A_STABLE_TABLE_SCHEMA_FOR_TSFILE_REGISTRATION_24F0C44B,
        LeaseFencedRetryPolicy.RETRY_UNTIL_SUCCESS);
  }

  TableSchema resolveSchemaFromCache(
      final String database, final String tableName, final TsTable tsTable) {
    for (int attempt = 0; attempt < TABLE_SCHEMA_RESOLUTION_MAX_ATTEMPTS; attempt++) {
      final Pair<Long, Long> currentVersion = tsTable.getInstanceVersion();
      final TableSchema cachedSchema = getTableSchemaFromCache(database, tableName, currentVersion);
      if (cachedSchema != null) {
        if (currentVersion.equals(tsTable.getInstanceVersion())) {
          return cachedSchema;
        }
        continue;
      }

      final TableSchema schema = TsFileTableSchemaUtil.toTsFileTableSchemaNoAttribute(tsTable);
      if (!currentVersion.equals(tsTable.getInstanceVersion())) {
        continue;
      }
      cacheTableSchema(database, tableName, currentVersion, schema);
      if (currentVersion.equals(tsTable.getInstanceVersion())) {
        return schema;
      }
    }
    return null;
  }

  TableSchema fetchTableSchemaFromConfigNode(
      final String database,
      final String tableName,
      final boolean generatedByRemoteConsensusLeader) {
    try (ConfigNodeClient client =
        ConfigNodeClientManager.getInstance().borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      final TDescTableResp resp = client.describeTable(database, tableName, false);
      return tableSchemaFromConfigNodeResponse(
          database, tableName, resp, generatedByRemoteConsensusLeader);
    } catch (TException | ClientManagerException e) {
      logger.error(
          StorageEngineMessages
              .STORAGE_LOG_REMOTE_REQUEST_CONFIG_NODE_FAILED_THAT_JUDGMENT_IF_TABLE_25FE3602,
          e.getMessage(),
          e);
      throw new SemanticException(e, TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());
    }
  }

  TableSchema tableSchemaFromConfigNodeResponse(
      final String database, final String tableName, final TDescTableResp resp) {
    return tableSchemaFromConfigNodeResponse(database, tableName, resp, true);
  }

  TableSchema tableSchemaFromConfigNodeResponse(
      final String database,
      final String tableName,
      final TDescTableResp resp,
      final boolean generatedByRemoteConsensusLeader) {
    if (resp == null || resp.getStatus() == null) {
      throw new SemanticException(
          String.format(
              StorageEngineMessages
                  .EXCEPTION_FAILED_TO_DESCRIBE_TABLE_ARG_ARG_FROM_CONFIGNODE_BFBC7FBC,
              database,
              tableName),
          TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());
    }
    if (resp.getStatus().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      if (resp.getStatus().getCode() == TSStatusCode.TABLE_NOT_EXISTS.getStatusCode()) {
        if (generatedByRemoteConsensusLeader) {
          CommonMetadataUtils.throwTableNotExistsException(database, tableName);
        }
        throw new TableLostRuntimeException(database, tableName);
      }
      throw new SemanticException(resp.getStatus().getMessage(), resp.getStatus().getCode());
    }
    if (resp.getTableInfo() == null) {
      throw new SemanticException(
          String.format(
              StorageEngineMessages
                  .EXCEPTION_FAILED_TO_DESCRIBE_TABLE_ARG_ARG_FROM_CONFIGNODE_BFBC7FBC,
              database,
              tableName),
          TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());
    }
    return TsFileTableSchemaUtil.tsTableBufferToTableSchemaNoAttribute(
        ByteBuffer.wrap(resp.getTableInfo()));
  }

  private void registerToTsFile(InsertNode node, TsFileProcessor tsFileProcessor) {
    final String tableName = node.getTableName();
    if (tableName != null) {
      final ITableCache tableCache = DataNodeTableCache.getInstance();
      tsFileProcessor.registerToTsFile(
          tableName,
          tableCache::getInstanceVersion,
          t ->
              resolveTableSchemaForTsFileWrite(
                  getDatabaseName(), t, tableCache, node.isGeneratedByRemoteConsensusLeader()));
    }
  }

  private void tryToUpdateInsertTabletLastCache(final InsertTabletNode node) {
    node.updateLastCache(getDatabaseName());
  }

  private void tryToUpdateInsertTabletLastCache(
      final InsertTabletNode node, final TSStatus[] results) {
    node.updateLastCache(getDatabaseName(), results);
  }

  private TsFileProcessor insertToTsFileProcessor(
      InsertRowNode insertRowNode, boolean sequence, long timePartitionId)
      throws WriteProcessException {
    if (insertRowNode.shouldSkipWrite()) {
      return null;
    }
    TsFileProcessor tsFileProcessor = getOrCreateTsFileProcessor(timePartitionId, sequence);
    long[] infoForMetrics = new long[5];
    // infoForMetrics[0]: CreateMemtableBlockTimeCost
    // infoForMetrics[1]: ScheduleMemoryBlockTimeCost
    // infoForMetrics[2]: ScheduleWalTimeCost
    // infoForMetrics[3]: ScheduleMemTableTimeCost
    // infoForMetrics[4]: InsertedPointsNumber
    // register TableSchema (and maybe more) for table insertion
    registerToTsFile(insertRowNode, tsFileProcessor);
    tsFileProcessor.insert(insertRowNode, infoForMetrics);
    updateTsFileProcessorMetric(insertRowNode, infoForMetrics);
    return tsFileProcessor;
  }

  private void tryToUpdateInsertRowLastCache(final InsertRowNode node) {
    node.updateLastCache(databaseName);
  }

  private List<InsertRowNode> insertToTsFileProcessors(
      InsertRowsNode insertRowsNode,
      BitSet insertableRows,
      long[] timePartitionIds,
      long[] infoForMetrics) {
    return insertRowsWithFlushTimeReclassification(
        insertRowsNode.getInsertRowNodeList(),
        insertableRows,
        insertRowsNode.getResults(),
        timePartitionIds,
        infoForMetrics,
        insertRowNode -> createGroupedInsertRowsNode(insertRowsNode, insertRowNode));
  }

  private List<InsertRowNode> insertRowsWithFlushTimeReclassification(
      final List<InsertRowNode> insertRowNodes,
      final BitSet insertableRows,
      final Map<Integer, TSStatus> results,
      final long[] timePartitionIds,
      final long[] infoForMetrics,
      final InsertRowsGroupFactory groupFactory) {
    final Set<Long> timePartitionIdSet = new HashSet<>();
    final Map<Long, List<Integer>> rowIndexesByPartition = new HashMap<>();
    if (config.isEnableSeparateData()) {
      for (int i = insertableRows.nextSetBit(0); i >= 0; i = insertableRows.nextSetBit(i + 1)) {
        timePartitionIdSet.add(timePartitionIds[i]);
      }
      for (final long timePartitionId : timePartitionIdSet) {
        flushMarkedProcessorsForTimePartition(timePartitionId);
      }
    }

    final BitSet processedRows = new BitSet(insertRowNodes.size());
    final List<InsertRowNode> executedInsertRowNodeList = new ArrayList<>();
    long observedFlushTimeVersionEpoch = lastFlushTimeVersionEpoch.get();
    final Map<Long, Long> groupedFlushTimeVersions =
        snapshotLastFlushTimeVersions(timePartitionIdSet);
    Map<TsFileProcessor, InsertRowsNode> groupedRows =
        buildInsertRowsGroups(
            insertRowNodes,
            insertableRows,
            processedRows,
            results,
            timePartitionIds,
            groupFactory,
            null,
            rowIndexesByPartition);
    boolean rowIndexesBuilt = false;

    while (!groupedRows.isEmpty()) {
      final long currentFlushTimeVersionEpoch = lastFlushTimeVersionEpoch.get();
      if (observedFlushTimeVersionEpoch != currentFlushTimeVersionEpoch) {
        observedFlushTimeVersionEpoch = currentFlushTimeVersionEpoch;
        Set<Long> changedPartitions = updateChangedFlushTimeVersions(groupedFlushTimeVersions);
        if (!changedPartitions.isEmpty()) {
          if (!rowIndexesBuilt) {
            indexInsertRowsByTimePartition(insertableRows, timePartitionIds, rowIndexesByPartition);
            rowIndexesBuilt = true;
          }
          reclassifyInsertRowsGroups(
              groupedRows,
              insertRowNodes,
              insertableRows,
              processedRows,
              results,
              timePartitionIds,
              groupFactory,
              changedPartitions,
              rowIndexesByPartition);
          continue;
        }
      }

      final Entry<TsFileProcessor, InsertRowsNode> entry = groupedRows.entrySet().iterator().next();
      final InsertRowsNode subInsertRowsNode = entry.getValue();
      subInsertRowsNode.setLastFragment(groupedRows.size() == 1);
      try {
        final InsertRowsExecutionResult executionResult =
            insertRowsWithTypeConsistencyCheck(entry.getKey(), subInsertRowsNode, infoForMetrics);
        executedInsertRowNodeList.addAll(executionResult.insertedRows);
        results.putAll(executionResult.failedResults);
        markInsertRowsProcessed(subInsertRowsNode, processedRows);
        for (TsFileProcessor tsFileProcessor : executionResult.insertedProcessors) {
          // check memtable size and may asyncTryToFlush the work memtable
          if (tsFileProcessor.shouldFlush()) {
            fileFlushPolicy.apply(this, tsFileProcessor, tsFileProcessor.isSequence());
          }
        }
      } catch (WriteProcessException e) {
        recordInsertRowsFailure(results, subInsertRowsNode, e.getErrorCode(), e.getMessage());
        markInsertRowsProcessed(subInsertRowsNode, processedRows);
      }
      groupedRows.remove(entry.getKey());
    }
    return executedInsertRowNodeList;
  }

  private Map<TsFileProcessor, InsertRowsNode> buildInsertRowsGroups(
      final List<InsertRowNode> insertRowNodes,
      final BitSet insertableRows,
      final BitSet processedRows,
      final Map<Integer, TSStatus> results,
      final long[] timePartitionIds,
      final InsertRowsGroupFactory groupFactory,
      final Set<Long> partitionsToBuild,
      final Map<Long, List<Integer>> rowIndexesByPartition) {
    final Map<TsFileProcessor, InsertRowsNode> groupedRows = new HashMap<>();
    if (partitionsToBuild == null) {
      for (int i = insertableRows.nextSetBit(0); i >= 0; i = insertableRows.nextSetBit(i + 1)) {
        addInsertRowToGroup(
            groupedRows, insertRowNodes, processedRows, results, timePartitionIds, groupFactory, i);
      }
    } else {
      for (final long timePartitionId : partitionsToBuild) {
        final List<Integer> rowIndexes = rowIndexesByPartition.get(timePartitionId);
        if (rowIndexes == null) {
          continue;
        }
        for (final int i : rowIndexes) {
          addInsertRowToGroup(
              groupedRows,
              insertRowNodes,
              processedRows,
              results,
              timePartitionIds,
              groupFactory,
              i);
        }
      }
    }
    return groupedRows;
  }

  private void indexInsertRowsByTimePartition(
      final BitSet insertableRows,
      final long[] timePartitionIds,
      final Map<Long, List<Integer>> rowIndexesByPartition) {
    for (int i = insertableRows.nextSetBit(0); i >= 0; i = insertableRows.nextSetBit(i + 1)) {
      rowIndexesByPartition
          .computeIfAbsent(timePartitionIds[i], unused -> new ArrayList<>())
          .add(i);
    }
  }

  private void addInsertRowToGroup(
      final Map<TsFileProcessor, InsertRowsNode> groupedRows,
      final List<InsertRowNode> insertRowNodes,
      final BitSet processedRows,
      final Map<Integer, TSStatus> results,
      final long[] timePartitionIds,
      final InsertRowsGroupFactory groupFactory,
      final int insertRowNodeIndex) {
    if (processedRows.get(insertRowNodeIndex)) {
      return;
    }
    final InsertRowNode insertRowNode = insertRowNodes.get(insertRowNodeIndex);
    final boolean isSequence =
        config.isEnableSeparateData()
            && insertRowNode.getTime()
                > lastFlushTimeMap.getFlushedTime(
                    timePartitionIds[insertRowNodeIndex], insertRowNode.getDeviceID());
    final TsFileProcessor tsFileProcessor;
    try {
      tsFileProcessor =
          getOrCreateTsFileProcessor(timePartitionIds[insertRowNodeIndex], isSequence);
    } catch (WriteProcessException e) {
      results.put(insertRowNodeIndex, RpcUtils.getStatus(e.getErrorCode(), e.getMessage()));
      processedRows.set(insertRowNodeIndex);
      return;
    }
    groupedRows.compute(
        tsFileProcessor,
        (k, v) -> {
          if (v == null) {
            v = groupFactory.create(insertRowNode);
          }
          appendInsertRowNode(v, insertRowNode, insertRowNodeIndex);
          return v;
        });
  }

  private void reclassifyInsertRowsGroups(
      final Map<TsFileProcessor, InsertRowsNode> groupedRows,
      final List<InsertRowNode> insertRowNodes,
      final BitSet insertableRows,
      final BitSet processedRows,
      final Map<Integer, TSStatus> results,
      final long[] timePartitionIds,
      final InsertRowsGroupFactory groupFactory,
      final Set<Long> changedPartitions,
      final Map<Long, List<Integer>> rowIndexesByPartition) {
    groupedRows
        .keySet()
        .removeIf(processor -> changedPartitions.contains(processor.getTimeRangeId()));
    groupedRows.putAll(
        buildInsertRowsGroups(
            insertRowNodes,
            insertableRows,
            processedRows,
            results,
            timePartitionIds,
            groupFactory,
            changedPartitions,
            rowIndexesByPartition));
  }

  private void markInsertRowsProcessed(
      final InsertRowsNode insertRowsNode, final BitSet processedRows) {
    for (final int index : insertRowsNode.getInsertRowNodeIndexList()) {
      processedRows.set(index);
    }
  }

  @FunctionalInterface
  private interface InsertRowsGroupFactory {
    InsertRowsNode create(InsertRowNode insertRowNode);
  }

  private InsertRowsExecutionResult insertRowsWithTypeConsistencyCheck(
      TsFileProcessor tsFileProcessor, InsertRowsNode subInsertRowsNode, long[] infoForMetrics)
      throws WriteProcessException {
    if (tsFileProcessor.alreadyMarkedClosing()) {
      // A previous processor group may have flushed and closed this processor after the groups
      // were built. Reclassify this group's rows against the updated flush times before writing.
      return retryInsertRowsAfterFlush(
          subInsertRowsNode, tsFileProcessor.getTimeRangeId(), infoForMetrics);
    }

    try {
      registerToTsFile(subInsertRowsNode, tsFileProcessor);
    } catch (SemanticException | TableLostRuntimeException e) {
      final InsertRowsExecutionResult executionResult = new InsertRowsExecutionResult();
      executionResult.recordFailure(subInsertRowsNode, e.getErrorCode(), e.getMessage());
      return executionResult;
    }

    try {
      tsFileProcessor.insertRows(subInsertRowsNode, infoForMetrics);
      InsertRowsExecutionResult executionResult = new InsertRowsExecutionResult();
      executionResult.recordSuccess(tsFileProcessor, subInsertRowsNode);
      return executionResult;
    } catch (DataTypeInconsistentException e) {
      InsertRowNode firstRow = subInsertRowsNode.getInsertRowNodeList().get(0);
      long timePartitionId = TimePartitionUtils.getTimePartitionId(firstRow.getTime());
      // flush both MemTables so that the new type can be inserted into a new MemTable
      flushWorkingProcessorsForTimePartition(timePartitionId);
      return retryInsertRowsAfterFlush(subInsertRowsNode, timePartitionId, infoForMetrics);
    }
  }

  private InsertRowsNode createGroupedInsertRowsNode(
      final InsertRowsNode sourceInsertRowsNode, final InsertRowNode firstInsertRowNode) {
    final InsertRowsNode groupedInsertRowsNode = sourceInsertRowsNode.emptyClone();
    initializeGroupedInsertRowsNode(
        groupedInsertRowsNode,
        firstInsertRowNode,
        sourceInsertRowsNode.getPhysicalTime(),
        sourceInsertRowsNode.getNodeId(),
        sourceInsertRowsNode.getSyncIndex());
    return groupedInsertRowsNode;
  }

  private InsertRowsNode createGroupedInsertRowsNode(
      final InsertRowsOfOneDeviceNode sourceInsertRowsNode,
      final InsertRowNode firstInsertRowNode) {
    final InsertRowsNode groupedInsertRowsNode =
        new InsertRowsNode(sourceInsertRowsNode.getPlanNodeId());
    initializeGroupedInsertRowsNode(
        groupedInsertRowsNode,
        firstInsertRowNode,
        sourceInsertRowsNode.getPhysicalTime(),
        sourceInsertRowsNode.getNodeId(),
        sourceInsertRowsNode.getSyncIndex());
    return groupedInsertRowsNode;
  }

  private void initializeGroupedInsertRowsNode(
      final InsertRowsNode groupedInsertRowsNode,
      final InsertRowNode firstInsertRowNode,
      final long physicalTime,
      final int nodeId,
      final long syncIndex) {
    groupedInsertRowsNode.setSearchIndex(firstInsertRowNode.getSearchIndex());
    groupedInsertRowsNode.setPhysicalTime(physicalTime);
    groupedInsertRowsNode.setNodeId(nodeId);
    groupedInsertRowsNode.setSyncIndex(syncIndex);
    groupedInsertRowsNode.setAligned(firstInsertRowNode.isAligned());
    if (firstInsertRowNode.isGeneratedByPipe()) {
      groupedInsertRowsNode.markAsGeneratedByPipe();
    }
    if (firstInsertRowNode.isGeneratedByRemoteConsensusLeader()) {
      groupedInsertRowsNode.markAsGeneratedByRemoteConsensusLeader();
    }
  }

  private void appendInsertRowNode(
      final InsertRowsNode groupedInsertRowsNode,
      final InsertRowNode insertRowNode,
      final int insertRowNodeIndex) {
    if (groupedInsertRowsNode.isAligned() != insertRowNode.isAligned()) {
      groupedInsertRowsNode.setMixingAlignment(true);
    }
    groupedInsertRowsNode.addOneInsertRowNode(insertRowNode, insertRowNodeIndex);
    groupedInsertRowsNode.updateProgressIndex(insertRowNode.getProgressIndex());
  }

  private void flushWorkingProcessorsForTimePartition(final long timePartitionId) {
    TsFileProcessor workSequenceProcessor = workSequenceTsFileProcessors.get(timePartitionId);
    if (workSequenceProcessor != null) {
      fileFlushPolicy.apply(this, workSequenceProcessor, workSequenceProcessor.isSequence());
    }
    TsFileProcessor workUnsequenceProcessor = workUnsequenceTsFileProcessors.get(timePartitionId);
    if (workUnsequenceProcessor != null) {
      fileFlushPolicy.apply(this, workUnsequenceProcessor, workUnsequenceProcessor.isSequence());
    }
  }

  private InsertRowsExecutionResult retryInsertRowsAfterFlush(
      final InsertRowsNode subInsertRowsNode,
      final long timePartitionId,
      final long[] infoForMetrics) {
    final InsertRowsExecutionResult executionResult = new InsertRowsExecutionResult();
    final Set<Integer> processedRows = new HashSet<>();
    long groupedFlushTimeVersion = getLastFlushTimeVersion(timePartitionId);
    Map<TsFileProcessor, InsertRowsNode> retriedProcessorMap =
        buildRetriedInsertRowsGroups(
            subInsertRowsNode, timePartitionId, processedRows, executionResult);

    while (!retriedProcessorMap.isEmpty()) {
      final long currentFlushTimeVersion = getLastFlushTimeVersion(timePartitionId);
      if (groupedFlushTimeVersion != currentFlushTimeVersion) {
        groupedFlushTimeVersion = currentFlushTimeVersion;
        retriedProcessorMap =
            buildRetriedInsertRowsGroups(
                subInsertRowsNode, timePartitionId, processedRows, executionResult);
        continue;
      }

      final Entry<TsFileProcessor, InsertRowsNode> retriedEntry =
          retriedProcessorMap.entrySet().iterator().next();
      final TsFileProcessor retriedProcessor = retriedEntry.getKey();
      if (retriedProcessor.alreadyMarkedClosing()) {
        groupedFlushTimeVersion = getLastFlushTimeVersion(timePartitionId);
        retriedProcessorMap =
            buildRetriedInsertRowsGroups(
                subInsertRowsNode, timePartitionId, processedRows, executionResult);
        continue;
      }

      final InsertRowsNode retriedInsertRowsNode = retriedEntry.getValue();
      retriedInsertRowsNode.setLastFragment(
          subInsertRowsNode.isLastFragment() && retriedProcessorMap.size() == 1);
      boolean shouldInsert = true;
      try {
        registerToTsFile(retriedInsertRowsNode, retriedProcessor);
      } catch (SemanticException | TableLostRuntimeException e) {
        executionResult.recordFailure(retriedInsertRowsNode, e.getErrorCode(), e.getMessage());
        shouldInsert = false;
      }
      if (shouldInsert) {
        try {
          retriedProcessor.insertRows(retriedInsertRowsNode, infoForMetrics);
          executionResult.recordSuccess(retriedProcessor, retriedInsertRowsNode);
        } catch (WriteProcessException e) {
          executionResult.recordFailure(retriedInsertRowsNode, e);
        }
      }
      processedRows.addAll(retriedInsertRowsNode.getInsertRowNodeIndexList());
      retriedProcessorMap.remove(retriedProcessor);
    }
    return executionResult;
  }

  private Map<TsFileProcessor, InsertRowsNode> buildRetriedInsertRowsGroups(
      final InsertRowsNode subInsertRowsNode,
      final long timePartitionId,
      final Set<Integer> processedRows,
      final InsertRowsExecutionResult executionResult) {
    final Map<TsFileProcessor, InsertRowsNode> retriedProcessorMap = new HashMap<>();
    for (int i = 0; i < subInsertRowsNode.getInsertRowNodeList().size(); i++) {
      final InsertRowNode insertRowNode = subInsertRowsNode.getInsertRowNodeList().get(i);
      final int insertRowNodeIndex = subInsertRowsNode.getInsertRowNodeIndexList().get(i);
      if (processedRows.contains(insertRowNodeIndex)) {
        continue;
      }
      final boolean isSequence =
          config.isEnableSeparateData()
              && insertRowNode.getTime()
                  > lastFlushTimeMap.getFlushedTime(timePartitionId, insertRowNode.getDeviceID());
      final TsFileProcessor retriedProcessor;
      try {
        retriedProcessor = getOrCreateTsFileProcessor(timePartitionId, isSequence);
      } catch (WriteProcessException e) {
        executionResult.recordFailure(insertRowNodeIndex, e);
        processedRows.add(insertRowNodeIndex);
        continue;
      }
      retriedProcessorMap.compute(
          retriedProcessor,
          (k, v) -> {
            if (v == null) {
              v = createGroupedInsertRowsNode(subInsertRowsNode, insertRowNode);
            }
            appendInsertRowNode(v, insertRowNode, insertRowNodeIndex);
            return v;
          });
    }
    return retriedProcessorMap;
  }

  private static final class InsertRowsExecutionResult {
    private final List<TsFileProcessor> insertedProcessors = new ArrayList<>();
    private final List<InsertRowNode> insertedRows = new ArrayList<>();
    private final Map<Integer, TSStatus> failedResults = new HashMap<>();

    private void recordSuccess(
        final TsFileProcessor tsFileProcessor, final InsertRowsNode insertRowsNode) {
      insertedProcessors.add(tsFileProcessor);
      insertedRows.addAll(insertRowsNode.getInsertRowNodeList());
    }

    private void recordFailure(
        final InsertRowsNode insertRowsNode, final WriteProcessException exception) {
      recordFailure(insertRowsNode, exception.getErrorCode(), exception.getMessage());
    }

    private void recordFailure(
        final InsertRowsNode insertRowsNode, final int errorCode, final String errorMessage) {
      final TSStatus failureStatus = RpcUtils.getStatus(errorCode, errorMessage);
      for (final int failedIndex : insertRowsNode.getInsertRowNodeIndexList()) {
        failedResults.put(failedIndex, failureStatus);
      }
    }

    private void recordFailure(final int failedIndex, final WriteProcessException exception) {
      failedResults.put(
          failedIndex, RpcUtils.getStatus(exception.getErrorCode(), exception.getMessage()));
    }
  }

  private void recordInsertRowsFailure(
      final Map<Integer, TSStatus> results,
      final InsertRowsNode failedInsertRowsNode,
      final int errorCode,
      final String errorMessage) {
    final TSStatus failureStatus = RpcUtils.getStatus(errorCode, errorMessage);
    for (Integer failedIndex : failedInsertRowsNode.getInsertRowNodeIndexList()) {
      results.put(failedIndex, failureStatus);
    }
  }

  private void tryToUpdateInsertRowsLastCache(List<InsertRowNode> nodeList) {
    for (InsertRowNode node : nodeList) {
      node.updateLastCache(databaseName);
    }
  }

  /**
   * WAL module uses this method to flush memTable
   *
   * @return True if flush task is submitted successfully
   */
  public boolean submitAFlushTask(long timeRangeId, boolean sequence, IMemTable memTable) {
    writeLock("submitAFlushTask");
    try {
      if (memTable.getFlushStatus() != FlushStatus.WORKING) {
        return false;
      }

      TsFileProcessor tsFileProcessor;
      if (sequence) {
        tsFileProcessor = workSequenceTsFileProcessors.get(timeRangeId);
      } else {
        tsFileProcessor = workUnsequenceTsFileProcessors.get(timeRangeId);
      }
      // only submit when tsFileProcessor exists and memTables are same
      boolean shouldSubmit =
          tsFileProcessor != null && tsFileProcessor.getWorkMemTable() == memTable;
      if (shouldSubmit) {
        fileFlushPolicy.apply(this, tsFileProcessor, tsFileProcessor.isSequence());
      }
      return shouldSubmit;
    } finally {
      writeUnlock();
    }
  }

  /**
   * mem control module uses this method to flush memTable
   *
   * @param tsFileProcessor tsfile processor in which memTable to be flushed
   */
  public void submitAFlushTaskWhenShouldFlush(TsFileProcessor tsFileProcessor) {
    if (closingSequenceTsFileProcessor.contains(tsFileProcessor)
        || closingUnSequenceTsFileProcessor.contains(tsFileProcessor)
        || tsFileProcessor.alreadyMarkedClosing()) {
      return;
    }
    writeLock("submitAFlushTaskWhenShouldFlush");
    try {
      // check memtable size and may asyncTryToFlush the work memtable
      if (tsFileProcessor.shouldFlush()) {
        fileFlushPolicy.apply(this, tsFileProcessor, tsFileProcessor.isSequence());
      }
    } finally {
      writeUnlock();
    }
  }

  protected TsFileProcessor getOrCreateTsFileProcessor(long timeRangeId, boolean sequence)
      throws WriteProcessException {
    TsFileProcessor tsFileProcessor = null;
    int retryCnt = 0;
    do {
      try {
        if (IoTDBDescriptor.getInstance().getConfig().isQuotaEnable()) {
          if (!DataNodeSpaceQuotaManager.getInstance().checkRegionDisk(databaseName)) {
            throw new ExceedQuotaException(
                String.format(
                    StorageEngineMessages
                        .STORAGE_EXCEPTION_UNABLE_TO_CONTINUE_WRITING_DATA_BECAUSE_THE_SPACE_ALLOCATED_9A5FB99E,
                    databaseName),
                TSStatusCode.SPACE_QUOTA_EXCEEDED.getStatusCode());
          }
        }
        if (sequence) {
          tsFileProcessor =
              getOrCreateTsFileProcessorIntern(timeRangeId, workSequenceTsFileProcessors, true);
        } else {
          tsFileProcessor =
              getOrCreateTsFileProcessorIntern(timeRangeId, workUnsequenceTsFileProcessors, false);
        }
      } catch (DiskSpaceInsufficientException e) {
        logger.error(
            StorageEngineMessages
                .STORAGE_LOG_DISK_SPACE_IS_INSUFFICIENT_WHEN_CREATING_TSFILE_PROCESSOR_4032BAF0,
            e);
        throw new WriteProcessException(e.getMessage(), e.getErrorCode(), true);
      } catch (IOException e) {
        if (retryCnt < 3) {
          logger.warn(StorageEngineMessages.IOEXCEPTION_CREATING_TSFILE_PROCESSOR_RETRY, e);
          retryCnt++;
        } else {
          logger.error(
              StorageEngineMessages
                  .STORAGE_LOG_MEET_IOEXCEPTION_WHEN_CREATING_TSFILEPROCESSOR_CHANGE_SYSTEM_4337F729,
              e);
          DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e);
          CommonDescriptor.getInstance().getConfig().handleUnrecoverableError(e);
          throw new WriteProcessException(
              String.format(
                  StorageEngineMessages
                      .STORAGE_EXCEPTION_FAILED_TO_CREATE_TSFILEPROCESSOR_FOR_DATABASE_S_TIMEPARTITIONID_0CD885BB,
                  databaseName,
                  timeRangeId),
              e);
        }
      } catch (ExceedQuotaException e) {
        logger.error(e.getMessage());
        throw new WriteProcessException(e.getMessage(), e.getErrorCode(), true);
      }
    } while (tsFileProcessor == null);
    return tsFileProcessor;
  }

  /**
   * get processor from hashmap, flush oldest processor if necessary
   *
   * @param timeRangeId time partition range
   * @param tsFileProcessorTreeMap tsFileProcessorTreeMap
   * @param sequence whether is sequence or not
   */
  private TsFileProcessor getOrCreateTsFileProcessorIntern(
      long timeRangeId, TreeMap<Long, TsFileProcessor> tsFileProcessorTreeMap, boolean sequence)
      throws IOException, DiskSpaceInsufficientException {

    TsFileProcessor res = tsFileProcessorTreeMap.get(timeRangeId);
    if (null == res) {
      // build new processor, memory control module will control the number of memtables
      TimePartitionManager.getInstance()
          .updateAfterOpeningTsFileProcessor(
              new DataRegionId(Integer.parseInt(dataRegionIdString)), timeRangeId);
      res = newTsFileProcessor(sequence, timeRangeId);
      if (workSequenceTsFileProcessors.get(timeRangeId) == null
          && workUnsequenceTsFileProcessors.get(timeRangeId) == null) {
        WritingMetrics.getInstance().recordActiveTimePartitionCount(1);
      }
      tsFileProcessorTreeMap.put(timeRangeId, res);
      tsFileManager.add(res.getTsFileResource(), sequence);
    }

    return res;
  }

  private TsFileProcessor newTsFileProcessor(boolean sequence, long timePartitionId)
      throws IOException, DiskSpaceInsufficientException {
    long version =
        partitionMaxFileVersions.compute(
            timePartitionId, (key, oldVersion) -> (oldVersion == null ? 1 : oldVersion + 1));
    String filePath =
        TsFileNameGenerator.generateNewTsFilePathWithMkdir(
            sequence,
            databaseName,
            dataRegionIdString,
            timePartitionId,
            System.currentTimeMillis(),
            version,
            0,
            0);

    return getTsFileProcessor(sequence, filePath, timePartitionId);
  }

  private TsFileProcessor getTsFileProcessor(
      boolean sequence, String filePath, long timePartitionId) throws IOException {
    TsFileProcessor tsFileProcessor =
        new TsFileProcessor(
            databaseName + FILE_NAME_SEPARATOR + dataRegionIdString,
            fsFactory.getFileWithParent(filePath),
            dataRegionInfo,
            this::closeUnsealedTsFileProcessorCallBack,
            this::flushCallback,
            sequence);

    TsFileProcessorInfo tsFileProcessorInfo =
        new TsFileProcessorInfo(
            dataRegionInfo, tsFileProcessor.getTsFileResource().getTsFilePath());
    tsFileProcessor.setTsFileProcessorInfo(tsFileProcessorInfo);
    this.dataRegionInfo.initTsFileProcessorInfo(tsFileProcessor);

    tsFileProcessor.addCloseFileListeners(customCloseFileListeners);
    tsFileProcessor.addFlushListeners(customFlushListeners);
    tsFileProcessor.setTimeRangeId(timePartitionId);

    return tsFileProcessor;
  }

  private String getNewTsFileName(long time, long version, int mergeCnt, int unseqCompactionCnt) {
    return TsFileNameGenerator.generateNewTsFileName(time, version, mergeCnt, unseqCompactionCnt);
  }

  /**
   * close the TsFile represented by the given resource, thread-safe
   *
   * @param tsFileResource TsFile to be closed
   * @return a future related to the close task
   */
  public Future<?> asyncCloseOneTsFileProcessor(TsFileResource tsFileResource) {
    writeLock("asyncCloseOneTsFileProcessor");
    try {
      return asyncCloseOneTsFileProcessor(tsFileResource.isSeq(), tsFileResource.getProcessor());
    } finally {
      writeUnlock();
    }
  }

  /**
   * close one tsfile processor, thread-safety should be ensured by caller
   *
   * @param sequence whether this tsfile processor is sequence or not
   * @param tsFileProcessor tsfile processor
   */
  public Future<?> asyncCloseOneTsFileProcessor(boolean sequence, TsFileProcessor tsFileProcessor) {
    if (tsFileProcessor == null) {
      return CompletableFuture.completedFuture(null);
    }
    if (tsFileProcessor.getCloseFuture() != null) {
      return tsFileProcessor.getCloseFuture();
    }

    Future<?> future;
    Set<TsFileProcessor> closingTsFileProcessors =
        sequence ? closingSequenceTsFileProcessor : closingUnSequenceTsFileProcessor;
    TreeMap<Long, TsFileProcessor> workTsFileProcessors =
        sequence ? workSequenceTsFileProcessors : workUnsequenceTsFileProcessors;

    closingTsFileProcessors.add(tsFileProcessor);
    future = tsFileProcessor.asyncClose();
    if (future.isDone()) {
      closingTsFileProcessors.remove(tsFileProcessor);
    }
    workTsFileProcessors.remove(tsFileProcessor.getTimeRangeId());

    TsFileResource resource = tsFileProcessor.getTsFileResource();
    logger.info(
        StorageEngineMessages.STORAGE_LOG_ASYNC_CLOSE_TSFILE_FILE_START_TIME_FILE_END_TIME_65020832,
        resource.getTsFile().getAbsolutePath(),
        resource.getFileStartTime(),
        resource.getFileEndTime());
    if (workSequenceTsFileProcessors.get(tsFileProcessor.getTimeRangeId()) == null
        && workUnsequenceTsFileProcessors.get(tsFileProcessor.getTimeRangeId()) == null) {
      WritingMetrics.getInstance().recordActiveTimePartitionCount(-1);
    }
    return future;
  }

  /**
   * delete the database's own folder in folder data/system/databases
   *
   * @param systemDir system dir
   */
  public void deleteFolder(String systemDir) {
    logger.info(
        StorageEngineMessages.STORAGE_LOG_WILL_CLOSE_ALL_FILES_FOR_DELETING_DATA_FOLDER_93A5B15E,
        databaseName + "-" + dataRegionIdString,
        systemDir);
    int regionId = dataRegionId.getId();
    if (isTableModel) {
      TableDiskUsageIndex.getInstance().remove(databaseName, regionId);
    }
    FileTimeIndexCacheRecorder.getInstance().removeFileTimeIndexCache(regionId);
    writeLock("deleteFolder");
    try {
      File dataRegionSystemFolder =
          SystemFileFactory.INSTANCE.getFile(
              systemDir + File.separator + databaseName, dataRegionIdString);
      org.apache.iotdb.commons.utils.FileUtils.deleteDirectoryAndEmptyParentWithRateLimiter(
          dataRegionSystemFolder, RegionMigrationFileRemoveRateLimiter.getInstance()::acquire);
    } finally {
      writeUnlock();
    }
  }

  public void shutdownUpgradeModFileThreadPool() {
    if (upgradeModFileThreadPool != null) {
      upgradeModFileThreadPool.shutdown();
    }
  }

  public void deleteDALFolderAndClose() {
    DeletionResourceManager.closeAndRemoveDAL(dataRegionId.getId());
  }

  /** close all tsfile resource */
  public void closeAllResources() {
    for (TsFileResource tsFileResource : tsFileManager.getTsFileList(false)) {
      try {
        tsFileResource.close();
      } catch (IOException e) {
        logger.error(StorageEngineMessages.CANNOT_CLOSE_TSFILE_RESOURCE, tsFileResource, e);
      }
    }
    for (TsFileResource tsFileResource : tsFileManager.getTsFileList(true)) {
      try {
        tsFileResource.close();
      } catch (IOException e) {
        logger.error(StorageEngineMessages.CANNOT_CLOSE_TSFILE_RESOURCE, tsFileResource, e);
      }
    }
  }

  /** delete tsfile */
  public void syncDeleteDataFiles() throws TsFileProcessorException {
    logger.info(
        StorageEngineMessages.STORAGE_LOG_WILL_CLOSE_ALL_FILES_FOR_DELETING_DATA_FILES_7768D429,
        databaseName + "-" + dataRegionIdString);
    writeLock("syncDeleteDataFiles");
    try {
      forceCloseAllWorkingTsFileProcessors();
      waitClosingTsFileProcessorFinished();

      // normally, mergingModification is just need to be closed by after a merge task is finished.
      // we close it here just for IT test.
      closeAllResources();
      List<TsFileResource> tsFileResourceList = tsFileManager.getTsFileList(true);
      tsFileResourceList.addAll(tsFileManager.getTsFileList(false));
      tsFileResourceList.forEach(
          x -> {
            FileMetrics.getInstance().deleteTsFile(Collections.singletonList(x));
            try {
              x.removeModFile();
            } catch (IOException e) {
              logger.warn(StorageEngineMessages.CANNOT_REMOVE_MOD_FILE, x, e);
            }
          });
      deleteAllDatabaseFolders(TierManager.getInstance().getAllFilesFolders());
      deleteAllObjectFiles(TierManager.getInstance().getAllObjectFileFolders());
      this.workSequenceTsFileProcessors.clear();
      this.workUnsequenceTsFileProcessors.clear();
      this.tsFileManager.clear();
      lastFlushTimeMap.clearFlushedTime();
      lastFlushTimeVersionByPartition.clear();
      lastFlushTimeVersionEpoch.set(0);
      pendingFlushTimeMapDegradations.clear();
      TimePartitionManager.getInstance()
          .removeTimePartitionInfo(new DataRegionId(Integer.parseInt(dataRegionIdString)));
    } catch (InterruptedException e) {
      logger.error(
          StorageEngineMessages
              .STORAGE_LOG_CLOSEFILENODECONDITION_ERROR_OCCURS_WHILE_WAITING_FOR_CLOSING_F33B72A6,
          databaseName + "-" + dataRegionIdString,
          e);
      Thread.currentThread().interrupt();
    } finally {
      writeUnlock();
    }
  }

  private void deleteAllDatabaseFolders(List<String> folder) {
    for (String tsfilePath : folder) {
      File dataRegionDataFolder =
          fsFactory.getFile(tsfilePath, databaseName + File.separator + dataRegionIdString);
      if (FSUtils.getFSType(dataRegionDataFolder) != FSType.LOCAL) {
        try {
          fsFactory.deleteDirectory(dataRegionDataFolder.getPath());
        } catch (IOException e) {
          logger.error(
              StorageEngineMessages.FAIL_TO_DELETE_DATA_REGION_FOLDER, dataRegionDataFolder);
        }
      } else {
        if (dataRegionDataFolder.exists()) {
          org.apache.iotdb.commons.utils.FileUtils.deleteDirectoryAndEmptyParentWithRateLimiter(
              dataRegionDataFolder, RegionMigrationFileRemoveRateLimiter.getInstance()::acquire);
        }
      }
    }
  }

  private void deleteAllObjectFiles(List<String> folders) {
    for (String objectFolder : folders) {
      File dataRegionObjectFolder = fsFactory.getFile(objectFolder, dataRegionIdString);
      if (!dataRegionObjectFolder.exists()) {
        continue;
      }

      AtomicLong totalSize = new AtomicLong(0);
      AtomicInteger count = new AtomicInteger(0);
      try (Stream<Path> paths = Files.walk(dataRegionObjectFolder.toPath())) {
        paths
            .filter(Files::isRegularFile)
            .filter(
                path -> {
                  String name = path.getFileName().toString();
                  return name.endsWith(".bin");
                })
            .forEach(
                path -> {
                  count.incrementAndGet();
                  totalSize.addAndGet(path.toFile().length());
                });
      } catch (IOException e) {
        logger.error(StorageEngineMessages.FAILED_TO_CHECK_OBJECT_FILES, e.getMessage());
      }
      FileMetrics.getInstance().decreaseObjectFileNum(count.get());
      FileMetrics.getInstance().decreaseObjectFileSize(totalSize.get());
      if (FSUtils.getFSType(dataRegionObjectFolder) != FSType.LOCAL) {
        try {
          fsFactory.deleteDirectory(dataRegionObjectFolder.getPath());
        } catch (IOException e) {
          logger.error(
              StorageEngineMessages.FAIL_TO_DELETE_DATA_REGION_OBJECT_FOLDER,
              dataRegionObjectFolder);
        }
      } else {
        if (dataRegionObjectFolder.exists()) {
          org.apache.iotdb.commons.utils.FileUtils.deleteFileOrDirectoryWithRateLimiter(
              dataRegionObjectFolder, RegionMigrationFileRemoveRateLimiter.getInstance()::acquire);
        }
      }
    }
  }

  public void timedFlushSeqMemTable() {
    int count = 0;
    writeLock("timedFlushSeqMemTable");
    try {
      // only check sequence tsfiles' memtables
      List<TsFileProcessor> tsFileProcessors =
          new ArrayList<>(workSequenceTsFileProcessors.values());
      long timeLowerBound = System.currentTimeMillis() - config.getSeqMemtableFlushInterval();
      for (TsFileProcessor tsFileProcessor : tsFileProcessors) {
        if (tsFileProcessor.getWorkMemTableUpdateTime() < timeLowerBound) {
          logger.info(
              StorageEngineMessages
                  .STORAGE_LOG_EXCEED_SEQUENCE_MEMTABLE_FLUSH_INTERVAL_SO_FLUSH_WORKING_23513D66,
              tsFileProcessor.getTimeRangeId(),
              databaseName,
              dataRegionIdString);
          fileFlushPolicy.apply(this, tsFileProcessor, tsFileProcessor.isSequence());
          count++;
        }
      }
    } finally {
      writeUnlock();
    }
    WritingMetrics.getInstance().recordTimedFlushMemTableCount(count);
  }

  public void timedFlushUnseqMemTable() {
    int count = 0;
    writeLock("timedFlushUnseqMemTable");
    try {
      // only check unsequence tsfiles' memtables
      List<TsFileProcessor> tsFileProcessors =
          new ArrayList<>(workUnsequenceTsFileProcessors.values());
      long timeLowerBound = System.currentTimeMillis() - config.getUnseqMemtableFlushInterval();

      for (TsFileProcessor tsFileProcessor : tsFileProcessors) {
        if (tsFileProcessor.getWorkMemTableUpdateTime() < timeLowerBound) {
          logger.info(
              StorageEngineMessages
                  .STORAGE_LOG_EXCEED_UNSEQUENCE_MEMTABLE_FLUSH_INTERVAL_SO_FLUSH_WORKING_BADB0B75,
              tsFileProcessor.getTimeRangeId(),
              databaseName,
              dataRegionIdString);
          fileFlushPolicy.apply(this, tsFileProcessor, tsFileProcessor.isSequence());
          count++;
        }
      }
    } finally {
      writeUnlock();
    }
    WritingMetrics.getInstance().recordTimedFlushMemTableCount(count);
  }

  /** Called under insertLock's write lock, after any memory-backpressure wait. */
  protected void checkIoTConsensusWriteAllowed() throws WriteProcessRejectException {
    if (config.getDataRegionConsensusProtocolClass().equals(ConsensusFactory.IOT_CONSENSUS)
        && (ioTConsensusWritesStopped
            || CommonDescriptor.getInstance().getConfig().isStopping()
            || CommonDescriptor.getInstance().getConfig().isReadOnly())) {
      throw new WriteProcessRejectException(
          CommonMessages.SYSTEM_READ_ONLY, TSStatusCode.SYSTEM_READ_ONLY.getStatusCode());
    }
  }

  /** Reject new IoTConsensus applies and drain admitted applies before closing storage or WAL. */
  public void stopIoTConsensusWrites() {
    writeLock("stopIoTConsensusWrites");
    try {
      ioTConsensusWritesStopped = true;
      while (ongoingIoTConsensusDeletions != 0) {
        ioTConsensusDeletionsDrained.awaitUninterruptibly();
      }
    } finally {
      writeUnlock();
    }
  }

  /** This method will be blocked until all tsfile processors are closed. */
  public void syncCloseAllWorkingTsFileProcessors() {
    try {
      List<Future<?>> tsFileProcessorsClosingFutures = new ArrayList<>();
      writeLock("syncCloseAllWorkingTsFileProcessors");
      try {
        for (TsFileProcessor tsFileProcessor : closingSequenceTsFileProcessor) {
          Future<?> closeFuture = tsFileProcessor.getCloseFuture();
          if (closeFuture != null) {
            tsFileProcessorsClosingFutures.add(closeFuture);
          }
        }
        for (TsFileProcessor tsFileProcessor : closingUnSequenceTsFileProcessor) {
          Future<?> closeFuture = tsFileProcessor.getCloseFuture();
          if (closeFuture != null) {
            tsFileProcessorsClosingFutures.add(closeFuture);
          }
        }
        tsFileProcessorsClosingFutures.addAll(asyncCloseAllWorkingTsFileProcessors());
      } finally {
        writeUnlock();
      }
      for (Future<?> f : tsFileProcessorsClosingFutures) {
        if (f != null) {
          f.get();
        }
      }
    } catch (InterruptedException | ExecutionException e) {
      logger.error(
          StorageEngineMessages
              .STORAGE_LOG_CLOSEFILENODECONDITION_ERROR_OCCURS_WHILE_WAITING_FOR_CLOSING_C4B97CC0,
          databaseName + "-" + dataRegionIdString,
          e);
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Closes all working TsFile processors and waits for processors that were already closing.
   *
   * <p>This stronger variant is used by a full flush before a Pipe completion barrier is published.
   * Unlike {@link #syncCloseAllWorkingTsFileProcessors()}, failures are propagated to the caller so
   * a failed flush can never publish a completion barrier.
   */
  public void syncCloseAllWorkingAndClosingTsFileProcessors()
      throws InterruptedException, ExecutionException {
    final Set<TsFileProcessor> targets = new HashSet<>();
    final Set<TsFileProcessor> targetsToClose = new HashSet<>();
    final List<Future<?>> closingFutures = new ArrayList<>();

    writeLock("syncCloseAllWorkingAndClosingTsFileProcessors");
    try {
      targets.addAll(closingSequenceTsFileProcessor);
      targets.addAll(closingUnSequenceTsFileProcessor);
      for (final TsFileProcessor target : targets) {
        closingFutures.add(target.getCloseFuture());
      }

      targetsToClose.addAll(workSequenceTsFileProcessors.values());
      targetsToClose.addAll(workUnsequenceTsFileProcessors.values());
      targets.addAll(targetsToClose);
    } finally {
      writeUnlock();
    }

    int closedProcessorCount = 0;
    while (!targetsToClose.isEmpty()) {
      final List<Future<?>> currentFutures = new ArrayList<>();
      // If the flush manager is still managing a processor, wait outside the region lock and retry
      // closing it after the flush manager releases it.
      final Set<TsFileProcessor> targetsWaitingForFlushManager = new HashSet<>();

      writeLock("syncCloseAllWorkingAndClosingTsFileProcessors");
      try {
        final Iterator<TsFileProcessor> iterator = targetsToClose.iterator();
        while (iterator.hasNext()) {
          final TsFileProcessor target = iterator.next();
          final Future<?> future =
              asyncCloseOneTsFileProcessorForFullFlush(target.isSequence(), target);
          currentFutures.add(future);
          if (target.alreadyMarkedClosing()) {
            closingFutures.add(future);
            iterator.remove();
            closedProcessorCount++;
          } else {
            targetsWaitingForFlushManager.add(target);
          }
        }
      } finally {
        writeUnlock();
      }

      for (final Future<?> future : currentFutures) {
        if (future != null) {
          future.get();
        }
      }
      for (final TsFileProcessor target : targetsWaitingForFlushManager) {
        target.waitUntilFlushManagerReleased();
      }
    }

    WritingMetrics.getInstance().recordManualFlushMemTableCount(closedProcessorCount);
    for (final Future<?> future : closingFutures) {
      if (future != null) {
        future.get();
      }
    }
    waitClosingTsFileProcessorFinished(targets);
  }

  public void syncCloseWorkingTsFileProcessors(boolean sequence) {
    try {
      writeLock("syncCloseWorkingTsFileProcessors");
      List<Future<?>> tsFileProcessorsClosingFutures = new ArrayList<>();
      int count = 0;
      try {
        // to avoid concurrent modification problem, we need a new array list
        for (TsFileProcessor tsFileProcessor :
            new ArrayList<>(
                sequence
                    ? workSequenceTsFileProcessors.values()
                    : workUnsequenceTsFileProcessors.values())) {
          tsFileProcessorsClosingFutures.add(
              asyncCloseOneTsFileProcessor(sequence, tsFileProcessor));
          count++;
        }
      } finally {
        writeUnlock();
      }
      WritingMetrics.getInstance().recordManualFlushMemTableCount(count);
      for (Future<?> f : tsFileProcessorsClosingFutures) {
        if (f != null) {
          f.get();
        }
      }
    } catch (InterruptedException | ExecutionException e) {
      logger.error(
          StorageEngineMessages
              .STORAGE_LOG_CLOSEFILENODECONDITION_ERROR_OCCURS_WHILE_WAITING_FOR_CLOSING_C4B97CC0,
          databaseName + "-" + dataRegionIdString,
          e);
      Thread.currentThread().interrupt();
    }
  }

  private void waitClosingTsFileProcessorFinished() throws InterruptedException {
    long startTime = System.currentTimeMillis();
    logger.info(
        StorageEngineMessages
            .STORAGE_LOG_START_TO_WAIT_TSFILES_TO_CLOSE_SEQ_FILES_UNSEQ_FILES_441F7130,
        closingSequenceTsFileProcessor,
        closingUnSequenceTsFileProcessor);
    while (!closingSequenceTsFileProcessor.isEmpty()
        || !closingUnSequenceTsFileProcessor.isEmpty()) {
      synchronized (closeDatabaseCondition) {
        // double check to avoid unnecessary waiting
        if (!closingSequenceTsFileProcessor.isEmpty()
            || !closingUnSequenceTsFileProcessor.isEmpty()) {
          closeDatabaseCondition.wait(60_000);
        }
      }
      if (System.currentTimeMillis() - startTime > 60_000) {
        logger.warn(
            StorageEngineMessages.STORAGE_LOG_HAS_SPENT_S_TO_WAIT_FOR_CLOSING_ALL_TSFILES_6C3EE4CE,
            databaseName + "-" + this.dataRegionIdString,
            (System.currentTimeMillis() - startTime) / 1000);
        logger.warn(
            StorageEngineMessages.STORAGE_LOG_SSEQ_FILES_UNSEQ_FILES_918AEB2A,
            closingSequenceTsFileProcessor,
            closingUnSequenceTsFileProcessor);
      }
    }
  }

  private void waitClosingTsFileProcessorFinished(final Set<TsFileProcessor> targets)
      throws InterruptedException {
    while (containsClosingTarget(targets)) {
      synchronized (closeDatabaseCondition) {
        if (containsClosingTarget(targets)) {
          closeDatabaseCondition.wait(60_000);
        }
      }
    }
  }

  private boolean containsClosingTarget(final Set<TsFileProcessor> targets) {
    for (final TsFileProcessor target : targets) {
      if (closingSequenceTsFileProcessor.contains(target)
          || closingUnSequenceTsFileProcessor.contains(target)) {
        return true;
      }
    }
    return false;
  }

  /** close all working tsfile processors */
  public List<Future<?>> asyncCloseAllWorkingTsFileProcessors() {
    writeLock("asyncCloseAllWorkingTsFileProcessors");
    List<Future<?>> futures = new ArrayList<>();
    int count = 0;
    try {
      logger.info(
          StorageEngineMessages.STORAGE_LOG_ASYNC_FORCE_CLOSE_ALL_FILES_IN_DATABASE_076AB4B9,
          databaseName + "-" + dataRegionIdString);
      // to avoid concurrent modification problem, we need a new array list
      for (TsFileProcessor tsFileProcessor :
          new ArrayList<>(workSequenceTsFileProcessors.values())) {
        futures.add(asyncCloseOneTsFileProcessor(true, tsFileProcessor));
        count++;
      }
      // to avoid concurrent modification problem, we need a new array list
      for (TsFileProcessor tsFileProcessor :
          new ArrayList<>(workUnsequenceTsFileProcessors.values())) {
        futures.add(asyncCloseOneTsFileProcessor(false, tsFileProcessor));
        count++;
      }
    } finally {
      writeUnlock();
    }
    WritingMetrics.getInstance().recordManualFlushMemTableCount(count);
    return futures;
  }

  private Future<?> asyncCloseOneTsFileProcessorForFullFlush(
      final boolean sequence, final TsFileProcessor tsFileProcessor) {
    if (tsFileProcessor == null) {
      return CompletableFuture.completedFuture(null);
    }
    if (tsFileProcessor.alreadyMarkedClosing()) {
      return tsFileProcessor.getCloseFuture();
    }

    final Set<TsFileProcessor> closingTsFileProcessors =
        sequence ? closingSequenceTsFileProcessor : closingUnSequenceTsFileProcessor;
    final TreeMap<Long, TsFileProcessor> workTsFileProcessors =
        sequence ? workSequenceTsFileProcessors : workUnsequenceTsFileProcessors;

    // Register before scheduling so even a very fast close callback can remove this processor.
    closingTsFileProcessors.add(tsFileProcessor);
    final Future<?> future = tsFileProcessor.asyncCloseForFullFlush();
    if (!tsFileProcessor.alreadyMarkedClosing()) {
      // A flush-manager task is still running. Keep the processor working, wait outside the locks,
      // and retry after the flush manager has released it.
      closingTsFileProcessors.remove(tsFileProcessor);
      return future;
    }

    if (future != null && future.isDone()) {
      closingTsFileProcessors.remove(tsFileProcessor);
    }
    final boolean removedWorkingProcessor =
        workTsFileProcessors.get(tsFileProcessor.getTimeRangeId()) == tsFileProcessor;
    if (removedWorkingProcessor) {
      workTsFileProcessors.remove(tsFileProcessor.getTimeRangeId());
    }

    final TsFileResource resource = tsFileProcessor.getTsFileResource();
    logger.info(
        StorageEngineMessages.STORAGE_LOG_ASYNC_CLOSE_TSFILE_FILE_START_TIME_FILE_END_TIME_65020832,
        resource.getTsFile().getAbsolutePath(),
        resource.getFileStartTime(),
        resource.getFileEndTime());
    if (removedWorkingProcessor
        && workSequenceTsFileProcessors.get(tsFileProcessor.getTimeRangeId()) == null
        && workUnsequenceTsFileProcessors.get(tsFileProcessor.getTimeRangeId()) == null) {
      WritingMetrics.getInstance().recordActiveTimePartitionCount(-1);
    }
    return future;
  }

  /** force close all working tsfile processors */
  public void forceCloseAllWorkingTsFileProcessors() throws TsFileProcessorException {
    writeLock("forceCloseAllWorkingTsFileProcessors");
    try {
      logger.info(
          StorageEngineMessages.STORAGE_LOG_FORCE_CLOSE_ALL_PROCESSORS_IN_DATABASE_68C9EB60,
          databaseName + "-" + dataRegionIdString);
      // to avoid concurrent modification problem, we need a new array list
      List<TsFileResource> closedTsFileResources = new ArrayList<>();
      for (TsFileProcessor tsFileProcessor :
          new ArrayList<>(workSequenceTsFileProcessors.values())) {
        tsFileProcessor.putMemTableBackAndClose();
        closedTsFileResources.add(tsFileProcessor.getTsFileResource());
      }
      // to avoid concurrent modification problem, we need a new array list
      for (TsFileProcessor tsFileProcessor :
          new ArrayList<>(workUnsequenceTsFileProcessors.values())) {
        tsFileProcessor.putMemTableBackAndClose();
        closedTsFileResources.add(tsFileProcessor.getTsFileResource());
      }
      for (TsFileResource resource : closedTsFileResources) {
        FileMetrics.getInstance().addTsFile(resource);
      }
      WritingMetrics.getInstance().recordActiveTimePartitionCount(-1);
      logger.info(StorageEngineMessages.FILES_WERE_CLOSED, closedTsFileResources.size());
    } finally {
      writeUnlock();
    }
  }

  @Override
  @TestOnly
  public QueryDataSource query(
      List<IFullPath> pathList,
      IDeviceID singleDeviceId,
      QueryContext context,
      Filter globalTimeFilter,
      List<Long> timePartitions)
      throws QueryProcessException {
    return query(
        pathList, singleDeviceId, context, globalTimeFilter, timePartitions, Long.MAX_VALUE);
  }

  /** used for query engine */
  @Override
  public QueryDataSource query(
      List<IFullPath> pathList,
      IDeviceID singleDeviceId,
      QueryContext context,
      Filter globalTimeFilter,
      List<Long> timePartitions,
      long waitForLockTimeInMs)
      throws QueryProcessException {

    Pair<List<TsFileResource>, List<TsFileResource>> pair =
        tsFileManager.getAllTsFileListForQuery(timePartitions, globalTimeFilter);

    List<TsFileResource> seqTsFileResouceList = pair.left;
    List<TsFileResource> unSeqTsFileResouceList = pair.right;

    List<TsFileProcessor> needToUnLockList = new ArrayList<>();

    boolean success =
        tryGetFLushLock(
            waitForLockTimeInMs,
            singleDeviceId,
            globalTimeFilter,
            context.isDebug(),
            seqTsFileResouceList,
            unSeqTsFileResouceList,
            needToUnLockList);

    if (success) {
      try {
        List<TsFileResource> satisfiedSeqResourceList =
            getFileResourceListForQuery(
                seqTsFileResouceList, pathList, singleDeviceId, context, globalTimeFilter, true);

        List<TsFileResource> satisfiedUnSeqResourceList =
            getFileResourceListForQuery(
                unSeqTsFileResouceList, pathList, singleDeviceId, context, globalTimeFilter, false);

        QUERY_RESOURCE_METRIC_SET.recordQueryResourceNum(
            SEQUENCE_TSFILE, satisfiedSeqResourceList.size());
        QUERY_RESOURCE_METRIC_SET.recordQueryResourceNum(
            UNSEQUENCE_TSFILE, satisfiedUnSeqResourceList.size());
        return new QueryDataSource(
            satisfiedSeqResourceList, satisfiedUnSeqResourceList, databaseName);
      } catch (MetadataException e) {
        throw new QueryProcessException(e);
      } finally {
        clearAlreadyLockedList(needToUnLockList);
      }
    } else {
      // means that failed to acquire lock within the specific time
      return null;
    }
  }

  /**
   * try to get flush lock for each unclosed satisfied tsfile
   *
   * @return true if lock successfully, otherwise false if return false, needToUnLockList will
   *     always be empty because this method is responsible for unlocking all the already-acquiring
   *     lock if return true, the caller is responsible for unlocking all the already-acquiring lock
   *     in needToUnLockList
   */
  private boolean tryGetFLushLock(
      long waitTimeInMs,
      IDeviceID singleDeviceId,
      Filter globalTimeFilter,
      boolean isDebug,
      List<TsFileResource> seqResources,
      List<TsFileResource> unSeqResources,
      List<TsFileProcessor> needToUnLockList) {
    // deal with seq resources
    for (TsFileResource tsFileResource : seqResources) {
      // only need to acquire flush lock for those unclosed and satisfied tsfile
      if (!tsFileResource.isClosed()
          && tsFileResource.isSatisfied(singleDeviceId, globalTimeFilter, true, isDebug)) {
        TsFileProcessor tsFileProcessor = tsFileResource.getProcessor();
        try {
          if (tsFileProcessor == null) {
            // tsFileProcessor == null means this tsfile is being closed, here we try to busy loop
            // until status in TsFileResource has been changed which is supposed to be the last step
            // of closing
            while (!tsFileResource.isClosed() && waitTimeInMs > 0) {
              TimeUnit.MILLISECONDS.sleep(5);
              waitTimeInMs -= 5;
            }
            if (tsFileResource.isClosed()) {
              continue;
            } else {
              clearAlreadyLockedList(needToUnLockList);
              return false;
            }
          }
          long startTime = System.nanoTime();
          if (tsFileProcessor.tryReadLock(waitTimeInMs)) {
            // minus already consumed time
            waitTimeInMs -= (System.nanoTime() - startTime) / 1_000_000;

            needToUnLockList.add(tsFileProcessor);

            // no remaining time slice
            if (waitTimeInMs <= 0) {
              clearAlreadyLockedList(needToUnLockList);
              return false;
            }
          } else {
            clearAlreadyLockedList(needToUnLockList);
            return false;
          }
        } catch (InterruptedException e) {
          clearAlreadyLockedList(needToUnLockList);
          Thread.currentThread().interrupt();
          return false;
        } catch (Throwable throwable) {
          clearAlreadyLockedList(needToUnLockList);
          throw throwable;
        }
      }
    }
    // deal with unSeq resources
    for (TsFileResource tsFileResource : unSeqResources) {
      if (!tsFileResource.isClosed()
          && tsFileResource.isSatisfied(singleDeviceId, globalTimeFilter, false, isDebug)) {
        TsFileProcessor tsFileProcessor = tsFileResource.getProcessor();
        try {
          if (tsFileProcessor == null) {
            // tsFileProcessor == null means this tsfile is being closed, here we try to busy loop
            // until status in TsFileResource has been changed which is supposed to be the last step
            // of closing
            while (!tsFileResource.isClosed() && waitTimeInMs > 0) {
              TimeUnit.MILLISECONDS.sleep(5);
              waitTimeInMs -= 5;
            }
            if (tsFileResource.isClosed()) {
              continue;
            } else {
              clearAlreadyLockedList(needToUnLockList);
              return false;
            }
          }
          long startTime = System.nanoTime();
          if (tsFileProcessor.tryReadLock(waitTimeInMs)) {
            // minus already consumed time
            waitTimeInMs -= (System.nanoTime() - startTime) / 1_000_000;

            needToUnLockList.add(tsFileProcessor);
            // no remaining time slice
            if (waitTimeInMs <= 0) {
              clearAlreadyLockedList(needToUnLockList);
              return false;
            }
          } else {
            clearAlreadyLockedList(needToUnLockList);
            return false;
          }
        } catch (InterruptedException e) {
          clearAlreadyLockedList(needToUnLockList);
          Thread.currentThread().interrupt();
          return false;
        } catch (Throwable throwable) {
          clearAlreadyLockedList(needToUnLockList);
          throw throwable;
        }
      }
    }
    return true;
  }

  private void clearAlreadyLockedList(List<TsFileProcessor> needToUnLockList) {
    for (TsFileProcessor processor : needToUnLockList) {
      processor.readUnLock();
    }
    needToUnLockList.clear();
  }

  @Override
  public IQueryDataSource queryForSeriesRegionScan(
      List<IFullPath> pathList,
      QueryContext queryContext,
      Filter globalTimeFilter,
      List<Long> timePartitions,
      long waitForLockTimeInMs) {
    Pair<List<TsFileResource>, List<TsFileResource>> pair =
        tsFileManager.getAllTsFileListForQuery(timePartitions, globalTimeFilter);

    List<TsFileResource> seqTsFileResouceList = pair.left;
    List<TsFileResource> unSeqTsFileResouceList = pair.right;

    List<TsFileProcessor> needToUnLockList = new ArrayList<>();

    boolean success =
        tryGetFLushLock(
            waitForLockTimeInMs,
            null,
            globalTimeFilter,
            queryContext.isDebug(),
            seqTsFileResouceList,
            unSeqTsFileResouceList,
            needToUnLockList);

    if (success) {
      try {
        List<IFileScanHandle> seqFileScanHandles =
            getFileHandleListForQuery(
                seqTsFileResouceList, pathList, queryContext, globalTimeFilter, true);

        List<IFileScanHandle> unSeqFileScanHandles =
            getFileHandleListForQuery(
                tsFileManager.getTsFileList(false, timePartitions, globalTimeFilter),
                pathList,
                queryContext,
                globalTimeFilter,
                false);

        QUERY_RESOURCE_METRIC_SET.recordQueryResourceNum(
            SEQUENCE_TSFILE, seqFileScanHandles.size());
        QUERY_RESOURCE_METRIC_SET.recordQueryResourceNum(
            UNSEQUENCE_TSFILE, unSeqFileScanHandles.size());
        return new QueryDataSourceForRegionScan(seqFileScanHandles, unSeqFileScanHandles);
      } finally {
        clearAlreadyLockedList(needToUnLockList);
      }
    } else {
      // means that failed to acquire lock within the specific time
      return null;
    }
  }

  private List<IFileScanHandle> getFileHandleListForQuery(
      Collection<TsFileResource> tsFileResources,
      List<IFullPath> partialPaths,
      QueryContext context,
      Filter globalTimeFilter,
      boolean isSeq) {
    List<IFileScanHandle> fileScanHandles = new ArrayList<>();

    for (TsFileResource tsFileResource : tsFileResources) {
      if (!tsFileResource.isSatisfied(null, globalTimeFilter, isSeq, context.isDebug())) {
        continue;
      }
      if (tsFileResource.isClosed()) {
        fileScanHandles.add(new ClosedFileScanHandleImpl(tsFileResource, context));
      } else {
        tsFileResource
            .getProcessor()
            .queryForSeriesRegionScanWithoutLock(
                partialPaths, context, fileScanHandles, globalTimeFilter);
      }
    }
    return fileScanHandles;
  }

  @Override
  public IQueryDataSource queryForDeviceRegionScan(
      Map<IDeviceID, DeviceContext> devicePathToAligned,
      QueryContext queryContext,
      Filter globalTimeFilter,
      List<Long> timePartitions,
      long waitForLockTimeInMs) {

    Pair<List<TsFileResource>, List<TsFileResource>> pair =
        tsFileManager.getAllTsFileListForQuery(timePartitions, globalTimeFilter);

    List<TsFileResource> seqTsFileResouceList = pair.left;
    List<TsFileResource> unSeqTsFileResouceList = pair.right;

    List<TsFileProcessor> needToUnLockList = new ArrayList<>();

    boolean success =
        tryGetFLushLock(
            waitForLockTimeInMs,
            null,
            globalTimeFilter,
            queryContext.isDebug(),
            seqTsFileResouceList,
            unSeqTsFileResouceList,
            needToUnLockList);

    if (success) {
      try {
        List<IFileScanHandle> seqFileScanHandles =
            getFileHandleListForQuery(
                seqTsFileResouceList, devicePathToAligned, queryContext, globalTimeFilter, true);

        List<IFileScanHandle> unSeqFileScanHandles =
            getFileHandleListForQuery(
                tsFileManager.getTsFileList(false, timePartitions, globalTimeFilter),
                devicePathToAligned,
                queryContext,
                globalTimeFilter,
                false);

        QUERY_RESOURCE_METRIC_SET.recordQueryResourceNum(
            SEQUENCE_TSFILE, seqFileScanHandles.size());
        QUERY_RESOURCE_METRIC_SET.recordQueryResourceNum(
            UNSEQUENCE_TSFILE, unSeqFileScanHandles.size());
        return new QueryDataSourceForRegionScan(seqFileScanHandles, unSeqFileScanHandles);
      } finally {
        clearAlreadyLockedList(needToUnLockList);
      }
    } else {
      // means that failed to acquire lock within the specific time
      return null;
    }
  }

  private List<IFileScanHandle> getFileHandleListForQuery(
      Collection<TsFileResource> tsFileResources,
      Map<IDeviceID, DeviceContext> devicePathsToContext,
      QueryContext context,
      Filter globalTimeFilter,
      boolean isSeq) {
    List<IFileScanHandle> fileScanHandles = new ArrayList<>();

    for (TsFileResource tsFileResource : tsFileResources) {
      if (!tsFileResource.isSatisfied(null, globalTimeFilter, isSeq, context.isDebug())) {
        continue;
      }
      if (tsFileResource.isClosed()) {
        fileScanHandles.add(new ClosedFileScanHandleImpl(tsFileResource, context));
      } else {
        tsFileResource
            .getProcessor()
            .queryForDeviceRegionScanWithoutLock(
                devicePathsToContext, context, fileScanHandles, globalTimeFilter);
      }
    }
    return fileScanHandles;
  }

  /** lock the read lock of the insert lock */
  @Override
  public boolean tryReadLock(long waitMillis) {
    try {
      // apply read lock for SG insert lock to prevent inconsistent with concurrently writing
      // memtable
      long startTime = System.nanoTime();
      if (insertLock.readLock().tryLock(waitMillis, TimeUnit.MILLISECONDS)) {
        // minus already consumed time
        waitMillis -= (System.nanoTime() - startTime) / 1_000_000;
        // no remaining time slice
        if (waitMillis <= 0) {
          unlockInsertReadLock();
          return false;
        }
        return tryGetTsFileManagerReadLock(waitMillis);
      } else {
        return false;
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  private boolean tryGetTsFileManagerReadLock(long waitMillis) {
    // apply read lock for TsFileResource list
    try {
      if (tsFileManager.tryReadLock(waitMillis)) {
        return true;
      } else {
        // failed to acquire tsFileManager read lock, we also need to unlock the insertLock
        unlockInsertReadLock();
        return false;
      }
    } catch (InterruptedException e) {
      // failed to acquire tsFileManager read lock, we also need to unlock the insertLock
      unlockInsertReadLock();
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /** unlock the read lock of insert lock */
  @Override
  public void readUnlock() {
    tsFileManager.readUnlock();
    unlockInsertReadLock();
  }

  private void unlockInsertReadLock() {
    insertLock.readLock().unlock();
    if (insertLock.getReadLockCount() == 0 && !insertLock.isWriteLocked()) {
      retryPendingFlushTimeMapDegradations();
    }
  }

  /** lock the write lock of the insert lock */
  public void writeLock(String holder) {
    insertLock.writeLock().lock();
    insertWriteLockHolder = holder;
  }

  /** unlock the write lock of the insert lock */
  public void writeUnlock() {
    final boolean isOutermostWriteLock = insertLock.getWriteHoldCount() == 1;
    insertWriteLockHolder = "";
    insertLock.writeLock().unlock();
    if (isOutermostWriteLock) {
      retryPendingFlushTimeMapDegradations();
    }
  }

  private void retryPendingFlushTimeMapDegradations() {
    if (pendingFlushTimeMapDegradations.isEmpty()) {
      return;
    }
    final Set<Long> pendingPartitions = new HashSet<>();
    for (final long timePartitionId : pendingFlushTimeMapDegradations) {
      if (pendingFlushTimeMapDegradations.remove(timePartitionId)) {
        pendingPartitions.add(timePartitionId);
      }
    }
    for (final long timePartitionId : pendingPartitions) {
      TimePartitionManager.getInstance().retryDegradeLastFlushTime(this, timePartitionId);
    }
  }

  /**
   * @param tsFileResources includes sealed and unsealed tsfile resources
   * @return fill unsealed tsfile resources with memory data and ChunkMetadataList of data in disk
   */
  private List<TsFileResource> getFileResourceListForQuery(
      Collection<TsFileResource> tsFileResources,
      List<IFullPath> pathList,
      IDeviceID singleDeviceId,
      QueryContext context,
      Filter globalTimeFilter,
      boolean isSeq)
      throws MetadataException {

    List<TsFileResource> tsfileResourcesForQuery = new ArrayList<>();

    for (TsFileResource tsFileResource : tsFileResources) {
      if (!tsFileResource.isSatisfied(singleDeviceId, globalTimeFilter, isSeq, context.isDebug())) {
        continue;
      }
      try {
        if (tsFileResource.isClosed()) {
          tsfileResourcesForQuery.add(tsFileResource);
        } else {
          tsFileResource
              .getProcessor()
              .queryWithoutLock(pathList, context, tsfileResourcesForQuery, globalTimeFilter);
        }
      } catch (IOException e) {
        throw new MetadataException(e);
      }
    }
    return tsfileResourcesForQuery;
  }

  /** Separate tsfiles in TsFileManager to sealedList and unsealedList. */
  private void getTwoKindsOfTsFiles(
      List<TsFileResource> sealedResource,
      List<TsFileResource> unsealedResource,
      long startTime,
      long endTime) {
    List<TsFileResource> tsFileResources = tsFileManager.getTsFileList(true, startTime, endTime);
    tsFileResources.addAll(tsFileManager.getTsFileList(false, startTime, endTime));
    tsFileResources.stream().filter(TsFileResource::isClosed).forEach(sealedResource::add);
    tsFileResources.stream()
        .filter(resource -> !resource.isClosed())
        .forEach(unsealedResource::add);
  }

  public void deleteByDevice(final MeasurementPath pattern, final DeleteDataNode node)
      throws IOException, WriteProcessRejectException {
    deleteByDevice(pattern, node, null);
  }

  public void deleteByDevice(
      final MeasurementPath pattern,
      final DeleteDataNode node,
      final SchemaDeletionModProgress progress)
      throws IOException, WriteProcessRejectException {
    if (SettleService.getINSTANCE().getFilesToBeSettledCount().get() != 0) {
      throw new IOException(
          StorageEngineMessages
              .STORAGE_EXCEPTION_DELETE_FAILED_PLEASE_DO_NOT_DELETE_UNTIL_THE_OLD_FILES_SETTLED_6C9F17CC);
    }
    final long startTime = node.getDeleteStartTime();
    final long endTime = node.getDeleteEndTime();
    final long searchIndex = node.getSearchIndex();
    // TODO: how to avoid partial deletion?
    // FIXME: notice that if we may remove a SGProcessor out of memory, we need to close all opened
    // mod files in mergingModification, sequenceFileList, and unsequenceFileList
    writeLock("delete");

    boolean hasReleasedLock = false;

    try {
      checkIoTConsensusWriteAllowed();
      if (deleted) {
        return;
      }
      TreeDeviceSchemaCacheManager.getInstance().invalidateLastCache(pattern);
      // write log to impacted working TsFileProcessors
      List<WALFlushListener> walListeners = logDeletionInWAL(node, pattern);

      for (WALFlushListener walFlushListener : walListeners) {
        if (walFlushListener.waitForResult() == WALFlushListener.Status.FAILURE) {
          logger.error(
              StorageEngineMessages.FAIL_TO_LOG_DELETE_TO_WAL, walFlushListener.getCause());
          throw walFlushListener.getCause();
        }
      }

      ModEntry deletion = new TreeDeletionEntry(pattern, startTime, endTime);

      List<TsFileResource> sealedTsFileResource = new ArrayList<>();
      List<TsFileResource> unsealedTsFileResource = new ArrayList<>();
      getTwoKindsOfTsFiles(sealedTsFileResource, unsealedTsFileResource, startTime, endTime);
      // deviceMatchInfo is used for filter the matched deviceId in TsFileResource
      // deviceMatchInfo contains the DeviceId means this device matched the pattern
      deleteDataInUnsealedFiles(unsealedTsFileResource, deletion, sealedTsFileResource);
      // capture deleteDataNode and wait it to be persisted to DAL.
      DeletionResource deletionResource =
          PipeInsertionDataNodeListener.getInstance()
              .listenToDeleteData(dataRegionId.getId(), node);
      // just get result. We have already waited for result in `listenToDeleteData`
      if (deletionResource != null && deletionResource.waitForResult() == Status.FAILURE) {
        throw deletionResource.getCause();
      }
      writeUnlock();
      hasReleasedLock = true;

      deleteDataInSealedFiles(sealedTsFileResource, deletion, progress);
    } catch (WriteProcessRejectException e) {
      throw e;
    } catch (Exception e) {
      throw new IOException(e);
    } finally {
      if (!hasReleasedLock) {
        writeUnlock();
      }
    }
  }

  public TDropTableModProgress getDropTableModProgress(final long procedureId) {
    return getDropTableModProgress(procedureId, false);
  }

  public TDropTableModProgress getDropTableModProgress(
      final long procedureId, final boolean clearProgress) {
    final SchemaDeletionModProgress progress =
        clearProgress
            ? modFileDeletionProgress.remove(procedureId)
            : modFileDeletionProgress.get(procedureId);
    return progress == null ? null : progress.snapshot();
  }

  public SchemaDeletionModProgress startTimeSeriesModProgress(final PlanNodeId planNodeId) {
    final long procedureId = SchemaDeletionModProgress.procedureId(planNodeId);
    if (procedureId < 0) {
      return null;
    }
    final SchemaDeletionModProgress progress = SchemaDeletionModProgress.forTimeSeries();
    modFileDeletionProgress.put(procedureId, progress);
    return progress;
  }

  public void deleteByTable(RelationalDeleteDataNode node)
      throws IOException, WriteProcessRejectException {
    if (node.getDatabaseName() != null && !node.getDatabaseName().equals(databaseName)) {
      // not targeted on this database, return
      return;
    }

    if (SettleService.getINSTANCE().getFilesToBeSettledCount().get() != 0) {
      throw new IOException(
          StorageEngineMessages
              .STORAGE_EXCEPTION_DELETE_FAILED_PLEASE_DO_NOT_DELETE_UNTIL_THE_OLD_FILES_SETTLED_6C9F17CC);
    }
    List<TableDeletionEntry> modEntries = node.getModEntries();

    final long procedureId =
        node.isGeneratedByRemoteConsensusLeader()
            ? -1
            : SchemaDeletionModProgress.procedureId(node.getPlanNodeId());
    final SchemaDeletionModProgress progress =
        procedureId >= 0 && modEntries.size() == 1 ? new SchemaDeletionModProgress() : null;

    logger.info(StorageEngineMessages.DELETION_EXECUTING_TABLE_DELETION, node);

    writeLock("delete");
    boolean hasReleasedLock = false;
    boolean ioTConsensusDeletionAdmitted = false;
    try {
      checkIoTConsensusWriteAllowed();
      if (config.getDataRegionConsensusProtocolClass().equals(ConsensusFactory.IOT_CONSENSUS)) {
        ongoingIoTConsensusDeletions++;
        ioTConsensusDeletionAdmitted = true;
      }
      if (progress != null) {
        modFileDeletionProgress.put(procedureId, progress);
      }
      if (deleted) {
        if (progress != null) {
          progress.setTotalModFileCount(0);
        }
        return;
      }
      String tableName = modEntries.get(0).getTableName();
      TableDeviceSchemaCache.getInstance().invalidateLastCache(getDatabaseName(), tableName);
      List<WALFlushListener> walListeners = logDeletionInWAL(node);

      for (WALFlushListener walFlushListener : walListeners) {
        if (walFlushListener.waitForResult() == WALFlushListener.Status.FAILURE) {
          logger.error(
              StorageEngineMessages.FAIL_TO_LOG_DELETE_TO_WAL, walFlushListener.getCause());
          throw walFlushListener.getCause();
        }
      }

      List<File> objectTableDirs =
          TierManager.getInstance().getAllMatchedObjectDirs(dataRegionIdString, tableName);
      if (!objectTableDirs.isEmpty()) {
        boolean droppingTable = false;
        for (TableDeletionEntry entry : modEntries) {
          if (entry.isDroppingTable()) {
            AtomicLong totalSize = new AtomicLong(0);
            AtomicInteger count = new AtomicInteger(0);
            for (File objectTableDir : objectTableDirs) {
              droppingTable = true;
              try (Stream<Path> paths = Files.walk(objectTableDir.toPath())) {
                paths
                    .filter(Files::isRegularFile)
                    .filter(
                        path -> {
                          String name = path.getFileName().toString();
                          return name.endsWith(".bin");
                        })
                    .forEach(
                        path -> {
                          count.incrementAndGet();
                          totalSize.addAndGet(path.toFile().length());
                        });
              } catch (IOException e) {
                logger.error(StorageEngineMessages.FAILED_TO_CHECK_OBJECT_FILES, e.getMessage());
              }
              org.apache.iotdb.commons.utils.FileUtils.deleteFileOrDirectory(objectTableDir, true);
            }
            FileMetrics.getInstance().decreaseObjectFileNum(count.get());
            FileMetrics.getInstance().decreaseObjectFileSize(totalSize.get());
          }
        }
        if (!droppingTable) {
          deleteObjectFiles(objectTableDirs, modEntries);
        }
      }

      List<List<TsFileResource>> sealedTsFileResourceLists = new ArrayList<>(modEntries.size());
      for (TableDeletionEntry modEntry : modEntries) {
        List<TsFileResource> sealedTsFileResource = new ArrayList<>();
        List<TsFileResource> unsealedTsFileResource = new ArrayList<>();
        getTwoKindsOfTsFiles(
            sealedTsFileResource,
            unsealedTsFileResource,
            modEntry.getStartTime(),
            modEntry.getEndTime());
        logger.debug(
            StorageEngineMessages.DELETION_UNSEALED_FILES_FOR, modEntry, unsealedTsFileResource);
        deleteDataInUnsealedFiles(unsealedTsFileResource, modEntry, sealedTsFileResource);
        logger.debug(
            StorageEngineMessages.DELETION_SEALED_FILES_FOR, modEntry, sealedTsFileResource);
        sealedTsFileResourceLists.add(sealedTsFileResource);
      }

      // capture deleteDataNode and wait it to be persisted to DAL.
      DeletionResource deletionResource =
          PipeInsertionDataNodeListener.getInstance()
              .listenToDeleteData(dataRegionId.getId(), node);
      // just get result. We have already waited for result in `listenToDeleteData`
      if (deletionResource != null && deletionResource.waitForResult() == Status.FAILURE) {
        throw deletionResource.getCause();
      }

      writeUnlock();
      hasReleasedLock = true;

      for (int i = 0; i < modEntries.size(); i++) {
        deleteDataInSealedFiles(sealedTsFileResourceLists.get(i), modEntries.get(i), progress);
      }
      writeLock("deleteSeparatorToWAL");
      hasReleasedLock = false;
      // Shutdown waits for this admitted deletion even if it has already closed admission.
      logSeparatorToWAL(node);
    } catch (WriteProcessRejectException e) {
      throw e;
    } catch (Exception e) {
      throw new IOException(e);
    } finally {
      if (ioTConsensusDeletionAdmitted) {
        if (hasReleasedLock) {
          writeLock("finishIoTConsensusDeletion");
          hasReleasedLock = false;
        }
        ongoingIoTConsensusDeletions--;
        ioTConsensusDeletionsDrained.signalAll();
      }
      if (!hasReleasedLock) {
        writeUnlock();
      }
    }
  }

  public void deleteDataDirectly(MeasurementPath pathToDelete, DeleteDataNode node)
      throws IOException, WriteProcessRejectException {
    deleteDataDirectly(pathToDelete, node, null);
  }

  public void deleteDataDirectly(
      MeasurementPath pathToDelete, DeleteDataNode node, SchemaDeletionModProgress progress)
      throws IOException, WriteProcessRejectException {
    final long startTime = node.getDeleteStartTime();
    final long endTime = node.getDeleteEndTime();
    final long searchIndex = node.getSearchIndex();
    logger.info(
        StorageEngineMessages
            .STORAGE_LOG_WILL_DELETE_DATA_FILES_DIRECTLY_FOR_DELETING_DATA_BETWEEN_289DD3BF,
        databaseName + "-" + dataRegionIdString,
        startTime,
        endTime);

    writeLock("deleteDataDirect");
    boolean releasedLock = false;

    try {
      checkIoTConsensusWriteAllowed();
      if (deleted) {
        return;
      }
      TreeDeviceSchemaCacheManager.getInstance().invalidateDatabaseLastCache(getDatabaseName());
      // write log to impacted working TsFileProcessors
      List<WALFlushListener> walListeners = logDeletionInWAL(node, pathToDelete);

      for (WALFlushListener walFlushListener : walListeners) {
        if (walFlushListener.waitForResult() == WALFlushListener.Status.FAILURE) {
          logger.error(
              StorageEngineMessages.FAIL_TO_LOG_DELETE_TO_WAL, walFlushListener.getCause());
          throw walFlushListener.getCause();
        }
      }
      TreeDeletionEntry deletion = new TreeDeletionEntry(pathToDelete, startTime, endTime);
      List<TsFileResource> sealedTsFileResource = new ArrayList<>();
      List<TsFileResource> unsealedTsFileResource = new ArrayList<>();
      getTwoKindsOfTsFiles(sealedTsFileResource, unsealedTsFileResource, startTime, endTime);
      deleteDataDirectlyInFile(unsealedTsFileResource, deletion, progress);
      // capture deleteDataNode and wait it to be persisted to DAL.
      DeletionResource deletionResource =
          PipeInsertionDataNodeListener.getInstance()
              .listenToDeleteData(dataRegionId.getId(), node);
      // just get result. We have already waited for result in `listenToDeleteData`
      if (deletionResource != null && deletionResource.waitForResult() == Status.FAILURE) {
        throw deletionResource.getCause();
      }
      writeUnlock();
      releasedLock = true;
      deleteDataDirectlyInFile(sealedTsFileResource, deletion, progress);
    } catch (WriteProcessRejectException e) {
      throw e;
    } catch (Exception e) {
      throw new IOException(e);
    } finally {
      if (!releasedLock) {
        writeUnlock();
      }
    }
  }

  private List<WALFlushListener> logDeletionInWAL(RelationalDeleteDataNode deleteDataNode) {
    if (config.getWalMode() == WALMode.DISABLE) {
      return Collections.emptyList();
    }
    // Each processor logs a complete copy of the table deletion.
    deleteDataNode.setLastFragment(true);
    List<WALFlushListener> walFlushListeners = new ArrayList<>();
    Set<TsFileProcessor> involvedProcessors = new HashSet<>();

    for (TableDeletionEntry modEntry : deleteDataNode.getModEntries()) {
      long startTime = modEntry.getStartTime();
      long endTime = modEntry.getEndTime();
      for (Map.Entry<Long, TsFileProcessor> entry : workSequenceTsFileProcessors.entrySet()) {
        if (TimePartitionUtils.satisfyPartitionId(startTime, endTime, entry.getKey())) {
          involvedProcessors.add(entry.getValue());
        }
      }
      for (Map.Entry<Long, TsFileProcessor> entry : workUnsequenceTsFileProcessors.entrySet()) {
        if (TimePartitionUtils.satisfyPartitionId(startTime, endTime, entry.getKey())) {
          involvedProcessors.add(entry.getValue());
        }
      }
    }

    for (TsFileProcessor involvedProcessor : involvedProcessors) {
      WALFlushListener walFlushListener = involvedProcessor.logDeleteDataNodeInWAL(deleteDataNode);
      walFlushListeners.add(walFlushListener);
    }

    // Some time the deletion operation doesn't have any related tsfile processor or memtable,
    // but it's still necessary to write to the WAL, so that iot consensus can synchronize the
    // delete
    // operation to other nodes.
    if (walFlushListeners.isEmpty()) {
      logger.info(StorageEngineMessages.WRITING_NO_FILE_RELATED_DELETION_TO_WAL, deleteDataNode);
      getWALNode()
          .ifPresent(
              walNode ->
                  walFlushListeners.add(
                      walNode.log(TsFileProcessor.MEMTABLE_NOT_EXIST, deleteDataNode)));
    }
    return walFlushListeners;
  }

  private List<WALFlushListener> logDeletionInWAL(
      DeleteDataNode templateDeleteDataNode, MeasurementPath path) {
    if (config.getWalMode() == WALMode.DISABLE) {
      return Collections.emptyList();
    }
    List<WALFlushListener> walFlushListeners = new ArrayList<>();
    DeleteDataNode deleteDataNode =
        new DeleteDataNode(
            new PlanNodeId(""),
            Collections.singletonList(path),
            templateDeleteDataNode.getDeleteStartTime(),
            templateDeleteDataNode.getDeleteEndTime());
    deleteDataNode
        .setSearchIndex(templateDeleteDataNode.getSearchIndex())
        .setPhysicalTime(templateDeleteDataNode.getPhysicalTime())
        .setNodeId(templateDeleteDataNode.getNodeId())
        .setSyncIndex(templateDeleteDataNode.getSyncIndex());
    final boolean lastPath =
        templateDeleteDataNode.isLastFragment() || templateDeleteDataNode.getPathList().size() == 1;
    final List<TsFileProcessor> involvedProcessors = new ArrayList<>();
    for (Map.Entry<Long, TsFileProcessor> entry : workSequenceTsFileProcessors.entrySet()) {
      if (TimePartitionUtils.satisfyPartitionId(
          templateDeleteDataNode.getDeleteStartTime(),
          templateDeleteDataNode.getDeleteEndTime(),
          entry.getKey())) {
        involvedProcessors.add(entry.getValue());
      }
    }
    for (Map.Entry<Long, TsFileProcessor> entry : workUnsequenceTsFileProcessors.entrySet()) {
      if (TimePartitionUtils.satisfyPartitionId(
          templateDeleteDataNode.getDeleteStartTime(),
          templateDeleteDataNode.getDeleteEndTime(),
          entry.getKey())) {
        involvedProcessors.add(entry.getValue());
      }
    }
    // Only the final copy ends the group. An earlier marker would make the next processor's
    // copy look like a retry and discard the other paths. WALInfoEntry freezes the bit on enqueue.
    int remaining = involvedProcessors.size();
    for (TsFileProcessor processor : involvedProcessors) {
      deleteDataNode.setLastFragment(lastPath && --remaining == 0);
      walFlushListeners.add(processor.logDeleteDataNodeInWAL(deleteDataNode));
    }
    // Some time the deletion operation doesn't have any related tsfile processor or memtable,
    // but it's still necessary to write to the WAL, so that iot consensus can synchronize the
    // delete
    // operation to other nodes.
    if (walFlushListeners.isEmpty()) {
      deleteDataNode.setLastFragment(lastPath);
      getWALNode()
          .ifPresent(
              walNode ->
                  walFlushListeners.add(
                      walNode.log(TsFileProcessor.MEMTABLE_NOT_EXIST, deleteDataNode)));
    }
    return walFlushListeners;
  }

  private void deleteObjectFiles(List<File> matchedObjectDirs, List<TableDeletionEntry> modEntries)
      throws IOException {
    for (File matchedObjectDir : matchedObjectDirs) {
      try (Stream<Path> paths =
          Files.find(
              matchedObjectDir.toPath(),
              Integer.MAX_VALUE,
              (path, attrs) ->
                  attrs.isRegularFile()
                      && (path.getFileName().toString().endsWith(".bin")
                          || path.getFileName().toString().endsWith(".tmp")))) {
        paths.forEach(
            path -> {
              Path relativePath = matchedObjectDir.getParentFile().toPath().relativize(path);
              String[] ideviceIdSegments = new String[relativePath.getNameCount() - 2];
              for (int i = 0; i < ideviceIdSegments.length; i++) {
                ideviceIdSegments[i] =
                    CommonDescriptor.getInstance().getConfig().isRestrictObjectLimit()
                        ? relativePath.getName(i).toString()
                        : new String(
                            BaseEncoding.base32()
                                .omitPadding()
                                .decode(relativePath.getName(i).toString()),
                            StandardCharsets.UTF_8);
              }
              IDeviceID iDeviceID = Factory.DEFAULT_FACTORY.create(ideviceIdSegments);
              String measurementId =
                  CommonDescriptor.getInstance().getConfig().isRestrictObjectLimit()
                      ? relativePath.getName(relativePath.getNameCount() - 2).toString()
                      : new String(
                          BaseEncoding.base32()
                              .omitPadding()
                              .decode(
                                  relativePath.getName(relativePath.getNameCount() - 2).toString()),
                          StandardCharsets.UTF_8);
              String fileName = path.getFileName().toString();
              long timestamp = Long.parseLong(fileName.substring(0, fileName.indexOf('.')));
              logger.debug(
                  StorageEngineMessages.STORAGE_LOG_TIMESTAMP_MEASUREMENTID_IDEVICEID_04A5AE37,
                  timestamp,
                  measurementId,
                  iDeviceID);
              for (TableDeletionEntry modEntry : modEntries) {
                if (modEntry.affects(iDeviceID, timestamp, timestamp)
                    && modEntry.affects(measurementId)) {
                  ObjectTypeUtils.deleteObjectPath(path.toFile());
                }
              }
            });
      }
    }
  }

  /**
   * For IoTConsensus sync. See <a href="https://github.com/apache/iotdb/pull/12955">github pull
   * request</a> for details.
   */
  public void insertSeparatorToWAL() {
    insertSeparatorToWAL(null);
  }

  public void insertSeparatorToWAL(final SearchNode sourceNode) {
    writeLock("insertSeparatorToWAL");
    try {
      if (deleted || ioTConsensusWritesStopped) {
        return;
      }
      logSeparatorToWAL(sourceNode);
    } finally {
      writeUnlock();
    }
  }

  /** Called under insertLock's write lock as part of an admitted write. */
  private void logSeparatorToWAL(final SearchNode sourceNode) {
    if (deleted
        || !config.getDataRegionConsensusProtocolClass().equals(ConsensusFactory.IOT_CONSENSUS)) {
      return;
    }
    final ContinuousSameSearchIndexSeparatorNode separatorNode =
        new ContinuousSameSearchIndexSeparatorNode();
    if (Objects.nonNull(sourceNode)) {
      separatorNode
          .setRoutingEpoch(sourceNode.getRoutingEpoch())
          .setPhysicalTime(sourceNode.getPhysicalTime())
          .setNodeId(sourceNode.getNodeId())
          .setSyncIndex(sourceNode.getSyncIndex());
    }
    getWALNode()
        .ifPresent(walNode -> walNode.log(TsFileProcessor.MEMTABLE_NOT_EXIST, separatorNode));
  }

  @SuppressWarnings("OptionalGetWithoutIsPresent")
  private boolean canSkipDelete(TsFileResource tsFileResource, ModEntry deletion) {
    long fileStartTime = tsFileResource.getTimeIndex().getMinStartTime();
    long fileEndTime =
        tsFileResource.isClosed() || !tsFileResource.isSeq()
            ? tsFileResource.getTimeIndex().getMaxEndTime()
            : Long.MAX_VALUE;

    if (!ModificationUtils.overlap(
        deletion.getStartTime(), deletion.getEndTime(), fileStartTime, fileEndTime)) {
      logger.debug(
          StorageEngineMessages.STORAGE_LOG_DELETION_SKIPPED_FILE_TIME_DD653236,
          deletion,
          tsFileResource,
          fileStartTime,
          fileEndTime);
      return true;
    }
    ITimeIndex timeIndex = tsFileResource.getTimeIndex();
    if (timeIndex.getTimeIndexType() == ITimeIndex.FILE_TIME_INDEX_TYPE) {
      return false;
    }

    for (IDeviceID device : tsFileResource.getDevices()) {
      // we are iterating the time index so the times are definitely present
      long startTime = tsFileResource.getTimeIndex().getStartTime(device).get();
      long endTime =
          tsFileResource.isClosed()
              ? tsFileResource.getTimeIndex().getEndTime(device).get()
              : Long.MAX_VALUE;
      if (deletion.affects(device, startTime, endTime)) {
        return false;
      }
    }
    logger.debug(
        StorageEngineMessages.DELETION_SKIPPED_FILE_TIME, deletion, tsFileResource, timeIndex);
    return true;
  }

  // suppress warn of Throwable catch
  @SuppressWarnings("java:S1181")
  private void deleteDataInUnsealedFiles(
      Collection<TsFileResource> unsealedTsFiles,
      ModEntry deletion,
      Collection<TsFileResource> sealedTsFiles) {
    for (TsFileResource tsFileResource : unsealedTsFiles) {
      if (canSkipDelete(tsFileResource, deletion)) {
        continue;
      }

      if (tsFileResource.isClosed()) {
        sealedTsFiles.add(tsFileResource);
      } else {
        TsFileProcessor tsFileProcessor = tsFileResource.getProcessor();
        if (tsFileProcessor == null) {
          sealedTsFiles.add(tsFileResource);
        } else {
          tsFileProcessor.writeLock();
          if (tsFileResource.isClosed()) {
            sealedTsFiles.add(tsFileResource);
            tsFileProcessor.writeUnlock();
          } else {
            try {
              if (!tsFileProcessor.deleteDataInMemory(deletion)) {
                sealedTsFiles.add(tsFileResource);
              } // else do nothing
            } finally {
              tsFileProcessor.writeUnlock();
            }
          }
        }
      }
    }
  }

  private void deleteDataInSealedFiles(
      Collection<TsFileResource> sealedTsFiles,
      ModEntry deletion,
      SchemaDeletionModProgress progress)
      throws IOException {
    final boolean directDeletionAllowed = tsFileManager.tryLockForDirectTsFileDeletion();
    try {
      deleteDataInSealedFilesWithDirectDeletionPermission(
          sealedTsFiles, deletion, progress, directDeletionAllowed);
    } finally {
      if (directDeletionAllowed) {
        tsFileManager.unlockForDirectTsFileDeletion();
      }
    }
  }

  private void deleteDataInSealedFilesWithDirectDeletionPermission(
      Collection<TsFileResource> sealedTsFiles,
      ModEntry deletion,
      SchemaDeletionModProgress progress,
      boolean directDeletionAllowed)
      throws IOException {
    Set<ModificationFile> involvedModificationFiles = new HashSet<>();
    List<TsFileResource> deletedByMods = new ArrayList<>();
    List<TsFileResource> deletedByFiles = new ArrayList<>();
    boolean isDropMeasurementExist = false;
    TagPredicate.TagPredicateType tagPredicateType = null;

    if (deletion instanceof TableDeletionEntry) {
      TableDeletionEntry tableDeletionEntry = (TableDeletionEntry) deletion;
      isDropMeasurementExist = !tableDeletionEntry.getPredicate().getMeasurementNames().isEmpty();
      tagPredicateType = tableDeletionEntry.getPredicate().getTagPredicateType();
    }

    for (TsFileResource sealedTsFile : sealedTsFiles) {
      if (canSkipDelete(sealedTsFile, deletion)) {
        continue;
      }

      // the tsfile may not be closed here, it should not be added in deletedByFiles
      if (!sealedTsFile.isClosed()) {
        deletedByMods.add(sealedTsFile);
        continue;
      }

      ITimeIndex timeIndex = sealedTsFile.getTimeIndex();

      if ((timeIndex instanceof ArrayDeviceTimeIndex)
          && (deletion.getType() == ModEntry.ModType.TABLE_DELETION)) {
        ArrayDeviceTimeIndex deviceTimeIndex = (ArrayDeviceTimeIndex) timeIndex;
        Set<IDeviceID> devicesInFile = deviceTimeIndex.getDevices();
        boolean onlyOneTable = false;

        if (deletion instanceof TableDeletionEntry) {
          TableDeletionEntry tableDeletionEntry = (TableDeletionEntry) deletion;
          String tableName = tableDeletionEntry.getTableName();
          long matchSize =
              devicesInFile.stream()
                  .filter(
                      device -> {
                        if (logger.isDebugEnabled()) {
                          logger.debug(
                              StorageEngineMessages
                                  .STORAGE_LOG_DEVICE_IS_DEVICETABLE_IS_TABLEDELETIONENTRY_GETPREDICATE_E84489E9,
                              device,
                              device.getTableName(),
                              tableDeletionEntry.getPredicate().matches(device));
                        }
                        return tableName.equals(device.getTableName())
                            && tableDeletionEntry.getPredicate().matches(device);
                      })
                  .count();
          onlyOneTable = matchSize == devicesInFile.size();
          if (logger.isDebugEnabled()) {
            logger.debug(
                StorageEngineMessages
                    .STORAGE_LOG_TABLENAME_IS_MATCHSIZE_IS_ONLYONETABLE_IS_E20FAFAE,
                tableName,
                matchSize,
                onlyOneTable);
          }
        }

        if (onlyOneTable) {
          int matchSize = 0;
          for (IDeviceID device : devicesInFile) {
            Optional<Long> optStart = deviceTimeIndex.getStartTime(device);
            Optional<Long> optEnd = deviceTimeIndex.getEndTime(device);
            if (!optStart.isPresent() || !optEnd.isPresent()) {
              continue;
            }

            long fileStartTime = optStart.get();
            long fileEndTime = optEnd.get();

            if (logger.isDebugEnabled()) {
              logger.debug(
                  StorageEngineMessages
                      .STORAGE_LOG_TABLENAME_IS_DEVICE_IS_DELETIONSTARTTIME_IS_DELETIONENDTIME_B881E677,
                  device.getTableName(),
                  device,
                  deletion.getStartTime(),
                  deletion.getEndTime(),
                  fileStartTime,
                  fileEndTime);
            }
            if (isFileFullyMatchedByTime(deletion, fileStartTime, fileEndTime)
                && tagPredicateType.equals(TagPredicate.TagPredicateType.NOP)
                && !isDropMeasurementExist) {
              ++matchSize;
            } else {
              deletedByMods.add(sealedTsFile);
              break;
            }
          }
          if (matchSize == devicesInFile.size()) {
            if (directDeletionAllowed
                && sealedTsFile.transformStatus(TsFileResourceStatus.DELETED)) {
              deletedByFiles.add(sealedTsFile);
            } else {
              deletedByMods.add(sealedTsFile);
            }
          }

          if (logger.isDebugEnabled()) {
            logger.debug(
                StorageEngineMessages.EXPECT_IS_ACTUAL_IS, devicesInFile.size(), matchSize);
            for (TsFileResource tsFileResource : deletedByFiles) {
              logger.debug(
                  StorageEngineMessages.STORAGE_LOG_DELETE_TSFILERESOURCE_IS_29F5A98C,
                  tsFileResource.getTsFile().getAbsolutePath());
            }
          }
        } else {
          involvedModificationFiles.add(sealedTsFile.getModFileForWrite());
        }
      } else {
        involvedModificationFiles.add(sealedTsFile.getModFileForWrite());
      }
    }

    for (TsFileResource tsFileResource : deletedByMods) {
      if (tsFileResource.isClosed()
          || !tsFileResource.getProcessor().deleteDataInMemory(deletion)) {
        involvedModificationFiles.add(tsFileResource.getModFileForWrite());
      } // else do nothing
    }

    if (!deletedByFiles.isEmpty()) {
      deleteTsFileCompletely(deletedByFiles);
      if (logger.isDebugEnabled()) {
        logger.debug(
            StorageEngineMessages
                .STORAGE_LOG_DELETETSFILECOMPLETELY_EXECUTE_SUCCESSFUL_ALL_TSFILE_ARE_D81FE0D7);
      }
    }

    if (progress != null && deletion instanceof TableDeletionEntry) {
      progress.setTotalModFileCount(involvedModificationFiles.size());
    }

    if (involvedModificationFiles.isEmpty()) {
      logger.info(StorageEngineMessages.DELETION_DOES_NOT_INVOLVE_ANY_FILE, deletion);
      return;
    }

    List<Exception> exceptions =
        involvedModificationFiles.parallelStream()
            .map(
                modFile -> {
                  try {
                    modFile.write(deletion);
                    modFile.close();
                    if (progress != null) {
                      progress.modFileWritten(modFile);
                    }
                  } catch (Exception e) {
                    return e;
                  }
                  return null;
                })
            .filter(Objects::nonNull)
            .collect(Collectors.toList());

    if (!exceptions.isEmpty()) {
      if (exceptions.size() == 1) {
        throw new IOException(exceptions.get(0));
      } else {
        exceptions.forEach(
            e -> logger.error(StorageEngineMessages.FAIL_TO_WRITE_MOD_ENTRY_TO_FILES, deletion, e));
        throw new IOException(
            StorageEngineMessages
                .STORAGE_EXCEPTION_MULTIPLE_ERRORS_OCCURRED_WHILE_WRITING_MOD_FILES_SEE_LOGS_529D7145);
      }
    }
    logger.info(
        StorageEngineMessages.STORAGE_LOG_DELETION_DELETION_IS_WRITTEN_INTO_MOD_FILES_DDCDF0AD,
        deletion,
        involvedModificationFiles.size());
  }

  private boolean isFileFullyMatchedByTime(
      ModEntry deletion, long fileStartTime, long fileEndTime) {
    return fileStartTime >= deletion.getStartTime() && fileEndTime <= deletion.getEndTime();
  }

  /** Delete completely TsFile and related supporting files */
  private void deleteTsFileCompletely(List<TsFileResource> tsfileResourceList) {
    for (TsFileResource tsFileResource : tsfileResourceList) {
      tsFileManager.remove(tsFileResource, tsFileResource.isSeq());
      tsFileResource.writeLock();
      try {
        FileMetrics.getInstance().deleteTsFile(Collections.singletonList(tsFileResource));
        tsFileResource.remove();
        logger.info(
            StorageEngineMessages.REMOVE_TSFILE_DIRECTLY_WHEN_DELETE_DATA,
            tsFileResource.getTsFilePath());
      } finally {
        tsFileResource.writeUnlock();
      }
    }
  }

  private void deleteDataDirectlyInFile(
      List<TsFileResource> tsfileResourceList,
      ModEntry modEntry,
      SchemaDeletionModProgress progress)
      throws IOException {
    final boolean directDeletionAllowed = tsFileManager.tryLockForDirectTsFileDeletion();
    try {
      deleteDataDirectlyInFileWithDirectDeletionPermission(
          tsfileResourceList, modEntry, progress, directDeletionAllowed);
    } finally {
      if (directDeletionAllowed) {
        tsFileManager.unlockForDirectTsFileDeletion();
      }
    }
  }

  private void deleteDataDirectlyInFileWithDirectDeletionPermission(
      List<TsFileResource> tsfileResourceList,
      ModEntry modEntry,
      SchemaDeletionModProgress progress,
      boolean directDeletionAllowed)
      throws IOException {
    List<TsFileResource> deletedByMods = new ArrayList<>();
    List<TsFileResource> deletedByFiles = new ArrayList<>();
    separateTsFileToDelete(
        modEntry, tsfileResourceList, deletedByMods, deletedByFiles, directDeletionAllowed);

    // can be deleted by mods.
    Set<ModificationFile> involvedModificationFiles = new HashSet<>();
    for (TsFileResource tsFileResource : deletedByMods) {
      if (tsFileResource.isClosed()
          || !tsFileResource.getProcessor().deleteDataInMemory(modEntry)) {
        involvedModificationFiles.add(tsFileResource.getModFileForWrite());
      } // else do nothing
    }

    for (ModificationFile involvedModificationFile : involvedModificationFiles) {
      // delete data in sealed file
      involvedModificationFile.write(modEntry);
      // The file size may be smaller than the original file, so the increment here may be
      // negative
      involvedModificationFile.close();
      if (progress != null) {
        progress.modFileWritten(involvedModificationFile);
      }
      logger.debug(
          StorageEngineMessages.STORAGE_LOG_DELETION_DELETION_WRITTEN_INTO_MODS_FILE_F5E26D2A,
          modEntry,
          involvedModificationFile);
    }

    // can be deleted by files
    for (TsFileResource tsFileResource : deletedByFiles) {
      tsFileManager.remove(tsFileResource, tsFileResource.isSeq());
      tsFileResource.writeLock();
      try {
        FileMetrics.getInstance().deleteTsFile(Collections.singletonList(tsFileResource));
        tsFileResource.remove();
        logger.info(
            StorageEngineMessages.REMOVE_TSFILE_DIRECTLY_WHEN_DELETE_DATA,
            tsFileResource.getTsFilePath());
      } finally {
        tsFileResource.writeUnlock();
      }
    }
  }

  private void separateTsFileToDelete(
      ModEntry modEntry,
      List<TsFileResource> tsFileResourceList,
      List<TsFileResource> deletedByMods,
      List<TsFileResource> deletedByFiles,
      boolean directDeletionAllowed) {
    long startTime = modEntry.getStartTime();
    long endTime = modEntry.getEndTime();
    for (TsFileResource file : tsFileResourceList) {
      long fileStartTime = file.getTimeIndex().getMinStartTime();
      long fileEndTime = file.getTimeIndex().getMaxEndTime();

      if (!canSkipDelete(file, modEntry)) {
        if (startTime <= fileStartTime
            && endTime >= fileEndTime
            && file.isClosed()
            && directDeletionAllowed
            && file.transformStatus(TsFileResourceStatus.DELETED)) {
          deletedByFiles.add(file);
        } else {
          deletedByMods.add(file);
        }
      }
    }
  }

  void flushCallback(
      TsFileProcessor processor, Map<IDeviceID, Long> updateMap, long systemFlushTime) {
    if (config.isEnableSeparateData()
        && CommonDescriptor.getInstance().getConfig().isLastCacheEnable()) {
      // Update both partitionLastFlushTime and globalLastFlushTime
      lastFlushTimeMap.updateLatestFlushTime(processor.getTimeRangeId(), updateMap);
    } else {
      // isEnableSeparateData is true and isLastCacheEnable is false, then update
      // partitionLastFlushTime only
      lastFlushTimeMap.updateMultiDeviceFlushedTime(processor.getTimeRangeId(), updateMap);
    }

    if (config.isEnableSeparateData() && !updateMap.isEmpty()) {
      incrementLastFlushTimeVersion(processor.getTimeRangeId());
    }

    if (config.isEnableSeparateData()) {
      TimePartitionManager.getInstance()
          .updateAfterFlushing(
              new DataRegionId(Integer.parseInt(dataRegionIdString)),
              processor.getTimeRangeId(),
              systemFlushTime,
              lastFlushTimeMap.getMemSize(processor.getTimeRangeId()),
              workSequenceTsFileProcessors.get(processor.getTimeRangeId()) != null);
    }
  }

  /** Put the memtable back to the MemTablePool and make the metadata in writer visible */
  // TODO please consider concurrency with read and insert method.
  private void closeUnsealedTsFileProcessorCallBack(TsFileProcessor tsFileProcessor)
      throws TsFileProcessorException {
    boolean keepTsFileForWalRecovery = tsFileProcessor.shouldKeepTsFileForWalRecovery();
    boolean isEmptyFile =
        !keepTsFileForWalRecovery
            && (tsFileProcessor.isEmpty() || tsFileProcessor.getTsFileResource().isEmpty());
    boolean isValidateTsFileFailed = false;
    if (!isEmptyFile && !keepTsFileForWalRecovery) {
      isValidateTsFileFailed =
          !TsFileValidator.getInstance().validateTsFile(tsFileProcessor.getTsFileResource());
    }
    tsFileProcessor.writeLock();
    try {
      tsFileProcessor.closeWithoutSettingResourceStatus();
      if (isEmptyFile) {
        tsFileProcessor.getTsFileResource().remove();
      } else if (keepTsFileForWalRecovery) {
        // WAL recovery needs the original .tsfile path and an absent resource file to reopen it.
        tsFileManager.remove(tsFileProcessor.getTsFileResource(), tsFileProcessor.isSequence());
      } else if (isValidateTsFileFailed) {
        String tsFilePath = tsFileProcessor.getTsFileResource().getTsFile().getAbsolutePath();
        renameAndHandleError(tsFilePath, tsFilePath + BROKEN_SUFFIX);
        renameAndHandleError(
            tsFilePath + RESOURCE_SUFFIX, tsFilePath + RESOURCE_SUFFIX + BROKEN_SUFFIX);
      } else {
        tsFileProcessor.getTsFileResource().setStatus(TsFileResourceStatus.NORMAL);
        tsFileResourceManager.registerSealedTsFileResource(tsFileProcessor.getTsFileResource());
      }
    } finally {
      tsFileProcessor.writeUnlock();
    }
    if (isEmptyFile || isValidateTsFileFailed) {
      tsFileManager.remove(tsFileProcessor.getTsFileResource(), tsFileProcessor.isSequence());
    }

    // closingSequenceTsFileProcessor is a thread safety class.

    synchronized (closeDatabaseCondition) {
      if (closingSequenceTsFileProcessor.contains(tsFileProcessor)) {
        closingSequenceTsFileProcessor.remove(tsFileProcessor);
      } else {
        closingUnSequenceTsFileProcessor.remove(tsFileProcessor);
      }
      closeDatabaseCondition.notifyAll();
    }
    if (!isValidateTsFileFailed) {
      TsFileResource tsFileResource = tsFileProcessor.getTsFileResource();
      FileMetrics.getInstance().addTsFile(tsFileResource);
    }
  }

  public int executeCompaction() throws InterruptedException {
    if (!isCompactionSelecting.compareAndSet(false, true)) {
      return 0;
    }
    CompactionScheduleContext context =
        CompactionComponentFactory.getInstance()
            .createScheduleContext(EncryptDBUtils.getFirstEncryptParamFromDatabase(databaseName));
    try {
      List<Long> timePartitions = new ArrayList<>(tsFileManager.getTimePartitions());
      // Sort the time partition from largest to smallest
      timePartitions.sort(Comparator.reverseOrder());

      // schedule insert compaction
      int[] submitCountOfTimePartitions = executeInsertionCompaction(timePartitions, context);

      // schedule the other compactions
      for (int i = 0; i < timePartitions.size(); i++) {
        boolean skipOtherCompactionSchedule =
            submitCountOfTimePartitions[i] > 0
                && !config
                    .getDataRegionConsensusProtocolClass()
                    .equals(ConsensusFactory.IOT_CONSENSUS_V2);
        if (skipOtherCompactionSchedule) {
          continue;
        }
        long timePartition = timePartitions.get(i);
        CompactionScheduler.sharedLockCompactionSelection();
        try {
          CompactionScheduler.scheduleCompaction(tsFileManager, timePartition, context);
        } finally {
          context.clearTimePartitionDeviceInfoCache();
          CompactionScheduler.sharedUnlockCompactionSelection();
        }
      }
      if (context.hasSubmitTask()) {
        CompactionMetrics.getInstance().updateCompactionTaskSelectionNum(context);
      }
    } catch (InterruptedException e) {
      throw e;
    } catch (Throwable e) {
      logger.error(StorageEngineMessages.MEET_ERROR_IN_COMPACTION_SCHEDULE, e);
    } finally {
      isCompactionSelecting.set(false);
    }
    return context.getSubmitCompactionTaskNum();
  }

  /** Schedule settle compaction for ttl check. */
  public int executeTTLCheck() throws InterruptedException {
    while (!isCompactionSelecting.compareAndSet(false, true)) {
      // wait until success
      Thread.sleep(500);
    }
    int trySubmitCount = 0;
    try {
      if (skipCurrentTTLAndModificationCheck()) {
        return 0;
      }
      logger.info(
          StorageEngineMessages.STORAGE_LOG_TTL_START_TTL_AND_MODIFICATION_CHECKING_A37AB173,
          databaseName,
          dataRegionIdString);
      CompactionScheduleContext context =
          CompactionComponentFactory.getInstance()
              .createScheduleContext(EncryptDBUtils.getFirstEncryptParamFromDatabase(databaseName));
      List<Long> timePartitions = new ArrayList<>(tsFileManager.getTimePartitions());
      // Sort the time partition from smallest to largest
      Collections.sort(timePartitions);

      for (long timePartition : timePartitions) {
        CompactionScheduler.sharedLockCompactionSelection();
        try {
          trySubmitCount +=
              CompactionScheduler.tryToSubmitSettleCompactionTask(
                  tsFileManager, timePartition, context, true);
        } finally {
          context.clearTimePartitionDeviceInfoCache();
          CompactionScheduler.sharedUnlockCompactionSelection();
        }
      }
      if (context.hasSubmitTask()) {
        CompactionMetrics.getInstance().updateCompactionTaskSelectionNum(context);
      }
      logger.info(
          StorageEngineMessages
              .STORAGE_LOG_TTL_TOTALLY_SELECT_ALL_OUTDATED_FILES_AND_PARTIAL_OUTDATED_5246BD61,
          databaseName,
          dataRegionIdString,
          context.getFullyDirtyFileNum(),
          context.getPartiallyDirtyFileNum());
    } catch (InterruptedException e) {
      throw e;
    } catch (Throwable e) {
      logger.error(StorageEngineMessages.MEET_ERROR_IN_TTL_CHECK, e);
    } finally {
      isCompactionSelecting.set(false);
    }
    return trySubmitCount;
  }

  private boolean skipCurrentTTLAndModificationCheck() {
    if (this.databaseName.equals(InformationSchema.INFORMATION_DATABASE)) {
      return true;
    }
    for (Long timePartition : getTimePartitions()) {
      List<TsFileResource> seqFiles = tsFileManager.getTsFileListSnapshot(timePartition, true);
      List<TsFileResource> unseqFiles = tsFileManager.getTsFileListSnapshot(timePartition, false);
      boolean modFileExists =
          Stream.concat(seqFiles.stream(), unseqFiles.stream())
              .anyMatch(TsFileResource::anyModFileExists);
      if (modFileExists) {
        return false;
      }
    }
    boolean isTableModel = isTableModelDatabase(this.databaseName);
    if (isTableModel) {
      try (final ConfigNodeClient configNodeClient =
          ConfigNodeClientManager.getInstance().borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
        TShowTableResp resp = configNodeClient.showTables(databaseName, false);
        for (TTableInfo tTableInfo : resp.getTableInfoList()) {
          String ttl = tTableInfo.getTTL();
          if (ttl == null || ttl.equals(IoTDBConstant.TTL_INFINITE)) {
            continue;
          }
          long ttlValue = Long.parseLong(ttl);
          if (ttlValue < 0 || ttlValue == Long.MAX_VALUE) {
            continue;
          }
          return false;
        }
        return true;
      } catch (Exception ignored) {
        return false;
      }
    } else {
      try {
        return !DataNodeTTLCache.getInstance().dataInDatabaseMayHaveTTL(databaseName);
      } catch (Exception ignored) {
        return false;
      }
    }
  }

  protected int[] executeInsertionCompaction(
      List<Long> timePartitions, CompactionScheduleContext context) throws InterruptedException {
    int[] trySubmitCountOfTimePartitions = new int[timePartitions.size()];
    CompactionScheduler.sharedLockCompactionSelection();
    try {
      while (true) {
        int currentSubmitCount = 0;
        for (int i = 0; i < timePartitions.size(); i++) {
          long timePartition = timePartitions.get(i);
          try {
            int selectedTaskNum =
                CompactionScheduler.scheduleInsertionCompaction(
                    tsFileManager, timePartition, context);
            currentSubmitCount += selectedTaskNum;
            trySubmitCountOfTimePartitions[i] += selectedTaskNum;
          } finally {
            context.clearTimePartitionDeviceInfoCache();
          }
        }
        if (currentSubmitCount <= 0) {
          break;
        }
        context.incrementSubmitTaskNum(CompactionTaskType.INSERTION, currentSubmitCount);
      }
    } catch (InterruptedException e) {
      throw e;
    } catch (Throwable e) {
      logger.error(StorageEngineMessages.MEET_ERROR_IN_INSERTION_COMPACTION_SCHEDULE, e);
    } finally {
      context.clearTimePartitionDeviceInfoCache();
      CompactionScheduler.sharedUnlockCompactionSelection();
    }
    return trySubmitCountOfTimePartitions;
  }

  /**
   * After finishing settling tsfile, we need to do 2 things : (1) move the new tsfile to the
   * correct folder, including deleting its old mods file (2) update the relevant data of this old
   * tsFile in memory ,eg: TsFileSequenceReader, {@link #tsFileManager}, cache, etc.
   */
  private void settleTsFileCallBack(
      TsFileResource oldTsFileResource, List<TsFileResource> newTsFileResources)
      throws WriteProcessException {
    oldTsFileResource.readUnlock();
    oldTsFileResource.writeLock();
    try {
      TsFileAndModSettleTool.moveNewTsFile(oldTsFileResource, newTsFileResources);
      if (!TsFileAndModSettleTool.getInstance().recoverSettleFileMap.isEmpty()) {
        TsFileAndModSettleTool.getInstance()
            .recoverSettleFileMap
            .remove(oldTsFileResource.getTsFile().getAbsolutePath());
      }
      // clear Cache , including chunk cache, timeseriesMetadata cache and bloom filter cache
      operateClearCache();

      // if old tsfile is being deleted in the process due to its all data's being deleted.
      if (!oldTsFileResource.getTsFile().exists()) {
        tsFileManager.remove(oldTsFileResource, oldTsFileResource.isSeq());
      }
      FileReaderManager.getInstance().closeFileAndRemoveReader(oldTsFileResource.getTsFileID());
      oldTsFileResource.setSettleTsFileCallBack(null);
      SettleService.getINSTANCE().getFilesToBeSettledCount().addAndGet(-1);
    } catch (IOException e) {
      logger.error(StorageEngineMessages.EXCEPTION_MOVE_NEW_TSFILE_IN_SETTLING, e);
      throw new WriteProcessException(
          String.format(
              StorageEngineMessages.STORAGE_EXCEPTION_MEET_ERROR_WHEN_SETTLING_FILE_S_4D6ECCEE,
              oldTsFileResource.getTsFile().getAbsolutePath()),
          e);
    } finally {
      oldTsFileResource.writeUnlock();
    }
  }

  public static void operateClearCache() {
    ChunkCache.getInstance().clear();
    TimeSeriesMetadataCache.getInstance().clear();
    BloomFilterCache.getInstance().clear();
  }

  public static Optional<String> getNonSystemDatabaseName(String databaseName) {
    if (Objects.isNull(databaseName)) {
      return Optional.empty();
    }
    if (databaseName.startsWith(SchemaConstant.SYSTEM_DATABASE)) {
      return Optional.empty();
    }
    if (databaseName.startsWith(SchemaConstant.AUDIT_DATABASE)) {
      return Optional.empty();
    }
    if (databaseName.startsWith(Audit.TABLE_MODEL_AUDIT_DATABASE)) {
      return Optional.empty();
    }
    int lastIndex = databaseName.lastIndexOf("-");
    if (lastIndex == -1) {
      lastIndex = databaseName.length();
    }
    return Optional.of(databaseName.substring(0, lastIndex));
  }

  public Optional<String> getNonSystemDatabaseName() {
    return getNonSystemDatabaseName(databaseName);
  }

  /** Merge file under this database processor */
  public int compact() {
    writeLock("merge");
    CompactionScheduler.exclusiveLockCompactionSelection();
    try {
      return executeCompaction();
    } catch (InterruptedException ignored) {
      Thread.currentThread().interrupt();
      return 0;
    } finally {
      CompactionScheduler.exclusiveUnlockCompactionSelection();
      writeUnlock();
    }
  }

  /**
   * Load a new tsfile to unsequence dir.
   *
   * <p>Then, update the latestTimeForEachDevice and partitionLatestFlushedTimeForEachDevice.
   *
   * @param newTsFileResource tsfile resource @UsedBy load external tsfile module
   * @param deleteOriginFile whether to delete origin tsfile
   * @param isGeneratedByPipe whether the load tsfile request is generated by pipe
   */
  public void loadNewTsFile(
      final TsFileResource newTsFileResource,
      final boolean deleteOriginFile,
      final boolean isGeneratedByPipe,
      final boolean isFromConsensus,
      final Optional<Map<String, Long>> tableSizeMap)
      throws LoadFileException {
    if (DataRegionConsensusImpl.getInstance() instanceof IoTConsensus) {
      final IoTConsensusServerImpl impl =
          ((IoTConsensus) DataRegionConsensusImpl.getInstance()).getImpl(dataRegionId);
      if (Objects.nonNull(impl) && !impl.isActive()) {
        throw new LoadFileException(
            String.format(
                StorageEngineMessages
                    .STORAGE_EXCEPTION_PEER_IS_INACTIVE_AND_NOT_READY_TO_WRITE_REQUEST_S_DATANODE_EDFE5AEF,
                dataRegionId,
                IoTDBDescriptor.getInstance().getConfig().getDataNodeId()));
      }
    }

    final File tsfileToBeInserted = newTsFileResource.getTsFile().getAbsoluteFile();
    final long newFilePartitionId = newTsFileResource.getTimePartitionWithCheck();

    if (!TsFileValidator.getInstance().validateTsFile(newTsFileResource)) {
      throw new LoadFileException(
          String.format(
              StorageEngineMessages.STORAGE_EXCEPTION_TSFILE_VALIDATE_FAILED_S_3CDE0677,
              newTsFileResource.getTsFile().getName()));
    }

    final Map<IDeviceID, List<Pair<String, TimeValuePair>>> lastValues =
        newTsFileResource.getLastValues();
    TsFileLastReader lastReader = null;
    LastCacheLoadStrategy lastCacheLoadStrategy = config.getLastCacheLoadStrategy();
    if (!isFromConsensus
        && (lastCacheLoadStrategy == LastCacheLoadStrategy.UPDATE
            || lastCacheLoadStrategy == LastCacheLoadStrategy.UPDATE_NO_BLOB)
        && lastValues == null) {
      try {
        // init reader outside of lock to boost performance
        lastReader =
            new TsFileLastReader(
                newTsFileResource.getTsFilePath(),
                true,
                lastCacheLoadStrategy == LastCacheLoadStrategy.UPDATE_NO_BLOB);
      } catch (IOException e) {
        throw new LoadFileException(e);
      }
    }

    writeLock("loadNewTsFile");
    try {
      if (deleted) {
        logger.info(
            StorageEngineMessages.STORAGE_LOG_WON_T_LOAD_TSFILE_BECAUSE_REGION_IS_DELETED_0E72E8D0,
            tsfileToBeInserted.getAbsolutePath());
        return;
      }
      newTsFileResource.setSeq(false);
      final String newFileName =
          getNewTsFileName(
              System.currentTimeMillis(),
              getAndSetNewVersion(newFilePartitionId, newTsFileResource),
              0,
              0);

      if (!newFileName.equals(tsfileToBeInserted.getName())) {
        if (isGeneratedByPipe) {
          logger.debug(
              StorageEngineMessages
                  .STORAGE_LOG_TSFILE_MUST_BE_RENAMED_TO_FOR_LOADING_INTO_THE_UNSEQUENCE_70321619,
              tsfileToBeInserted.getName(),
              newFileName);
        } else {
          logger.info(
              StorageEngineMessages
                  .STORAGE_LOG_TSFILE_MUST_BE_RENAMED_TO_FOR_LOADING_INTO_THE_UNSEQUENCE_70321619,
              tsfileToBeInserted.getName(),
              newFileName);
        }
        newTsFileResource.setFile(
            fsFactory.getFile(tsfileToBeInserted.getParentFile(), newFileName));
      }
      loadTsFileToUnSequence(
          tsfileToBeInserted,
          newTsFileResource,
          newFilePartitionId,
          deleteOriginFile,
          isGeneratedByPipe);

      tableSizeMap.ifPresent(
          stringLongMap ->
              TableDiskUsageIndex.getInstance()
                  .write(databaseName, newTsFileResource.getTsFileID(), stringLongMap));

      FileMetrics.getInstance().addTsFile(newTsFileResource);

      updateAndRegisterDeviceLastFlushTime(newTsFileResource);

      onTsFileLoaded(newTsFileResource, isFromConsensus, lastValues, lastReader);
      if (isGeneratedByPipe) {
        logger.debug(StorageEngineMessages.TSFILE_LOADED_IN_UNSEQ_LIST, newFileName);
      } else {
        logger.info(StorageEngineMessages.TSFILE_LOADED_IN_UNSEQ_LIST, newFileName);
      }
    } catch (final DiskSpaceInsufficientException e) {
      logger.error(
          StorageEngineMessages
              .STORAGE_LOG_FAILED_TO_APPEND_THE_TSFILE_TO_DATABASE_PROCESSOR_BECAUSE_670341AE,
          tsfileToBeInserted.getAbsolutePath(),
          tsfileToBeInserted.getParentFile().getName());
      throw new LoadFileException(e);
    } catch (Exception e) {
      throw new LoadFileException(e);
    } finally {
      writeUnlock();
      if (lastReader != null) {
        try {
          lastReader.close();
        } catch (Exception e) {
          logger.warn(
              StorageEngineMessages.CANNOT_CLOSE_LAST_READER_AFTER_LOAD, newTsFileResource, e);
        }
      }
    }
  }

  private void onTsFileLoaded(
      TsFileResource newTsFileResource,
      boolean isFromConsensus,
      Map<IDeviceID, List<Pair<String, TimeValuePair>>> lastValues,
      TsFileLastReader lastReader) {
    if (CommonDescriptor.getInstance().getConfig().isLastCacheEnable() && !isFromConsensus) {
      switch (config.getLastCacheLoadStrategy()) {
        case UPDATE:
        case UPDATE_NO_BLOB:
          updateLastCache(lastValues, lastReader);
          break;
        case CLEAN_ALL:
          // The inner cache is shared by TreeDeviceSchemaCacheManager and
          // TableDeviceSchemaCacheManager,
          // so cleaning either of them is enough
          TreeDeviceSchemaCacheManager.getInstance().cleanUp();
          break;
        case CLEAN_DEVICE:
          boolean isTableModel = isTableModelDatabase(databaseName);
          ITimeIndex timeIndex = newTsFileResource.getTimeIndex();
          if (timeIndex instanceof ArrayDeviceTimeIndex) {
            ArrayDeviceTimeIndex deviceTimeIndex = (ArrayDeviceTimeIndex) timeIndex;
            deviceTimeIndex
                .getDevices()
                .forEach(
                    deviceID ->
                        TableDeviceSchemaCache.getInstance()
                            .invalidateLastCache(isTableModel ? databaseName : null, deviceID));
          } else {
            TreeDeviceSchemaCacheManager.getInstance().invalidateDatabaseLastCache(databaseName);
          }
          break;
        default:
          logger.warn(
              StorageEngineMessages
                  .STORAGE_LOG_UNRECOGNIZED_LASTCACHELOADSTRATEGY_FALL_BACK_TO_CLEAN_ALL_C200F32D,
              IoTDBDescriptor.getInstance().getConfig().getLastCacheLoadStrategy());
          TreeDeviceSchemaCacheManager.getInstance().cleanUp();
          break;
      }
    }
  }

  @SuppressWarnings("java:S112")
  private void updateLastCache(
      Map<IDeviceID, List<Pair<String, TimeValuePair>>> lastValues, TsFileLastReader lastReader) {
    boolean isTableModel = isTableModelDatabase(databaseName);

    if (lastValues != null) {
      for (Entry<IDeviceID, List<Pair<String, TimeValuePair>>> entry : lastValues.entrySet()) {
        IDeviceID deviceID = entry.getKey();
        String[] measurements = entry.getValue().stream().map(Pair::getLeft).toArray(String[]::new);
        TimeValuePair[] timeValuePairs =
            entry.getValue().stream().map(Pair::getRight).toArray(TimeValuePair[]::new);
        if (isTableModel) {
          TableDeviceSchemaCache.getInstance()
              .updateLastCacheIfExists(databaseName, deviceID, measurements, timeValuePairs);
        } else {
          TreeDeviceSchemaCacheManager.getInstance()
              .updateLastCacheIfExists(databaseName, deviceID, measurements, timeValuePairs, null);
        }
      }
      return;
    }

    if (lastReader != null) {
      while (lastReader.hasNext()) {
        Pair<IDeviceID, List<Pair<String, TimeValuePair>>> nextDevice = lastReader.next();
        IDeviceID deviceID = nextDevice.left;
        String[] measurements = nextDevice.right.stream().map(Pair::getLeft).toArray(String[]::new);
        TimeValuePair[] timeValuePairs =
            nextDevice.right.stream().map(Pair::getRight).toArray(TimeValuePair[]::new);
        if (isTableModel) {
          TableDeviceSchemaCache.getInstance()
              .updateLastCacheIfExists(databaseName, deviceID, measurements, timeValuePairs);
        } else {
          TreeDeviceSchemaCacheManager.getInstance()
              .updateLastCacheIfExists(databaseName, deviceID, measurements, timeValuePairs, null);
        }
      }
    } else {
      TreeDeviceSchemaCacheManager.getInstance().cleanUp();
    }
  }

  private long getAndSetNewVersion(long timePartitionId, TsFileResource tsFileResource) {
    long version =
        partitionMaxFileVersions.compute(
            timePartitionId, (key, oldVersion) -> (oldVersion == null ? 1 : oldVersion + 1));
    tsFileResource.setVersion(version);
    return version;
  }

  /**
   * Execute the loading process by the type.
   *
   * @param tsFileResource tsfile resource to be loaded
   * @param filePartitionId the partition id of the new file
   * @param deleteOriginFile whether to delete the original file
   * @return load the file successfully @UsedBy sync module, load external tsfile module.
   */
  private boolean loadTsFileToUnSequence(
      final File tsFileToLoad,
      final TsFileResource tsFileResource,
      final long filePartitionId,
      final boolean deleteOriginFile,
      boolean isGeneratedByPipe)
      throws LoadFileException, DiskSpaceInsufficientException {
    final int targetTierLevel = 0;
    final String fileName =
        databaseName
            + File.separatorChar
            + dataRegionIdString
            + File.separatorChar
            + filePartitionId
            + File.separator
            + tsFileResource.getTsFile().getName();
    final File targetFile =
        (tsFileResource.isGeneratedByIoTConsensusV2() || tsFileResource.isGeneratedByPipe())
            ? pipeAndIoTV2LoadDiskSelector.selectTargetDirectory(
                tsFileToLoad.getParentFile(), fileName, true, targetTierLevel)
            : ordinaryLoadDiskSelector.selectTargetDirectory(
                tsFileToLoad.getParentFile(), fileName, true, targetTierLevel);

    tsFileResource.setFile(targetFile);
    if (tsFileManager.contains(tsFileResource, false)) {
      logger.warn(StorageEngineMessages.FILE_ALREADY_LOADED_IN_UNSEQ_LIST, tsFileResource);
      tsFileResource.setLastValues(null);
      return false;
    }

    if (isGeneratedByPipe) {
      logger.debug(
          StorageEngineMessages
              .STORAGE_LOG_LOAD_TSFILE_IN_UNSEQUENCE_LIST_MOVE_FILE_FROM_TO_21E11AEB,
          tsFileToLoad.getAbsolutePath(),
          targetFile.getAbsolutePath());
    } else {
      logger.info(
          StorageEngineMessages
              .STORAGE_LOG_LOAD_TSFILE_IN_UNSEQUENCE_LIST_MOVE_FILE_FROM_TO_21E11AEB,
          tsFileToLoad.getAbsolutePath(),
          targetFile.getAbsolutePath());
    }

    LoadTsFileRateLimiter.getInstance().acquire(tsFileToLoad.length());

    // move file from sync dir to data dir
    if (!targetFile.getParentFile().exists()) {
      targetFile.getParentFile().mkdirs();
    }
    // Recovery only discovers names ending in .tsfile. Keep the data invisible until its resource
    // and every deletion are installed, including when hard-link creation falls back to a copy.
    final File pendingFile = new File(targetFile + LOAD_PENDING_SUFFIX);
    final File resourceFileToLoad =
        fsFactory.getFile(tsFileToLoad.getAbsolutePath() + RESOURCE_SUFFIX);
    final File targetResourceFile =
        fsFactory.getFile(targetFile.getAbsolutePath() + RESOURCE_SUFFIX);
    boolean loadPublished = false;
    try {
      try {
        if (pendingFile.exists()) {
          deleteUnpublishedLoad(pendingFile);
        }
        RetryUtils.retryOnException(
            () -> {
              LoadUtil.transferFile(tsFileToLoad, pendingFile, true);
              return null;
            });
      } catch (final IOException e) {
        logger.warn(
            StorageEngineMessages
                .STORAGE_LOG_FILE_RENAMING_FAILED_WHEN_LOADING_TSFILE_ORIGIN_TARGET_28E43D85,
            tsFileToLoad.getAbsolutePath(),
            targetFile.getAbsolutePath(),
            e);
        throw new LoadFileException(
            String.format(
                StorageEngineMessages
                    .STORAGE_EXCEPTION_FILE_RENAMING_FAILED_WHEN_LOADING_TSFILE_ORIGIN_S_TARGET_37BDA16F,
                tsFileToLoad.getAbsolutePath(),
                targetFile.getAbsolutePath(),
                e.getMessage()));
      }

      try {
        RetryUtils.retryOnException(
            () -> {
              Files.copy(
                  resourceFileToLoad.toPath(),
                  targetResourceFile.toPath(),
                  StandardCopyOption.REPLACE_EXISTING);
              return null;
            });
      } catch (final IOException e) {
        logger.warn(
            StorageEngineMessages
                .STORAGE_LOG_FILE_RENAMING_FAILED_WHEN_LOADING_RESOURCE_FILE_ORIGIN_TARGET_9C22DDF3,
            resourceFileToLoad.getAbsolutePath(),
            targetResourceFile.getAbsolutePath(),
            e);
        throw new LoadFileException(
            String.format(
                StorageEngineMessages
                    .STORAGE_EXCEPTION_FILE_RENAMING_FAILED_WHEN_LOADING_RESOURCE_FILE_ORIGIN_S_9622AA6D,
                resourceFileToLoad.getAbsolutePath(),
                targetResourceFile.getAbsolutePath(),
                e.getMessage()));
      }

      // Keep all source files intact until the complete destination is published.
      loadModFile(tsFileToLoad, targetFile, false, tsFileResource);
      try {
        Files.move(pendingFile.toPath(), targetFile.toPath(), StandardCopyOption.ATOMIC_MOVE);
      } catch (IOException e) {
        throw new LoadFileException(e);
      }
      loadPublished = true;
    } finally {
      if (!loadPublished && pendingFile.exists()) {
        try {
          deleteUnpublishedLoad(pendingFile);
        } catch (IOException e) {
          logger.warn(StorageEngineMessages.FAILED_TO_DELETE_FILE_OR_DIR, pendingFile, e);
        }
      }
    }

    // The file is published. Only loadNewTsFile needs the last values from this point on.
    tsFileResource.setLastValues(null);

    // Only published mods belong in FileMetrics. Also replace any cached source-side handle.
    tsFileResource.setExclusiveModFile(ModificationFile.getExclusiveMods(tsFileResource));

    // Listen before the tsFile is added into tsFile manager to avoid it being compacted
    PipeInsertionDataNodeListener.getInstance()
        .listenToTsFile(dataRegionId.getId(), databaseName, tsFileResource, true);

    tsFileManager.add(tsFileResource, false);

    if (deleteOriginFile) {
      for (File sourceFile :
          new File[] {
            tsFileToLoad,
            resourceFileToLoad,
            ModificationFileV1.getNormalMods(tsFileToLoad),
            ModificationFile.getExclusiveMods(tsFileToLoad)
          }) {
        try {
          RetryUtils.retryOnException(
              () -> {
                Files.deleteIfExists(sourceFile.toPath());
                return null;
              });
        } catch (IOException e) {
          // The installed TsFile is already visible and registered; source cleanup cannot roll it
          // back.
          logger.warn(StorageEngineMessages.FAILED_TO_DELETE_FILE_OR_DIR, sourceFile, e);
          break;
        }
      }
    }

    return true;
  }

  private void loadModFile(
      File tsFileToLoad, File targetTsFile, boolean deleteOriginFile, TsFileResource tsFileResource)
      throws LoadFileException {
    final File oldModFileToLoad = ModificationFileV1.getNormalMods(tsFileToLoad);
    final File newModFileToLoad = ModificationFile.getExclusiveMods(tsFileToLoad);
    if (oldModFileToLoad.exists()) {
      final File oldTargetModFile = ModificationFileV1.getNormalMods(targetTsFile);
      moveModFile(oldModFileToLoad, oldTargetModFile, deleteOriginFile);
      try {
        // Publishing must wait for a successful conversion; a background failure must not be
        // swallowed by getExclusiveModFile and expose an incomplete deletion set after restart.
        tsFileResource.upgradeModFile(null, false);
      } catch (IOException e) {
        throw new LoadFileException(e);
      }
    } else if (newModFileToLoad.exists()) {
      final File newTargetModFile = ModificationFile.getExclusiveMods(targetTsFile);
      moveModFile(newModFileToLoad, newTargetModFile, deleteOriginFile);
    }
  }

  @SuppressWarnings("java:S2139")
  private void moveModFile(File modFileToLoad, File targetModFile, boolean deleteOriginFile)
      throws LoadFileException {
    if (modFileToLoad.exists()) {
      // when successfully loaded, the filepath of the resource will be changed to the IoTDB data
      // dir, so we can add a suffix to find the old modification file.
      try {
        RetryUtils.retryOnException(
            () -> {
              Files.deleteIfExists(targetModFile.toPath());
              return null;
            });
      } catch (final IOException e) {
        logger.warn(StorageEngineMessages.CANNOT_DELETE_LOCAL_MOD_FILE, targetModFile, e);
      }
      try {
        if (deleteOriginFile) {
          RetryUtils.retryOnException(
              () -> {
                FileUtils.moveFile(modFileToLoad, targetModFile);
                return null;
              });
        } else {
          RetryUtils.retryOnException(
              () -> {
                Files.copy(modFileToLoad.toPath(), targetModFile.toPath());
                return null;
              });
        }
      } catch (final IOException e) {
        logger.warn(
            StorageEngineMessages
                .STORAGE_LOG_FILE_RENAMING_FAILED_WHEN_LOADING_MOD_FILE_ORIGIN_TARGET_18A212F3,
            modFileToLoad.getAbsolutePath(),
            targetModFile.getAbsolutePath(),
            e);
        throw new LoadFileException(
            String.format(
                StorageEngineMessages
                    .STORAGE_EXCEPTION_FILE_RENAMING_FAILED_WHEN_LOADING_MOD_FILE_ORIGIN_S_TARGET_EEB4EDE7,
                modFileToLoad.getAbsolutePath(),
                targetModFile.getAbsolutePath(),
                e.getMessage()));
      }
    }
  }

  /**
   * Get all working sequence tsfile processors
   *
   * @return all working sequence tsfile processors
   */
  public Collection<TsFileProcessor> getWorkSequenceTsFileProcessors() {
    return workSequenceTsFileProcessors.values();
  }

  public boolean removeTsFile(File fileToBeRemoved) {
    TsFileResource tsFileResourceToBeRemoved = unloadTsFileInside(fileToBeRemoved);
    if (tsFileResourceToBeRemoved == null) {
      return false;
    }
    tsFileResourceToBeRemoved.writeLock();
    try {
      tsFileResourceToBeRemoved.remove();
      logger.info(
          StorageEngineMessages.REMOVE_TSFILE_SUCCESSFULLY, tsFileResourceToBeRemoved.getTsFile());
    } finally {
      tsFileResourceToBeRemoved.writeUnlock();
    }
    return true;
  }

  /**
   * Unload tsfile and move it to the target directory if it exists.
   *
   * <p>Firstly, unload the TsFileResource from sequenceFileList/unSequenceFileList.
   *
   * <p>Secondly, move the tsfile and .resource file to the target directory.
   *
   * @param fileToBeUnloaded tsfile to be unloaded
   * @return whether the file to be unloaded exists. @UsedBy load external tsfile module.
   */
  public boolean unloadTsfile(File fileToBeUnloaded, File targetDir) throws IOException {
    TsFileResource tsFileResourceToBeMoved = unloadTsFileInside(fileToBeUnloaded);
    if (tsFileResourceToBeMoved == null) {
      return false;
    }
    tsFileResourceToBeMoved.writeLock();
    try {
      tsFileResourceToBeMoved.moveTo(targetDir);
      logger.info(
          StorageEngineMessages.STORAGE_LOG_MOVE_TSFILE_TO_TARGET_DIR_SUCCESSFULLY_57288783,
          tsFileResourceToBeMoved.getTsFile(),
          targetDir.getPath());
    } finally {
      tsFileResourceToBeMoved.writeUnlock();
    }
    return true;
  }

  private TsFileResource unloadTsFileInside(File fileToBeUnloaded) {
    writeLock("unloadTsFileInside");
    TsFileResource unloadedTsFileResource = null;
    try {
      Iterator<TsFileResource> sequenceIterator = tsFileManager.getIterator(true);
      while (sequenceIterator.hasNext()) {
        TsFileResource sequenceResource = sequenceIterator.next();
        if (sequenceResource.getTsFile().getName().equals(fileToBeUnloaded.getName())) {
          unloadedTsFileResource = sequenceResource;
          tsFileManager.remove(unloadedTsFileResource, true);
          FileMetrics.getInstance().deleteTsFile(Collections.singletonList(unloadedTsFileResource));
          break;
        }
      }
      if (unloadedTsFileResource == null) {
        Iterator<TsFileResource> unsequenceIterator = tsFileManager.getIterator(false);
        while (unsequenceIterator.hasNext()) {
          TsFileResource unsequenceResource = unsequenceIterator.next();
          if (unsequenceResource.getTsFile().getName().equals(fileToBeUnloaded.getName())) {
            unloadedTsFileResource = unsequenceResource;
            tsFileManager.remove(unloadedTsFileResource, false);
            FileMetrics.getInstance()
                .deleteTsFile(Collections.singletonList(unloadedTsFileResource));
            break;
          }
        }
      }
    } finally {
      writeUnlock();
    }
    return unloadedTsFileResource;
  }

  /**
   * Get all working unsequence tsfile processors
   *
   * @return all working unsequence tsfile processors
   */
  public Collection<TsFileProcessor> getWorkUnsequenceTsFileProcessors() {
    return workUnsequenceTsFileProcessors.values();
  }

  public List<TsFileResource> getSequenceFileList() {
    return tsFileManager.getTsFileList(true);
  }

  public List<TsFileResource> getUnSequenceFileList() {
    return tsFileManager.getTsFileList(false);
  }

  @Override
  public String getDataRegionIdString() {
    return dataRegionIdString;
  }

  public int getDataRegionId() {
    return dataRegionId.getId();
  }

  /**
   * Get the storageGroupPath with dataRegionId.
   *
   * @return data region path, like root.sg1/0
   */
  public String getDatabasePath() {
    return databaseName + File.separator + dataRegionIdString;
  }

  public void abortCompaction() {
    CompactionScheduleTaskManager.getInstance().unregisterDataRegion(this);
    List<AbstractCompactionTask> runningTasks =
        CompactionTaskManager.getInstance()
            .abortCompaction(databaseName + "-" + dataRegionIdString);
    while (CompactionTaskManager.getInstance().isAnyTaskInListStillRunning(runningTasks)) {
      try {
        TimeUnit.MILLISECONDS.sleep(10);
      } catch (InterruptedException e) {
        logger.error(StorageEngineMessages.THREAD_INTERRUPTED_WAITING_COMPACTION, e);
        Thread.currentThread().interrupt();
      }
    }
    isCompactionSelecting.set(false);
  }

  public TsFileManager getTsFileResourceManager() {
    return tsFileManager;
  }

  /**
   * Insert batch of rows belongs to one device
   *
   * @param insertRowsOfOneDeviceNode batch of rows belongs to one device
   */
  public void insert(InsertRowsOfOneDeviceNode insertRowsOfOneDeviceNode)
      throws WriteProcessException, BatchProcessException {
    StorageEngine.blockInsertionIfReject();
    long startTime = System.nanoTime();
    writeLock("InsertRowsOfOneDevice");
    PERFORMANCE_OVERVIEW_METRICS.recordScheduleLockCost(System.nanoTime() - startTime);
    try {
      checkIoTConsensusWriteAllowed();
      if (deleted) {
        return;
      }
      long ttl = getTTL(insertRowsOfOneDeviceNode);
      final List<InsertRowNode> insertRowNodes = insertRowsOfOneDeviceNode.getInsertRowNodeList();
      final BitSet insertableRows = new BitSet(insertRowNodes.size());
      final long[] timePartitionIds = new long[insertRowNodes.size()];
      for (int i = 0; i < insertRowsOfOneDeviceNode.getInsertRowNodeList().size(); i++) {
        InsertRowNode insertRowNode = insertRowsOfOneDeviceNode.getInsertRowNodeList().get(i);
        if (delayAnalyzer != null) {
          long arrivalTime = System.currentTimeMillis();
          delayAnalyzer.update(insertRowNode.getTime(), arrivalTime);
        }
        if (!CommonUtils.isAlive(insertRowNode.getTime(), ttl)) {
          // we do not need to write these part of data, as they can not be queried
          // or the sub-plan has already been executed, we are retrying other sub-plans
          insertRowsOfOneDeviceNode
              .getResults()
              .put(
                  i,
                  RpcUtils.getStatus(
                      TSStatusCode.OUT_OF_TTL.getStatusCode(),
                      String.format(
                          DataNodeQueryMessages.OUT_OF_TTL_FMT,
                          DateTimeUtils.convertLongToDate(insertRowNode.getTime()),
                          DateTimeUtils.convertLongToDate(CommonUtils.getTTLLowerBound(ttl)))));
          continue;
        }
        // init map
        long timePartitionId = TimePartitionUtils.getTimePartitionId(insertRowNode.getTime());
        timePartitionIds[i] = timePartitionId;

        if (config.isEnableSeparateData()
            && !lastFlushTimeMap.checkAndCreateFlushedTimePartition(timePartitionId, true)) {
          TimePartitionManager.getInstance()
              .registerTimePartitionInfo(
                  new TimePartitionInfo(
                      new DataRegionId(Integer.parseInt(dataRegionIdString)),
                      timePartitionId,
                      true,
                      Long.MAX_VALUE,
                      0,
                      this));
        }
        insertableRows.set(i);
      }
      long[] infoForMetrics = new long[5];
      // infoForMetrics[0]: CreateMemtableBlockTimeCost
      // infoForMetrics[1]: ScheduleMemoryBlockTimeCost
      // infoForMetrics[2]: ScheduleWalTimeCost
      // infoForMetrics[3]: ScheduleMemTableTimeCost
      // infoForMetrics[4]: InsertedPointsNumber
      final List<InsertRowNode> executedInsertRowNodeList =
          insertRowsWithFlushTimeReclassification(
              insertRowNodes,
              insertableRows,
              insertRowsOfOneDeviceNode.getResults(),
              timePartitionIds,
              infoForMetrics,
              insertRowNode ->
                  createGroupedInsertRowsNode(insertRowsOfOneDeviceNode, insertRowNode));

      updateTsFileProcessorMetric(insertRowsOfOneDeviceNode, infoForMetrics);
      if (CommonDescriptor.getInstance().getConfig().isLastCacheEnable()
          && !insertRowsOfOneDeviceNode.isGeneratedByRemoteConsensusLeader()) {
        // disable updating last cache on follower
        startTime = System.nanoTime();
        tryToUpdateInsertRowsLastCache(executedInsertRowNodeList);
        PERFORMANCE_OVERVIEW_METRICS.recordScheduleUpdateLastCacheCost(
            System.nanoTime() - startTime);
      }
      if (!insertRowsOfOneDeviceNode.getResults().isEmpty()) {
        throw new BatchProcessException(
            StorageEngineMessages.PARTIAL_FAILED_INSERTING_ROWS_ONE_DEVICE);
      }
      logSeparatorToWAL(insertRowsOfOneDeviceNode);
    } finally {
      writeUnlock();
    }
  }

  public void insert(InsertRowsNode insertRowsNode)
      throws BatchProcessException, WriteProcessRejectException {
    StorageEngine.blockInsertionIfReject();
    long startTime = System.nanoTime();
    writeLock("InsertRows");
    PERFORMANCE_OVERVIEW_METRICS.recordScheduleLockCost(System.nanoTime() - startTime);
    try {
      checkIoTConsensusWriteAllowed();
      if (deleted) {
        return;
      }
      final BitSet insertableRows = new BitSet(insertRowsNode.getInsertRowNodeList().size());
      long[] timePartitionIds = new long[insertRowsNode.getInsertRowNodeList().size()];
      for (int i = 0; i < insertRowsNode.getInsertRowNodeList().size(); i++) {
        InsertRowNode insertRowNode = insertRowsNode.getInsertRowNodeList().get(i);
        if (delayAnalyzer != null) {
          long arrivalTime = System.currentTimeMillis();
          delayAnalyzer.update(insertRowNode.getTime(), arrivalTime);
        }
        long ttl = getTTL(insertRowNode);
        if (!CommonUtils.isAlive(insertRowNode.getTime(), ttl)) {
          insertRowsNode
              .getResults()
              .put(
                  i,
                  RpcUtils.getStatus(
                      TSStatusCode.OUT_OF_TTL.getStatusCode(),
                      String.format(
                          DataNodeQueryMessages.OUT_OF_TTL_FMT,
                          DateTimeUtils.convertLongToDate(insertRowNode.getTime()),
                          DateTimeUtils.convertLongToDate(CommonUtils.getTTLLowerBound(ttl)))));
          insertRowNode.setFailedMeasurementNumber(
              insertRowNode.getMeasurements() == null ? 0 : insertRowNode.getMeasurements().length);
          insertRowNode.setMeasurements(null);
          continue;
        }
        // init map
        timePartitionIds[i] = TimePartitionUtils.getTimePartitionId(insertRowNode.getTime());

        if (config.isEnableSeparateData()
            && !lastFlushTimeMap.checkAndCreateFlushedTimePartition(timePartitionIds[i], true)) {
          TimePartitionManager.getInstance()
              .registerTimePartitionInfo(
                  new TimePartitionInfo(
                      new DataRegionId(Integer.parseInt(dataRegionIdString)),
                      timePartitionIds[i],
                      true,
                      Long.MAX_VALUE,
                      0,
                      this));
        }
        if (!insertRowNode.shouldSkipWrite()) {
          insertableRows.set(i);
        }
      }
      long[] infoForMetrics = new long[5];
      // infoForMetrics[0]: CreateMemtableBlockTimeCost
      // infoForMetrics[1]: ScheduleMemoryBlockTimeCost
      // infoForMetrics[2]: ScheduleWalTimeCost
      // infoForMetrics[3]: ScheduleMemTableTimeCost
      // infoForMetrics[4]: InsertedPointsNumber
      List<InsertRowNode> executedInsertRowNodeList =
          insertToTsFileProcessors(
              insertRowsNode, insertableRows, timePartitionIds, infoForMetrics);
      updateTsFileProcessorMetric(insertRowsNode, infoForMetrics);

      if (CommonDescriptor.getInstance().getConfig().isLastCacheEnable()
          && !insertRowsNode.isGeneratedByRemoteConsensusLeader()) {
        // disable updating last cache on follower
        startTime = System.nanoTime();
        tryToUpdateInsertRowsLastCache(executedInsertRowNodeList);
        PERFORMANCE_OVERVIEW_METRICS.recordScheduleUpdateLastCacheCost(
            System.nanoTime() - startTime);
      }

      if (!insertRowsNode.getResults().isEmpty()) {
        throw new BatchProcessException(StorageEngineMessages.PARTIAL_FAILED_INSERTING_ROWS);
      }
      logSeparatorToWAL(insertRowsNode);
    } finally {
      writeUnlock();
    }
  }

  /**
   * Insert batch of tablets belongs to multiple devices
   *
   * @param insertMultiTabletsNode batch of tablets belongs to multiple devices
   */
  public void insertTablets(InsertMultiTabletsNode insertMultiTabletsNode)
      throws BatchProcessException, WriteProcessRejectException {

    StorageEngine.blockInsertionIfReject();
    long startTime = System.nanoTime();
    writeLock("insertTablets");
    PERFORMANCE_OVERVIEW_METRICS.recordScheduleLockCost(System.nanoTime() - startTime);
    try {
      checkIoTConsensusWriteAllowed();
      if (deleted) {
        logger.info(
            StorageEngineMessages
                .STORAGE_LOG_WON_T_INSERT_TABLETS_BECAUSE_REGION_IS_DELETED_48E9720F,
            insertMultiTabletsNode.getSearchIndex());
        return;
      }
      long[] infoForMetrics = new long[5];
      // infoForMetrics[0]: CreateMemtableBlockTimeCost
      // infoForMetrics[1]: ScheduleMemoryBlockTimeCost
      // infoForMetrics[2]: ScheduleWalTimeCost
      // infoForMetrics[3]: ScheduleMemTableTimeCost
      // infoForMetrics[4]: InsertedPointsNumbe
      final int lastTabletIndexToMark = findLastInsertTabletIndexToMark(insertMultiTabletsNode);
      for (int i = 0; i < insertMultiTabletsNode.getInsertTabletNodeList().size(); i++) {
        InsertTabletNode insertTabletNode = insertMultiTabletsNode.getInsertTabletNodeList().get(i);
        long[] times = insertTabletNode.getTimes();
        if (delayAnalyzer != null) {
          for (long generationTime : times) {
            long arrivalTime = System.currentTimeMillis();
            delayAnalyzer.update(generationTime, arrivalTime);
          }
        }
        TSStatus[] results = new TSStatus[insertTabletNode.getRowCount()];
        Arrays.fill(results, RpcUtils.SUCCESS_STATUS);
        boolean noFailure = false;
        try {
          noFailure =
              executeInsertTablet(
                  insertTabletNode, results, infoForMetrics, i == lastTabletIndexToMark);
        } catch (WriteProcessException e) {
          insertMultiTabletsNode
              .getResults()
              .put(i, RpcUtils.getStatus(e.getErrorCode(), e.getMessage()));
        }
        if (!noFailure) {
          // for each error
          TSStatus firstStatus = null;
          for (TSStatus status : results) {
            if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
              firstStatus = status;
            }
            // return WRITE_PROCESS_REJECT directly for the consensus retry logic
            if (status.getCode() == TSStatusCode.WRITE_PROCESS_REJECT.getStatusCode()) {
              insertMultiTabletsNode.getResults().put(i, status);
              throw new BatchProcessException(
                  StorageEngineMessages.REJECTED_INSERTING_MULTI_TABLETS);
            }
          }
          insertMultiTabletsNode.getResults().put(i, firstStatus);
        }
      }
      updateTsFileProcessorMetric(insertMultiTabletsNode, infoForMetrics);
      if (!insertMultiTabletsNode.getResults().isEmpty()) {
        throw new BatchProcessException(
            StorageEngineMessages.PARTIAL_FAILED_INSERTING_MULTI_TABLETS);
      }
      logSeparatorToWAL(insertMultiTabletsNode);
    } finally {
      writeUnlock();
    }
  }

  private void updateTsFileProcessorMetric(InsertNode insertNode, long[] infoForMetrics) {
    PERFORMANCE_OVERVIEW_METRICS.recordCreateMemtableBlockCost(infoForMetrics[0]);
    PERFORMANCE_OVERVIEW_METRICS.recordScheduleMemoryBlockCost(infoForMetrics[1]);
    PERFORMANCE_OVERVIEW_METRICS.recordScheduleWalCost(infoForMetrics[2]);
    PERFORMANCE_OVERVIEW_METRICS.recordScheduleMemTableCost(infoForMetrics[3]);
    MetricService.getInstance()
        .count(
            infoForMetrics[4],
            Metric.QUANTITY.toString(),
            MetricLevel.CORE,
            Tag.NAME.toString(),
            Metric.POINTS_IN.toString(),
            Tag.DATABASE.toString(),
            databaseName,
            Tag.REGION.toString(),
            dataRegionIdString,
            Tag.TYPE.toString(),
            Metric.MEMTABLE_POINT_COUNT.toString());
    if (!insertNode.isGeneratedByRemoteConsensusLeader()) {
      MetricService.getInstance()
          .count(
              infoForMetrics[4],
              Metric.LEADER_QUANTITY.toString(),
              MetricLevel.CORE,
              Tag.NAME.toString(),
              Metric.POINTS_IN.toString(),
              Tag.DATABASE.toString(),
              databaseName,
              Tag.REGION.toString(),
              dataRegionIdString,
              Tag.TYPE.toString(),
              Metric.MEMTABLE_POINT_COUNT.toString());
    }
  }

  /**
   * @return the disk space occupied by this data region, unit is MB
   */
  public long countRegionDiskSize() {
    AtomicLong diskSize = new AtomicLong(0);
    TierManager.getInstance()
        .getAllLocalFilesFolders()
        .forEach(
            folder -> {
              folder = folder + File.separator + databaseName + File.separator + dataRegionIdString;
              countFolderDiskSize(folder, diskSize);
            });
    return diskSize.get() / 1024 / 1024;
  }

  /**
   * @param folder the folder's path
   * @param diskSize the disk space occupied by this folder, unit is MB
   */
  private void countFolderDiskSize(String folder, AtomicLong diskSize) {
    File file = FSFactoryProducer.getFSFactory().getFile(folder);
    File[] allFile = file.listFiles();
    if (allFile == null) {
      return;
    }
    for (File f : allFile) {
      if (f.isFile()) {
        diskSize.addAndGet(f.length());
      } else if (f.isDirectory()) {
        countFolderDiskSize(f.getAbsolutePath(), diskSize);
      }
    }
  }

  public void addSettleFilesToList(
      List<TsFileResource> seqResourcesToBeSettled,
      List<TsFileResource> unseqResourcesToBeSettled,
      List<String> tsFilePaths) {
    if (tsFilePaths.isEmpty()) {
      for (TsFileResource resource : tsFileManager.getTsFileList(true)) {
        if (!resource.isClosed()) {
          continue;
        }
        resource.setSettleTsFileCallBack(this::settleTsFileCallBack);
        seqResourcesToBeSettled.add(resource);
      }
      for (TsFileResource resource : tsFileManager.getTsFileList(false)) {
        if (!resource.isClosed()) {
          continue;
        }
        resource.setSettleTsFileCallBack(this::settleTsFileCallBack);
        unseqResourcesToBeSettled.add(resource);
      }
    } else {
      for (String tsFilePath : tsFilePaths) {
        File fileToBeSettled = new File(tsFilePath);
        if ("sequence"
            .equals(
                fileToBeSettled
                    .getParentFile()
                    .getParentFile()
                    .getParentFile()
                    .getParentFile()
                    .getName())) {
          for (TsFileResource resource : tsFileManager.getTsFileList(true)) {
            if (resource.getTsFile().getAbsolutePath().equals(tsFilePath)) {
              resource.setSettleTsFileCallBack(this::settleTsFileCallBack);
              seqResourcesToBeSettled.add(resource);
              break;
            }
          }
        } else {
          for (TsFileResource resource : tsFileManager.getTsFileList(false)) {
            if (resource.getTsFile().getAbsolutePath().equals(tsFilePath)) {
              unseqResourcesToBeSettled.add(resource);
              break;
            }
          }
        }
      }
    }
  }

  public void setCustomCloseFileListeners(List<CloseFileListener> customCloseFileListeners) {
    this.customCloseFileListeners = customCloseFileListeners;
  }

  public void setCustomFlushListeners(List<FlushListener> customFlushListeners) {
    this.customFlushListeners = customFlushListeners;
  }

  public void setAllowCompaction(boolean allowCompaction) {
    this.tsFileManager.setAllowCompaction(allowCompaction);
  }

  @FunctionalInterface
  public interface UpdateEndTimeCallBack {

    void call(TsFileProcessor caller, Map<IDeviceID, Long> updateMap, long systemFlushTime);
  }

  @FunctionalInterface
  public interface SettleTsFileCallBack {

    void call(TsFileResource oldTsFileResource, List<TsFileResource> newTsFileResources)
        throws WriteProcessException;
  }

  public List<Long> getTimePartitions() {
    return new ArrayList<>(partitionMaxFileVersions.keySet());
  }

  public Long getLatestTimePartition() {
    return getTimePartitions().stream().max(Long::compareTo).orElse(0L);
  }

  public String getInsertWriteLockHolder() {
    return insertWriteLockHolder;
  }

  public boolean isDeleted() {
    return deleted;
  }

  /** This method could only be used in iot consensus */
  public Optional<IWALNode> getWALNode() {
    if (!config.getDataRegionConsensusProtocolClass().equals(ConsensusFactory.IOT_CONSENSUS)) {
      return Optional.empty();
    }
    // identifier should be same with getTsFileProcessor method
    return Optional.of(
        WALManager.getInstance()
            .applyForWALNode(databaseName + FILE_NAME_SEPARATOR + dataRegionIdString));
  }

  /** Wait for this data region successfully deleted */
  public void waitForDeleted() {
    writeLock("waitForDeleted");
    try {
      if (!deleted) {
        deletedCondition.await();
      }
    } catch (InterruptedException e) {
      logger.error(StorageEngineMessages.INTERRUPTED_WAITING_DATA_REGION_DELETED);
      Thread.currentThread().interrupt();
    } finally {
      writeUnlock();
    }
  }

  /** Release all threads waiting for this data region successfully deleted */
  public void markDeleted() {
    writeLock("markDeleted");
    try {
      deleted = true;
      stopLoadTsFileManager();
      shutdownUpgradeModFileThreadPool();
      releaseDirectBufferMemory();
      MetricService.getInstance().removeMetricSet(metrics);
      deletedCondition.signalAll();
    } finally {
      writeUnlock();
    }
  }

  private void acquireDirectBufferMemory() throws DataRegionException {
    long acquireDirectBufferMemCost = getAcquireDirectBufferMemCost();
    if (!SystemInfo.getInstance().addDirectBufferMemoryCost(acquireDirectBufferMemCost)) {
      throw new DirectBufferMemoryAllocationException(
          SystemInfo.getInstance().getDirectBufferMemoryCost() + acquireDirectBufferMemCost,
          SystemInfo.getInstance().getTotalDirectBufferMemorySizeLimit());
    }
    this.directBufferMemoryCost = acquireDirectBufferMemCost;
  }

  public static long getAcquireDirectBufferMemCost() {
    long acquireDirectBufferMemCost = 0;
    if (config.getDataRegionConsensusProtocolClass().equals(ConsensusFactory.IOT_CONSENSUS)
        || config.getDataRegionConsensusProtocolClass().equals(ConsensusFactory.IOT_CONSENSUS_V2)) {
      acquireDirectBufferMemCost =
          config.getWalMode().equals(WALMode.DISABLE) ? 0 : config.getWalBufferSize();
    } else if (config
        .getDataRegionConsensusProtocolClass()
        .equals(ConsensusFactory.RATIS_CONSENSUS)) {
      acquireDirectBufferMemCost = config.getDataRatisConsensusLogAppenderBufferSizeMax();
    }
    if (config.getDataRegionConsensusProtocolClass().equals(ConsensusFactory.IOT_CONSENSUS_V2)) {
      acquireDirectBufferMemCost += PageCacheDeletionBuffer.DAL_BUFFER_SIZE;
    }
    return acquireDirectBufferMemCost;
  }

  private void releaseDirectBufferMemory() {
    SystemInfo.getInstance().decreaseDirectBufferMemoryCost(directBufferMemoryCost);
    // avoid repeated deletion
    this.directBufferMemoryCost = 0;
  }

  /*
   * The caller may hold TimePartitionManager's monitor, so a blocking lock acquisition here could
   * deadlock with an insert that holds the region write lock and is updating partition metadata.
   * Skip this degradation attempt while an insert is active. A later memory-manager pass can retry.
   */
  public boolean degradeFlushTimeMap(long timePartitionId) {
    if (!insertLock.writeLock().tryLock()) {
      pendingFlushTimeMapDegradations.add(timePartitionId);
      // The lock may have been released between tryLock() and recording the pending partition.
      // Retry here in that case, or the unlock callback could have already drained the set.
      if (!insertLock.isWriteLocked() && insertLock.getReadLockCount() == 0) {
        retryPendingFlushTimeMapDegradations();
      }
      return false;
    }
    try {
      final boolean degraded = lastFlushTimeMap.degradeLastFlushTime(timePartitionId);
      pendingFlushTimeMapDegradations.remove(timePartitionId);
      if (degraded && config.isEnableSeparateData()) {
        incrementLastFlushTimeVersion(timePartitionId);
      }
      return degraded;
    } finally {
      insertLock.writeLock().unlock();
    }
  }

  public boolean isFlushTimeMapDegraded(long timePartitionId) {
    return lastFlushTimeMap.isPartitionLastFlushTime(timePartitionId);
  }

  public ResidentSeriesCounter getResidentSeriesCounter() {
    return residentSeriesCounter;
  }

  public long getMemCost() {
    return dataRegionInfo.getMemCost();
  }

  private void renameAndHandleError(String originFileName, String newFileName) {
    try {
      File originFile = new File(originFileName);
      if (originFile.exists()) {
        Files.move(originFile.toPath(), Paths.get(newFileName));
      }
    } catch (IOException e) {
      logger.error(StorageEngineMessages.FAILED_TO_RENAME, originFileName, newFileName, e);
    }
  }

  public void compactFileTimeIndexCache() {
    tsFileManager.compactFileTimeIndexCache();
  }

  @TestOnly
  public ILastFlushTimeMap getLastFlushTimeMap() {
    return lastFlushTimeMap;
  }

  public TsFileManager getTsFileManager() {
    return tsFileManager;
  }

  /**
   * Get the delay analyzer instance for this data region
   *
   * @return DelayAnalyzer instance for tracking data arrival delays and calculating safe
   *     watermarks, or null if delay analyzer is disabled
   */
  public DelayAnalyzer getDelayAnalyzer() {
    return delayAnalyzer;
  }

  private long getTTL(InsertNode insertNode) {
    if (insertNode.getTableName() == null) {
      return DataNodeTTLCache.getInstance().getTTLForTree(insertNode.getTargetPath().getNodes());
    } else {
      return DataNodeTTLCache.getInstance().getTTLForTable(databaseName, insertNode.getTableName());
    }
  }
}
