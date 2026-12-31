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

package org.apache.iotdb.db.storageengine.dataregion.memtable;

import org.apache.iotdb.calc.exception.QueryProcessException;
import org.apache.iotdb.calc.metric.QueryExecutionMetricSet;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.exception.MetadataLeaseFencedException;
import org.apache.iotdb.commons.exception.MetadataLeaseFencedException.LeaseFencedRetryPolicy;
import org.apache.iotdb.commons.path.AlignedPath;
import org.apache.iotdb.commons.path.IFullPath;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.TsFileProcessorException;
import org.apache.iotdb.db.exception.WriteProcessException;
import org.apache.iotdb.db.exception.WriteProcessRejectException;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.listener.PipeInsertionDataNodeListener;
import org.apache.iotdb.db.queryengine.common.DeviceContext;
import org.apache.iotdb.db.queryengine.execution.fragment.QueryContext;
import org.apache.iotdb.db.queryengine.metric.QueryResourceMetricSet;
import org.apache.iotdb.db.queryengine.plan.analyze.cache.schema.DataNodeTTLCache;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.DeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowsNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalDeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalInsertTabletNode;
import org.apache.iotdb.db.schemaengine.schemaregion.utils.ResourceByPathUtils;
import org.apache.iotdb.db.service.metrics.DataNodeExceptionMetrics;
import org.apache.iotdb.db.service.metrics.WritingMetrics;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.DataRegionInfo;
import org.apache.iotdb.db.storageengine.dataregion.flush.CloseFileListener;
import org.apache.iotdb.db.storageengine.dataregion.flush.CompressionRatio;
import org.apache.iotdb.db.storageengine.dataregion.flush.FlushListener;
import org.apache.iotdb.db.storageengine.dataregion.flush.FlushManager;
import org.apache.iotdb.db.storageengine.dataregion.flush.MemTableFlushTask;
import org.apache.iotdb.db.storageengine.dataregion.flush.NotifyFlushMemTable;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.dataregion.read.filescan.IChunkHandle;
import org.apache.iotdb.db.storageengine.dataregion.read.filescan.IFileScanHandle;
import org.apache.iotdb.db.storageengine.dataregion.read.filescan.impl.DiskAlignedChunkHandleImpl;
import org.apache.iotdb.db.storageengine.dataregion.read.filescan.impl.DiskChunkHandleImpl;
import org.apache.iotdb.db.storageengine.dataregion.read.filescan.impl.UnclosedFileScanHandleImpl;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex.FileTimeIndexCacheRecorder;
import org.apache.iotdb.db.storageengine.dataregion.utils.SharedTimeDataBuffer;
import org.apache.iotdb.db.storageengine.dataregion.utils.TsFileTableSchemaRegistrationUtils;
import org.apache.iotdb.db.storageengine.dataregion.utils.tableDiskUsageIndex.TableDiskUsageIndex;
import org.apache.iotdb.db.storageengine.dataregion.wal.WALManager;
import org.apache.iotdb.db.storageengine.dataregion.wal.node.IWALNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.listener.AbstractResultListener;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.listener.WALFlushListener;
import org.apache.iotdb.db.storageengine.rescon.memory.MemTableManager;
import org.apache.iotdb.db.storageengine.rescon.memory.PrimitiveArrayManager;
import org.apache.iotdb.db.storageengine.rescon.memory.SystemInfo;
import org.apache.iotdb.db.storageengine.rescon.memory.WriteMemoryBlock;
import org.apache.iotdb.db.utils.CommonUtils;
import org.apache.iotdb.db.utils.EncryptDBUtils;
import org.apache.iotdb.db.utils.MemUtils;
import org.apache.iotdb.db.utils.ModificationUtils;
import org.apache.iotdb.db.utils.datastructure.AlignedTVList;
import org.apache.iotdb.db.utils.datastructure.TVList;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.AlignedChunkMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.writer.RestorableTsFileIOWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.function.LongSupplier;

import static org.apache.iotdb.calc.metric.QueryExecutionMetricSet.GET_QUERY_RESOURCE_FROM_MEM;
import static org.apache.iotdb.db.queryengine.metric.QueryResourceMetricSet.FLUSHING_MEMTABLE;
import static org.apache.iotdb.db.queryengine.metric.QueryResourceMetricSet.WORKING_MEMTABLE;

@SuppressWarnings("java:S1135") // ignore todos
public class TsFileProcessor {

  private static final long ALIGNED_FIELD_METADATA_BYTES =
      ChunkMetadata.calculateRamSize(AlignedPath.VECTOR_PLACEHOLDER, TSDataType.VECTOR);

  private static final int TABLE_SCHEMA_REGISTRATION_MAX_ATTEMPTS = 3;

  /**
   * Snapshot of a working memtable selected for flush.
   *
   * @param memoryCost memory accounted to this selection
   * @param shouldSubmitFlushTask whether this call newly marked the memtable for flush
   */
  public record MemTableFlushSelection(long memoryCost, boolean shouldSubmitFlushTask) {}

  /** Logger fot this class. */
  private static final Logger logger = LoggerFactory.getLogger(TsFileProcessor.class);

  /** Data Region name of this tsfile, databaseName-dataRegionId. */
  private final String dataRegionName;

  /** IoTDB config. */
  private final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();

  /** Database info for mem control. */
  private final DataRegionInfo dataRegionInfo;

  /** Tsfile processor info for mem control. */
  private TsFileProcessorInfo tsFileProcessorInfo;

  /** Sync this object in read() and asyncTryToFlush(). */
  private final ConcurrentLinkedDeque<IMemTable> flushingMemTables = new ConcurrentLinkedDeque<>();

  /** Modification to memtable mapping. */
  private final List<Pair<ModEntry, IMemTable>> modsToMemtable = new ArrayList<>();

  /** Writer for restore tsfile and flushing. */
  private RestorableTsFileIOWriter writer;

  private final Map<String, Long> registeredTableSchemaVersions = new ConcurrentHashMap<>();

  /**
   * Whether this processor writes a table-model TsFile. Such a file is marked with a single {@link
   * TsFileTableSchemaRegistrationUtils#TABLE_MODEL_PROPERTY} property at {@link #endFile()}, so the
   * closed file stays recognizable as a table-model TsFile without any per-table schema lookup on
   * the write path.
   */
  private final boolean tableModelTsFile;

  /** Tsfile resource for index this tsfile. */
  private final TsFileResource tsFileResource;

  /** Time range index to indicate this processor belongs to which time range */
  private long timeRangeId;

  /**
   * Whether the processor is in the queue of the FlushManager or being flushed by a flush thread.
   */
  private volatile boolean managedByFlushManager;

  /** A lock to mutual exclude read and read */
  private final ReadWriteLock flushQueryLock = new ReentrantReadWriteLock();

  /** Serializes memory-control marking with replacement or removal of the working memtable. */
  private final Object workMemTableLock = new Object();

  /**
   * It is set by the StorageGroupProcessor and checked by flush threads. (If shouldClose == true
   * and its flushingMemTables are all flushed, then the flush thread will close this file.)
   */
  private volatile boolean shouldClose;

  /** Whether a failed flush must leave this unsealed file available for WAL recovery. */
  private volatile boolean keepTsFileForWalRecovery;

  /** Working memtable. */
  private final AtomicReference<IMemTable> workMemTable = new AtomicReference<>();

  /** This callback is called before the workMemtable is added into the flushingMemTables. */
  private final DataRegion.UpdateEndTimeCallBack updateLatestFlushTimeCallback;

  public static final long FLUSH_POINT_COUNT_NOT_SET = -1;

  /**
   * Point count when the memtable is flushed. Used for metrics on IoTConsensusV2' receiver side.
   */
  private long memTableFlushPointCount = FLUSH_POINT_COUNT_NOT_SET;

  /** Wal node. */
  private final IWALNode walNode;

  /** Whether it's a sequence file or not. */
  private final boolean sequence;

  /** Total memtable size for mem control. */
  private long totalMemTableSize;

  private long totalValueCount;

  private long nullValueCount;

  private final AtomicBoolean isTotallyGeneratedByPipe = new AtomicBoolean(true);

  private static final String FLUSH_QUERY_WRITE_LOCKED =
      StorageEngineMessages.MESSAGE_ARG_ARG_GET_FLUSHQUERYLOCK_WRITE_LOCK_687C85BC;
  private static final String FLUSH_QUERY_WRITE_RELEASE =
      StorageEngineMessages.MESSAGE_ARG_ARG_GET_FLUSHQUERYLOCK_WRITE_LOCK_RELEASED_AA87CEE1;

  /** Close file listener. */
  private final List<CloseFileListener> closeFileListeners = new CopyOnWriteArrayList<>();

  /** Flush file listener. */
  private final List<FlushListener> flushListeners = new ArrayList<>();

  private final QueryExecutionMetricSet QUERY_EXECUTION_METRICS =
      QueryExecutionMetricSet.getInstance();
  private final QueryResourceMetricSet QUERY_RESOURCE_METRICS =
      QueryResourceMetricSet.getInstance();

  public static final int MEMTABLE_NOT_EXIST = -1;

  private int walEntryNum = 0;

  private volatile Future<?> closeFuture;

  @SuppressWarnings("squid:S107")
  public TsFileProcessor(
      String dataRegionName,
      File tsfile,
      DataRegionInfo dataRegionInfo,
      CloseFileListener closeUnsealedTsFileProcessor,
      DataRegion.UpdateEndTimeCallBack updateLatestFlushTimeCallback,
      boolean sequence)
      throws IOException {
    this.dataRegionName = dataRegionName;
    // this.sequence should be assigned at first because `this` will be passed as parameter to other
    // val later
    this.sequence = sequence;
    this.tsFileResource = new TsFileResource(tsfile, this);
    this.dataRegionInfo = dataRegionInfo;
    this.writer =
        EncryptDBUtils.createRestorableWriterForNewFile(
            tsfile, dataRegionInfo.getDataRegion().getDatabaseName());
    this.tableModelTsFile = dataRegionInfo.getDataRegion().isTableModel();
    this.updateLatestFlushTimeCallback = updateLatestFlushTimeCallback;
    this.walNode =
        WALManager.getInstance()
            .applyForWALNode(WALManager.getApplicantUniqueId(dataRegionName, sequence));
    flushListeners.add(FlushListener.DefaultMemTableFLushListener.INSTANCE);
    flushListeners.add(this.walNode);
    closeFileListeners.add(closeUnsealedTsFileProcessor);
    logger.info(StorageEngineMessages.CREATE_NEW_TSFILE_PROCESSOR, tsfile.getAbsolutePath());
  }

  @SuppressWarnings("java:S107") // ignore number of arguments
  public TsFileProcessor(
      String dataRegionName,
      DataRegionInfo dataRegionInfo,
      TsFileResource tsFileResource,
      CloseFileListener closeUnsealedTsFileProcessor,
      DataRegion.UpdateEndTimeCallBack updateLatestFlushTimeCallback,
      boolean sequence,
      RestorableTsFileIOWriter writer) {
    this.dataRegionName = dataRegionName;
    this.tsFileResource = tsFileResource;
    this.dataRegionInfo = dataRegionInfo;
    this.writer = writer;
    this.tableModelTsFile = dataRegionInfo.getDataRegion().isTableModel();
    this.updateLatestFlushTimeCallback = updateLatestFlushTimeCallback;
    this.sequence = sequence;
    this.walNode =
        WALManager.getInstance()
            .applyForWALNode(WALManager.getApplicantUniqueId(dataRegionName, sequence));
    flushListeners.add(FlushListener.DefaultMemTableFLushListener.INSTANCE);
    flushListeners.add(this.walNode);
    closeFileListeners.add(closeUnsealedTsFileProcessor);
    logger.info(StorageEngineMessages.REOPEN_TSFILE_PROCESSOR, tsFileResource.getTsFile());
  }

  private void ensureMemTable(long[] infoForMetrics) {
    if (workMemTable.get() == null) {
      long startTime = System.nanoTime();
      createNewWorkingMemTable();
      // recordCreateMemtableBlockCost
      infoForMetrics[0] += System.nanoTime() - startTime;
      WritingMetrics.getInstance()
          .recordActiveMemTableCount(dataRegionInfo.getDataRegion().getDataRegionIdString(), 1);
    }
  }

  private static void clearDataRegionReplicaSet(final InsertRowNode insertRowNode) {
    insertRowNode.setDataRegionReplicaSet(null);
  }

  private static void clearDataRegionReplicaSet(final InsertRowsNode insertRowsNode) {
    insertRowsNode.setDataRegionReplicaSet(null);
    for (final InsertRowNode insertRowNode : insertRowsNode.getInsertRowNodeList()) {
      clearDataRegionReplicaSet(insertRowNode);
    }
  }

  private static void clearDataRegionReplicaSet(final InsertTabletNode insertTabletNode) {
    insertTabletNode.setDataRegionReplicaSet(null);
  }

  /**
   * Insert data in an InsertRowNode into the workingMemtable.
   *
   * @param insertRowNode physical plan of insertion
   */
  public void insert(InsertRowNode insertRowNode, long[] infoForMetrics)
      throws WriteProcessException {

    ensureMemTable(infoForMetrics);
    workMemTable.get().checkDataType(insertRowNode);
    AlignedTVListRamCostSnapshot alignedRamCostSnapshot =
        insertRowNode.isAligned()
            ? new AlignedTVListRamCostSnapshot(workMemTable.get(), insertRowNode.getDeviceID())
            : null;

    WriteMemoryDelta memIncrements;

    long memControlStartTime = System.nanoTime();
    if (insertRowNode.isAligned()) {
      memIncrements =
          checkAlignedMemCostAndAddToTspInfoForRows(Collections.singletonList(insertRowNode));
    } else {
      memIncrements =
          checkMemCostAndAddToTspInfoForRow(
              insertRowNode.getDeviceID(),
              insertRowNode.getMeasurements(),
              insertRowNode.getDataTypes(),
              insertRowNode.getValues(),
              insertRowNode.getColumnCategories());
    }
    // recordScheduleMemoryBlockCost
    infoForMetrics[1] += System.nanoTime() - memControlStartTime;

    clearDataRegionReplicaSet(insertRowNode);
    long startTime = System.nanoTime();
    WALFlushListener walFlushListener;
    try {
      walFlushListener = walNode.log(workMemTable.get().getMemTableId(), insertRowNode);
      if (walFlushListener.waitForResult() == AbstractResultListener.Status.FAILURE) {
        throw walFlushListener.getCause();
      }
    } catch (Exception e) {
      rollbackMemoryInfo(memIncrements);
      logger.warn(StorageEngineMessages.EXCEPTION_DURING_WAL_FLUSH, e);
      if (e instanceof IoTDBRuntimeException) {
        throw new WriteProcessException(
            e.getMessage(), ((IoTDBRuntimeException) e).getErrorCode(), true);
      } else {
        throw new WriteProcessException(
            String.format(
                StorageEngineMessages.STORAGE_EXCEPTION_S_S_WRITE_WAL_FAILED_S_5A7E61FB,
                dataRegionName,
                tsFileResource.getTsFile().getAbsolutePath(),
                e.getMessage()),
            e);
      }
    } finally {
      // recordScheduleWalCost
      infoForMetrics[2] += System.nanoTime() - startTime;
    }
    walEntryNum++;

    startTime = System.nanoTime();

    PipeDataNodeAgent.runtime().assignSimpleProgressIndexIfNeeded(insertRowNode);
    if (!insertRowNode.isGeneratedByPipe()) {
      this.isTotallyGeneratedByPipe.set(false);
    }
    PipeInsertionDataNodeListener.getInstance()
        .listenToInsertNode(
            dataRegionInfo.getDataRegion().getDataRegionId(),
            dataRegionInfo.getDataRegion().getDatabaseName(),
            insertRowNode,
            tsFileResource);

    int pointInserted = 0;
    try {
      if (insertRowNode.isAligned()) {
        pointInserted = workMemTable.get().insertAlignedRow(insertRowNode);
      } else {
        pointInserted = workMemTable.get().insert(insertRowNode);
      }
    } finally {
      reconcileAlignedTVListRamCost(alignedRamCostSnapshot, memIncrements.arrayBytes);
    }

    // Update start time of this memtable
    tsFileResource.updateStartTime(insertRowNode.getDeviceID(), insertRowNode.getTime());
    // For sequence tsfile, we update the endTime only when the file is prepared to be closed.
    // For unsequence tsfile, we have to update the endTime for each insertion.
    if (!sequence) {
      tsFileResource.updateEndTime(insertRowNode.getDeviceID(), insertRowNode.getTime());
    }

    tsFileResource.updateProgressIndex(insertRowNode.getProgressIndex());
    // RecordScheduleMemTableCost
    infoForMetrics[3] += System.nanoTime() - startTime;
    // update memtable point inserted count
    infoForMetrics[4] += pointInserted;
  }

  public void insertRows(InsertRowsNode insertRowsNode, long[] infoForMetrics)
      throws WriteProcessException {

    ensureMemTable(infoForMetrics);
    workMemTable.get().checkDataType(insertRowsNode);

    WriteMemoryDelta memIncrements;
    long alignedMemTableIncrement = 0;
    Set<IDeviceID> alignedDeviceIds = new HashSet<>();
    for (InsertRowNode insertRowNode : insertRowsNode.getInsertRowNodeList()) {
      if (insertRowNode.isAligned()) {
        alignedDeviceIds.add(insertRowNode.getDeviceID());
      }
    }
    AlignedTVListRamCostSnapshot alignedRamCostSnapshot =
        alignedDeviceIds.isEmpty()
            ? null
            : new AlignedTVListRamCostSnapshot(workMemTable.get(), alignedDeviceIds);

    long memControlStartTime = System.nanoTime();
    if (insertRowsNode.isMixingAlignment()) {
      List<InsertRowNode> alignedList = new ArrayList<>();
      List<InsertRowNode> nonAlignedList = new ArrayList<>();
      for (InsertRowNode insertRowNode : insertRowsNode.getInsertRowNodeList()) {
        if (insertRowNode.isAligned()) {
          alignedList.add(insertRowNode);
        } else {
          nonAlignedList.add(insertRowNode);
        }
      }
      WriteMemoryDelta alignedMemIncrements =
          checkAlignedMemCostAndAddToTspInfoForRows(alignedList);
      alignedMemTableIncrement = alignedMemIncrements.arrayBytes;
      final WriteMemoryDelta nonAlignedMemIncrements;
      try {
        nonAlignedMemIncrements = checkMemCostAndAddToTspInfoForRows(nonAlignedList);
      } catch (final WriteProcessException e) {
        rollbackMemoryInfoIfNeeded(alignedMemIncrements);
        throw e;
      }
      memIncrements = new WriteMemoryDelta();
      memIncrements.add(alignedMemIncrements);
      memIncrements.add(nonAlignedMemIncrements);
    } else {
      if (insertRowsNode.isAligned()) {
        memIncrements =
            checkAlignedMemCostAndAddToTspInfoForRows(insertRowsNode.getInsertRowNodeList());
        alignedMemTableIncrement = memIncrements.arrayBytes;
      } else {
        memIncrements = checkMemCostAndAddToTspInfoForRows(insertRowsNode.getInsertRowNodeList());
      }
    }
    // recordScheduleMemoryBlockCost
    infoForMetrics[1] += System.nanoTime() - memControlStartTime;

    clearDataRegionReplicaSet(insertRowsNode);
    long startTime = System.nanoTime();
    WALFlushListener walFlushListener;
    try {
      walFlushListener = walNode.log(workMemTable.get().getMemTableId(), insertRowsNode);
      if (walFlushListener.waitForResult() == AbstractResultListener.Status.FAILURE) {
        throw walFlushListener.getCause();
      }
    } catch (Exception e) {
      rollbackMemoryInfo(memIncrements);
      logger.warn(StorageEngineMessages.EXCEPTION_DURING_WAL_FLUSH, e);
      if (e instanceof IoTDBRuntimeException) {
        throw new WriteProcessException(
            e.getMessage(), ((IoTDBRuntimeException) e).getErrorCode(), true);
      } else {
        throw new WriteProcessException(
            String.format(
                StorageEngineMessages.STORAGE_EXCEPTION_S_S_WRITE_WAL_FAILED_S_5A7E61FB,
                dataRegionName,
                tsFileResource.getTsFile().getAbsolutePath(),
                e.getMessage()),
            e);
      }
    } finally {
      // recordScheduleWalCost
      infoForMetrics[2] += System.nanoTime() - startTime;
    }
    walEntryNum++;

    startTime = System.nanoTime();

    PipeDataNodeAgent.runtime().assignSimpleProgressIndexIfNeeded(insertRowsNode);
    if (!insertRowsNode.isGeneratedByPipe()) {
      this.isTotallyGeneratedByPipe.set(false);
    }
    PipeInsertionDataNodeListener.getInstance()
        .listenToInsertNode(
            dataRegionInfo.getDataRegion().getDataRegionId(),
            dataRegionInfo.getDataRegion().getDatabaseName(),
            insertRowsNode,
            tsFileResource);

    int pointInserted = 0;
    try {
      for (InsertRowNode insertRowNode : insertRowsNode.getInsertRowNodeList()) {
        if (insertRowNode.isAligned()) {
          pointInserted += workMemTable.get().insertAlignedRow(insertRowNode);
        } else {
          pointInserted += workMemTable.get().insert(insertRowNode);
        }
        // update start time of this memtable
        tsFileResource.updateStartTime(insertRowNode.getDeviceID(), insertRowNode.getTime());
        // for sequence tsfile, we update the endTime only when the file is prepared to be closed.
        // for unsequence tsfile, we have to update the endTime for each insertion.
        if (!sequence) {
          tsFileResource.updateEndTime(insertRowNode.getDeviceID(), insertRowNode.getTime());
        }
      }
    } finally {
      reconcileAlignedTVListRamCost(alignedRamCostSnapshot, alignedMemTableIncrement);
    }

    tsFileResource.updateProgressIndex(insertRowsNode.getProgressIndex());
    // recordScheduleMemTableCost
    infoForMetrics[3] += System.nanoTime() - startTime;
    // update memtable point inserted count
    infoForMetrics[4] += pointInserted;
  }

  private void createNewWorkingMemTable() {
    IMemTable newWorkMemTable =
        MemTableManager.getInstance()
            .getAvailableMemTable(
                dataRegionInfo.getDataRegion().getDatabaseName(),
                dataRegionInfo.getDataRegion().getDataRegionIdString(),
                dataRegionInfo.getDataRegion().getResidentSeriesCounter());
    newWorkMemTable.setWriteMemoryManager(dataRegionInfo.getWriteMemoryManager());
    newWorkMemTable.setEncryptParameter(
        EncryptUtils.getEncryptParameter(writer.getEncryptParameter()));
    walNode.onMemTableCreated(newWorkMemTable, tsFileResource.getTsFilePath());
    workMemTable.set(newWorkMemTable);
  }

  private static List<List<Pair<IDeviceID, Integer>>> splitTabletByDevice(
      InsertTabletNode insertTabletNode, List<int[]> rangeList) {
    List<List<Pair<IDeviceID, Integer>>> deviceEndOffsetPairsList =
        new ArrayList<>(rangeList.size());
    for (int[] range : rangeList) {
      deviceEndOffsetPairsList.add(insertTabletNode.splitByDevice(range[0], range[1]));
    }
    return deviceEndOffsetPairsList;
  }

  private WriteMemoryDelta scheduleMemoryBlock(
      InsertTabletNode insertTabletNode,
      List<int[]> rangeList,
      List<List<Pair<IDeviceID, Integer>>> deviceEndOffsetPairsList,
      TSStatus[] results,
      long[] infoForMetrics)
      throws WriteProcessException {
    long memControlStartTime = System.nanoTime();
    WriteMemoryDelta totalMemIncrements = new WriteMemoryDelta();
    // A single device range is estimated once, so no later range in this Tablet can reuse the
    // simulated array and column reservations. Avoid tracking those reservations on this path.
    boolean singleDeviceRange =
        insertTabletNode.isAligned()
            && rangeList.size() == 1
            && deviceEndOffsetPairsList.get(0).size() == 1;
    AlignedMemoryReservationState alignedMemoryReservationState =
        insertTabletNode.isAligned() && !singleDeviceRange
            ? new AlignedMemoryReservationState()
            : null;
    try {
      for (int rangeIndex = 0; rangeIndex < rangeList.size(); ++rangeIndex) {
        int[] range = rangeList.get(rangeIndex);
        int start = range[0];
        int end = range[1];
        WriteMemoryDelta memIncrements =
            checkMemCost(
                insertTabletNode,
                start,
                end,
                deviceEndOffsetPairsList.get(rangeIndex),
                results,
                alignedMemoryReservationState);
        totalMemIncrements.add(memIncrements);
      }
      return totalMemIncrements;
    } catch (final WriteProcessException e) {
      rollbackMemoryInfoIfNeeded(totalMemIncrements);
      final TSStatus failureStatus = RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
      for (final int[] range : rangeList) {
        for (int i = range[0]; i < range[1]; i++) {
          results[i] = failureStatus;
        }
      }
      throw e;
    } finally {
      // recordScheduleMemoryBlockCost
      infoForMetrics[1] += System.nanoTime() - memControlStartTime;
    }
  }

  private WriteMemoryDelta checkMemCost(
      InsertTabletNode insertTabletNode,
      int start,
      int end,
      List<Pair<IDeviceID, Integer>> deviceEndOffsetPairs,
      TSStatus[] results,
      AlignedMemoryReservationState alignedMemoryReservationState)
      throws WriteProcessException {
    WriteMemoryDelta memIncrements;
    if (insertTabletNode.isAligned()) {
      memIncrements =
          checkAlignedMemCost(
              insertTabletNode,
              start,
              deviceEndOffsetPairs,
              results,
              alignedMemoryReservationState);
    } else {
      memIncrements =
          checkMemCostAndAddToTspInfoForTablet(
              insertTabletNode.getDeviceID(),
              insertTabletNode.getMeasurements(),
              insertTabletNode.getDataTypes(),
              insertTabletNode.getColumns(),
              insertTabletNode.getBitMaps(),
              insertTabletNode.getColumnCategories(),
              start,
              end);
    }
    return memIncrements;
  }

  private WriteMemoryDelta checkAlignedMemCost(
      InsertTabletNode insertTabletNode,
      int start,
      List<Pair<IDeviceID, Integer>> deviceEndPosList,
      TSStatus[] results,
      AlignedMemoryReservationState alignedMemoryReservationState)
      throws WriteProcessException {
    WriteMemoryDelta memIncrements = new WriteMemoryDelta();
    int splitStart = start;
    for (Pair<IDeviceID, Integer> iDeviceIDIntegerPair : deviceEndPosList) {
      int splitEnd = iDeviceIDIntegerPair.getRight();
      IDeviceID deviceID = iDeviceIDIntegerPair.getLeft();
      AlignedMemoryReservationState.DeviceState deviceState =
          alignedMemoryReservationState == null
              ? new AlignedMemoryReservationState.DeviceState(workMemTable.get(), deviceID, true)
              : alignedMemoryReservationState.getOrCreate(deviceID, workMemTable.get());
      if (alignedMemoryReservationState == null) {
        deviceState.disableColumnCoverageTrackingIfTabletCanBeEstimatedWithoutCoverage(
            splitEnd - splitStart, results == null && insertTabletNode.getBitMaps() == null);
      }
      final WriteMemoryDelta splitMemIncrements;
      try {
        splitMemIncrements =
            checkAlignedMemCostAndAddToTspForTablet(
                insertTabletNode, splitStart, splitEnd, results, deviceState);
      } catch (final WriteProcessException e) {
        rollbackMemoryInfoIfNeeded(memIncrements);
        throw e;
      }
      memIncrements.add(splitMemIncrements);

      splitStart = splitEnd;
    }
    return memIncrements;
  }

  /**
   * Insert batch data of insertTabletPlan into the workingMemtable. The rows to be inserted are in
   * the range [start, end). Null value in each column values will be replaced by the subsequent
   * non-null value, e.g., {1, null, 3, null, 5} will be {1, 3, 5, null, 5}
   *
   * @param insertTabletNode insert a tablet of a device
   * @param rangeList start and end index list of rows to be inserted in insertTabletPlan
   * @param results result array
   */
  public void insertTablet(
      InsertTabletNode insertTabletNode,
      List<int[]> rangeList,
      TSStatus[] results,
      boolean noFailure,
      long[] infoForMetrics)
      throws WriteProcessException {

    ensureMemTable(infoForMetrics);
    workMemTable.get().checkDataType(insertTabletNode);
    List<List<Pair<IDeviceID, Integer>>> deviceEndOffsetPairsList =
        splitTabletByDevice(insertTabletNode, rangeList);
    AlignedTVListRamCostSnapshot alignedRamCostSnapshot =
        takeAlignedTVListRamCostSnapshotFromDeviceRanges(
            workMemTable.get(), insertTabletNode, deviceEndOffsetPairsList);

    WriteMemoryDelta memIncrements =
        scheduleMemoryBlock(
            insertTabletNode, rangeList, deviceEndOffsetPairsList, results, infoForMetrics);

    clearDataRegionReplicaSet(insertTabletNode);
    long startTime = System.nanoTime();
    WALFlushListener walFlushListener;
    try {
      walFlushListener =
          walNode.log(workMemTable.get().getMemTableId(), insertTabletNode, rangeList);
      if (walFlushListener.waitForResult() == WALFlushListener.Status.FAILURE) {
        throw walFlushListener.getCause();
      }
    } catch (Exception e) {
      for (int[] rangePair : rangeList) {
        int start = rangePair[0];
        int end = rangePair[1];
        for (int i = start; i < end; i++) {
          if (e instanceof IoTDBRuntimeException) {
            results[i] =
                RpcUtils.getStatus(((IoTDBRuntimeException) e).getErrorCode(), e.getMessage());
          } else {
            results[i] = RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR, e.getMessage());
          }
        }
      }
      rollbackMemoryInfo(memIncrements);
      throw new WriteProcessException(e);
    } finally {
      // recordScheduleWalCost
      infoForMetrics[2] += System.nanoTime() - startTime;
    }
    walEntryNum++;

    startTime = System.nanoTime();

    PipeDataNodeAgent.runtime().assignSimpleProgressIndexIfNeeded(insertTabletNode);
    if (!insertTabletNode.isGeneratedByPipe()) {
      this.isTotallyGeneratedByPipe.set(false);
    }
    PipeInsertionDataNodeListener.getInstance()
        .listenToInsertNode(
            dataRegionInfo.getDataRegion().getDataRegionId(),
            dataRegionInfo.getDataRegion().getDatabaseName(),
            insertTabletNode,
            tsFileResource);

    int pointInserted = 0;
    IWritableMemChunkGroup.MemSizeWriteResult alignedWriteResult =
        insertTabletNode.isAligned() ? new IWritableMemChunkGroup.MemSizeWriteResult() : null;
    try {
      for (int rangeIndex = 0; rangeIndex < rangeList.size(); rangeIndex++) {
        final int[] rangePair = rangeList.get(rangeIndex);
        int start = rangePair[0];
        int end = rangePair[1];
        try {
          if (insertTabletNode.isAligned()) {
            pointInserted +=
                workMemTable
                    .get()
                    .insertAlignedTablet(
                        insertTabletNode,
                        start,
                        end,
                        noFailure ? null : results,
                        deviceEndOffsetPairsList.get(rangeIndex),
                        alignedWriteResult);
          } else {
            pointInserted += workMemTable.get().insertTablet(insertTabletNode, start, end);
          }
        } catch (final WriteProcessException e) {
          final TSStatus failureStatus = RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
          for (int failedRangeIndex = rangeIndex;
              failedRangeIndex < rangeList.size();
              failedRangeIndex++) {
            final int[] failedRange = rangeList.get(failedRangeIndex);
            for (int i = failedRange[0]; i < failedRange[1]; i++) {
              results[i] = failureStatus;
            }
          }
          throw e;
        }
        for (int i = start; i < end; i++) {
          if (results[i] == null
              || results[i].getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            results[i] = RpcUtils.SUCCESS_STATUS;
          }
        }

        final List<Pair<IDeviceID, Integer>> deviceEndOffsetPairs =
            deviceEndOffsetPairsList.get(rangeIndex);
        tsFileResource.updateStartTime(
            deviceEndOffsetPairs.get(0).left, insertTabletNode.getTimes()[start]);
        if (!sequence) {
          // For sequence tsfile, we update the endTime only when the file is prepared to be closed.
          // For unsequence tsfile, we have to update the endTime for each insertion.
          tsFileResource.updateEndTime(
              deviceEndOffsetPairs.get(0).left,
              insertTabletNode.getTimes()[deviceEndOffsetPairs.get(0).right - 1]);
        }
        for (int i = 1; i < deviceEndOffsetPairs.size(); i++) {
          // the end offset of i - 1 is the start offset of i
          tsFileResource.updateStartTime(
              deviceEndOffsetPairs.get(i).left,
              insertTabletNode.getTimes()[deviceEndOffsetPairs.get(i - 1).right]);
          if (!sequence) {
            tsFileResource.updateEndTime(
                deviceEndOffsetPairs.get(i).left,
                insertTabletNode.getTimes()[deviceEndOffsetPairs.get(i).right - 1]);
          }
        }
      }
    } finally {
      reconcileAlignedTVListRamCost(
          alignedRamCostSnapshot, memIncrements.arrayBytes, alignedWriteResult);
    }
    tsFileResource.updateProgressIndex(insertTabletNode.getProgressIndex());

    // recordScheduleMemTableCost
    infoForMetrics[3] += System.nanoTime() - startTime;
    // update memtable point inserted count
    infoForMetrics[4] += pointInserted;
  }

  @SuppressWarnings("squid:S3776") // High Cognitive Complexity
  private WriteMemoryDelta checkMemCostAndAddToTspInfoForRow(
      IDeviceID deviceId,
      String[] measurements,
      TSDataType[] dataTypes,
      Object[] values,
      TsTableColumnCategory[] columnCategories)
      throws WriteProcessException {
    // Fixed-size TVList structures and materialized value primitive arrays.
    long memTableIncrement = 0L;
    // Variable-length payload retained by Binary values.
    long textDataIncrement = 0L;
    // ChunkMetadata entries created for newly introduced writable fields.
    long chunkMetadataIncrement = 0L;

    for (int i = 0; dataTypes != null && i < dataTypes.length; i++) {
      // Skip failed Measurements
      if (!isWritableFieldMeasurement(measurements, dataTypes, values, columnCategories, i)) {
        continue;
      }
      IWritableMemChunk memChunk =
          workMemTable.get().getWritableMemChunk(deviceId, measurements[i]);
      if (memChunk == null) {
        // ChunkMetadataIncrement
        chunkMetadataIncrement += ChunkMetadata.calculateRamSize(measurements[i], dataTypes[i]);
        memTableIncrement += TVList.tvListArrayMemCost(dataTypes[i]);
      } else {
        // here currentChunkPointNum >= 1
        long currentChunkPointNum = memChunk.rowCount();
        if (currentChunkPointNum % PrimitiveArrayManager.ARRAY_SIZE == 0) {
          memTableIncrement += memChunk.getWorkingTVList().tvListArrayMemCost();
        }
      }
      // TEXT data mem size
      if (dataTypes[i].isBinary() && values[i] != null) {
        textDataIncrement += MemUtils.getBinarySize((Binary) values[i]);
      }
    }
    updateMemoryInfo(memTableIncrement, chunkMetadataIncrement, textDataIncrement);
    return new WriteMemoryDelta(memTableIncrement, textDataIncrement, chunkMetadataIncrement);
  }

  @SuppressWarnings("squid:S3776") // High Cognitive Complexity
  private WriteMemoryDelta checkMemCostAndAddToTspInfoForRows(List<InsertRowNode> insertRowNodeList)
      throws WriteProcessException {
    // Memory of increased PrimitiveArray and TEXT values, e.g., add a long[128], add 128*8
    long memTableIncrement = 0L;
    long textDataIncrement = 0L;
    long chunkMetadataIncrement = 0L;
    // device -> measurement -> adding TVList size
    Map<IDeviceID, Map<String, Integer>> increasingMemTableInfo = new HashMap<>();
    for (InsertRowNode insertRowNode : insertRowNodeList) {
      IDeviceID deviceId = insertRowNode.getDeviceID();
      TSDataType[] dataTypes = insertRowNode.getDataTypes();
      Object[] values = insertRowNode.getValues();
      String[] measurements = insertRowNode.getMeasurements();
      for (int i = 0; dataTypes != null && i < dataTypes.length; i++) {
        // Skip failed Measurements
        if (!isWritableFieldMeasurement(
            measurements, dataTypes, values, insertRowNode.getColumnCategories(), i)) {
          continue;
        }
        IWritableMemChunk memChunk =
            workMemTable.get().getWritableMemChunk(deviceId, measurements[i]);
        if (memChunk == null
            && (!increasingMemTableInfo.containsKey(deviceId)
                || !increasingMemTableInfo.get(deviceId).containsKey(measurements[i]))) {
          // ChunkMetadataIncrement
          chunkMetadataIncrement += ChunkMetadata.calculateRamSize(measurements[i], dataTypes[i]);
          memTableIncrement += TVList.tvListArrayMemCost(dataTypes[i]);
          increasingMemTableInfo
              .computeIfAbsent(deviceId, k -> new HashMap<>())
              .putIfAbsent(measurements[i], 1);
        } else {
          // here currentChunkPointNum >= 1
          int addingPointNum =
              increasingMemTableInfo
                  .computeIfAbsent(deviceId, k -> new HashMap<>())
                  .computeIfAbsent(measurements[i], k -> 0);
          long currentChunkPointNum = memChunk != null ? memChunk.rowCount() : 0;
          if ((currentChunkPointNum + addingPointNum) % PrimitiveArrayManager.ARRAY_SIZE == 0) {
            memTableIncrement +=
                memChunk != null
                    ? memChunk.getWorkingTVList().tvListArrayMemCost()
                    : TVList.tvListArrayMemCost(dataTypes[i]);
          }
          increasingMemTableInfo.get(deviceId).computeIfPresent(measurements[i], (k, v) -> v + 1);
        }
        // TEXT data mem size
        if (dataTypes[i].isBinary() && values[i] != null) {
          textDataIncrement += MemUtils.getBinarySize((Binary) values[i]);
        }
      }
    }
    updateMemoryInfo(memTableIncrement, chunkMetadataIncrement, textDataIncrement);
    return new WriteMemoryDelta(memTableIncrement, textDataIncrement, chunkMetadataIncrement);
  }

<<<<<<< HEAD
  @SuppressWarnings("squid:S3776") // high Cognitive Complexity
  private WriteMemoryDelta checkAlignedMemCostAndAddToTspInfoForRow(
      IDeviceID deviceId,
      String[] measurements,
      TSDataType[] dataTypes,
      Object[] values,
      TsTableColumnCategory[] columnCategories)
      throws WriteProcessException {
    // Fixed-size TVList structures and materialized value primitive arrays.
    long memTableIncrement = 0L;
    // Variable-length payload retained by Binary values.
    long textDataIncrement = 0L;
    // ChunkMetadata entries created for newly introduced writable fields.
    long chunkMetadataIncrement = 0L;

    IWritableMemChunk memChunk =
        workMemTable.getWritableMemChunk(deviceId, AlignedPath.VECTOR_PLACEHOLDER);
    if (memChunk == null) {
      TSDataType[] writableFieldDataTypes =
          getWritableFieldDataTypes(measurements, dataTypes, values, columnCategories);
      // A new aligned device creates one value ChunkMetadata entry for each writable field.
      chunkMetadataIncrement += ALIGNED_FIELD_METADATA_BYTES * writableFieldDataTypes.length;
      // The first row creates the first aligned TVList block. All writable fields have a non-null
      // value, so this includes the timestamp array, value primitive arrays, array headers, and
      // ArrayList references for that block.
      memTableIncrement += AlignedTVList.alignedTvListArrayMemCost(writableFieldDataTypes, null);
    } else {
      // For existed device of this mem table
      AlignedWritableMemChunk alignedMemChunk = (AlignedWritableMemChunk) memChunk;
      int currentPointNum = alignedMemChunk.alignedListSize();
      int targetArrayIndex = currentPointNum / PrimitiveArrayManager.ARRAY_SIZE;
      for (int i = 0; dataTypes != null && i < dataTypes.length; i++) {
        // Skip failed Measurements
        if (!isWritableFieldMeasurement(measurements, dataTypes, values, columnCategories, i)) {
          continue;
        }

        if (!isValueArrayMaterialized(alignedMemChunk, measurements[i], targetArrayIndex)) {
          if (!alignedMemChunk.containsMeasurement(measurements[i])) {
            chunkMetadataIncrement += ALIGNED_FIELD_METADATA_BYTES;
          }
          // The non-null value materializes this column's primitive array in the target block.
          // Null historical placeholders are not charged.
          memTableIncrement += AlignedTVList.valueListArrayMemCost(dataTypes[i]);
        }
      }
      if ((currentPointNum % PrimitiveArrayManager.ARRAY_SIZE) == 0) {
        // Starting a block allocates its timestamp array and optional sort-index array. Value
        // arrays and their references are charged above only for written columns.
        memTableIncrement +=
            alignedMemChunk.getWorkingTVList().alignedTvListArrayMemCostWithoutPrimitiveArrays();
      }
    }
    for (int i = 0; dataTypes != null && i < dataTypes.length; i++) {
      if (isWritableFieldMeasurement(measurements, dataTypes, values, columnCategories, i)
          && dataTypes[i].isBinary()) {
        // Binary values keep their variable-length content outside the fixed Binary[] array.
        textDataIncrement += MemUtils.getBinarySize((Binary) values[i]);
      }
    }
    updateMemoryInfo(memTableIncrement, chunkMetadataIncrement, textDataIncrement);
    return new WriteMemoryDelta(memTableIncrement, textDataIncrement, chunkMetadataIncrement);
  }

  @SuppressWarnings("squid:S3776") // high Cognitive Complexity
  private WriteMemoryDelta checkAlignedMemCostAndAddToTspInfoForRows(
      List<InsertRowNode> insertRowNodeList) throws WriteProcessException {
    // Fixed-size TVList structures and materialized value primitive arrays.
    long memTableIncrement = 0L;
    // Variable-length payload retained by Binary values.
    long textDataIncrement = 0L;
    // ChunkMetadata entries created for newly introduced writable fields.
    long chunkMetadataIncrement = 0L;
    // device -> (measurements -> datatype, adding aligned TVList size)
    Map<IDeviceID, Pair<Map<String, TSDataType>, Integer>> increasingMemTableInfo = new HashMap<>();
    Map<IDeviceID, Map<String, Set<Integer>>> materializedArraysInCurrentBatch = new HashMap<>();
    for (InsertRowNode insertRowNode : insertRowNodeList) {
      IDeviceID deviceId = insertRowNode.getDeviceID();
      TSDataType[] dataTypes = insertRowNode.getDataTypes();
      Object[] values = insertRowNode.getValues();
      String[] measurements = insertRowNode.getMeasurements();

      IWritableMemChunk memChunk =
          workMemTable.getWritableMemChunk(deviceId, AlignedPath.VECTOR_PLACEHOLDER);
      if (memChunk == null && !increasingMemTableInfo.containsKey(deviceId)) {
        TSDataType[] writableFieldDataTypes =
            getWritableFieldDataTypes(
                measurements, dataTypes, values, insertRowNode.getColumnCategories());
        Pair<Map<String, TSDataType>, Integer> addingPointNumInfo =
            increasingMemTableInfo.computeIfAbsent(deviceId, k -> new Pair<>(new HashMap<>(), 0));
        // The first row of a new aligned device creates one value ChunkMetadata entry for each
        // writable field.
        chunkMetadataIncrement += ALIGNED_FIELD_METADATA_BYTES * writableFieldDataTypes.length;
        // The first row creates the first complete aligned TVList block: timestamp array, value
        // primitive arrays for the writable fields, headers, and references.
        memTableIncrement += AlignedTVList.alignedTvListArrayMemCost(writableFieldDataTypes, null);
        for (int i = 0; dataTypes != null && i < dataTypes.length; i++) {
          // Skip failed Measurements
          if (!isWritableFieldMeasurement(
              measurements, dataTypes, values, insertRowNode.getColumnCategories(), i)) {
            continue;
          }
          addingPointNumInfo.left.put(measurements[i], dataTypes[i]);
          materializedArraysInCurrentBatch
              .computeIfAbsent(deviceId, key -> new HashMap<>())
              .computeIfAbsent(measurements[i], key -> new HashSet<>())
              .add(0);
        }
        addingPointNumInfo.setRight(1);

      } else {
        // For existed device of this mem table
        AlignedWritableMemChunk alignedMemChunk = (AlignedWritableMemChunk) memChunk;
        int currentChunkPointNum = alignedMemChunk == null ? 0 : alignedMemChunk.alignedListSize();
        Pair<Map<String, TSDataType>, Integer> addingPointNumInfo =
            increasingMemTableInfo.computeIfAbsent(deviceId, k -> new Pair<>(new HashMap<>(), 0));
        int addingPointNum = addingPointNumInfo.getRight();
        int pointNumBeforeCurrentRow = currentChunkPointNum + addingPointNum;
        int targetArrayIndex = pointNumBeforeCurrentRow / PrimitiveArrayManager.ARRAY_SIZE;
        for (int i = 0; dataTypes != null && i < dataTypes.length; i++) {
          // Skip failed Measurements
          if (!isWritableFieldMeasurement(
              measurements, dataTypes, values, insertRowNode.getColumnCategories(), i)) {
            continue;
          }

          // Extending the column of aligned mem chunk
          boolean currentMemChunkContainsMeasurement =
              alignedMemChunk != null && alignedMemChunk.containsMeasurement(measurements[i]);
          if (!currentMemChunkContainsMeasurement
              && !addingPointNumInfo.left.containsKey(measurements[i])) {
            chunkMetadataIncrement += ALIGNED_FIELD_METADATA_BYTES;
            addingPointNumInfo.left.put(measurements[i], dataTypes[i]);
          }
          Set<Integer> materializedArrayIndexes =
              materializedArraysInCurrentBatch
                  .computeIfAbsent(deviceId, key -> new HashMap<>())
                  .computeIfAbsent(measurements[i], key -> new HashSet<>());
          if (!isValueArrayMaterialized(alignedMemChunk, measurements[i], targetArrayIndex)
              && materializedArrayIndexes.add(targetArrayIndex)) {
            // Charge a value array and its reference exactly once when this batch first writes a
            // non-null value to the column in the target block.
            memTableIncrement += AlignedTVList.valueListArrayMemCost(dataTypes[i]);
          }
        }
        if ((pointNumBeforeCurrentRow % PrimitiveArrayManager.ARRAY_SIZE) == 0) {
          if (alignedMemChunk == null) {
            // A device created earlier in this batch starts another timestamp block. Value arrays
            // and their references are charged only when materialized.
            memTableIncrement +=
                AlignedTVList.alignedTvListArrayMemCostWithoutPrimitiveArrays(
                    addingPointNumInfo.left.values().toArray(new TSDataType[0]), null);
          } else {
            // An existing aligned TVList starts another timestamp block. Value arrays and their
            // references are charged only when materialized.
            memTableIncrement +=
                alignedMemChunk
                    .getWorkingTVList()
                    .alignedTvListArrayMemCostWithoutPrimitiveArrays();
          }
        }
        addingPointNumInfo.setRight(addingPointNum + 1);
=======
  private WriteMemoryDelta checkAlignedMemCostAndAddToTspInfoForRows(
      List<InsertRowNode> insertRowNodeList) throws WriteProcessException {
    WriteMemoryDelta delta = new WriteMemoryDelta();
    // A single row needs no maps for tracking later writes in the same WAL entry.
    AlignedMemoryReservationState reservations =
        insertRowNodeList.size() == 1 ? null : new AlignedMemoryReservationState();
    IMemTable memTable = workMemTable.get();
    for (InsertRowNode row : insertRowNodeList) {
      AlignedMemoryReservationState.DeviceState state =
          reservations == null
              ? new AlignedMemoryReservationState.DeviceState(memTable, row.getDeviceID(), false)
              : reservations.getOrCreate(row.getDeviceID(), memTable);
      int offset = state.workingRowCount % PrimitiveArrayManager.ARRAY_SIZE;
      if (offset == 0) {
        delta.arrayBytes += state.startBlock(state.workingRowCount);
>>>>>>> origin/master
      }
      TSDataType[] types = row.getDataTypes();
      String[] measurements = row.getMeasurements();
      Object[] values = row.getValues();
      for (int i = 0; types != null && i < types.length; i++) {
        if (!isWritableFieldMeasurement(
            measurements, types, values, row.getColumnCategories(), i)) {
          continue;
        }
        if (state.registerMeasurement(measurements[i])) {
          delta.metadataBytes +=
              ChunkMetadata.calculateRamSize(AlignedPath.VECTOR_PLACEHOLDER, TSDataType.VECTOR);
        }
        delta.arrayBytes += state.reserveColumn(measurements[i], types[i], offset, 1, true, false);
        if (types[i].isBinary()) {
          delta.binaryBytes += MemUtils.getBinarySize((Binary) values[i]);
        }
      }
      delta.arrayBytes +=
          state.advanceAndReserveSortIndices(1, row.getTime(), row.getTime(), false);
    }
    updateMemoryInfo(delta.arrayBytes, delta.metadataBytes, delta.binaryBytes);
    return delta;
  }

  private WriteMemoryDelta checkMemCostAndAddToTspInfoForTablet(
      IDeviceID deviceId,
      String[] measurements,
      TSDataType[] dataTypes,
      Object[] columns,
      BitMap[] bitMaps,
      TsTableColumnCategory[] columnCategories,
      int start,
      int end)
      throws WriteProcessException {
    if (start >= end) {
      return new WriteMemoryDelta();
    }
    WriteMemoryDelta memIncrements = new WriteMemoryDelta();

    for (int i = 0; dataTypes != null && i < dataTypes.length; i++) {
      // Skip failed Measurements
      if (!isWritableFieldMeasurement(measurements, dataTypes, columns, columnCategories, i)) {
        continue;
      }
      updateMemCost(
          dataTypes[i],
          measurements[i],
          deviceId,
          start,
          end,
          memIncrements,
          columns[i],
          bitMaps == null || i >= bitMaps.length ? null : bitMaps[i]);
    }
    long memTableIncrement = memIncrements.arrayBytes;
    long textDataIncrement = memIncrements.binaryBytes;
    long chunkMetadataIncrement = memIncrements.metadataBytes;
    updateMemoryInfo(memTableIncrement, chunkMetadataIncrement, textDataIncrement);
    return memIncrements;
  }

  private WriteMemoryDelta checkAlignedMemCostAndAddToTspForTablet(
      InsertTabletNode tablet,
      int start,
      int end,
      TSStatus[] results,
      AlignedMemoryReservationState.DeviceState deviceState)
      throws WriteProcessException {
    if (start >= end) {
      return new WriteMemoryDelta();
    }
    WriteMemoryDelta memIncrements = new WriteMemoryDelta();

    updateAlignedMemCost(tablet, start, end, memIncrements, results, deviceState);
    long memTableIncrement = memIncrements.arrayBytes;
    long textDataIncrement = memIncrements.binaryBytes;
    long chunkMetadataIncrement = memIncrements.metadataBytes;
    updateMemoryInfo(memTableIncrement, chunkMetadataIncrement, textDataIncrement);
    return memIncrements;
  }

  private void updateMemCost(
      TSDataType dataType,
      String measurement,
      IDeviceID deviceId,
      int start,
      int end,
      WriteMemoryDelta memIncrements,
      Object column,
      BitMap bitMap) {
    // memIncrements.arrayBytes: fixed-size TVList structures and materialized value primitive
    // arrays.
    // memIncrements.binaryBytes: variable-length payload retained by Binary values.
    // memIncrements.metadataBytes: ChunkMetadata entries for newly introduced writable fields.

    IWritableMemChunk memChunk = workMemTable.get().getWritableMemChunk(deviceId, measurement);
    if (memChunk == null) {
      // ChunkMetadataIncrement
      memIncrements.metadataBytes += ChunkMetadata.calculateRamSize(measurement, dataType);
      memIncrements.arrayBytes +=
          ((end - start) / PrimitiveArrayManager.ARRAY_SIZE + 1)
              * TVList.tvListArrayMemCost(dataType);
    } else {
      long currentChunkPointNum = memChunk.rowCount();
      if (currentChunkPointNum % PrimitiveArrayManager.ARRAY_SIZE == 0) {
        memIncrements.arrayBytes +=
            ((end - start) / PrimitiveArrayManager.ARRAY_SIZE + 1)
                * memChunk.getWorkingTVList().tvListArrayMemCost();
      } else {
        long acquireArray =
            (end - start - 1 + (currentChunkPointNum % PrimitiveArrayManager.ARRAY_SIZE))
                / PrimitiveArrayManager.ARRAY_SIZE;
        if (acquireArray != 0) {
          memIncrements.arrayBytes +=
              acquireArray * memChunk.getWorkingTVList().tvListArrayMemCost();
        }
      }
    }
    // TEXT data size
    if (dataType.isBinary()) {
      Binary[] binColumn = (Binary[]) column;
      memIncrements.binaryBytes +=
          MemUtils.getBinaryColumnSize(binColumn, start, end, null, bitMap);
    }
  }

  private static void updateAlignedMemCost(
      InsertTabletNode tablet,
      int start,
      int end,
      WriteMemoryDelta delta,
      TSStatus[] results,
      AlignedMemoryReservationState.DeviceState state) {
    int rows = end - start;
    int currentRows = state.workingRowCount;
    long endTime = tablet.getTimes()[end - 1];
    // Check row count and end time first so writes that cannot overwrite avoid synchronizing on the
    // TVList. A timestamp match identifies a writable suffix only while logical time order matches
    // physical row order. An unsorted list can contain its maximum time away from the suffix, so
    // treating it as an overwrite would make later ranges reserve arrays that append won't use.
    boolean mayOverwrite =
        rows <= currentRows
            && endTime == state.lastTime
            && !state.unsorted
            && (state.workingList == null
                || (state.workingList.isSorted() && state.workingList.getIndices() == null));
    long appendBytes = estimateAppendedArrayBytes(tablet, start, end, results, state);
    long overwriteBytes = 0;
    TSDataType[] types = tablet.getDataTypes();
    String[] measurements = tablet.getMeasurements();
    Object[] columns = tablet.getColumns();
    BitMap[] bitMaps = tablet.getBitMaps();
    for (int i = 0; types != null && i < types.length; i++) {
      if (!isWritableFieldMeasurement(
          measurements, types, columns, tablet.getColumnCategories(), i)) {
        continue;
      }
      String measurement = measurements[i];
      if (state.registerMeasurement(measurement)) {
        delta.metadataBytes +=
            ChunkMetadata.calculateRamSize(AlignedPath.VECTOR_PLACEHOLDER, TSDataType.VECTOR);
      }
      BitMap nulls = bitMaps == null || i >= bitMaps.length ? null : bitMaps[i];
      long arrayBytes = AlignedTVList.valueListArrayMemCost(types[i]);
      if (mayOverwrite) {
        overwriteBytes +=
            estimateSuffixArrayBytes(state, measurement, start, end, nulls, results, arrayBytes);
      }
      if (types[i].isBinary()) {
        delta.binaryBytes +=
            MemUtils.getBinaryColumnSize((Binary[]) columns[i], start, end, results, nulls);
      }
    }
    // The index reservation must survive an overwrite if a later range triggers the sort.
    long sortIndexBytes = state.advanceTablet(tablet.getTimes(), start, end, mayOverwrite);
    delta.arrayBytes += Math.max(appendBytes, overwriteBytes) + sortIndexBytes;
  }

  // Process blocks in write order. A later range in this WAL entry sees the arrays, gaps and
  // bitmaps already reserved by earlier ranges, including a block filled exactly to its end.
  private static long estimateAppendedArrayBytes(
      InsertTabletNode tablet,
      int start,
      int end,
      TSStatus[] results,
      AlignedMemoryReservationState.DeviceState state) {
    int blockSize = PrimitiveArrayManager.ARRAY_SIZE;
    TSDataType[] types = tablet.getDataTypes();
    String[] measurements = tablet.getMeasurements();
    BitMap[] bitMaps = tablet.getBitMaps();
    int rows = end - start;
    if (state.uncertainPosition) {
      // An earlier potential overwrite can change both the block offset and the working list.
      int blocks = 1 + (rows + blockSize - 2) / blockSize;
      long size = ((rows - 1) / blockSize + 1) * state.blockBaseBytes() + state.originalTailBytes();
      for (int i = 0; types != null && i < types.length; i++) {
        if (!isWritableFieldMeasurement(
            measurements, types, tablet.getColumns(), tablet.getColumnCategories(), i)) {
          continue;
        }
        BitMap nulls = bitMaps == null || i >= bitMaps.length ? null : bitMaps[i];
        if (containsNonNullValue(nulls, results, start, rows)) {
          size +=
              blocks
                  * (AlignedTVList.valueListArrayMemCost(types[i]) + AlignedTVList.bitmapRamCost());
        } else {
          // Only the first (possibly populated) block can need an all-null range's bitmap.
          size += AlignedTVList.bitmapRamCost();
        }
      }
      return size;
    }

    long size = 0;
    int target = state.workingRowCount;
    for (int input = start; input < end; ) {
      int offset = target % blockSize;
      int length = Math.min(end - input, blockSize - offset);
      if (offset == 0) {
        size += state.startBlock(target);
      }
      boolean hasFailure =
          results != null && AlignedTVList.containsFailedStatus(results, input, length);
      for (int i = 0; types != null && i < types.length; i++) {
        if (!isWritableFieldMeasurement(
            measurements, types, tablet.getColumns(), tablet.getColumnCategories(), i)) {
          continue;
        }
        BitMap nulls = bitMaps == null || i >= bitMaps.length ? null : bitMaps[i];
        boolean hasNull = hasFailure || (nulls != null && nulls.isRangeAnyMarked(input, length));
        boolean hasValue = !hasNull || containsNonNullValue(nulls, results, input, length);
        size += state.reserveColumn(measurements[i], types[i], offset, length, hasValue, hasNull);
      }
      input += length;
      target += length;
    }
    return size;
  }

  private static long estimateSuffixArrayBytes(
      AlignedMemoryReservationState.DeviceState state,
      String measurement,
      int start,
      int end,
      BitMap nulls,
      TSStatus[] results,
      long arrayBytes) {
    int blockSize = PrimitiveArrayManager.ARRAY_SIZE;
    int rows = end - start;
    AlignedTVList list = state.workingList;
    if (state.uncertainPosition
        || (list != null && (!list.isSorted() || state.workingRowCount != list.rowCount()))) {
      // A concurrent sort or pending writes can change which blocks the suffix will touch.
      // Without a sort index, the suffix occupies contiguous physical rows. Even when its start
      // offset is unknown, rows can touch at most one block plus one block per full block of rows.
      int existingBlocks = (state.workingRowCount - 1) / blockSize + 1;
      int blocks = Math.min(existingBlocks, 1 + (rows + blockSize - 2) / blockSize);
      return containsNonNullValue(nulls, results, start, rows)
          ? blocks * (arrayBytes + AlignedTVList.bitmapRamCost())
          : 0;
    }
    long size = 0;
    int target = state.workingRowCount - rows;
    for (int input = start; input < end; ) {
      int length = Math.min(end - input, blockSize - target % blockSize);
      if (containsNonNullValue(nulls, results, input, length)) {
        int block = target / blockSize;
        if (list == null || !isValueArrayMaterialized(state.existingChunk, measurement, block)) {
          // A partially populated historical block also needs a bitmap for the unwritten cells.
          size += arrayBytes + AlignedTVList.bitmapRamCost();
        } else if (input + length == end) {
          // A gap before the first overwritten cell can materialize the open-block tail.
          size += AlignedTVList.bitmapRamCost();
        }
      }
      input += length;
      target += length;
    }
    return size;
  }

  private static boolean isNewAlignedMeasurement(
      AlignedWritableMemChunk chunk, String measurement) {
    return chunk == null || !chunk.containsMeasurement(measurement);
  }

  private static boolean isValueArrayMaterialized(
      AlignedWritableMemChunk alignedMemChunk, String measurement, int arrayIndex) {
    if (isNewAlignedMeasurement(alignedMemChunk, measurement)) {
      return false;
    }
    List<Object> valueArrays =
        alignedMemChunk
            .getWorkingTVList()
            .getValues()
            .get(alignedMemChunk.getMeasurementIndex(measurement));
    return arrayIndex < valueArrays.size() && valueArrays.get(arrayIndex) != null;
  }

  private static boolean containsNonNullValue(
      BitMap bitMap, TSStatus[] results, int start, int length) {
    if (bitMap == null && results == null) {
      return true;
    }
    for (int i = start; i < start + length; i++) {
      boolean isNull = bitMap != null && bitMap.isMarked(i);
      boolean isFailed =
          results != null
              && results[i] != null
              && results[i].code != TSStatusCode.SUCCESS_STATUS.getStatusCode();
      if (!isNull && !isFailed) {
        return true;
      }
    }
    return false;
  }

  private static boolean isWritableFieldMeasurement(
      String[] measurementIds,
      TSDataType[] dataTypes,
      Object[] valuesOrColumns,
      TsTableColumnCategory[] columnCategories,
      int index) {
    return isFieldMeasurement(measurementIds, dataTypes, columnCategories, index)
        && valuesOrColumns != null
        && index < valuesOrColumns.length
        && valuesOrColumns[index] != null;
  }

  private static boolean isFieldMeasurement(
      String[] measurementIds,
      TSDataType[] dataTypes,
      TsTableColumnCategory[] columnCategories,
      int index) {
    return measurementIds != null
        && dataTypes != null
        && index >= 0
        && index < measurementIds.length
        && index < dataTypes.length
        && dataTypes[index] != null
        && measurementIds[index] != null
        && (columnCategories == null
            || index < columnCategories.length
                && columnCategories[index] == TsTableColumnCategory.FIELD);
  }

  private void reconcileAlignedTVListRamCost(
      AlignedTVListRamCostSnapshot snapshot, long estimatedMemTableIncrement) {
    reconcileAlignedTVListRamCost(snapshot, estimatedMemTableIncrement, null);
  }

  private void reconcileAlignedTVListRamCost(
      AlignedTVListRamCostSnapshot snapshot,
      long estimatedMemTableIncrement,
      IWritableMemChunkGroup.MemSizeWriteResult writeResult) {
    if (writeResult != null) {
      releaseOverwrittenTextDataMemory(
          writeResult.reclaimedPhysicalTextPayloadBytes(),
          writeResult.reclaimedMemSizeTextPayloadBytes());
    }
    if (snapshot == null) {
      return;
    }

    long totalCorrection = snapshot.reconcileAndGetMemoryCorrection(estimatedMemTableIncrement);
    long structureIncrement = snapshot.structureRamCost - snapshot.structureRamCostBeforeWrite;
    WriteMemoryBlock structureBlock = snapshot.memTable.getStructureMemoryBlock();
    if (structureIncrement > 0) {
      structureBlock.add(structureIncrement);
    } else if (structureIncrement < 0) {
      structureBlock.release(-structureIncrement);
    }
    long correction = totalCorrection - structureIncrement;
    if (correction > 0) {
      snapshot.memTable.addTVListRamCost(correction);
    } else if (correction < 0) {
      long releasedMemory = -correction;
      snapshot.memTable.releaseTVListRamCost(releasedMemory);
    }
    if (totalCorrection < 0) {
      SystemInfo.getInstance().resetDatabaseStatus(dataRegionInfo);
    }
  }

  static AlignedTVListRamCostSnapshot takeAlignedTVListRamCostSnapshot(
      IMemTable memTable, InsertTabletNode insertTabletNode, List<int[]> rangeList) {
    if (!insertTabletNode.isAligned() || rangeList.isEmpty()) {
      return null;
    }

    if (!(insertTabletNode instanceof RelationalInsertTabletNode)
        || ((RelationalInsertTabletNode) insertTabletNode).isSingleDevice()) {
      return new AlignedTVListRamCostSnapshot(
          memTable, insertTabletNode.getDeviceID(rangeList.get(0)[0]));
    }

    Set<IDeviceID> alignedDeviceIds = new HashSet<>();
    for (int[] range : rangeList) {
      for (Pair<IDeviceID, Integer> deviceEndPosition :
          insertTabletNode.splitByDevice(range[0], range[1])) {
        alignedDeviceIds.add(deviceEndPosition.getLeft());
      }
    }
    return alignedDeviceIds.isEmpty()
        ? null
        : new AlignedTVListRamCostSnapshot(memTable, alignedDeviceIds);
  }

  private static AlignedTVListRamCostSnapshot takeAlignedTVListRamCostSnapshotFromDeviceRanges(
      IMemTable memTable,
      InsertTabletNode insertTabletNode,
      List<List<Pair<IDeviceID, Integer>>> deviceEndOffsetPairsList) {
    if (!insertTabletNode.isAligned() || deviceEndOffsetPairsList.isEmpty()) {
      return null;
    }

    IDeviceID singleDeviceId = null;
    Set<IDeviceID> alignedDeviceIds = null;
    for (List<Pair<IDeviceID, Integer>> deviceEndOffsetPairs : deviceEndOffsetPairsList) {
      for (Pair<IDeviceID, Integer> deviceEndOffsetPair : deviceEndOffsetPairs) {
        IDeviceID deviceId = deviceEndOffsetPair.getLeft();
        if (singleDeviceId == null) {
          singleDeviceId = deviceId;
        } else if (!singleDeviceId.equals(deviceId)) {
          if (alignedDeviceIds == null) {
            alignedDeviceIds = new HashSet<>();
            alignedDeviceIds.add(singleDeviceId);
          }
          alignedDeviceIds.add(deviceId);
        }
      }
    }
    if (alignedDeviceIds != null) {
      return new AlignedTVListRamCostSnapshot(memTable, alignedDeviceIds);
    }
    return singleDeviceId == null
        ? null
        : new AlignedTVListRamCostSnapshot(memTable, singleDeviceId);
  }

  static final class AlignedTVListRamCostSnapshot {

    private final IMemTable memTable;
    private final IDeviceID deviceId;
    private final Set<IDeviceID> deviceIds;
    private final long ramCostBeforeWrite;
    private final long structureRamCostBeforeWrite;
    private long structureRamCost;

    AlignedTVListRamCostSnapshot(IMemTable memTable, IDeviceID deviceId) {
      this.memTable = memTable;
      this.deviceId = deviceId;
      this.deviceIds = null;
      this.ramCostBeforeWrite = getRamCostBeforeWrite(memTable, deviceId);
      this.structureRamCostBeforeWrite = structureRamCost;
    }

    AlignedTVListRamCostSnapshot(IMemTable memTable, Set<IDeviceID> deviceIds) {
      this.memTable = memTable;
      this.deviceId = null;
      this.deviceIds = deviceIds;
      this.ramCostBeforeWrite = getRamCostBeforeWrite(memTable, deviceIds);
      this.structureRamCostBeforeWrite = structureRamCost;
    }

    long getMemoryCorrection(long estimatedMemTableIncrement) {
      return getMemoryCorrection(estimatedMemTableIncrement, false);
    }

    private long getMemoryCorrection(long estimatedMemTableIncrement, boolean commitAccounted) {
      structureRamCost = 0;
      return (deviceId == null
              ? getRamCost(memTable, deviceIds, commitAccounted)
              : getRamCost(memTable, deviceId, commitAccounted))
          - ramCostBeforeWrite
          - estimatedMemTableIncrement;
    }

    long reconcileAndGetMemoryCorrection(long estimatedMemTableIncrement) {
      return getMemoryCorrection(estimatedMemTableIncrement, true);
    }

    private long getRamCostBeforeWrite(IMemTable memTable, Set<IDeviceID> deviceIds) {
      long ramCost = 0;
      for (IDeviceID currentDeviceId : deviceIds) {
        ramCost += getRamCostBeforeWrite(memTable, currentDeviceId);
      }
      return ramCost;
    }

    private long getRamCostBeforeWrite(IMemTable memTable, IDeviceID deviceId) {
      return getRamCostForDevice(memTable, deviceId, true, false);
    }

    private long getRamCost(IMemTable memTable, Set<IDeviceID> deviceIds, boolean commitAccounted) {
      long ramCost = 0;
      for (IDeviceID currentDeviceId : deviceIds) {
        ramCost += getRamCost(memTable, currentDeviceId, commitAccounted);
      }
      return ramCost;
    }

    private long getRamCost(IMemTable memTable, IDeviceID deviceId, boolean commitAccounted) {
      return getRamCostForDevice(memTable, deviceId, false, commitAccounted);
    }

    private long getRamCostForDevice(
        IMemTable memTable,
        IDeviceID deviceId,
        boolean useAccountedBaseline,
        boolean commitAccounted) {
      IWritableMemChunk memChunk =
          memTable.getWritableMemChunk(deviceId, AlignedPath.VECTOR_PLACEHOLDER);
      if (!(memChunk instanceof AlignedWritableMemChunk)) {
        return 0;
      }

      AlignedWritableMemChunk alignedMemChunk = (AlignedWritableMemChunk) memChunk;
      long ramCost =
          getListRamCost(alignedMemChunk.getWorkingTVList(), useAccountedBaseline, commitAccounted);
      for (AlignedTVList sortedTVList : alignedMemChunk.getSortedList()) {
        ramCost += getListRamCost(sortedTVList, useAccountedBaseline, commitAccounted);
      }
      return ramCost;
    }

    private long getListRamCost(
        AlignedTVList list, boolean useAccountedBaseline, boolean commitAccounted) {
      synchronized (list) {
        final long structureBytes;
        final long arrayBytes;
        if (useAccountedBaseline && list.isRamSizeAccounted()) {
          structureBytes = list.getAccountedStructureRamSize();
          arrayBytes = list.getAccountedArrayRamSize();
        } else {
          structureBytes = list.getStructureRamSize();
          arrayBytes = list.getArrayRamSize();
          if (commitAccounted) {
            list.setAccountedRamSize(arrayBytes, structureBytes);
          }
        }
        structureRamCost += structureBytes;
        return arrayBytes + structureBytes;
      }
    }
  }

  // Physical release follows TVList contents; memSize is decremented only for its still-charged
  // subset.
  private void releaseOverwrittenTextDataMemory(
      long reclaimedPhysicalTextPayloadBytes, long reclaimedMemSizeTextPayloadBytes) {
    if (reclaimedPhysicalTextPayloadBytes <= 0 && reclaimedMemSizeTextPayloadBytes <= 0) {
      return;
    }
    if (reclaimedPhysicalTextPayloadBytes > 0) {
      workMemTable.get().getBinaryMemoryBlock().release(reclaimedPhysicalTextPayloadBytes);
    }
    workMemTable.get().releaseTextDataSize(reclaimedMemSizeTextPayloadBytes);
    SystemInfo.getInstance().resetDatabaseStatus(dataRegionInfo);
  }

  private void updateMemoryInfo(
      long memTableIncrement, long chunkMetadataIncrement, long textDataIncrement)
      throws WriteProcessRejectException {
    // Reserve before reporting, but expose the new MemTable bytes to flush selection only
    // after admission, preserving the previous pre-report/post-report accounting order.
    // Most rows reuse existing arrays and metadata. Avoid reservations and atomic updates
    // for these zero increments, but still check whether the region needs to report.
    try (WriteMemoryBlock.Reservation arrays =
            memTableIncrement == 0
                ? null
                : workMemTable.get().getArrayMemoryBlock().reserve(memTableIncrement);
        WriteMemoryBlock.Reservation binary =
            textDataIncrement == 0
                ? null
                : workMemTable.get().getBinaryMemoryBlock().reserve(textDataIncrement);
        WriteMemoryBlock.Reservation metadata =
            chunkMetadataIncrement == 0
                ? null
                : tsFileProcessorInfo.getMemoryBlock().reserve(chunkMetadataIncrement)) {
      if (dataRegionInfo.needToReportToSystem()) {
        checkMemoryPressure();
      }
      if (arrays != null) {
        arrays.commit();
      }
      if (binary != null) {
        binary.commit();
      }
      if (metadata != null) {
        metadata.commit();
      }
      workMemTable.get().addTextDataSize(textDataIncrement);
    } catch (WriteProcessRejectException e) {
      // try-with-resources has already rolled back every reservation before re-reporting.
      SystemInfo.getInstance().resetDatabaseStatus(dataRegionInfo);
      throw e;
    }
  }

  private void checkMemoryPressure() throws WriteProcessRejectException {
    if (!SystemInfo.getInstance().reportDatabaseStatus(dataRegionInfo, this)) {
      long startTime = System.currentTimeMillis();
      while (SystemInfo.getInstance().isRejected()) {
        if (workMemTable.get().shouldFlush()) {
          break;
        }
        // The asynchronous submitter needs the region write lock held by this insertion.
        // Submit other already-selected MemTables here so they can release memory while we wait.
        submitOtherSelectedMemTablesToFlush();
        try {
          TimeUnit.MILLISECONDS.sleep(config.getCheckPeriodWhenInsertBlocked());
          if (System.currentTimeMillis() - startTime
              > config.getMaxWaitingTimeWhenInsertBlocked()) {
            throw new WriteProcessRejectException(
                String.format(
                    StorageEngineMessages.STORAGE_EXCEPTION_SYSTEM_REJECTED_OVER_SMS_94CEF932,
                    (System.currentTimeMillis() - startTime)));
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    }
  }

  private void submitOtherSelectedMemTablesToFlush() {
    for (TsFileProcessor processor : dataRegionInfo.getAllReportedTsp()) {
      // This processor still owns the pending write and its memory reservations.
      if (processor == this) {
        continue;
      }
      IMemTable memTable = processor.getWorkMemTable();
      if (memTable != null && memTable.shouldFlush()) {
        processor.submitAFlushTask();
      }
    }
  }

  private void rollbackMemoryInfo(WriteMemoryDelta delta) {
    workMemTable.get().getArrayMemoryBlock().release(delta.arrayBytes);
    workMemTable.get().getBinaryMemoryBlock().release(delta.binaryBytes);
    tsFileProcessorInfo.releaseTSPMemCost(delta.metadataBytes);
    workMemTable.get().releaseTextDataSize(delta.binaryBytes);
    SystemInfo.getInstance().resetDatabaseStatus(dataRegionInfo);
  }

  private void rollbackMemoryInfoIfNeeded(final WriteMemoryDelta delta) {
    if (delta.arrayBytes != 0 || delta.binaryBytes != 0 || delta.metadataBytes != 0) {
      rollbackMemoryInfo(delta);
    }
  }

  /** Tracks pending memory reservations across aligned rows or ranges of one Tablet. */
  private static final class AlignedMemoryReservationState {
    private IDeviceID singleDeviceId;
    private DeviceState singleDeviceState;
    private Map<IDeviceID, DeviceState> devices;

    private DeviceState getOrCreate(IDeviceID deviceId, IMemTable memTable) {
      if (devices != null) {
        return devices.computeIfAbsent(deviceId, key -> new DeviceState(memTable, key, true));
      }
      // Most aligned Tablets target one device, so keep that common path free of a map allocation.
      if (singleDeviceState == null) {
        singleDeviceId = deviceId;
        singleDeviceState = new DeviceState(memTable, deviceId, true);
        return singleDeviceState;
      }
      if (singleDeviceId.equals(deviceId)) {
        return singleDeviceState;
      }
      devices = new HashMap<>();
      devices.put(singleDeviceId, singleDeviceState);
      return devices.computeIfAbsent(deviceId, key -> new DeviceState(memTable, key, true));
    }

    private static final class DeviceState {
      private final AlignedWritableMemChunk existingChunk;
      // Most writes reuse existing columns, so allocate this set only when a new name appears.
      private Set<String> newMeasurements;
      // Measurement -> covered prefix in the simulated open block. ARRAY_SIZE also means
      // a bitmap is already available, so no later gap in this block can allocate another one.
      private Map<String, Integer> columnCoverage;
      private final int sortThreshold;
      private final boolean trackWrites;
      private boolean trackColumnCoverage;
      private AlignedTVList workingList;
      private int workingRowCount;
      private long lastTime;
      private boolean unsorted;
      private boolean sortIndicesReserved;
      private boolean uncertainPosition;
      private boolean originalBlockOpen;

      private DeviceState(IMemTable memTable, IDeviceID deviceId, boolean trackWrites) {
        this.trackWrites = trackWrites;
        trackColumnCoverage = trackWrites;
        IWritableMemChunk memChunk =
            memTable.getWritableMemChunk(deviceId, AlignedPath.VECTOR_PLACEHOLDER);
        existingChunk = memChunk instanceof AlignedWritableMemChunk aligned ? aligned : null;
        if (existingChunk == null) {
          sortThreshold = IoTDBDescriptor.getInstance().getConfig().getTvListSortThreshold();
          return;
        }
        sortThreshold = existingChunk.getTvListSortThreshold();
        workingList = existingChunk.getWorkingTVList();
        workingRowCount = workingList.rowCount();
        lastTime = workingList.getMaxTime();
        originalBlockOpen = workingRowCount > 0;
        if (sortThreshold > 0 && originalBlockOpen) {
          synchronized (workingList) {
            unsorted = !workingList.isSorted();
            if (!unsorted) {
              // A deleted tail still participates in the writer's ordering check.
              lastTime = workingList.getTime(workingRowCount - 1);
            }
          }
        }
      }

      private void disableColumnCoverageTrackingIfTabletCanBeEstimatedWithoutCoverage(
          int rows, boolean denseTablet) {
        int blockSize = PrimitiveArrayManager.ARRAY_SIZE;
        int offset = workingRowCount % blockSize;
        if (rows <= blockSize - offset || (denseTablet && offset == 0)) {
          // A single range visits each column once per block. If dense rows start at a block
          // boundary, all blocks before the final one are full, so no later block needs the
          // coverage marks. A sparse cross-boundary range can leave a partial block whose tail
          // bitmap must be charged once, so it retains coverage tracking.
          trackColumnCoverage = false;
        }
      }

      private boolean registerMeasurement(String measurement) {
        if (!isNewAlignedMeasurement(existingChunk, measurement)) {
          return false;
        }
        if (!trackWrites) {
          return true;
        }
        if (newMeasurements == null) {
          newMeasurements = new HashSet<>();
        }
        return newMeasurements.add(measurement);
      }

      private long blockBaseBytes() {
        return workingList == null
            ? AlignedTVList.NEW_BLOCK_BASE_BYTES
            : workingList.alignedTvListArrayMemCostWithoutPrimitiveArrays();
      }

      private int originalCoverage(String measurement) {
        if (!originalBlockOpen || !existingChunk.containsMeasurement(measurement)) {
          return 0;
        }
        return workingList.getOpenBlockColumnCoverage(
            existingChunk.getMeasurementIndex(measurement));
      }

      private long reserveColumn(
          String measurement,
          TSDataType type,
          int offset,
          int length,
          boolean hasValue,
          boolean hasNull) {
        Integer pending = columnCoverage == null ? null : columnCoverage.get(measurement);
        int covered = pending == null ? originalCoverage(measurement) : pending;
        if (covered == 0 && !hasValue) {
          // Until the first non-null value, an absent array represents the entire null block.
          return 0;
        }
        int blockSize = PrimitiveArrayManager.ARRAY_SIZE;
        if (covered == blockSize) {
          return 0;
        }
        long bytes = covered == 0 ? AlignedTVList.valueListArrayMemCost(type) : 0;
        boolean needsBitmap = covered < offset || hasNull;
        if (trackColumnCoverage && (needsBitmap || covered != offset + length)) {
          if (columnCoverage == null) {
            columnCoverage = new HashMap<>();
          }
          columnCoverage.put(measurement, needsBitmap ? blockSize : offset + length);
        }
        return needsBitmap ? bytes + AlignedTVList.bitmapRamCost() : bytes;
      }

      private long originalTailBytes() {
        if (workingList == null || workingList.rowCount() == 0) {
          return 0;
        }
        long bytes = 0;
        for (String measurement : existingChunk.getAllMeasurements()) {
          if (!uncertainPosition
              && columnCoverage != null
              && columnCoverage.containsKey(measurement)) {
            continue;
          }
          int covered =
              workingList.getOpenBlockColumnCoverage(
                  existingChunk.getMeasurementIndex(measurement));
          if (covered > 0 && covered < PrimitiveArrayManager.ARRAY_SIZE) {
            bytes += AlignedTVList.bitmapRamCost();
          }
        }
        return bytes;
      }

      // Closing a block turns every remaining implicit tail into an explicit null bitmap.
      private long startBlock(int target) {
        long bytes = blockBaseBytes();
        if (target != 0) {
          if (originalBlockOpen) {
            bytes += originalTailBytes();
          }
          if (columnCoverage != null) {
            for (int covered : columnCoverage.values()) {
              if (covered < PrimitiveArrayManager.ARRAY_SIZE) {
                bytes += AlignedTVList.bitmapRamCost();
              }
            }
            columnCoverage.clear();
          }
        }
        originalBlockOpen = false;
        return bytes;
      }

      private long advanceTablet(long[] times, int start, int end, boolean mayOverwrite) {
        // A later range in this WAL entry may trigger sorting even when this one does not.
        if (sortThreshold > 0 && !unsorted) {
          for (int i = start + 1; i < end; i++) {
            if (times[i] < times[i - 1]) {
              unsorted = true;
              break;
            }
          }
        }
        return advanceAndReserveSortIndices(
            end - start, times[start], times[end - 1], mayOverwrite);
      }

      private long advanceAndReserveSortIndices(
          int rows, long firstTime, long endTime, boolean mayOverwrite) {
        int previousRows = workingRowCount;
        unsorted |= previousRows > 0 && firstTime < lastTime;
        lastTime = endTime;
        workingRowCount += rows;
        uncertainPosition |= mayOverwrite;
        if (sortThreshold <= 0 || workingRowCount < sortThreshold) {
          return 0;
        }

        // The first sort allocates an int[] for every block, including a partial last block.
        // Existing indices are already included in blockBaseBytes() for each new block.
        long bytes = 0;
        if (unsorted && (workingList == null || workingList.getIndices() == null)) {
          // An overwrite can postpone handover. Charge the existing blocks once. Each later
          // range can allocate at most ceil(rows / blockSize) additional index arrays.
          int precedingRows = sortIndicesReserved ? 0 : Math.min(previousRows, sortThreshold - 1);
          int blockSize = PrimitiveArrayManager.ARRAY_SIZE;
          long blocks = ((long) precedingRows + rows - 1) / blockSize + 1;
          bytes = blocks * blockSize * Integer.BYTES;
          sortIndicesReserved = uncertainPosition;
        }
        if (!uncertainPosition) {
          workingRowCount = 0;
          workingList = null;
          unsorted = false;
          originalBlockOpen = false;
          if (columnCoverage != null) {
            columnCoverage.clear();
          }
        }
        return bytes;
      }
    }
  }

  /** Named estimates shared by row, mixed-row and split-tablet admission/rollback paths. */
  private static final class WriteMemoryDelta {
    private long arrayBytes;
    private long binaryBytes;
    private long metadataBytes;

    private WriteMemoryDelta() {}

    private WriteMemoryDelta(long arrayBytes, long binaryBytes, long metadataBytes) {
      this.arrayBytes = arrayBytes;
      this.binaryBytes = binaryBytes;
      this.metadataBytes = metadataBytes;
    }

    private void add(WriteMemoryDelta delta) {
      arrayBytes += delta.arrayBytes;
      binaryBytes += delta.binaryBytes;
      metadataBytes += delta.metadataBytes;
    }
  }

  /** Whether the data region of this processor belongs to a table model database. */
  private boolean isTableModel() {
    return dataRegionInfo.getDataRegion().isTableModel();
  }

  /**
   * Delete data which belongs to the timeseries `deviceId.measurementId` and the timestamp of which
   * <= 'timestamp' in the deletion. <br>
   *
   * <p>Delete data in both working MemTable and flushing MemTables.
   *
   * @return true if data in MemTable is successfully deleted, false otherwise
   */
  @SuppressWarnings("BooleanMethodIsAlwaysInverted")
  public boolean deleteDataInMemory(ModEntry deletion) {
    flushQueryLock.writeLock().lock();
    logFlushQueryWriteLocked();
    try {
      boolean deleted = false;
      if (workMemTable.get() != null) {
        long pointDeleted = workMemTable.get().delete(deletion, !isTableModel());
        logger.info(
            StorageEngineMessages
                .STORAGE_LOG_DELETION_DELETION_WITH_IN_WORKMEMTABLE_POINTS_DELETED_00EA995A,
            deletion,
            pointDeleted);
        deleted = true;
      }
      // Flushing memTables are immutable, only record this deletion in these memTables for read
      if (!flushingMemTables.isEmpty()) {
        logger.info(StorageEngineMessages.DELETION_IN_FLUSHING_MEMTABLE, deletion);
        modsToMemtable.add(new Pair<>(deletion, flushingMemTables.getLast()));
        deleted = true;
      }
      return deleted;
    } finally {
      flushQueryLock.writeLock().unlock();
      logFlushQueryWriteUnlocked();
    }
  }

  // A processor may exist before its first memtable is created if table registration fails.
  public WALFlushListener logDeleteDataNodeInWAL(DeleteDataNode deleteDataNode) {
    walEntryNum++;
    return walNode.log(
        workMemTable.get() == null ? MEMTABLE_NOT_EXIST : workMemTable.get().getMemTableId(),
        deleteDataNode);
  }

  public WALFlushListener logDeleteDataNodeInWAL(RelationalDeleteDataNode deleteDataNode) {
    walEntryNum++;
    return walNode.log(
        workMemTable.get() == null ? MEMTABLE_NOT_EXIST : workMemTable.get().getMemTableId(),
        deleteDataNode);
  }

  public TsFileResource getTsFileResource() {
    return tsFileResource;
  }

  public boolean shouldFlush() {
    if (workMemTable.get() == null) {
      return false;
    }
    if (workMemTable.get().shouldFlush()) {
      WritingMetrics.getInstance().recordMemControlFlushMemTableCount(1);
      return true;
    }
    return false;
  }

  @TestOnly
  public void syncClose() throws ExecutionException {
    logger.info(
        StorageEngineMessages.STORAGE_LOG_SYNC_CLOSE_FILE_WILL_FIRSTLY_ASYNC_CLOSE_IT_34588A7D,
        tsFileResource.getTsFile().getAbsolutePath());

    try {
      if (closeFuture != null) {
        closeFuture.get();
        return;
      }

      asyncClose().get();
      logger.info(StorageEngineMessages.START_WAIT_UNTIL_FILE_CLOSED, tsFileResource);
      // if this TsFileProcessor is closing, asyncClose().get() of this thread will return quickly,
      // but the TsFileProcessor may be not closed. Therefore, we need to check whether the writer
      // is null.
      while (writer != null) {
        TimeUnit.MILLISECONDS.sleep(10);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    logger.info(
        StorageEngineMessages.FILE_CLOSED_SYNCHRONOUSLY,
        tsFileResource.getTsFile().getAbsolutePath());
  }

  /** async close one tsfile, register and close it by another thread */
  public Future<?> asyncClose() {
    return asyncClose(false);
  }

  /**
   * Tries to close this TsFile after the flush manager releases this processor.
   *
   * <p>If the flush manager is still managing this processor, the caller must wait for it to be
   * released and retry until {@link #alreadyMarkedClosing()} becomes {@code true}. This avoids
   * adding a close signal while the flush task is about to leave the flush manager.
   */
  public Future<?> asyncCloseForFullFlush() {
    return asyncClose(true);
  }

  private Future<?> asyncClose(final boolean ignorePreviousFlushFuture) {
    flushQueryLock.writeLock().lock();
    logFlushQueryWriteLocked();
    try {
      if (shouldClose
          || managedByFlushManager
          || (!ignorePreviousFlushFuture && closeFuture != null)) {
        return closeFuture;
      }

      if (logger.isDebugEnabled()) {
        if (workMemTable.get() != null) {
          logger.debug(
              StorageEngineMessages
                  .STORAGE_LOG_FLUSH_A_WORKING_MEMTABLE_IN_ASYNC_CLOSE_TSFILE_MEMTABLE_00158706,
              dataRegionName,
              tsFileResource.getTsFile().getAbsolutePath(),
              workMemTable.get().memSize(),
              tsFileResource.getTsFileSize(),
              workMemTable.get().getMinPlanIndex(),
              workMemTable.get().getMaxPlanIndex(),
              tsFileResource.getMaxProgressIndex());
        } else {
          logger.debug(
              StorageEngineMessages
                  .STORAGE_LOG_FLUSH_A_NOTIFYFLUSHMEMTABLE_IN_ASYNC_CLOSE_TSFILE_TSFILE_48D1E75A,
              dataRegionName,
              tsFileResource.getTsFile().getAbsolutePath(),
              tsFileResource.getTsFileSize());
        }
      }
      // when a flush thread serves this TsFileProcessor (because the processor is submitted by
      // registerTsFileProcessor()), the thread will seal the corresponding TsFile and
      // execute other cleanup works if "shouldClose == true and flushingMemTables is empty".

      // To ensure there must be a flush thread serving this processor after the field `shouldClose`
      // is set true, we need to generate a NotifyFlushMemTable as a signal task and submit it to
      // the FlushManager.

      // we have to add the memtable into flushingList first and then set the shouldClose tag.
      // see https://issues.apache.org/jira/browse/IOTDB-510
      IMemTable tmpMemTable =
          workMemTable.get() == null ? new NotifyFlushMemTable() : workMemTable.get();
      tsFileResource.setGeneratedByPipe(isTotallyGeneratedByPipe.get());

      try {
        // When invoke closing TsFile after insert data to memTable, we shouldn't flush until invoke
        // flushing memTable in System module.
        Future<?> future = addAMemtableIntoFlushingList(tmpMemTable);
        closeFuture = future;
        shouldClose = true;
        return future;
      } catch (Exception e) {
        logger.error(
            StorageEngineMessages.STORAGE_LOG_ASYNC_CLOSE_FAILED_BECAUSE_C5B63B78,
            dataRegionName,
            tsFileResource.getTsFile().getName(),
            e);
        return CompletableFuture.failedFuture(e);
      }
    } finally {
      flushQueryLock.writeLock().unlock();
      logFlushQueryWriteUnlocked();
    }
  }

  /**
   * This method calls updateLatestFlushTimeCallback and move the given memtable into the flushing
   * queue, set the current working memtable as null and then register the tsfileProcessor into the
   * flushManager again.
   */
  private Future<?> addAMemtableIntoFlushingList(IMemTable tobeFlushed) throws IOException {
    final Map<IDeviceID, Long> lastTimeForEachDevice = tobeFlushed.getMaxTime(!isTableModel());

    // If some devices have been removed in MemTable, the number of device in MemTable and
    // tsFileResource will not be the same. And the endTime of these devices in resource will be
    // Long.minValue.
    // In the case, we need to delete the removed devices in tsFileResource.
    if (lastTimeForEachDevice.size() != tsFileResource.getDevices().size()) {
      tsFileResource.deleteRemovedDeviceAndUpdateEndTime(lastTimeForEachDevice);
    } else {
      if (sequence) {
        tsFileResource.updateEndTime(lastTimeForEachDevice);
      }
    }

    for (FlushListener flushListener : flushListeners) {
      flushListener.onMemTableFlushStarted(tobeFlushed);
    }

    long lastWorkMemtableFlushTime = System.currentTimeMillis();
    updateLatestFlushTimeCallback.call(this, lastTimeForEachDevice, lastWorkMemtableFlushTime);

    final long workMemTableCreatedTime = getWorkMemTableCreatedTime();
    SystemInfo.getInstance().addFlushingMemTableCost(this, tobeFlushed);
    flushingMemTables.addLast(tobeFlushed);
    if (logger.isDebugEnabled()) {
      logger.debug(
          StorageEngineMessages
              .STORAGE_LOG_MEMTABLE_SIGNAL_IS_ADDED_INTO_THE_FLUSHING_MEMTABLE_QUEUE_5D9DA8DB,
          dataRegionName,
          tsFileResource.getTsFile().getName(),
          tobeFlushed.isSignalMemTable(),
          flushingMemTables.size());
    }

    if (!(tobeFlushed.isSignalMemTable() || tobeFlushed.isEmpty())) {
      totalMemTableSize += tobeFlushed.memSize();
      totalValueCount += tobeFlushed.getTotalValueCount();
      nullValueCount += tobeFlushed.getNullValueCount();
    }
    WritingMetrics.getInstance()
        .recordMemTableLiveDuration(System.currentTimeMillis() - workMemTableCreatedTime);
    WritingMetrics.getInstance()
        .recordActiveMemTableCount(dataRegionInfo.getDataRegion().getDataRegionIdString(), -1);
    WritingMetrics.getInstance().recordWALEntryNumForOneTsFile(walEntryNum);
    return FlushManager.getInstance().registerTsFileProcessor(this);
  }

  /** Put back the memtable to MemTablePool and make metadata in writer visible */
  private void releaseFlushedMemTable(IMemTable memTable) {
    flushQueryLock.writeLock().lock();
    logFlushQueryWriteLocked();
    try {
      writer.makeMetadataVisible();
      if (!flushingMemTables.remove(memTable)) {
        logger.warn(
            StorageEngineMessages
                .STORAGE_LOG_PUT_THE_MEMTABLE_SIGNAL_OUT_OF_FLUSHINGMEMTABLES_BUT_IT_D78AF257,
            dataRegionName,
            tsFileResource.getTsFile().getName(),
            memTable.isSignalMemTable());
      } else if (logger.isDebugEnabled()) {
        logger.debug(
            StorageEngineMessages
                .STORAGE_LOG_MEMTABLE_SIGNAL_IS_REMOVED_FROM_THE_QUEUE_LEFT_DFDB97D2,
            dataRegionName,
            tsFileResource.getTsFile().getName(),
            memTable.isSignalMemTable(),
            flushingMemTables.size());
      }
      long releasedMemTableCost = memTable.getTVListsRamCost();
      memTable.release();
      MemTableManager.getInstance().decreaseMemtableNumber();
      if (logger.isDebugEnabled()) {
        logger.debug(
            StorageEngineMessages
                .STORAGE_LOG_MEM_CONTROL_FLUSH_FINISHED_TRY_TO_RESET_SYSTEM_MEM_COST_3CD8399C,
            dataRegionName,
            tsFileResource.getTsFile().getName(),
            flushingMemTables.size());
      }
      // Report to System
      SystemInfo.getInstance().resetDatabaseStatus(dataRegionInfo);
      SystemInfo.getInstance().resetFlushingMemTableCost(releasedMemTableCost);
      if (logger.isDebugEnabled()) {
        logger.debug(
            StorageEngineMessages
                .STORAGE_LOG_FLUSH_FINISHED_REMOVE_A_MEMTABLE_FROM_FLUSHING_LIST_FLUSHING_08A00750,
            dataRegionName,
            tsFileResource.getTsFile().getName(),
            flushingMemTables.size());
      }
    } catch (Exception e) {
      logger.error(
          StorageEngineMessages.DATAREGION_TSFILE_ERROR,
          dataRegionName,
          tsFileResource.getTsFile().getName(),
          e);
    } finally {
      flushQueryLock.writeLock().unlock();
      logFlushQueryWriteUnlocked();
    }
  }

  /** This method will synchronize the memTable and release its flushing resources */
  private void syncReleaseFlushedMemTable(IMemTable memTable) {
    synchronized (flushingMemTables) {
      releaseFlushedMemTable(memTable);
      flushingMemTables.notifyAll();
      if (logger.isDebugEnabled()) {
        logger.debug(
            StorageEngineMessages
                .STORAGE_LOG_RELEASED_A_MEMTABLE_SIGNAL_FLUSHINGMEMTABLES_SIZE_6D22169F,
            dataRegionName,
            tsFileResource.getTsFile().getName(),
            memTable.isSignalMemTable(),
            flushingMemTables.size());
      }
    }
  }

  /**
   * Take the first MemTable from the flushingMemTables and flush it. Called by a flush thread of
   * the flush manager pool
   */
  @SuppressWarnings({"squid:S3776", "squid:S2142"}) // Suppress high Cognitive Complexity warning
  public void flushOneMemTable() {
    IMemTable memTableToFlush = flushingMemTables.getFirst();

    // Signal memtable only may appear when calling asyncClose()
    if (!memTableToFlush.isSignalMemTable()) {
      if (memTableToFlush.isEmpty()) {
        logger.info(
            StorageEngineMessages.STORAGE_LOG_THIS_NORMAL_MEMTABLE_IS_EMPTY_SKIP_FLUSH_6C195557,
            dataRegionName,
            tsFileResource.getTsFile().getName());
      } else {
        try {
          writer.mark();
          MemTableFlushTask flushTask =
              new MemTableFlushTask(
                  memTableToFlush,
                  writer,
                  dataRegionName,
                  dataRegionInfo.getDataRegion().getDataRegionIdString(),
                  isTableModel());
          flushTask.syncFlushMemTable();
          // Keep the WAL checkpoint active until the flushed TsFile data is durable.
          writer.getTsFileOutput().force();
          memTableFlushPointCount = memTableToFlush.getTotalPointsNum();
        } catch (Throwable e) {
          if (writer == null) {
            logger.info(
                StorageEngineMessages
                    .STORAGE_LOG_IS_CLOSED_DURING_FLUSH_ABANDON_FLUSH_TASK_DD47632F,
                dataRegionName,
                tsFileResource.getTsFile().getAbsolutePath());
            synchronized (flushingMemTables) {
              flushingMemTables.notifyAll();
            }
          } else {
            // Any failed flush may have partially written the TsFile. Preserve its path so WAL
            // recovery can replay the active checkpoint after the corrupted tail is truncated.
            keepTsFileForWalRecovery = true;
            logger.error(
                StorageEngineMessages
                    .STORAGE_LOG_MEET_ERROR_WHEN_FLUSHING_A_MEMTABLE_CHANGE_SYSTEM_MODE_TO_0C6D5025,
                dataRegionName,
                tsFileResource.getTsFile().getAbsolutePath(),
                e);
            DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e);
            CommonDescriptor.getInstance().getConfig().handleUnrecoverableError(e);
            try {
              logger.error(
                  StorageEngineMessages
                      .STORAGE_LOG_IOTASK_MEETS_ERROR_TRUNCATE_THE_CORRUPTED_DATA_E9041D54,
                  dataRegionName,
                  tsFileResource.getTsFile().getAbsolutePath(),
                  e);
              writer.reset();
            } catch (IOException e1) {
              logger.error(
                  StorageEngineMessages.STORAGE_LOG_TRUNCATE_CORRUPTED_DATA_MEETS_ERROR_3757A85E,
                  dataRegionName,
                  tsFileResource.getTsFile().getAbsolutePath(),
                  e1);
              DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e1);
            }
            // Release resource
            try {
              syncReleaseFlushedMemTable(memTableToFlush);
              // Make sure no read will search this file
              tsFileResource.setTimeIndex(config.getTimeIndexLevel().getTimeIndex());
              // This callback method will register this empty tsfile into TsFileManager
              for (CloseFileListener closeFileListener : closeFileListeners) {
                closeFileListener.onClosed(this);
              }
              // Close writer
              writer.close();
              writer = null;
              synchronized (flushingMemTables) {
                flushingMemTables.notifyAll();
              }
            } catch (Exception e1) {
              logger.error(
                  StorageEngineMessages.STORAGE_LOG_RELEASE_RESOURCE_MEETS_ERROR_B62CBC3A,
                  dataRegionName,
                  tsFileResource.getTsFile().getAbsolutePath(),
                  e1);
            }
            return;
          }
        }
      }
    }

    // Keep deletion registration atomic with writing modifications and releasing the memtable.
    // Acquire the deque monitor first, matching syncReleaseFlushedMemTable's lock order.
    synchronized (flushingMemTables) {
      flushQueryLock.writeLock().lock();
      try {
        try {
          Iterator<Pair<ModEntry, IMemTable>> iterator = modsToMemtable.iterator();
          while (iterator.hasNext()) {
            Pair<ModEntry, IMemTable> entry = iterator.next();
            if (entry.right.equals(memTableToFlush)) {
              this.tsFileResource.getModFileForWrite().write(entry.left);
              tsFileResource.getModFileForWrite().close();
              iterator.remove();
              logger.info(StorageEngineMessages.DELETION_WRITTEN_WHEN_FLUSH, entry.left);
            }
          }
        } catch (IOException e) {
          logger.error(
              StorageEngineMessages
                  .STORAGE_LOG_MEET_ERROR_WHEN_WRITING_INTO_MODIFICATIONFILE_FILE_OF_63B5E24A,
              tsFileResource.getTsFile().getAbsolutePath(),
              e);
          DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e);
        }

        if (logger.isDebugEnabled()) {
          logger.debug(
              StorageEngineMessages.STORAGE_LOG_TRY_GET_LOCK_TO_RELEASE_A_MEMTABLE_SIGNAL_B9098E21,
              dataRegionName,
              tsFileResource.getTsFile().getAbsolutePath(),
              memTableToFlush.isSignalMemTable());
        }

        // For sync flush
        syncReleaseFlushedMemTable(memTableToFlush);
      } finally {
        flushQueryLock.writeLock().unlock();
      }
    }
    // Call flushed listener after memtable is released safely
    for (FlushListener flushListener : flushListeners) {
      flushListener.onMemTableFlushed(memTableToFlush);
    }
    // Retry to avoid unnecessary read-only mode
    int retryCnt = 0;
    while (shouldClose && flushingMemTables.isEmpty() && writer != null) {
      try {
        if (isEmpty()) {
          endEmptyFile();
        } else {
          writer.mark();
          updateCompressionRatio();
          if (logger.isDebugEnabled()) {
            logger.debug(
                StorageEngineMessages
                    .STORAGE_LOG_FLUSHINGMEMTABLES_IS_EMPTY_AND_WILL_CLOSE_THE_FILE_22A07A5C,
                dataRegionName,
                tsFileResource.getTsFile().getAbsolutePath());
          }
          endFile();
        }
        if (logger.isDebugEnabled()) {
          logger.debug(StorageEngineMessages.FLUSHING_MEMTABLES_CLEAR, dataRegionName);
        }
      } catch (Exception e) {
        DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e);
        logger.error(
            StorageEngineMessages.STORAGE_LOG_MARKING_OR_ENDING_FILE_MEET_ERROR_5653B904,
            dataRegionName,
            tsFileResource.getTsFile().getAbsolutePath(),
            e);
        // Truncate broken metadata
        try {
          writer.reset();
        } catch (ClosedChannelException e1) {
          // the file is closed
          break;
        } catch (IOException e1) {
          logger.error(
              StorageEngineMessages.STORAGE_LOG_TRUNCATE_CORRUPTED_DATA_MEETS_ERROR_8F721CC1,
              dataRegionName,
              tsFileResource.getTsFile().getAbsolutePath(),
              e1);
          DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e1);
        }
        // Retry or set read-only
        if (retryCnt < 3) {
          logger.warn(
              StorageEngineMessages
                  .STORAGE_LOG_MEET_ERROR_WHEN_FLUSH_FILEMETADATA_TO_RETRY_IT_AGAIN_DAAF298C,
              dataRegionName,
              tsFileResource.getTsFile().getAbsolutePath(),
              e);
          retryCnt++;
          continue;
        } else {
          logger.error(
              StorageEngineMessages
                  .STORAGE_LOG_MEET_ERROR_WHEN_FLUSH_FILEMETADATA_TO_CHANGE_SYSTEM_MODE_0BC79DA5,
              dataRegionName,
              tsFileResource.getTsFile().getAbsolutePath(),
              e);
          CommonDescriptor.getInstance().getConfig().handleUnrecoverableError(e);
          break;
        }
      }
      // For sync close
      if (logger.isDebugEnabled()) {
        logger.debug(
            StorageEngineMessages.STORAGE_LOG_TRY_TO_GET_FLUSHINGMEMTABLES_LOCK_F91EA27F,
            dataRegionName,
            tsFileResource.getTsFile().getAbsolutePath());
      }
      synchronized (flushingMemTables) {
        flushingMemTables.notifyAll();
      }
    }
  }

  private void updateCompressionRatio() {
    try {
      double compressionRatio = ((double) totalMemTableSize) / writer.getPos();
      double nullValueRatio = totalValueCount == 0 ? 0 : (double) nullValueCount / totalValueCount;
      logger.info(
          StorageEngineMessages
              .STORAGE_LOG_THE_COMPRESSION_RATIO_OF_TSFILE_IS_TOTALMEMTABLESIZE_THE_FILE_SIZE_NULL_VALUE_RATIO_46F3B1F7,
          writer.getFile().getAbsolutePath(),
          String.format("%.2f", compressionRatio),
          totalMemTableSize,
          writer.getPos(),
          nullValueRatio);
      String dataRegionId = dataRegionInfo.getDataRegion().getDataRegionIdString();
      WritingMetrics.getInstance()
          .recordTsFileCompressionRatioOfFlushingMemTable(dataRegionId, compressionRatio);
      WritingMetrics.getInstance()
          .recordTsFileNullValueRatioOfFlushingMemTable(dataRegionId, nullValueRatio);
      CompressionRatio.getInstance().updateRatio(totalMemTableSize, writer.getPos(), dataRegionId);
    } catch (IOException e) {
      logger.error(
          StorageEngineMessages.STORAGE_LOG_UPDATE_COMPRESSION_RATIO_FAILED_8A076DFC,
          dataRegionName,
          tsFileResource.getTsFile().getName(),
          e);
      DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e);
    }
  }

  /** end file and write some meta */
  private void endFile() throws IOException, TsFileProcessorException {
    if (logger.isDebugEnabled()) {
      logger.debug(StorageEngineMessages.START_TO_END_FILE, tsFileResource);
    }
    // Mark the file as a table-model TsFile. Written once here, when the file is sealed: it is a
    // single entry of the in-memory file property map serialized by endFile(), never a per-device
    // or per-chunk operation.
    if (tableModelTsFile) {
      TsFileTableSchemaRegistrationUtils.markTableModel(writer);
    }
    writer.endFile();

    // Listen after "endFile" to avoid unnecessary waiting for tsFile close
    // before resource serialization to avoid missing hardlink after restart
    PipeInsertionDataNodeListener.getInstance()
        .listenToTsFile(
            dataRegionInfo.getDataRegion().getDataRegionId(),
            dataRegionInfo.getDataRegion().getDatabaseName(),
            tsFileResource,
            false);

    tsFileResource.serialize();
    FileTimeIndexCacheRecorder.getInstance().logFileTimeIndex(tsFileResource);
    TableDiskUsageIndex.getInstance()
        .write(
            tsFileResource.getDatabaseName(),
            tsFileResource.getTsFileID(),
            writer.getTableSizeMap());
    if (logger.isDebugEnabled()) {
      logger.debug(StorageEngineMessages.ENDED_FILE, tsFileResource);
    }
    // Remove this processor from Closing list in StorageGroupProcessor,
    // Mark the TsFileResource closed, no need writer anymore
    for (CloseFileListener closeFileListener : closeFileListeners) {
      closeFileListener.onClosed(this);
    }

    tsFileProcessorInfo.clear();
    dataRegionInfo.closeTsFileProcessorAndReportToSystem(this);

    writer = null;
  }

  /** End empty file and remove it from file system */
  private void endEmptyFile() throws TsFileProcessorException, IOException {
    logger.info(StorageEngineMessages.START_TO_END_EMPTY_FILE, tsFileResource);

    // Remove this processor from Closing list in DataRegion,
    // Mark the TsFileResource closed, no need writer anymore
    writer.close();
    for (CloseFileListener closeFileListener : closeFileListeners) {
      closeFileListener.onClosed(this);
    }
    tsFileProcessorInfo.clear();
    dataRegionInfo.closeTsFileProcessorAndReportToSystem(this);
    logger.info(
        StorageEngineMessages.STORAGE_LOG_STORAGE_GROUP_CLOSE_AND_REMOVE_EMPTY_FILE_72D42293,
        dataRegionName,
        tsFileResource.getTsFile().getAbsoluteFile());

    writer = null;
  }

  public boolean isManagedByFlushManager() {
    return managedByFlushManager;
  }

  public void setManagedByFlushManager(boolean managedByFlushManager) {
    flushQueryLock.writeLock().lock();
    try {
      this.managedByFlushManager = managedByFlushManager;
      if (!managedByFlushManager) {
        closeFuture = CompletableFuture.completedFuture(null);
      }
    } finally {
      flushQueryLock.writeLock().unlock();
    }
    if (!managedByFlushManager) {
      synchronized (this) {
        notifyAll();
      }
    }
  }

  public boolean shouldKeepTsFileForWalRecovery() {
    return keepTsFileForWalRecovery;
  }

  public void waitUntilFlushManagerReleased() throws InterruptedException {
    synchronized (this) {
      while (managedByFlushManager) {
        wait();
      }
    }
  }

  /** Close this tsfile */
  public void closeWithoutSettingResourceStatus() throws TsFileProcessorException {
    try {
      // When closing resource file, its corresponding mod file is also closed.
      tsFileResource.closeWithoutSettingStatus();
    } catch (IOException e) {
      DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e);
      throw new TsFileProcessorException(e);
    }
  }

  public int getFlushingMemTableSize() {
    return flushingMemTables.size();
  }

  RestorableTsFileIOWriter getWriter() {
    return writer;
  }

  private void processAlignedChunkMetaDataFromFlushedMemTable(
      IDeviceID deviceID,
      AbstractAlignedChunkMetadata alignedChunkMetadata,
      Map<String, List<IChunkMetadata>> measurementToChunkMetaMap,
      Map<String, List<IChunkHandle>> measurementToChunkHandleMap,
      String filePath) {
    SharedTimeDataBuffer sharedTimeDataBuffer =
        new SharedTimeDataBuffer(alignedChunkMetadata.getTimeChunkMetadata());
    for (IChunkMetadata valueChunkMetaData : alignedChunkMetadata.getValueChunkMetadataList()) {
      String measurement = valueChunkMetaData.getMeasurementUid();
      measurementToChunkMetaMap
          .computeIfAbsent(measurement, k -> new ArrayList<>())
          .add(valueChunkMetaData);
      measurementToChunkHandleMap
          .computeIfAbsent(measurement, k -> new ArrayList<>())
          .add(
              new DiskAlignedChunkHandleImpl(
                  deviceID,
                  measurement,
                  filePath,
                  tsFileResource.getTsFileID(),
                  false,
                  valueChunkMetaData.getOffsetOfChunkHeader(),
                  valueChunkMetaData.getStatistics(),
                  sharedTimeDataBuffer));
    }
  }

  private void processChunkMetaDataFromFlushedMemTable(
      IDeviceID deviceID,
      ChunkMetadata chunkMetadata,
      Map<String, List<IChunkMetadata>> measurementToChunkMetaMap,
      Map<String, List<IChunkHandle>> measurementToChunkHandleMap,
      String filePath) {
    String measurement = chunkMetadata.getMeasurementUid();
    measurementToChunkMetaMap
        .computeIfAbsent(measurement, k -> new ArrayList<>())
        .add(chunkMetadata);
    measurementToChunkHandleMap
        .computeIfAbsent(measurement, k -> new ArrayList<>())
        .add(
            new DiskChunkHandleImpl(
                deviceID,
                measurement,
                filePath,
                tsFileResource.getTsFileID(),
                false,
                chunkMetadata.getOffsetOfChunkHeader(),
                chunkMetadata.getStatistics()));
  }

  private void buildChunkHandleForFlushedMemTable(
      IDeviceID deviceID,
      List<IChunkMetadata> chunkMetadataList,
      Map<String, List<IChunkMetadata>> measurementToChunkMetaList,
      Map<String, List<IChunkHandle>> measurementToChunkHandleList) {
    for (IChunkMetadata chunkMetadata : chunkMetadataList) {
      if (chunkMetadata instanceof AbstractAlignedChunkMetadata) {
        processAlignedChunkMetaDataFromFlushedMemTable(
            deviceID,
            (AbstractAlignedChunkMetadata) chunkMetadata,
            measurementToChunkMetaList,
            measurementToChunkHandleList,
            this.tsFileResource.getTsFilePath());
      } else {
        processChunkMetaDataFromFlushedMemTable(
            deviceID,
            (ChunkMetadata) chunkMetadata,
            measurementToChunkMetaList,
            measurementToChunkHandleList,
            this.tsFileResource.getTsFilePath());
      }
    }
  }

  private int searchTimeChunkMetaDataIndexAndSetModifications(
      List<List<ChunkMetadata>> chunkMetaDataList,
      IDeviceID deviceID,
      List<List<ModEntry>> modifications,
      QueryContext context) {
    int timeChunkMetaDataIndex = -1;
    for (int i = 0; i < chunkMetaDataList.size(); i++) {
      List<ChunkMetadata> chunkMetadata = chunkMetaDataList.get(i);
      String measurement = chunkMetadata.get(0).getMeasurementUid();
      // measurement = "" means this is a timeChunkMetadata
      if (measurement.isEmpty()) {
        timeChunkMetaDataIndex = i;
        continue;
      }

      modifications.add(context.getPathModifications(tsFileResource, deviceID, measurement));
    }
    return timeChunkMetaDataIndex;
  }

  private List<IChunkMetadata> getVisibleMetadataListFromWriterByDeviceID(
      QueryContext queryContext, IDeviceID deviceID) throws IllegalPathException {
    long timeLowerBound = getQueryTimeLowerBound(deviceID);
    List<List<ChunkMetadata>> chunkMetaDataListForDevice =
        writer.getVisibleMetadataList(deviceID, null);
    List<ChunkMetadata> processedChunkMetadataForOneDevice = new ArrayList<>();
    for (List<ChunkMetadata> chunkMetadataList : chunkMetaDataListForDevice) {
      if (chunkMetadataList.isEmpty()) {
        continue;
      }
      ModificationUtils.modifyChunkMetaData(
          chunkMetadataList,
          queryContext.getPathModifications(
              tsFileResource, deviceID, chunkMetadataList.get(0).getMeasurementUid()));
      chunkMetadataList.removeIf(x -> x.getEndTime() < timeLowerBound);
      processedChunkMetadataForOneDevice.addAll(chunkMetadataList);
    }
    return new ArrayList<>(processedChunkMetadataForOneDevice);
  }

  private List<IChunkMetadata> getAlignedVisibleMetadataListFromWriterByDeviceID(
      QueryContext queryContext, IDeviceID deviceID)
      throws QueryProcessException, IllegalPathException {
    List<AlignedChunkMetadata> alignedChunkMetadataForOneDevice = new ArrayList<>();
    List<List<ModEntry>> modifications = new ArrayList<>();
    List<List<ChunkMetadata>> chunkMetaDataListForDevice =
        writer.getVisibleMetadataList(deviceID, null);

    if (chunkMetaDataListForDevice.isEmpty()) {
      return Collections.emptyList();
    }

    int timeChunkMetadataListIndex =
        searchTimeChunkMetaDataIndexAndSetModifications(
            chunkMetaDataListForDevice, deviceID, modifications, queryContext);
    if (timeChunkMetadataListIndex == -1) {
      throw new QueryProcessException(
          StorageEngineMessages.TIME_CHUNK_METADATA_SHOULD_NOT_BE_EMPTY);
    }
    List<ChunkMetadata> timeChunkMetadataList =
        chunkMetaDataListForDevice.get(timeChunkMetadataListIndex);

    for (int i = 0; i < timeChunkMetadataList.size(); i++) {
      List<IChunkMetadata> valuesChunkMetadata = new ArrayList<>();
      boolean exits = false;
      for (int j = 0; j < chunkMetaDataListForDevice.size(); j++) {
        List<ChunkMetadata> chunkMetadataList = chunkMetaDataListForDevice.get(j);
        // Filter timeChunkMetadata
        if (j == timeChunkMetadataListIndex || chunkMetadataList.isEmpty()) {
          continue;
        }
        boolean currentExist = i < chunkMetadataList.size();
        exits = (exits || currentExist);
        valuesChunkMetadata.add(currentExist ? chunkMetadataList.get(i) : null);
      }
      if (exits) {
        alignedChunkMetadataForOneDevice.add(
            new AlignedChunkMetadata(timeChunkMetadataList.get(i), valuesChunkMetadata));
      }
    }

    long timeLowerBound = getQueryTimeLowerBound(deviceID);
    ModificationUtils.modifyAlignedChunkMetaData(alignedChunkMetadataForOneDevice, modifications);
    alignedChunkMetadataForOneDevice.removeIf(x -> x.getEndTime() < timeLowerBound);
    return new ArrayList<>(alignedChunkMetadataForOneDevice);
  }

  public void queryForSeriesRegionScanWithoutLock(
      List<IFullPath> pathList,
      QueryContext queryContext,
      List<IFileScanHandle> fileScanHandlesForQuery,
      Filter globalTimeFilter) {
    long startTime = System.nanoTime();
    try {
      Map<IDeviceID, Map<String, List<IChunkHandle>>> deviceToMemChunkHandleMap = new HashMap<>();
      Map<IDeviceID, Map<String, List<IChunkMetadata>>> deviceToChunkMetadataListMap =
          new HashMap<>();
      try {
        for (IFullPath seriesPath : pathList) {
          Map<String, List<IChunkMetadata>> measurementToChunkMetaList = new HashMap<>();
          Map<String, List<IChunkHandle>> measurementToChunkHandleList = new HashMap<>();

          long timeLowerBound = getQueryTimeLowerBound(seriesPath.getDeviceId());
          for (IMemTable flushingMemTable : flushingMemTables) {
            if (flushingMemTable.isSignalMemTable()) {
              continue;
            }
            flushingMemTable.queryForSeriesRegionScan(
                seriesPath,
                timeLowerBound,
                measurementToChunkMetaList,
                measurementToChunkHandleList,
                modsToMemtable,
                globalTimeFilter);
          }
          if (workMemTable.get() != null) {
            workMemTable
                .get()
                .queryForSeriesRegionScan(
                    seriesPath,
                    timeLowerBound,
                    measurementToChunkMetaList,
                    measurementToChunkHandleList,
                    null,
                    globalTimeFilter);
          }
          IDeviceID deviceID = seriesPath.getDeviceId();
          // Some memTable have been flushed already, so we need to get the chunk metadata from
          // writer and build chunk handle for disk scanning
          buildChunkHandleForFlushedMemTable(
              deviceID,
              ResourceByPathUtils.getResourceInstance(seriesPath)
                  .getVisibleMetadataListFromWriter(
                      writer, tsFileResource, queryContext, timeLowerBound),
              measurementToChunkMetaList,
              measurementToChunkHandleList);

          if (!measurementToChunkHandleList.isEmpty() || !measurementToChunkMetaList.isEmpty()) {
            deviceToMemChunkHandleMap
                .computeIfAbsent(deviceID, k -> new HashMap<>())
                .putAll(measurementToChunkHandleList);
            deviceToChunkMetadataListMap
                .computeIfAbsent(deviceID, k -> new HashMap<>())
                .putAll(measurementToChunkMetaList);
          }
        }
      } catch (QueryProcessException | MetadataException | IOException e) {
        logger.error(
            StorageEngineMessages.STORAGE_LOG_GET_READONLYMEMCHUNK_HAS_ERROR_2366DE2A,
            dataRegionName,
            tsFileResource.getTsFile().getName(),
            e);
      } finally {
        QUERY_RESOURCE_METRICS.recordQueryResourceNum(FLUSHING_MEMTABLE, flushingMemTables.size());
        QUERY_RESOURCE_METRICS.recordQueryResourceNum(
            WORKING_MEMTABLE, workMemTable.get() != null ? 1 : 0);
      }
      if (!deviceToMemChunkHandleMap.isEmpty() || !deviceToChunkMetadataListMap.isEmpty()) {
        fileScanHandlesForQuery.add(
            new UnclosedFileScanHandleImpl(
                deviceToChunkMetadataListMap, deviceToMemChunkHandleMap, tsFileResource));
      }
    } finally {
      QUERY_EXECUTION_METRICS.recordExecutionCost(
          GET_QUERY_RESOURCE_FROM_MEM, System.nanoTime() - startTime);
    }
  }

  /**
   * Construct IFileScanHandle for data in memtable and the other ones in flushing memtables. Then
   * get the related ChunkMetadata of data on disk.
   */
  public void queryForDeviceRegionScanWithoutLock(
      Map<IDeviceID, DeviceContext> devicePathsToContext,
      QueryContext queryContext,
      List<IFileScanHandle> fileScanHandlesForQuery,
      Filter globalTimeFilter) {
    long startTime = System.nanoTime();
    try {
      Map<IDeviceID, Map<String, List<IChunkHandle>>> deviceToMemChunkHandleMap = new HashMap<>();
      Map<IDeviceID, Map<String, List<IChunkMetadata>>> deviceToChunkMetadataListMap =
          new HashMap<>();
      try {
        for (Map.Entry<IDeviceID, DeviceContext> entry : devicePathsToContext.entrySet()) {
          IDeviceID deviceID = entry.getKey();
          boolean isAligned = entry.getValue().isAligned();
          long timeLowerBound = getQueryTimeLowerBound(deviceID);
          Map<String, List<IChunkMetadata>> measurementToChunkMetadataList = new HashMap<>();
          Map<String, List<IChunkHandle>> measurementToMemChunkHandleList = new HashMap<>();
          for (IMemTable flushingMemTable : flushingMemTables) {
            if (flushingMemTable.isSignalMemTable()) {
              continue;
            }
            flushingMemTable.queryForDeviceRegionScan(
                deviceID,
                isAligned,
                timeLowerBound,
                measurementToChunkMetadataList,
                measurementToMemChunkHandleList,
                modsToMemtable,
                globalTimeFilter);
          }
          if (workMemTable.get() != null) {
            workMemTable
                .get()
                .queryForDeviceRegionScan(
                    deviceID,
                    isAligned,
                    timeLowerBound,
                    measurementToChunkMetadataList,
                    measurementToMemChunkHandleList,
                    null,
                    globalTimeFilter);
          }

          buildChunkHandleForFlushedMemTable(
              deviceID,
              isAligned
                  ? getAlignedVisibleMetadataListFromWriterByDeviceID(queryContext, deviceID)
                  : getVisibleMetadataListFromWriterByDeviceID(queryContext, deviceID),
              measurementToChunkMetadataList,
              measurementToMemChunkHandleList);

          if (!measurementToMemChunkHandleList.isEmpty()
              || !measurementToChunkMetadataList.isEmpty()) {
            deviceToMemChunkHandleMap.put(deviceID, measurementToMemChunkHandleList);
            deviceToChunkMetadataListMap.put(deviceID, measurementToChunkMetadataList);
          }
        }
      } catch (QueryProcessException | MetadataException | IOException e) {
        logger.error(
            StorageEngineMessages.STORAGE_LOG_GET_READONLYMEMCHUNK_HAS_ERROR_2366DE2A,
            dataRegionName,
            tsFileResource.getTsFile().getName(),
            e);
      } finally {
        QUERY_RESOURCE_METRICS.recordQueryResourceNum(FLUSHING_MEMTABLE, flushingMemTables.size());
        QUERY_RESOURCE_METRICS.recordQueryResourceNum(
            WORKING_MEMTABLE, workMemTable.get() != null ? 1 : 0);
      }

      if (!deviceToMemChunkHandleMap.isEmpty() || !deviceToChunkMetadataListMap.isEmpty()) {
        fileScanHandlesForQuery.add(
            new UnclosedFileScanHandleImpl(
                deviceToChunkMetadataListMap, deviceToMemChunkHandleMap, tsFileResource));
      }
    } finally {
      QUERY_EXECUTION_METRICS.recordExecutionCost(
          GET_QUERY_RESOURCE_FROM_MEM, System.nanoTime() - startTime);
    }
  }

  /**
   * Get the chunk(s) in the memtable (one from work memtable and the other ones in flushing
   * memtables and then compact them into one TimeValuePairSorter). Then get the related
   * ChunkMetadata of data on disk.
   *
   * @param seriesPaths selected paths
   */
  public void queryWithoutLock(
      List<IFullPath> seriesPaths,
      QueryContext context,
      List<TsFileResource> tsfileResourcesForQuery,
      Filter globalTimeFilter)
      throws IOException {
    query(seriesPaths, context, tsfileResourcesForQuery, globalTimeFilter, false);
  }

  @TestOnly
  public void query(
      List<IFullPath> seriesPaths,
      QueryContext context,
      List<TsFileResource> tsfileResourcesForQuery,
      Filter globalTimeFilter)
      throws IOException {
    query(seriesPaths, context, tsfileResourcesForQuery, globalTimeFilter, true);
  }

  private void query(
      List<IFullPath> seriesPaths,
      QueryContext context,
      List<TsFileResource> tsfileResourcesForQuery,
      Filter globalTimeFilter,
      boolean needLock)
      throws IOException {
    long startTime = System.nanoTime();
    try {
      Map<IFullPath, List<IChunkMetadata>> pathToChunkMetadataListMap = new HashMap<>();
      Map<IFullPath, List<ReadOnlyMemChunk>> pathToReadOnlyMemChunkMap = new HashMap<>();
      if (needLock) {
        flushQueryLock.readLock().lock();
      }
      try {
        for (IFullPath seriesPath : seriesPaths) {
          List<ReadOnlyMemChunk> readOnlyMemChunks = new ArrayList<>();
          long timeLowerBound = getQueryTimeLowerBound(seriesPath.getDeviceId());
          for (IMemTable flushingMemTable : flushingMemTables) {
            if (flushingMemTable.isSignalMemTable()) {
              continue;
            }
            ReadOnlyMemChunk memChunk =
                flushingMemTable.query(
                    context, seriesPath, timeLowerBound, modsToMemtable, globalTimeFilter);
            if (memChunk != null) {
              readOnlyMemChunks.add(memChunk);
            }
          }
          if (workMemTable.get() != null) {
            ReadOnlyMemChunk memChunk =
                workMemTable
                    .get()
                    .query(context, seriesPath, timeLowerBound, null, globalTimeFilter);
            if (memChunk != null) {
              readOnlyMemChunks.add(memChunk);
            }
          }

          List<IChunkMetadata> chunkMetadataList =
              ResourceByPathUtils.getResourceInstance(seriesPath)
                  .getVisibleMetadataListFromWriter(
                      writer, tsFileResource, context, timeLowerBound);

          // get in memory data
          if (!readOnlyMemChunks.isEmpty() || !chunkMetadataList.isEmpty()) {
            pathToReadOnlyMemChunkMap.put(seriesPath, readOnlyMemChunks);
            pathToChunkMetadataListMap.put(seriesPath, chunkMetadataList);
          }
        }
      } catch (QueryProcessException | MetadataException e) {
        logger.error(
            StorageEngineMessages.STORAGE_LOG_GET_READONLYMEMCHUNK_HAS_ERROR_2366DE2A,
            dataRegionName,
            tsFileResource.getTsFile().getName(),
            e);
      } finally {
        QUERY_RESOURCE_METRICS.recordQueryResourceNum(FLUSHING_MEMTABLE, flushingMemTables.size());
        QUERY_RESOURCE_METRICS.recordQueryResourceNum(
            WORKING_MEMTABLE, workMemTable.get() != null ? 1 : 0);
        if (needLock) {
          flushQueryLock.readLock().unlock();
          logFlushQueryReadUnlocked();
        }
      }

      if (!pathToReadOnlyMemChunkMap.isEmpty() || !pathToChunkMetadataListMap.isEmpty()) {
        tsfileResourcesForQuery.add(
            new TsFileResource(
                pathToReadOnlyMemChunkMap, pathToChunkMetadataListMap, tsFileResource));
      }
    } finally {
      QUERY_EXECUTION_METRICS.recordExecutionCost(
          GET_QUERY_RESOURCE_FROM_MEM, System.nanoTime() - startTime);
    }
  }

  private long getQueryTimeLowerBound(IDeviceID deviceID) {
    final long ttl;
    if (isTableModel()) {
      // The table TTL is cached by the database and the table, both known from the data region of
      // this processor.
      ttl =
          DataNodeTTLCache.getInstance()
              .getTTLForTable(
                  dataRegionInfo.getDataRegion().getDatabaseName(), deviceID.getTableName());
    } else {
      ttl = DataNodeTTLCache.getInstance().getTTLForTree(deviceID);
    }
    return ttl != Long.MAX_VALUE ? CommonUtils.getTTLLowerBound(ttl) : Long.MIN_VALUE;
  }

  public long getTimeRangeId() {
    return timeRangeId;
  }

  public void setTimeRangeId(long timeRangeId) {
    this.timeRangeId = timeRangeId;
  }

  /** Release resource of a memtable */
  public void putMemTableBackAndClose() throws TsFileProcessorException {
    IMemTable memTableToRelease;
    synchronized (workMemTableLock) {
      memTableToRelease = workMemTable.getAndSet(null);
    }
    // Releasing query-held TVLists may block, so do not hold the selection lock while waiting.
    if (memTableToRelease != null) {
      memTableToRelease.release();
    }
    try {
      writer.close();
    } catch (IOException e) {
      DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e);
      throw new TsFileProcessorException(e);
    }
    tsFileProcessorInfo.clear();
    dataRegionInfo.closeTsFileProcessorAndReportToSystem(this);
  }

  public void setTsFileProcessorInfo(TsFileProcessorInfo tsFileProcessorInfo) {
    this.tsFileProcessorInfo = tsFileProcessorInfo;
  }

  public long getWorkMemTableRamCost() {
    IMemTable currentWorkMemTable = workMemTable.get();
    return currentWorkMemTable != null ? currentWorkMemTable.getTVListsRamCost() : 0;
  }

  /** Clear the working pointer if it still references the memtable being flushed. */
  public void clearWorkMemTableIfMatches(IMemTable memTable) {
    synchronized (workMemTableLock) {
      if (workMemTable.get() == memTable) {
        workMemTable.set(null);
      }
    }
  }

  /** Return Long.MAX_VALUE if workMemTable is null */
  public long getWorkMemTableCreatedTime() {
    IMemTable currentWorkMemTable = workMemTable.get();
    return currentWorkMemTable != null ? currentWorkMemTable.getCreatedTime() : Long.MAX_VALUE;
  }

  /** Return Long.MAX_VALUE if workMemTable is null */
  public long getWorkMemTableUpdateTime() {
    IMemTable currentWorkMemTable = workMemTable.get();
    return currentWorkMemTable != null ? currentWorkMemTable.getUpdateTime() : Long.MAX_VALUE;
  }

  public long getMemTableFlushPointCount() {
    return memTableFlushPointCount;
  }

  public boolean isSequence() {
    return sequence;
  }

  /**
   * Selects the expected working memtable for flush while atomically capturing its memory cost.
   *
   * @param memTable expected working memtable
   * @return the cost and submission state, or {@code null} if the memtable is stale or empty
   */
  public MemTableFlushSelection trySelectWorkMemTableForFlush(IMemTable memTable) {
    synchronized (workMemTableLock) {
      if (memTable == null || memTable != workMemTable.get()) {
        return null;
      }
      long memoryCost = memTable.getTVListsRamCost();
      if (memoryCost == 0) {
        return null;
      }
      if (memTable.shouldFlush()) {
        return new MemTableFlushSelection(memoryCost, false);
      }
      memTable.setShouldFlush();
      return new MemTableFlushSelection(memoryCost, true);
    }
  }

  public void addCloseFileListener(CloseFileListener listener) {
    closeFileListeners.add(listener);
  }

  public void addFlushListeners(Collection<FlushListener> listeners) {
    flushListeners.addAll(listeners);
  }

  public void addCloseFileListeners(Collection<CloseFileListener> listeners) {
    closeFileListeners.addAll(listeners);
  }

  public void submitAFlushTask() {
    this.dataRegionInfo.getDataRegion().submitAFlushTaskWhenShouldFlush(this);
  }

  public boolean alreadyMarkedClosing() {
    return shouldClose;
  }

  public boolean isEmpty() {
    return totalMemTableSize == 0
        && (workMemTable.get() == null || workMemTable.get().getTotalPointsNum() == 0);
  }

  public IMemTable getWorkMemTable() {
    return workMemTable.get();
  }

  @TestOnly
  public ConcurrentLinkedDeque<IMemTable> getFlushingMemTable() {
    return flushingMemTables;
  }

  public void registerToTsFile(
      String tableName,
      LongSupplier tableCacheVersionSupplier,
      Function<String, TableSchema> tableSchemaFunction) {
    registeredTableSchemaVersions.compute(
        tableName,
        (name, registeredVersion) -> {
          final long currentVersion = tableCacheVersionSupplier.getAsLong();
          if (registeredVersion != null
              && registeredVersion == currentVersion
              && currentVersion == tableCacheVersionSupplier.getAsLong()) {
            return registeredVersion;
          }
          for (int attempt = 0; attempt < TABLE_SCHEMA_REGISTRATION_MAX_ATTEMPTS; attempt++) {
            final long tableCacheVersion = tableCacheVersionSupplier.getAsLong();
            final TableSchema tableSchema = tableSchemaFunction.apply(name);
            if (tableCacheVersion != tableCacheVersionSupplier.getAsLong()) {
              continue;
            }
            getWriter().getSchema().getTableSchemaMap().put(name, tableSchema);
            if (tableCacheVersion == tableCacheVersionSupplier.getAsLong()) {
              return tableCacheVersion;
            }
          }
          throw new MetadataLeaseFencedException(
              StorageEngineMessages
                  .EXCEPTION_FAILED_TO_OBTAIN_A_STABLE_TABLE_SCHEMA_FOR_TSFILE_REGISTRATION_24F0C44B,
              LeaseFencedRetryPolicy.RETRY_UNTIL_SUCCESS);
        });
  }

  public void writeLock() {
    flushQueryLock.writeLock().lock();
  }

  public void writeUnlock() {
    flushQueryLock.writeLock().unlock();
  }

  public boolean tryReadLock(long waitInMs) throws InterruptedException {
    return flushQueryLock.readLock().tryLock(waitInMs, TimeUnit.MILLISECONDS);
  }

  public void readUnLock() {
    flushQueryLock.readLock().unlock();
  }

  private void logFlushQueryWriteLocked() {
    if (logger.isDebugEnabled()) {
      logger.debug(FLUSH_QUERY_WRITE_LOCKED, dataRegionName, tsFileResource.getTsFile().getName());
    }
  }

  private void logFlushQueryWriteUnlocked() {
    if (logger.isDebugEnabled()) {
      logger.debug(FLUSH_QUERY_WRITE_RELEASE, dataRegionName, tsFileResource.getTsFile().getName());
    }
  }

  private void logFlushQueryReadUnlocked() {
    if (logger.isDebugEnabled()) {
      logger.debug(
          StorageEngineMessages.STORAGE_LOG_RELEASE_FLUSHQUERYLOCK_6DF2C0FC,
          dataRegionName,
          tsFileResource.getTsFile().getName());
    }
  }

  @Override
  public String toString() {
    return "TsFileProcessor{" + "tsFileResource=" + tsFileResource + '}';
  }

  public Future<?> getCloseFuture() {
    return closeFuture;
  }

  public void setCloseFuture(Future<?> closeFuture) {
    this.closeFuture = closeFuture;
  }
}
