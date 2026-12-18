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

package org.apache.iotdb.db.storageengine.dataregion.wal.node;

import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.file.SystemFileFactory;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeType;
import org.apache.iotdb.commons.request.IConsensusRequest;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.consensus.common.request.IndexedConsensusRequest;
import org.apache.iotdb.consensus.common.request.IoTConsensusRequest;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.load.LoadPieceConsensusRequest;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.load.LoadTsFileConsensusNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.ContinuousSameSearchIndexSeparatorNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.DeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowsNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.ObjectNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalDeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.SearchNode;
import org.apache.iotdb.db.service.metrics.WritingMetrics;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.flush.FlushStatus;
import org.apache.iotdb.db.storageengine.dataregion.memtable.IMemTable;
import org.apache.iotdb.db.storageengine.dataregion.wal.WALManager;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.IWALBuffer;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALBuffer;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntry;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntryType;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALInfoEntry;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALSignalEntry;
import org.apache.iotdb.db.storageengine.dataregion.wal.checkpoint.Checkpoint;
import org.apache.iotdb.db.storageengine.dataregion.wal.checkpoint.CheckpointManager;
import org.apache.iotdb.db.storageengine.dataregion.wal.checkpoint.CheckpointType;
import org.apache.iotdb.db.storageengine.dataregion.wal.checkpoint.MemTableInfo;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALByteBufReader;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALMetaData;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileStatus;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileUtils;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.listener.AbstractResultListener;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.listener.AbstractResultListener.Status;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.listener.WALFlushListener;

import org.apache.tsfile.fileSystem.FSFactoryProducer;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.TsFileUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;
import java.util.stream.Collectors;

/**
 * This class encapsulates {@link IWALBuffer} and {@link CheckpointManager}. If search is enabled,
 * the order of search index should be protected by the upper layer, and the value should start from
 * 1.
 */
public class WALNode implements IWALNode {
  private static final Logger logger = LoggerFactory.getLogger(WALNode.class);
  private static final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
  // no iot consensus, all insert nodes can be safely deleted
  public static final long DEFAULT_SAFELY_DELETED_SEARCH_INDEX = Long.MAX_VALUE;
  // timeout threshold when waiting for next wal entry
  public static final long WAIT_FOR_NEXT_WAL_ENTRY_TIMEOUT_IN_SEC = 30;
  private static final WritingMetrics WRITING_METRICS = WritingMetrics.getInstance();

  // unique identifier of this WALNode
  private final String identifier;
  // directory to store this node's files
  private final File logDirectory;
  // wal buffer
  private final WALBuffer buffer;
  // manage checkpoints
  private final CheckpointManager checkpointManager;
  // memTable id -> memTable snapshot count
  // used to avoid write amplification caused by frequent snapshot
  private final Map<Long, Integer> memTableSnapshotCount = new ConcurrentHashMap<>();
  // insert nodes whose search index are before this value can be deleted safely
  private final Object walRetentionLock = new Object();
  private volatile long safelyDeletedSearchIndex = DEFAULT_SAFELY_DELETED_SEARCH_INDEX;
  // notified whenever the value above advances, see setSafeDeletedSearchIndexListener
  private volatile LongConsumer safeDeletedSearchIndexListener;
  // WAL files with versionId >= this value are retained for subscription consumers
  private volatile long subscriptionRetainedMinVersionId = Long.MAX_VALUE;

  private final boolean walFileListCacheEnabled;
  private final Object walFileListCacheLock = new Object();
  // Maintains the cache incrementally by version; all mutations are protected by the cache lock.
  private final TreeMap<Long, File> walFilesByVersion = new TreeMap<>();
  // File changes only mark the cache dirty; the next file-list access publishes a snapshot lazily.
  private volatile boolean sortedWalFilesCacheDirty = true;
  // Replaced as a never-mutated snapshot so readers cannot observe a partially updated list.
  private volatile File[] sortedWalFilesCache;

  private volatile boolean deleted = false;

  public WALNode(String identifier, String logDirectory) throws IOException {
    this(identifier, logDirectory, 0, 0L);
  }

  public WALNode(
      String identifier, String logDirectory, long startFileVersion, long startSearchIndex)
      throws IOException {
    this.identifier = identifier;
    this.logDirectory = SystemFileFactory.INSTANCE.getFile(logDirectory);
    if (!this.logDirectory.exists() && this.logDirectory.mkdirs()) {
      logger.info(StorageEngineMessages.CREATE_FOLDER_FOR_WAL_NODE, logDirectory, identifier);
    }
    this.checkpointManager = new CheckpointManager(identifier, logDirectory);
    this.walFileListCacheEnabled = config.isWalFileListCacheEnabled();
    this.buffer =
        new WALBuffer(
            identifier,
            logDirectory,
            checkpointManager,
            startFileVersion,
            startSearchIndex,
            this::updateSortedWalFilesCacheAfterRoll);
    initializeSortedWalFilesCacheIfEnabled();
  }

  private File[] getSortedWalFiles() {
    if (!walFileListCacheEnabled) {
      return listAndSortWalFiles();
    }
    File[] snapshot = sortedWalFilesCache;
    if (!sortedWalFilesCacheDirty && snapshot != null) {
      return snapshot;
    }
    synchronized (walFileListCacheLock) {
      if (sortedWalFilesCacheDirty || sortedWalFilesCache == null) {
        sortedWalFilesCache = walFilesByVersion.values().toArray(new File[0]);
        sortedWalFilesCacheDirty = false;
      }
      return sortedWalFilesCache;
    }
  }

  private File[] listAndSortWalFiles() {
    final File[] walFiles = WALFileUtils.listAllWALFiles(logDirectory);
    if (walFiles != null) {
      WALFileUtils.ascSortByVersionId(walFiles);
    }
    return walFiles;
  }

  private void initializeSortedWalFilesCacheIfEnabled() {
    if (walFileListCacheEnabled) {
      synchronized (walFileListCacheLock) {
        File[] walFiles = WALFileUtils.listAllWALFiles(logDirectory);
        walFilesByVersion.clear();
        if (walFiles != null) {
          for (File walFile : walFiles) {
            walFilesByVersion.put(WALFileUtils.parseVersionId(walFile.getName()), walFile);
          }
        }
        sortedWalFilesCacheDirty = true;
      }
    }
  }

  private void updateSortedWalFilesCacheAfterRoll(File sealedWalFile, File currentWalFile) {
    if (!walFileListCacheEnabled) {
      return;
    }
    synchronized (walFileListCacheLock) {
      walFilesByVersion.put(WALFileUtils.parseVersionId(sealedWalFile.getName()), sealedWalFile);
      walFilesByVersion.put(WALFileUtils.parseVersionId(currentWalFile.getName()), currentWalFile);
      sortedWalFilesCacheDirty = true;
    }
  }

  private void removeDeletedWalFilesFromCache(List<Long> deletedVersionIds) {
    if (!walFileListCacheEnabled || deletedVersionIds.isEmpty()) {
      return;
    }
    synchronized (walFileListCacheLock) {
      for (Long deletedVersionId : deletedVersionIds) {
        if (walFilesByVersion.remove(deletedVersionId) != null) {
          sortedWalFilesCacheDirty = true;
        }
      }
    }
  }

  @Override
  public WALFlushListener log(long memTableId, InsertRowNode insertRowNode) {
    logger.debug(
        StorageEngineMessages.STORAGE_LOG_WAL_NODE_LOGS_INSERTROWNODE_THE_SEARCH_INDEX_IS_027450AC,
        identifier,
        insertRowNode.getSearchIndex());
    WALEntry walEntry = new WALInfoEntry(memTableId, insertRowNode);
    return log(walEntry);
  }

  @Override
  public WALFlushListener log(long memTableId, InsertRowsNode insertRowsNode) {
    logger.debug(
        StorageEngineMessages.STORAGE_LOG_WAL_NODE_LOGS_INSERTROWSNODE_THE_SEARCH_INDEX_IS_1AF72E25,
        identifier,
        insertRowsNode.getSearchIndex());
    WALEntry walEntry = new WALInfoEntry(memTableId, insertRowsNode);
    return log(walEntry);
  }

  @Override
  public WALFlushListener log(
      long memTableId, InsertTabletNode insertTabletNode, List<int[]> rangeList) {
    logger.debug(
        StorageEngineMessages
            .STORAGE_LOG_WAL_NODE_LOGS_INSERTTABLETNODE_THE_SEARCH_INDEX_IS_CF9A3600,
        identifier,
        insertTabletNode.getSearchIndex());
    WALEntry walEntry = new WALInfoEntry(memTableId, insertTabletNode, rangeList);
    return log(walEntry);
  }

  @Override
  public WALFlushListener log(long memTableId, DeleteDataNode deleteDataNode) {
    logger.debug(
        StorageEngineMessages.STORAGE_LOG_WAL_NODE_LOGS_DELETEDATANODE_THE_SEARCH_INDEX_IS_6E49BC54,
        identifier,
        deleteDataNode.getSearchIndex());
    WALEntry walEntry = new WALInfoEntry(memTableId, deleteDataNode);
    return log(walEntry);
  }

  @Override
  public WALFlushListener log(long memTableId, RelationalDeleteDataNode deleteDataNode) {
    if (logger.isDebugEnabled()) {
      logger.debug(
          StorageEngineMessages
              .STORAGE_LOG_WAL_NODE_LOGS_RELATIONALDELETEDATANODE_THE_SEARCH_INDEX_33258B30,
          identifier,
          deleteDataNode.getSearchIndex());
    }
    WALEntry walEntry = new WALInfoEntry(memTableId, deleteDataNode);
    return log(walEntry);
  }

  @Override
  public WALFlushListener log(
      long memTableId, ContinuousSameSearchIndexSeparatorNode separatorNode) {
    WALEntry walEntry = new WALInfoEntry(memTableId, separatorNode);
    return log(walEntry);
  }

  @Override
  public WALFlushListener log(long memTableId, ObjectNode objectNode) {
    WALEntry walEntry = new WALInfoEntry(memTableId, objectNode);
    return log(walEntry);
  }

  @Override
  public WALFlushListener log(long memTableId, LoadTsFileConsensusNode node) {
    return log(new WALInfoEntry(memTableId, node));
  }

  private WALFlushListener log(WALEntry walEntry) {

    buffer.write(walEntry);
    // set handler for pipe
    return walEntry.getWalFlushListener();
  }

  @Override
  public void onMemTableFlushStarted(IMemTable memTable) {
    // do nothing
  }

  @Override
  public void onMemTableFlushed(IMemTable memTable) {
    if (memTable.isSignalMemTable()) {
      return;
    }

    MemTableInfo memTableInfo = new MemTableInfo(memTable, null, -1);
    Checkpoint checkpoint =
        new Checkpoint(CheckpointType.FLUSH_MEMORY_TABLE, Collections.singletonList(memTableInfo));
    buffer.write(new WALInfoEntry(memTable.getMemTableId(), checkpoint));

    // remove snapshot info
    memTableSnapshotCount.remove(memTable.getMemTableId());
  }

  @Override
  public void onMemTableCreated(IMemTable memTable, String targetTsFile) {
    if (memTable.isSignalMemTable()) {
      return;
    }
    // use current log version id as first file version id
    long firstFileVersionId = buffer.getCurrentWALFileVersion();
    MemTableInfo memTableInfo = new MemTableInfo(memTable, targetTsFile, firstFileVersionId);
    checkpointManager.makeCreateMemTableCPInMemory(memTableInfo);

    Checkpoint checkpoint =
        new Checkpoint(CheckpointType.CREATE_MEMORY_TABLE, Collections.singletonList(memTableInfo));
    buffer.write(new WALInfoEntry(memTable.getMemTableId(), checkpoint));
  }

  public void setDeleted(boolean deleted) {
    this.deleted = deleted;
  }

  // region methods for pipe

  // endregion

  // region Task to delete outdated .wal files

  /** Delete outdated .wal files. */
  public void deleteOutdatedFiles() {
    try {
      new DeleteOutdatedFileTask().run();
    } catch (Exception e) {
      logger.error(StorageEngineMessages.FAIL_TO_DELETE_WAL_NODE_OUTDATED_FILES, identifier, e);
    }
  }

  private class DeleteOutdatedFileTask implements Runnable {
    private File[] sortedWalFilesExcludingLast;

    private List<MemTableInfo> activeMemTables;
    private long cachedSafelyDeletedSearchIndex;
    private int fileIndexAfterFilterSafelyDeleteIndex;

    private static final int MAX_RECURSION_TIME = 5;

    // the effective information ratio
    private double effectiveInfoRatio = 1.0d;

    private List<Long> successfullyDeleted;
    private long deleteFileSize;

    private int recursionTime = 0;

    public DeleteOutdatedFileTask() {
      // Do nothing
    }

    private boolean initAndCheckIfNeedContinue() {
      rollWalFileIfHaveNoActiveMemTable();
      File[] allWalFilesOfOneNode = getSortedWalFiles();
      if (allWalFilesOfOneNode == null || allWalFilesOfOneNode.length <= 1) {
        if (logger.isDebugEnabled()) {
          logger.debug(
              StorageEngineMessages
                  .STORAGE_LOG_WAL_NODE_NO_WAL_FILE_OR_WAL_FILE_NUMBER_LESS_THAN_OR_EQUAL_3C65641C,
              identifier);
        }
        return false;
      }
      this.sortedWalFilesExcludingLast =
          Arrays.copyOfRange(allWalFilesOfOneNode, 0, allWalFilesOfOneNode.length - 1);
      this.activeMemTables = checkpointManager.activeMemTables();
      updateFileIndexAfterFilterSafelyDeleteIndex();
      this.successfullyDeleted = new ArrayList<>();
      this.deleteFileSize = 0;
      return true;
    }

    /**
     * This means that the relevant memTable in the file has been successfully flushed, so we should
     * scroll through a new wal file so that the current file can be deleted
     */
    public void rollWalFileIfHaveNoActiveMemTable() {
      long firstVersionId = checkpointManager.getFirstValidWALVersionId();
      if (firstVersionId == Long.MIN_VALUE) {
        // roll wal log writer to delete current wal file
        if (buffer.getCurrentWALOriginalFileSize() > 0) {
          rollWALFile();
        }
      }
    }

    @Override
    public void run() {
      // The intent of the loop execution here is to try to get as many memTable flush or snapshot
      // as possible when the valid information ratio is less than the configured value.
      while (recursionTime < MAX_RECURSION_TIME) {
        // init delete outdated file task fields, if the number of wal files is less than one, the
        // subsequent logic is not executed
        if (!initAndCheckIfNeedContinue()) {
          break;
        }

        // delete outdated WAL files and record which delete successfully and which delete failed.
        deleteOutdatedFilesAndUpdateMetric();

        // summary the execution result and output a log
        summarizeExecuteResult();

        // update current effective info ration
        updateEffectiveInfoRationAndUpdateMetric();

        // decide whether to snapshot or flush based on the effective info ration and throttle
        // threshold
        if (trySnapshotOrFlushMemTable()
            && safelyDeletedSearchIndex != DEFAULT_SAFELY_DELETED_SEARCH_INDEX) {
          return;
        }
        recursionTime++;
      }
    }

    private void updateEffectiveInfoRationAndUpdateMetric() {
      // calculate effective information ratio
      long costOfActiveMemTables = checkpointManager.getTotalCostOfActiveMemTables();
      MemTableInfo oldestMemTableInfo = checkpointManager.getOldestMemTableInfo();
      long avgFileSize =
          getFileNum() != 0
              ? getDiskUsage() / getFileNum()
              : config.getWalFileSizeThresholdInByte();
      long totalCost =
          oldestMemTableInfo == null
              ? costOfActiveMemTables
              : (getCurrentWALFileVersion() - oldestMemTableInfo.getFirstFileVersionId())
                  * avgFileSize;
      if (costOfActiveMemTables == 0 || totalCost == 0) {
        effectiveInfoRatio = 1.0d;
        return;
      }
      effectiveInfoRatio = (double) costOfActiveMemTables / totalCost;
      logger.debug(
          StorageEngineMessages
              .STORAGE_LOG_EFFECTIVE_INFORMATION_RATIO_IS_ACTIVE_MEMTABLES_COST_IS_D9A13DD2,
          effectiveInfoRatio,
          costOfActiveMemTables,
          totalCost);
      WRITING_METRICS.recordWALNodeEffectiveInfoRatio(identifier, effectiveInfoRatio);
    }

    private void summarizeExecuteResult() {
      logger.debug(
          StorageEngineMessages
              .STORAGE_LOG_SUCCESSFULLY_DELETE_OUTDATED_WAL_FILES_FOR_WAL_NODE_C141C741,
          successfullyDeleted.size(),
          identifier);
    }

    /** Delete obsolete wal files while recording which succeeded or failed */
    private void deleteOutdatedFilesAndUpdateMetric() {
      for (int fileArrIdx = 0; fileArrIdx < sortedWalFilesExcludingLast.length; ++fileArrIdx) {
        File currentWal = sortedWalFilesExcludingLast[fileArrIdx];
        WALFileStatus walFileStatus = WALFileUtils.parseStatusCode(currentWal.getName());
        long versionId = WALFileUtils.parseVersionId(currentWal.getName());
        // A newly registered replica may lower the boundary while this cleanup is running.
        // Check and delete under the same lock as boundary publication.
        synchronized (walRetentionLock) {
          if (canDeleteFile(fileArrIdx, walFileStatus, versionId)) {
            long fileSize = currentWal.length();
            if (org.apache.iotdb.commons.utils.FileUtils.deleteFileIfExist(currentWal)) {
              deleteFileSize += fileSize;
              buffer.removeMemTableIdsOfWal(versionId);
              successfullyDeleted.add(versionId);
            } else {
              logger.info(
                  StorageEngineMessages
                      .STORAGE_LOG_FAIL_TO_DELETE_OUTDATED_WAL_FILE_OF_WAL_NODE_1B1F2AF2,
                  currentWal,
                  identifier);
            }
          }
        }
      }
      buffer.subtractDiskUsage(deleteFileSize);
      buffer.subtractFileNum(successfullyDeleted.size());
      removeDeletedWalFilesFromCache(successfullyDeleted);
    }

    private void updateFileIndexAfterFilterSafelyDeleteIndex() {
      cachedSafelyDeletedSearchIndex = safelyDeletedSearchIndex;
      fileIndexAfterFilterSafelyDeleteIndex =
          cachedSafelyDeletedSearchIndex == DEFAULT_SAFELY_DELETED_SEARCH_INDEX
              ? sortedWalFilesExcludingLast.length
              : WALFileUtils.binarySearchFileBySearchIndex(
                  sortedWalFilesExcludingLast, cachedSafelyDeletedSearchIndex + 1);
    }

    /** Return true iff effective information ratio is too small or disk usage is too large. */
    private boolean shouldSnapshotOrFlush() {
      return effectiveInfoRatio < config.getWalMinEffectiveInfoRatio()
          || WALManager.getInstance().shouldThrottle();
    }

    /**
     * Snapshot or flush one memTable.
     *
     * @return true if snapshot or flush is executed successfully
     */
    private boolean trySnapshotOrFlushMemTable() {
      if (!shouldSnapshotOrFlush()) {
        return false;
      }
      // find oldest memTable
      MemTableInfo oldestMemTableInfo = checkpointManager.getOldestMemTableInfo();
      if (oldestMemTableInfo == null) {
        return false;
      }
      IMemTable oldestMemTable = oldestMemTableInfo.getMemTable();
      if (oldestMemTable == null) {
        return false;
      }
      // get memTable's virtual database processor
      File oldestTsFile =
          FSFactoryProducer.getFSFactory().getFile(oldestMemTableInfo.getTsFilePath());
      DataRegion dataRegion;
      try {
        dataRegion =
            StorageEngine.getInstance()
                .getDataRegion(new DataRegionId(TsFileUtils.getDataRegionId(oldestTsFile)));
      } catch (Exception e) {
        logger.error(StorageEngineMessages.FAIL_TO_GET_DATA_REGION_PROCESSOR, oldestTsFile, e);
        return false;
      }
      if (dataRegion == null) {
        return false;
      }

      // snapshot or flush memTable, flush memTable when it belongs to an old time partition, or
      // it's snapshot count or size reach threshold.
      int snapshotCount = memTableSnapshotCount.getOrDefault(oldestMemTable.getMemTableId(), 0);
      long oldestMemTableTVListsRamCost = oldestMemTable.getTVListsRamCost();
      if (TsFileUtils.getTimePartition(new File(oldestMemTableInfo.getTsFilePath()))
              < dataRegion.getLatestTimePartition()
          || snapshotCount >= config.getMaxWalMemTableSnapshotNum()
          || oldestMemTableTVListsRamCost > config.getWalMemTableSnapshotThreshold()
          // a snapshot larger than one WAL entry is refused by WALBuffer.write. With a small
          // wal_buffer_size_in_byte (the entry limit's default), the limit is below the snapshot
          // threshold, so flush right away instead of failing a snapshot first.
          || oldestMemTableTVListsRamCost > config.getWalEntrySizeLimitInByte()) {
        flushMemTable(dataRegion, oldestTsFile, oldestMemTable);
        WRITING_METRICS.recordWalFlushMemTableCount(1);
        WRITING_METRICS.recordMemTableRamWhenCauseFlush(identifier, oldestMemTableTVListsRamCost);
      } else {
        snapshotMemTable(dataRegion, oldestTsFile, oldestMemTableInfo);
      }
      return true;
    }

    private void flushMemTable(DataRegion dataRegion, File tsFile, IMemTable memTable) {
      boolean submitted = true;
      if (memTable.getFlushStatus() == FlushStatus.WORKING) {
        submitted =
            dataRegion.submitAFlushTask(
                TsFileUtils.getTimePartition(tsFile), TsFileUtils.isSequence(tsFile), memTable);
        logger.info(
            StorageEngineMessages
                .STORAGE_LOG_WAL_NODE_FLUSHES_MEMTABLE_TO_TSFILE_BECAUSE_EFFECTIVE_INFORMATION_8CC86239,
            identifier,
            memTable.getMemTableId(),
            tsFile,
            String.format("%.4f", effectiveInfoRatio),
            config.getWalMinEffectiveInfoRatio(),
            memTable.getTVListsRamCost());
      }

      // it's fine to wait until memTable has been flushed, because deleting files is not urgent.
      if (submitted || memTable.getFlushStatus() == FlushStatus.FLUSHING) {
        long sleepTime = 0;
        while (memTable.getFlushStatus() != FlushStatus.FLUSHED) {
          try {
            Thread.sleep(1_000);
            sleepTime += 1_000;
            if (sleepTime > 10_000) {
              logger.warn(StorageEngineMessages.WAITING_TOO_LONG_FOR_MEMTABLE_FLUSH);
              break;
            }
          } catch (InterruptedException e) {
            logger.warn(StorageEngineMessages.INTERRUPTED_WAITING_MEMTABLE_FLUSH);
            Thread.currentThread().interrupt();
          }
        }
      }
    }

    // synchronize memTable to make sure snapshot is made before memTable flush operation
    @SuppressWarnings("java:S2445")
    private void snapshotMemTable(DataRegion dataRegion, File tsFile, MemTableInfo memTableInfo) {
      IMemTable memTable = memTableInfo.getMemTable();

      // get dataRegion write lock to make sure no more writes to the memTable
      dataRegion.writeLock(
          "CheckpointManager$DeleteOutdatedFileTask.snapshotOrFlushOldestMemTable");
      try {
        // make sure snapshot is made before memTable flush operation
        synchronized (memTableInfo) {
          if (memTable == null || memTable.getFlushStatus() != FlushStatus.WORKING) {
            return;
          }

          // update snapshot count
          memTableSnapshotCount.compute(memTable.getMemTableId(), (k, v) -> v == null ? 1 : v + 1);
          // roll wal log writer to make sure first version id will be updated
          WALEntry rollWALFileSignal =
              new WALSignalEntry(WALEntryType.ROLL_WAL_LOG_WRITER_SIGNAL, true);
          WALFlushListener fileRolledListener = log(rollWALFileSignal);
          if (fileRolledListener.waitForResult() == Status.FAILURE) {
            logger.error(
                StorageEngineMessages.FAIL_TO_ROLL_WAL_LOG_WRITER, fileRolledListener.getCause());
            return;
          }

          // update first version id first to make sure snapshot is in the files ≥ current log
          // version
          memTableInfo.setFirstFileVersionId(buffer.getCurrentWALFileVersion());

          // log snapshot in a new .wal file
          WALEntry walEntry = new WALInfoEntry(memTable.getMemTableId(), memTable, true);
          WALFlushListener flushListener = log(walEntry);

          // wait until getting the result
          // it's low-risk to block writes awhile because this memTable accumulates slowly
          if (flushListener.waitForResult() == Status.FAILURE) {
            logger.error(
                StorageEngineMessages.FAIL_TO_SNAPSHOT_MEMTABLE, tsFile, flushListener.getCause());
            return;
          }
          logger.info(
              StorageEngineMessages
                  .STORAGE_LOG_WAL_NODE_SNAPSHOTS_MEMTABLE_TO_WAL_FILES_BECAUSE_EFFECTIVE_0A1304ED,
              identifier,
              memTable.getMemTableId(),
              String.format("%.4f", effectiveInfoRatio),
              config.getWalMinEffectiveInfoRatio(),
              memTable.getTVListsRamCost());
          WRITING_METRICS.recordMemTableRamWhenCauseSnapshot(
              identifier, memTable.getTVListsRamCost());
        }
      } finally {
        dataRegion.writeUnlock();
      }
    }

    public boolean isContainsActiveMemTable(Long versionId) {
      Set<Long> memTableIdsOfCurrentWal = buffer.getMemTableIds(versionId);
      // A null result means that the WAL is still being written or its metadata could not be read.
      // Keep the file in either case because its memTable ids are unknown.
      if (memTableIdsOfCurrentWal == null) {
        return true;
      }
      return !Collections.disjoint(
          activeMemTables.stream().map(MemTableInfo::getMemTableId).collect(Collectors.toSet()),
          memTableIdsOfCurrentWal);
    }

    private boolean canDeleteFile(long fileArrIdx, WALFileStatus walFileStatus, long versionId) {
      // Called under walRetentionLock: a cached result is reusable only for this boundary.
      if (cachedSafelyDeletedSearchIndex != safelyDeletedSearchIndex) {
        updateFileIndexAfterFilterSafelyDeleteIndex();
      }
      return (fileArrIdx < fileIndexAfterFilterSafelyDeleteIndex
              || walFileStatus == WALFileStatus.CONTAINS_NONE_SEARCH_INDEX)
          && versionId < subscriptionRetainedMinVersionId
          && !isContainsActiveMemTable(versionId);
    }
  }

  // endregion

  // region Search interfaces for consensus group
  @Override
  public void setSafelyDeletedSearchIndex(long safelyDeletedSearchIndex) {
    final boolean advanced;
    synchronized (walRetentionLock) {
      advanced = safelyDeletedSearchIndex > this.safelyDeletedSearchIndex;
      this.safelyDeletedSearchIndex = safelyDeletedSearchIndex;
    }
    // Lowering retention for a new peer cannot make any additional LOAD directory reclaimable.
    // In particular, do not run cleanup callbacks while its registration holds the write lock.
    final LongConsumer listener = this.safeDeletedSearchIndexListener;
    if (advanced && listener != null) {
      listener.accept(safelyDeletedSearchIndex);
    }
  }

  @Override
  public long getSafelyDeletedSearchIndex() {
    return safelyDeletedSearchIndex;
  }

  @Override
  public void setSafeDeletedSearchIndexListener(final LongConsumer listener) {
    this.safeDeletedSearchIndexListener = listener;
  }

  @Override
  public void setSubscriptionRetainedMinVersionId(long minVersionId) {
    this.subscriptionRetainedMinVersionId = minVersionId;
  }

  /** This iterator is not concurrency-safe, cannot read the current-writing wal file. */
  @Override
  public ReqIterator getReqIterator(long startIndex) {
    return new PlanNodeIterator(startIndex);
  }

  private class PlanNodeIterator implements ReqIterator {
    /** search index of next element */
    private long nextSearchIndex;

    /** files to search */
    private File[] filesToSearch = null;

    /** index of current searching file in the filesToSearch */
    private int currentFileIndex = -1;

    /** true means filesToSearch and currentFileIndex are outdated, call updateFilesToSearch */
    private boolean needUpdatingFilesToSearch = true;

    /** batch store insert nodes */
    private final LinkedList<IndexedConsensusRequest> insertNodes = new LinkedList<>();

    /** iterator of insertNodes */
    private ListIterator<IndexedConsensusRequest> itr = null;

    /** last broken wal file's version id */
    private long brokenFileId = -1;

    /** WAL fragments collected for nextSearchIndex but not yet complete. */
    private List<IConsensusRequest> pendingNodes = new ArrayList<>();

    /** Whether all fragments in pendingNodes have been collected. */
    private boolean pendingSearchIndexComplete = true;

    /**
     * Search index represented by pendingNodes, which may differ from nextSearchIndex after a gap.
     */
    private long pendingSearchIndex = -1;

    /** Memory occupied by pendingNodes and metadata for the pending request. */
    private long pendingMemorySize;

    private long pendingEntryLocalSeq = -1;
    private long pendingEntryPhysicalTime;
    private long pendingEntryNodeId = -1;
    private boolean pendingEntryContainsUserData;

    /** Position of the next WAL entry to read, retained when a batch ends. */
    private long resumeFileVersion = -1;

    /** Entry index within resumeFileVersion from which the next scan should continue. */
    private int resumeEntryIndex;

    /** Logical byte position of resumeEntryIndex within resumeFileVersion. */
    private long resumeLogicalPosition;

    public PlanNodeIterator(long startIndex) {
      this.nextSearchIndex = startIndex;
    }

    @Override
    public boolean hasNext() {
      if (itr != null && itr.hasNext()) {
        return true;
      }

      // clear outdated iterator
      insertNodes.clear();
      itr = null;
      if (filesToSearch == null || currentFileIndex >= filesToSearch.length - 1) {
        needUpdatingFilesToSearch = true;
      }

      // update files to search
      if (needUpdatingFilesToSearch) {
        updateFilesToSearch();
        if (needUpdatingFilesToSearch) {
          logger.debug(
              StorageEngineMessages
                  .STORAGE_LOG_UPDATE_FILE_TO_SEARCH_FAILED_THE_NEXT_SEARCH_INDEX_IS_F3DC95F3,
              nextSearchIndex);
          return false;
        }
      }

      // find file contains search index
      while (WALFileUtils.parseStatusCode(filesToSearch[currentFileIndex].getName())
          == WALFileStatus.CONTAINS_NONE_SEARCH_INDEX) {
        currentFileIndex++;
        if (currentFileIndex >= filesToSearch.length - 1) {
          needUpdatingFilesToSearch = true;
          return false;
        }
      }

      /* ------ find all nodes from all wal file ------ */

      AtomicReference<List<IConsensusRequest>> tmpNodes = new AtomicReference<>(pendingNodes);
      AtomicBoolean currentSearchIndexComplete = new AtomicBoolean(pendingSearchIndexComplete);
      AtomicBoolean notFirstFile = new AtomicBoolean(false);
      AtomicBoolean hasCollectedSufficientData = new AtomicBoolean(false);
      // V3: track writer progress metadata for current entry group
      AtomicLong currentEntryLocalSeq = new AtomicLong(pendingEntryLocalSeq);
      AtomicLong currentEntryPhysicalTime = new AtomicLong(pendingEntryPhysicalTime);
      AtomicLong currentEntryNodeId = new AtomicLong(pendingEntryNodeId);
      AtomicBoolean currentEntryContainsUserData = new AtomicBoolean(pendingEntryContainsUserData);

      AtomicLong currentSearchIndexMemorySize = new AtomicLong(pendingMemorySize);
      long memorySize = pendingMemorySize;

      // try to collect current tmpNodes to insertNodes, return true if successfully collect an
      // insert node
      Runnable tryToCollectInsertNodeAndBumpIndex =
          () -> {
            if (!tmpNodes.get().isEmpty() && currentSearchIndexComplete.get()) {
              long localSeq = currentEntryLocalSeq.get();
              IndexedConsensusRequest req =
                  (localSeq >= 0)
                      ? new IndexedConsensusRequest(nextSearchIndex, localSeq, tmpNodes.get())
                      : new IndexedConsensusRequest(nextSearchIndex, tmpNodes.get());
              req.setContainsUserData(currentEntryContainsUserData.get())
                  .setPhysicalTime(currentEntryPhysicalTime.get())
                  .setNodeId((int) currentEntryNodeId.get());
              insertNodes.add(req);
              tmpNodes.set(new ArrayList<>());
              currentEntryContainsUserData.set(false);
              currentSearchIndexMemorySize.set(0);
              nextSearchIndex++;
              if (notFirstFile.get()) {
                hasCollectedSufficientData.set(true);
              }
            }
          };

      COLLECT_FILE_LOOP:
      for (; currentFileIndex < filesToSearch.length - 1; currentFileIndex++) {
        // cannot find any in this file, so all slices of last plan node are found
        if (WALFileUtils.parseStatusCode(filesToSearch[currentFileIndex].getName())
            == WALFileStatus.CONTAINS_NONE_SEARCH_INDEX) {
          tryToCollectInsertNodeAndBumpIndex.run();
          if (currentFileIndex + 1 < filesToSearch.length) {
            resumeFileVersion =
                WALFileUtils.parseVersionId(filesToSearch[currentFileIndex + 1].getName());
            resumeEntryIndex = 0;
            resumeLogicalPosition = 0;
          }
          continue;
        }
        final long currentFileVersion =
            WALFileUtils.parseVersionId(filesToSearch[currentFileIndex].getName());
        try (WALByteBufReader walByteBufReader =
            new WALByteBufReader(filesToSearch[currentFileIndex])) {
          if (currentFileVersion == resumeFileVersion
              && !walByteBufReader.skipToEntryIndex(resumeEntryIndex, resumeLogicalPosition)) {
            // The file may have been replaced while a broken WAL file was being recovered.
            resumeEntryIndex = 0;
            resumeLogicalPosition = 0;
          }
          while (walByteBufReader.hasNext()) {
            ByteBuffer buffer = walByteBufReader.next();
            resumeFileVersion = currentFileVersion;
            resumeEntryIndex = walByteBufReader.getCurrentEntryIndex() + 1;
            resumeLogicalPosition += buffer.remaining();
            WALEntryType type = WALEntryType.valueOf(buffer.get());
            if (type.needSearch()) {
              // see WALInfoEntry#serialize, entry type + memtable id + plan node type
              buffer.position(WALInfoEntry.FIXED_SERIALIZED_SIZE + PlanNodeType.BYTES);
              final long encodedSearchIndex = buffer.getLong();
              final long currentWalEntryIndex = SearchNode.extractSearchIndex(encodedSearchIndex);
              final boolean isLastFragment = SearchNode.isLastFragment(encodedSearchIndex);
              buffer.clear();
              if (currentWalEntryIndex == -1) {
                // WAL entry of targetIndex has been fully collected, so put them into insertNodes
                tryToCollectInsertNodeAndBumpIndex.run();
              } else if (currentWalEntryIndex < nextSearchIndex) {
                // WAL entry is outdated, do nothing, continue to see next WAL entry
              } else if (currentWalEntryIndex == nextSearchIndex) {
                currentEntryLocalSeq.set(walByteBufReader.getCurrentEntryLocalSeq());
                currentEntryPhysicalTime.set(walByteBufReader.getCurrentEntryPhysicalTime());
                currentEntryNodeId.set(walByteBufReader.getCurrentEntryNodeId());
                currentEntryContainsUserData.set(
                    currentEntryContainsUserData.get() || containsUserData(type));
                if (type == WALEntryType.OBJECT_FILE_NODE) {
                  final WALEntry walEntry =
                      WALEntry.deserialize(
                          new DataInputStream(new ByteArrayInputStream(buffer.array())));
                  // The entry carries no content, only where it lives: serialize() reads it back.
                  final ObjectNode objectNode = (ObjectNode) walEntry.getValue();
                  tmpNodes.get().add(new IoTConsensusRequest(objectNode.serialize()));
                  memorySize += objectNode.getMemorySize();
                  currentSearchIndexMemorySize.addAndGet(objectNode.getMemorySize());
                } else if (type == WALEntryType.LOAD_TSFILE_CONSENSUS_NODE) {
                  final WALEntry walEntry =
                      WALEntry.deserialize(
                          new DataInputStream(new ByteArrayInputStream(buffer.array())));
                  // A lagging IoT consensus V1 follower is fed with this. The entry holds only the
                  // payload
                  // references, so the request reads the payloads back when it is sent.
                  final LoadPieceConsensusRequest loadRequest =
                      new LoadPieceConsensusRequest((LoadTsFileConsensusNode) walEntry.getValue());
                  tmpNodes.get().add(loadRequest);
                  memorySize += loadRequest.getSerializedSize();
                  currentSearchIndexMemorySize.addAndGet(loadRequest.getSerializedSize());
                } else {
                  tmpNodes.get().add(new IoTConsensusRequest(buffer));
                  memorySize += buffer.remaining();
                  currentSearchIndexMemorySize.addAndGet(buffer.remaining());
                }
                currentSearchIndexComplete.set(isLastFragment);
                if (isLastFragment) {
                  tryToCollectInsertNodeAndBumpIndex.run();
                }
              } else {
                // currentWalEntryIndex > targetIndex
                // WAL entry of targetIndex has been fully collected, put them into insertNodes
                tryToCollectInsertNodeAndBumpIndex.run();
                if (!currentSearchIndexComplete.get()) {
                  // Do not combine a partial entry with the next search index.
                  memorySize -= currentSearchIndexMemorySize.get();
                  tmpNodes.set(new ArrayList<>());
                  currentEntryContainsUserData.set(false);
                  currentSearchIndexComplete.set(true);
                  currentSearchIndexMemorySize.set(0);
                }
                if (currentWalEntryIndex != nextSearchIndex) {
                  logger.warn(
                      StorageEngineMessages
                          .STORAGE_LOG_THE_SEARCH_INDEX_OF_NEXT_WAL_ENTRY_SHOULD_BE_BUT_ACTUALLY_177BF8AF,
                      nextSearchIndex,
                      currentWalEntryIndex);
                  nextSearchIndex = currentWalEntryIndex;
                }
                currentEntryLocalSeq.set(walByteBufReader.getCurrentEntryLocalSeq());
                currentEntryPhysicalTime.set(walByteBufReader.getCurrentEntryPhysicalTime());
                currentEntryNodeId.set(walByteBufReader.getCurrentEntryNodeId());
                currentEntryContainsUserData.set(
                    currentEntryContainsUserData.get() || containsUserData(type));
                if (type == WALEntryType.OBJECT_FILE_NODE) {
                  final WALEntry walEntry =
                      WALEntry.deserialize(
                          new DataInputStream(new ByteArrayInputStream(buffer.array())));
                  // The entry carries no content, only where it lives: serialize() reads it back.
                  final ObjectNode objectNode = (ObjectNode) walEntry.getValue();
                  tmpNodes.get().add(new IoTConsensusRequest(objectNode.serialize()));
                  memorySize += objectNode.getMemorySize();
                  currentSearchIndexMemorySize.addAndGet(objectNode.getMemorySize());
                } else if (type == WALEntryType.LOAD_TSFILE_CONSENSUS_NODE) {
                  final WALEntry walEntry =
                      WALEntry.deserialize(
                          new DataInputStream(new ByteArrayInputStream(buffer.array())));
                  // A lagging IoT consensus V1 follower is fed with this. The entry holds only the
                  // payload
                  // references, so the request reads the payloads back when it is sent.
                  final LoadPieceConsensusRequest loadRequest =
                      new LoadPieceConsensusRequest((LoadTsFileConsensusNode) walEntry.getValue());
                  tmpNodes.get().add(loadRequest);
                  memorySize += loadRequest.getSerializedSize();
                  currentSearchIndexMemorySize.addAndGet(loadRequest.getSerializedSize());
                } else {
                  tmpNodes.get().add(new IoTConsensusRequest(buffer));
                  memorySize += buffer.remaining();
                  currentSearchIndexMemorySize.addAndGet(buffer.remaining());
                }
                currentSearchIndexComplete.set(isLastFragment);
                if (isLastFragment) {
                  tryToCollectInsertNodeAndBumpIndex.run();
                }
              }
            } else {
              tryToCollectInsertNodeAndBumpIndex.run();
            }
            // A single logical request may exceed walBufferSize. This is a known boundary, and
            // the request is kept intact until all of its fragments have been read.
            if (memorySize > config.getWalBufferSize()) {
              tryToCollectInsertNodeAndBumpIndex.run();
            }
            if ((memorySize > config.getWalBufferSize() && currentSearchIndexComplete.get())
                || hasCollectedSufficientData.get()) {
              break COLLECT_FILE_LOOP;
            }
          }
        } catch (Exception e) {
          brokenFileId = WALFileUtils.parseVersionId(filesToSearch[currentFileIndex].getName());
          logger.error(
              StorageEngineMessages
                  .STORAGE_LOG_FAIL_TO_READ_WAL_FROM_WAL_FILE_SKIP_THIS_FILE_06A3B079,
              filesToSearch[currentFileIndex],
              e);
        }
        if (currentFileIndex + 1 < filesToSearch.length) {
          resumeFileVersion =
              WALFileUtils.parseVersionId(filesToSearch[currentFileIndex + 1].getName());
          resumeEntryIndex = 0;
          resumeLogicalPosition = 0;
        }
        notFirstFile.set(true);
      }

      // update file index and version id
      if (currentFileIndex >= filesToSearch.length - 1) {
        needUpdatingFilesToSearch = true;
        resumeFileVersion =
            WALFileUtils.parseVersionId(filesToSearch[filesToSearch.length - 1].getName());
        resumeEntryIndex = 0;
        resumeLogicalPosition = 0;
      }

      pendingNodes = tmpNodes.get();
      pendingSearchIndexComplete = currentSearchIndexComplete.get();
      pendingSearchIndex = pendingNodes.isEmpty() ? -1 : nextSearchIndex;
      pendingMemorySize = currentSearchIndexMemorySize.get();
      pendingEntryLocalSeq = currentEntryLocalSeq.get();
      pendingEntryPhysicalTime = currentEntryPhysicalTime.get();
      pendingEntryNodeId = currentEntryNodeId.get();
      pendingEntryContainsUserData = currentEntryContainsUserData.get();

      // update iterator
      if (!insertNodes.isEmpty()) {
        itr = insertNodes.listIterator();
        return true;
      }
      return false;
    }

    private boolean containsUserData(WALEntryType type) {
      return type == WALEntryType.INSERT_ROW_NODE
          || type == WALEntryType.INSERT_TABLET_NODE
          || type == WALEntryType.INSERT_ROWS_NODE
          || type == WALEntryType.OBJECT_FILE_NODE;
    }

    @Override
    public IndexedConsensusRequest next() {
      if (itr == null && !hasNext()) {
        throw new NoSuchElementException();
      }

      IndexedConsensusRequest request = itr.next();
      nextSearchIndex = request.getSearchIndex() + 1;
      if (pendingSearchIndex >= 0 && !itr.hasNext()) {
        nextSearchIndex = pendingSearchIndex;
      }
      return request;
    }

    @Override
    public void waitForNextReady() throws InterruptedException {
      boolean walFileRolled = false;
      long bufferLastSearchIndex = 0;
      while (!hasNext()) {
        if (!walFileRolled) {
          boolean timeout =
              !buffer.waitForRollFile(WAIT_FOR_NEXT_WAL_ENTRY_TIMEOUT_IN_SEC, TimeUnit.SECONDS);
          if (timeout) {
            bufferLastSearchIndex = buffer.getCurrentSearchIndex();
            logger.info(
                StorageEngineMessages
                    .STORAGE_LOG_TIMEOUT_WHEN_WAITING_FOR_NEXT_WAL_ENTRY_READY_EXECUTE_ROLLWALFILE_FEE9700E,
                bufferLastSearchIndex,
                nextSearchIndex);
            rollWALFile();
            walFileRolled = true;
          }
        } else {
          // only wait when the search index of the buffer remains the same as the previous check
          long finalBufferLastSearchIndex = bufferLastSearchIndex;
          buffer.waitForRollFile(buf -> buf.getCurrentSearchIndex() == finalBufferLastSearchIndex);
        }
      }
    }

    @Override
    public void waitForNextReady(long time, TimeUnit unit)
        throws InterruptedException, TimeoutException {
      if (!hasNext()) {
        boolean timeout = !buffer.waitForRollFile(time, unit);
        if (timeout && !hasNext()) {
          throw new TimeoutException();
        }
      }
    }

    @Override
    public void skipTo(long targetIndex) {
      if (targetIndex < nextSearchIndex) {
        logger.warn(
            StorageEngineMessages
                .STORAGE_LOG_SKIP_FROM_TO_IT_S_A_DANGEROUS_OPERATION_BECAUSE_INSERT_PLAN_9283DC91,
            nextSearchIndex,
            targetIndex,
            targetIndex);
      }

      if (itr != null
          && itr.hasNext()
          && insertNodes.get(itr.nextIndex()).getSearchIndex() <= targetIndex
          && targetIndex <= insertNodes.getLast().getSearchIndex()) {
        while (itr.hasNext()) {
          IndexedConsensusRequest request = itr.next();
          if (targetIndex == request.getSearchIndex()) {
            itr.previous();
            nextSearchIndex = targetIndex;
            return;
          }
        }
      }

      reset();
      nextSearchIndex = targetIndex;
    }

    /** Reset all params except nextSearchIndex */
    private void reset() {
      insertNodes.clear();
      itr = null;
      filesToSearch = null;
      currentFileIndex = -1;
      brokenFileId = -1;
      needUpdatingFilesToSearch = true;
      pendingNodes.clear();
      pendingSearchIndexComplete = true;
      pendingSearchIndex = -1;
      pendingMemorySize = 0;
      pendingEntryLocalSeq = -1;
      pendingEntryPhysicalTime = 0;
      pendingEntryNodeId = -1;
      pendingEntryContainsUserData = false;
      resumeFileVersion = -1;
      resumeEntryIndex = 0;
      resumeLogicalPosition = 0;
    }

    private void updateFilesToSearch() {
      File[] filesToSearch = getSortedWalFiles();
      int fileIndex = -1;
      if (resumeFileVersion >= 0) {
        int low = 0;
        int high = filesToSearch.length - 1;
        while (low < high) {
          int mid = (low + high) >>> 1;
          if (WALFileUtils.parseVersionId(filesToSearch[mid].getName()) < resumeFileVersion) {
            low = mid + 1;
          } else {
            high = mid;
          }
        }
        if (low < filesToSearch.length - 1) {
          fileIndex = low;
          if (WALFileUtils.parseVersionId(filesToSearch[fileIndex].getName()) > resumeFileVersion) {
            resumeEntryIndex = 0;
            resumeLogicalPosition = 0;
          }
        }
        if (fileIndex < 0) {
          this.filesToSearch = filesToSearch;
          this.currentFileIndex = filesToSearch.length - 1;
          this.needUpdatingFilesToSearch = true;
          return;
        }
      } else {
        fileIndex = WALFileUtils.binarySearchFileBySearchIndex(filesToSearch, nextSearchIndex);
      }
      logger.debug(
          StorageEngineMessages.STORAGE_LOG_SEARCHINDEX_RESULT_FILES_6151DCEB,
          nextSearchIndex,
          fileIndex,
          filesToSearch);
      // (xingtanzjr) When the target entry does not exist, the reader will return minimum one whose
      // searchIndex is larger than target searchIndex
      if (fileIndex == -1) {
        fileIndex = 0;
      }
      // skip broken files
      while (fileIndex < filesToSearch.length - 1
          && WALFileUtils.parseVersionId(filesToSearch[fileIndex].getName()) <= brokenFileId) {
        fileIndex++;
      }
      if (filesToSearch != null
          && (fileIndex >= 0 && fileIndex < filesToSearch.length - 1)) { // possible to find next
        this.filesToSearch = filesToSearch;
        this.currentFileIndex = fileIndex;
        this.needUpdatingFilesToSearch = false;
      } else { // impossible to find next
        this.filesToSearch = null;
        this.currentFileIndex = -1;
        this.needUpdatingFilesToSearch = true;
      }
    }
  }

  @Override
  public long getCurrentSearchIndex() {
    return buffer.getCurrentSearchIndex();
  }

  @Override
  public long getMaxWriterPhysicalTime() {
    return WALFileUtils.getMaxWriterPhysicalTime(
        logDirectory, buffer.getCurrentWALMetaDataSnapshot());
  }

  /** Returns a version that changes after a batch containing replicated WAL entries is flushed. */
  public long getReplicatedWalVersion() {
    return buffer.getReplicatedWalVersion();
  }

  @Override
  public long getCurrentWALFileVersion() {
    return buffer.getCurrentWALFileVersion();
  }

  public WALMetaData getCurrentWALMetaDataSnapshot() {
    return buffer.getCurrentWALMetaDataSnapshot();
  }

  public WALMetaData getWALMetaDataSnapshot(final long fileVersionId) {
    return buffer.getWALMetaDataSnapshot(fileVersionId);
  }

  @Override
  public long getTotalSize() {
    return WALManager.getInstance().getTotalDiskUsage();
  }

  @Override
  public long getRegionDiskUsage() {
    return buffer.getDiskUsage();
  }

  @Override
  public long getSearchIndexToFreeAtLeast(long bytesToFree) {
    return getDeletionBoundToFreeAtLeast(bytesToFree).left;
  }

  @Override
  public Pair<Long, Long> getDeletionBoundToFreeAtLeast(long bytesToFree) {
    if (bytesToFree <= 0) {
      return new Pair<>(DEFAULT_SAFELY_DELETED_SEARCH_INDEX, 0L);
    }
    File[] walFiles = getSortedWalFiles();
    if (walFiles == null || walFiles.length <= 1) {
      // No files or only the current-writing file — cannot free anything
      return new Pair<>(DEFAULT_SAFELY_DELETED_SEARCH_INDEX, 0L);
    }
    // Exclude the last file (currently being written)
    long accumulated = 0;
    for (int i = 0; i < walFiles.length - 1; i++) {
      accumulated += walFiles[i].length();
      if (accumulated >= bytesToFree) {
        // The next file's startSearchIndex is the boundary: everything before it can be deleted
        if (i + 1 < walFiles.length) {
          return new Pair<>(
              WALFileUtils.parseStartSearchIndex(walFiles[i + 1].getName()),
              WALFileUtils.parseVersionId(walFiles[i + 1].getName()));
        }
        break;
      }
    }
    // Could not free enough even by deleting all non-current files — allow deleting all
    return new Pair<>(Long.MAX_VALUE, Long.MAX_VALUE);
  }

  @Override
  public long getVersionIdToFreeAtLeast(long bytesToFree) {
    return getDeletionBoundToFreeAtLeast(bytesToFree).right;
  }

  @Override
  public long getSearchIndexToFreeBeforeTimestamp(long cutoffTimeMs) {
    return getDeletionBoundBeforeTimestamp(cutoffTimeMs).left;
  }

  @Override
  public Pair<Long, Long> getDeletionBoundBeforeTimestamp(long cutoffTimeMs) {
    File[] walFiles = getSortedWalFiles();
    if (walFiles == null || walFiles.length <= 1) {
      return new Pair<>(Long.MIN_VALUE + 1, 0L);
    }
    int expiredPrefixLength = countExpiredRolledWalFiles(walFiles, cutoffTimeMs);
    if (expiredPrefixLength == 0) {
      return new Pair<>(Long.MIN_VALUE + 1, 0L);
    }
    if (expiredPrefixLength >= walFiles.length - 1) {
      return new Pair<>(Long.MAX_VALUE, Long.MAX_VALUE);
    }
    return new Pair<>(
        WALFileUtils.parseStartSearchIndex(walFiles[expiredPrefixLength].getName()),
        WALFileUtils.parseVersionId(walFiles[expiredPrefixLength].getName()));
  }

  @Override
  public long getVersionIdToFreeBeforeTimestamp(long cutoffTimeMs) {
    return getDeletionBoundBeforeTimestamp(cutoffTimeMs).right;
  }

  private int countExpiredRolledWalFiles(File[] walFiles, long cutoffTimeMs) {
    int expiredPrefixLength = 0;
    for (int i = 0; i < walFiles.length - 1; i++) {
      if (walFiles[i].lastModified() < cutoffTimeMs) {
        expiredPrefixLength++;
      } else {
        break;
      }
    }
    return expiredPrefixLength;
  }

  // endregion

  @Override
  public void close() {
    buffer.close();
  }

  public String getIdentifier() {
    return identifier;
  }

  public File getLogDirectory() {
    return logDirectory;
  }

  public File[] getSortedWalFilesSnapshot() {
    final File[] walFiles = getSortedWalFiles();
    return walFiles == null ? null : Arrays.copyOf(walFiles, walFiles.length);
  }

  @TestOnly
  File[] getCachedSortedWalFiles() {
    return sortedWalFilesCache == null
        ? null
        : Arrays.copyOf(sortedWalFilesCache, sortedWalFilesCache.length);
  }

  @TestOnly
  File[] getSortedWalFilesForTest() {
    return getSortedWalFilesSnapshot();
  }

  /** Get the .wal file starts with the specified version id */
  public File getWALFile(long versionId) throws FileNotFoundException {
    return WALFileUtils.getWALFile(logDirectory, versionId);
  }

  /** Return true when all wal entries all consumed and flushed */
  public boolean isAllWALEntriesConsumed() {
    return buffer.isAllWALEntriesConsumed();
  }

  /** Roll wal file */
  public void rollWALFile() {
    WALEntry rollWALFileSignal = new WALSignalEntry(WALEntryType.ROLL_WAL_LOG_WRITER_SIGNAL, true);
    WALFlushListener walFlushListener = log(rollWALFileSignal);
    if (!deleted && walFlushListener.waitForResult() == AbstractResultListener.Status.FAILURE) {
      logger.error(
          StorageEngineMessages
              .STORAGE_LOG_FAIL_TO_TRIGGER_ROLLING_WAL_NODE_S_WAL_FILE_LOG_WRITER_D1E595DC,
          identifier,
          walFlushListener.getCause());
    }
  }

  public long getDiskUsage() {
    return buffer.getDiskUsage();
  }

  public long getFileNum() {
    return buffer.getFileNum();
  }

  public int getRegionId(long memtableId) {
    return checkpointManager.getRegionId(memtableId);
  }

  @TestOnly
  long getCurrentLogVersion() {
    return buffer.getCurrentWALFileVersion();
  }

  @TestOnly
  CheckpointManager getCheckpointManager() {
    return checkpointManager;
  }

  @TestOnly
  public void setBufferSize(int size) {
    buffer.setBufferSize(size);
  }

  @TestOnly
  public WALBuffer getWALBuffer() {
    return buffer;
  }
}
