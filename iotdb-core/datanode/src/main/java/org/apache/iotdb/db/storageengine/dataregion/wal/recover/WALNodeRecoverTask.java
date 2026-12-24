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

package org.apache.iotdb.db.storageengine.dataregion.wal.recover;

import org.apache.iotdb.commons.file.SystemFileFactory;
import org.apache.iotdb.commons.utils.FileUtils;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.SearchNode;
import org.apache.iotdb.db.service.metrics.DataNodeExceptionMetrics;
import org.apache.iotdb.db.storageengine.dataregion.memtable.AbstractMemTable;
import org.apache.iotdb.db.storageengine.dataregion.wal.WALManager;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntry;
import org.apache.iotdb.db.storageengine.dataregion.wal.checkpoint.MemTableInfo;
import org.apache.iotdb.db.storageengine.dataregion.wal.exception.BrokenWALFileException;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALByteBufReader;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALFormatException;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALFormats;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALMetaData;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALReader;
import org.apache.iotdb.db.storageengine.dataregion.wal.recover.file.UnsealedTsFileRecoverPerformer;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.CheckpointFileUtils;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileStatus;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.iotdb.consensus.iot.log.ConsensusReqReader.DEFAULT_SEARCH_INDEX;
import static org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileUtils.getTsFileRelativePath;

/** This task is responsible for the recovery of one wal node. */
public class WALNodeRecoverTask implements Runnable {
  private static final Logger logger = LoggerFactory.getLogger(WALNodeRecoverTask.class);
  private static final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
  private static final WALRecoverManager walRecoverManager = WALRecoverManager.getInstance();

  // this directory store one wal node's .wal and .checkpoint files
  private final File logDirectory;
  // latch to collect all nodes' recovery end information
  private final CountDownLatch allNodesRecoveredLatch;
  // version id of first valid .wal file
  private long firstValidVersionId = Long.MAX_VALUE;
  private Map<Long, MemTableInfo> memTableId2Info;
  private final Map<Long, UnsealedTsFileRecoverPerformer> memTableId2RecoverPerformer =
      new HashMap<>();
  private final Map<String, UnsealedTsFileRecoverPerformer> tsFilePath2RecoverPerformer =
      new HashMap<>();
  private final Set<UnsealedTsFileRecoverPerformer> failedRecoverPerformers = new HashSet<>();
  private boolean recoveryFailed;

  public WALNodeRecoverTask(File logDirectory, CountDownLatch allNodesRecoveredLatch) {
    this.logDirectory = logDirectory;
    this.allNodesRecoveredLatch = allNodesRecoveredLatch;
  }

  @Override
  public void run() {
    try {
      validateFilesBeforeRecovery();
      recoverNode();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } finally {
      allNodesRecoveredLatch.countDown();
    }
  }

  private void validateFilesBeforeRecovery() throws IOException {
    File[] walFiles = WALFileUtils.listAllWALFiles(logDirectory);
    File[] checkpoints = CheckpointFileUtils.listAllCheckpointFiles(logDirectory);
    if (walFiles != null) {
      for (File file : walFiles) {
        WALFormats.validateForRecovery(file);
      }
    }
    if (checkpoints != null) {
      for (File file : checkpoints) {
        WALFormats.validateForRecovery(file);
      }
    }
  }

  private void recoverNode() {
    logger.info(StorageEngineMessages.START_RECOVERING_WAL_NODE_IN_DIR, logDirectory);

    long[] indexInfo;
    try {
      recoverInfoFromCheckpoints();
      indexInfo = readLastFileInfoAndRepairIt();
      recoverTsFiles();
    } catch (Exception e) {
      recoveryFailed = true;
      WALManager.getInstance().markRecoveryFailed(logDirectory.getName(), e);
      for (UnsealedTsFileRecoverPerformer recoverPerformer : tsFilePath2RecoverPerformer.values()) {
        if (failedRecoverPerformers.add(recoverPerformer)) {
          recoverPerformer.getRecoverListener().fail(e);
        }
      }
      if (WALFormatException.isFatal(e)) {
        throw new IllegalStateException(e);
      }
      return;
    } finally {
      for (UnsealedTsFileRecoverPerformer recoverPerformer : tsFilePath2RecoverPerformer.values()) {
        try {
          if (recoveryFailed || !recoverPerformer.canWrite()) {
            recoverPerformer.close();
          }
        } catch (Exception e) {
          // continue
        }
      }
      if (recoveryFailed) {
        logger.warn(
            StorageEngineMessages
                .LOG_WAL_NODE_RECOVERY_IN_ARG_WAS_INCOMPLETE_RETAINING_WAL_AND_CHECKPOINT_FILES_FOR_RETRY_48C1F7BF,
            logDirectory);
      }
    }

    if (recoveryFailed) {
      return;
    }
    long lastVersionId = indexInfo[0];
    long lastSearchIndex = indexInfo[1];
    deleteRecoveredCheckpoints(CheckpointFileUtils.listCheckpointCandidates(logDirectory));
    if (config.getDataRegionConsensusProtocolClass().equals(ConsensusFactory.IOT_CONSENSUS)) {
      // delete checkpoint info to avoid repeated recover
      deleteRecoveredCheckpoints(CheckpointFileUtils.listAllCheckpointFiles(logDirectory));
      // register wal node
      WALManager.getInstance()
          .registerWALNode(
              logDirectory.getName(),
              logDirectory.getAbsolutePath(),
              lastVersionId + 1,
              lastSearchIndex);
      logger.info(
          StorageEngineMessages
              .STORAGE_LOG_SUCCESSFULLY_RECOVER_WAL_NODE_IN_THE_DIRECTORY_ADD_THIS_FA6ADE22,
          logDirectory);
    } else {
      if (cleanupRecoveredDirectory(logDirectory)) {
        logger.info(
            StorageEngineMessages
                .STORAGE_LOG_SUCCESSFULLY_RECOVER_WAL_NODE_IN_THE_DIRECTORY_SO_DELETE_A17892D9,
            logDirectory);
      }
    }

    // IoTConsensusV2 will not only delete WAL node folder, but also register WAL node.
    if (config.getDataRegionConsensusProtocolClass().equals(ConsensusFactory.IOT_CONSENSUS_V2)) {
      // register wal node
      WALManager.getInstance()
          .registerWALNode(
              logDirectory.getName(),
              logDirectory.getAbsolutePath(),
              lastVersionId + 1,
              lastSearchIndex);
      logger.info(
          StorageEngineMessages
              .STORAGE_LOG_SUCCESSFULLY_RECOVER_WAL_NODE_IN_THE_DIRECTORY_ADD_THIS_FA6ADE22,
          logDirectory);
    }
  }

  private static void deleteRecoveredCheckpoints(File[] checkpointFiles) {
    if (checkpointFiles == null) {
      return;
    }
    for (File checkpointFile : checkpointFiles) {
      try {
        Files.deleteIfExists(checkpointFile.toPath());
      } catch (IOException e) {
        logger.error(StorageEngineMessages.ERROR_DELETE_CHECKPOINT_FILE, checkpointFile, e);
      }
    }
  }

  private long[] readLastFileInfoAndRepairIt() {
    File[] walFiles = WALFileUtils.listAllWALFiles(logDirectory);
    if (walFiles == null || walFiles.length == 0) {
      return new long[] {0L, 0L};
    }
    // get last search index from last wal file
    WALFileUtils.ascSortByVersionId(walFiles);
    File lastWALFile = walFiles[walFiles.length - 1];
    long lastVersionId = WALFileUtils.parseVersionId(lastWALFile.getName());
    long lastSearchIndex = WALFileUtils.parseStartSearchIndex(lastWALFile.getName());
    WALMetaData metaData = new WALMetaData(lastSearchIndex, new ArrayList<>(), new HashSet<>());
    WALFileStatus fileStatus = WALFileStatus.CONTAINS_NONE_SEARCH_INDEX;
    try (WALReader walReader = new WALReader(lastWALFile, true)) {
      long previousLogicalOffset = 0;
      while (walReader.hasNext()) {
        WALEntry walEntry = walReader.next();
        long searchIndex = DEFAULT_SEARCH_INDEX;
        if (walEntry.getType().needSearch()) {
          SearchNode searchNode = (SearchNode) walEntry.getValue();
          if (searchNode.getSearchIndex() != SearchNode.NO_CONSENSUS_INDEX) {
            searchIndex = searchNode.getSearchIndex();
            lastSearchIndex = Math.max(lastSearchIndex, searchNode.getSearchIndex());
            fileStatus = WALFileStatus.CONTAINS_SEARCH_INDEX;
          }
        }
        metaData.setTruncateOffSet(walReader.getWALCurrentReadOffset());
        long logicalOffset = walReader.getLogicalReadOffset();
        // Legacy entries may serialize differently in this version; retain their on-disk sizes.
        metaData.add(
            Math.toIntExact(logicalOffset - previousLogicalOffset),
            searchIndex,
            walEntry.getMemTableId());
        previousLogicalOffset = logicalOffset;
      }
    } catch (Exception e) {
      if (WALFormatException.isFatal(e)) {
        throw new IllegalStateException(e);
      }
      logger.warn(StorageEngineMessages.FAIL_TO_READ_WAL_LOGS_SKIP, lastWALFile, e);
    }
    // make sure last wal file is correct
    if (!repairWalFileIfBroken(lastWALFile, metaData)) {
      return new long[] {lastVersionId, lastSearchIndex};
    }
    // rename last wal file when file status are inconsistent
    if (WALFileUtils.parseStatusCode(lastWALFile.getName()) != fileStatus) {
      String targetName =
          WALFileUtils.getLogFileName(
              WALFileUtils.parseVersionId(lastWALFile.getName()),
              WALFileUtils.parseStartSearchIndex(lastWALFile.getName()),
              fileStatus);
      if (!lastWALFile.renameTo(SystemFileFactory.INSTANCE.getFile(logDirectory, targetName))) {
        logger.error(StorageEngineMessages.FAIL_TO_RENAME_FILE, lastWALFile, targetName);
      }
    }
    return new long[] {lastVersionId, lastSearchIndex};
  }

  /** Clears recovered logs but retains quarantined files for diagnosis across restarts. */
  static boolean cleanupRecoveredDirectory(File directory) {
    File[] quarantined =
        directory.listFiles((dir, name) -> name.matches(".*\\.wal\\.broken(?:\\.\\d+)?"));
    if (quarantined == null) {
      return false;
    }
    if (quarantined.length == 0) {
      FileUtils.deleteFileOrDirectory(directory);
      return true;
    }
    File[] logs =
        directory.listFiles(
            (dir, name) ->
                WALFileUtils.walFilenameFilter(dir, name)
                    || CheckpointFileUtils.checkpointFilenameFilter(dir, name));
    if (logs != null) {
      for (File log : logs) {
        FileUtils.deleteFileOrDirectory(log);
      }
    }
    return false;
  }

  private static boolean repairWalFileIfBroken(File walFile, WALMetaData metaData) {
    WALRepairWriter walRepairWriter = new WALRepairWriter(walFile);
    try {
      return walRepairWriter.repair(metaData);
    } catch (IOException e) {
      if (WALFormatException.isFatal(e)) {
        throw new IllegalStateException(e);
      }
      logger.error(StorageEngineMessages.FAIL_TO_RECOVER_WAL_METADATA, walFile, e);
      DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e);
      return false;
    }
  }

  private void recoverInfoFromCheckpoints() throws WALFormatException {
    // parse memTables information
    CheckpointRecoverUtils.CheckpointInfo info =
        CheckpointRecoverUtils.recoverMemTableInfo(logDirectory);
    if (!info.getUnresolvedMemTableIds().isEmpty()) {
      validateCheckpointGap(info.getUnresolvedMemTableIds());
    }
    memTableId2Info = info.getMemTableId2Info();
    // update init memTable id
    long maxMemTableId = info.getMaxMemTableId();
    AtomicLong memTableIdCounter = AbstractMemTable.memTableIdCounter;
    long oldVal = memTableIdCounter.get();
    while (maxMemTableId > oldVal) {
      if (!memTableIdCounter.compareAndSet(oldVal, maxMemTableId)) {
        oldVal = memTableIdCounter.get();
      }
    }
    // Claim each TsFile's performer once and route all of its active memTables to it.
    for (MemTableInfo memTableInfo : memTableId2Info.values()) {
      firstValidVersionId = Math.min(firstValidVersionId, memTableInfo.getFirstFileVersionId());

      File tsFile = new File(memTableInfo.getTsFilePath());
      try {
        String relativePath = getTsFileRelativePath(tsFile.getCanonicalPath());
        UnsealedTsFileRecoverPerformer recoverPerformer =
            tsFilePath2RecoverPerformer.computeIfAbsent(
                relativePath, walRecoverManager::removeRecoverPerformer);
        if (recoverPerformer != null) {
          memTableId2RecoverPerformer.put(memTableInfo.getMemTableId(), recoverPerformer);
        }
      } catch (IOException e) {
        logger.error(StorageEngineMessages.FAIL_TO_REMOVE_RECOVER_PERFORMER, tsFile, e);
      }
    }
  }

  // Check all WALs before repair or replay. An unresolved memtable can predate firstValidVersionId.
  private void validateCheckpointGap(Set<Long> unresolvedMemTableIds) throws WALFormatException {
    File[] walFiles = WALFileUtils.listAllWALFiles(logDirectory);
    if (walFiles == null) {
      throw new WALFormatException(
          String.format(
              StorageEngineMessages
                  .EXCEPTION_CANNOT_CHECK_ARG_FOR_WAL_RECORDS_AFFECTED_BY_A_CHECKPOINT_VERSION_GAP_3B9B7385,
              logDirectory));
    }
    for (File walFile : walFiles) {
      Set<Long> ids;
      try {
        ids = readMemTableIds(walFile);
      } catch (IOException | RuntimeException e) {
        throw new WALFormatException(
            String.format(
                StorageEngineMessages
                    .EXCEPTION_CANNOT_CHECK_ARG_FOR_WAL_RECORDS_AFFECTED_BY_A_CHECKPOINT_VERSION_GAP_3B9B7385,
                walFile),
            e);
      }
      for (long id : ids) {
        if (unresolvedMemTableIds.contains(id)) {
          throw new WALFormatException(
              String.format(
                  StorageEngineMessages
                      .EXCEPTION_CANNOT_RECOVER_WAL_FILE_ARG_BECAUSE_A_CHECKPOINT_VERSION_GAP_LEAVES_THE_FLUSH_STATUS_OF_MEMTABLE_ARG_UNKNOWN_ECC37DA9,
                  walFile,
                  id));
        }
      }
    }
  }

  private static Set<Long> readMemTableIds(File walFile) throws IOException {
    try (FileChannel channel = FileChannel.open(walFile.toPath())) {
      return WALMetaData.readFromWALFileWithoutRecovery(walFile, channel).getMemTablesId();
    } catch (BrokenWALFileException missingFooter) {
      // An active WAL may lack a footer. Inspect the entries without repairing or quarantining it.
      try (WALReader reader = new WALReader(walFile, true)) {
        Set<Long> ids = new HashSet<>();
        while (reader.hasNext()) {
          ids.add(reader.next().getMemTableId());
        }
        if (reader.isFileCorrupted()) {
          throw missingFooter;
        }
        return ids;
      }
    }
  }

  private void recoverTsFiles() {
    if (tsFilePath2RecoverPerformer.isEmpty()) {
      return;
    }
    // make preparation for recovery
    for (UnsealedTsFileRecoverPerformer recoverPerformer : tsFilePath2RecoverPerformer.values()) {
      try {
        recoverPerformer.startRecovery();
      } catch (Exception e) {
        recoveryFailed = true;
        WALManager.getInstance().markRecoveryFailed(logDirectory.getName(), e);
        failedRecoverPerformers.add(recoverPerformer);
        recoverPerformer.getRecoverListener().fail(e);
        if (WALFormatException.isFatal(e)) {
          throw new IllegalStateException(e);
        }
      }
    }
    // find all valid .wal files
    File[] walFiles =
        logDirectory.listFiles(
            (dir, name) ->
                WALFileUtils.walFilenameFilter(dir, name)
                    && WALFileUtils.parseVersionId(name) >= firstValidVersionId);
    if (walFiles == null) {
      endRecovery();
      return;
    }
    // asc sort by version id
    WALFileUtils.ascSortByVersionId(walFiles);
    // read .wal files and redo logs
    for (int i = 0; i < walFiles.length; ++i) {
      File walFile = walFiles[i];
      try (WALByteBufReader reader = new WALByteBufReader(walFile)) {
        if (Collections.disjoint(memTableId2Info.keySet(), reader.getMetaData().getMemTablesId())) {
          continue;
        }
        while (reader.hasNext()) {
          ByteBuffer buffer = reader.next();
          // see WALInfoEntry#serialize, entry type
          buffer.position(Byte.BYTES);
          long memTableId = buffer.getLong();
          UnsealedTsFileRecoverPerformer recoverPerformer =
              memTableId2RecoverPerformer.get(memTableId);
          if (!memTableId2Info.containsKey(memTableId)
              || failedRecoverPerformers.contains(recoverPerformer)) {
            continue;
          }
          buffer.clear();
          WALEntry walEntry =
              WALEntry.deserialize(new DataInputStream(new ByteArrayInputStream(buffer.array())));
          if (recoverPerformer != null) {
            recoverPerformer.redoLog(walEntry);
          } else {
            logger.debug(
                StorageEngineMessages
                    .STORAGE_LOG_FAIL_TO_FIND_TSFILE_RECOVER_PERFORMER_FOR_WAL_ENTRY_IN_TSFILE_ED4EF3E7,
                walFile);
          }
        }
      } catch (BrokenWALFileException e) {
        logger.warn(
            StorageEngineMessages
                .STORAGE_LOG_FAIL_TO_READ_MEMTABLE_IDS_FROM_THE_WAL_FILE_OF_WAL_NODE_5325B5AB,
            walFile.getAbsoluteFile(),
            logDirectory.getName(),
            e);
      } catch (IOException e) {
        if (WALFormatException.isFatal(e)) {
          throw new IllegalStateException(e);
        }
        logger.warn(
            StorageEngineMessages
                .STORAGE_LOG_FAIL_TO_READ_MEMTABLE_IDS_FROM_THE_WAL_FILE_OF_WAL_NODE_FBCE8D93,
            walFile.getAbsoluteFile(),
            e);
      } catch (Exception e) {
        if (WALFormatException.isFatal(e)) {
          throw new IllegalStateException(e);
        }
        logger.warn(StorageEngineMessages.FAIL_TO_READ_WAL_LOGS_SKIP, walFile, e);
      }
    }
    endRecovery();
  }

  private void endRecovery() {
    // end recovering all recover performers
    for (UnsealedTsFileRecoverPerformer recoverPerformer : tsFilePath2RecoverPerformer.values()) {
      if (failedRecoverPerformers.contains(recoverPerformer)) {
        continue;
      }
      try {
        recoverPerformer.endRecovery();
        recoverPerformer.getRecoverListener().succeed();
      } catch (Exception e) {
        recoveryFailed = true;
        WALManager.getInstance().markRecoveryFailed(logDirectory.getName(), e);
        failedRecoverPerformers.add(recoverPerformer);
        recoverPerformer.getRecoverListener().fail(e);
        if (WALFormatException.isFatal(e)) {
          throw new IllegalStateException(e);
        }
      }
    }
  }
}
