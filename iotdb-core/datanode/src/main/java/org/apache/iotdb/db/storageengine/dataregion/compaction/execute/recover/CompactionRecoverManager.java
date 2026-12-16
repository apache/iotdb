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

package org.apache.iotdb.db.storageengine.dataregion.compaction.execute.recover;

import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.storageengine.dataregion.compaction.constant.CompactionTaskType;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.InnerSpaceCompactionTask;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.InsertionCrossSpaceCompactionTask;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.SettleCompactionTask;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.log.CompactionLogger;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileManager;
import org.apache.iotdb.db.storageengine.rescon.disk.TierManager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.apache.iotdb.commons.conf.IoTDBConstant.BLANK;
import static org.apache.iotdb.commons.conf.IoTDBConstant.MODS_SETTLE_FILE_SUFFIX;
import static org.apache.iotdb.commons.conf.IoTDBConstant.SETTLE_SUFFIX;

/**
 * CompactionRecoverManager searches compaction logs and dispatches recovery to the corresponding
 * compaction task implementation.
 */
public class CompactionRecoverManager {
  private static final Logger logger =
      LoggerFactory.getLogger(IoTDBConstant.COMPACTION_LOGGER_NAME);
  private final TsFileManager tsFileManager;
  private final String logicalDatabaseName;
  private final String dataRegionId;

  public CompactionRecoverManager(
      TsFileManager tsFileManager, String logicalDatabaseName, String dataRegionId) {
    this.tsFileManager = tsFileManager;
    this.logicalDatabaseName = logicalDatabaseName;
    this.dataRegionId = dataRegionId;
  }

  @SuppressWarnings("squid:S3776")
  public void recoverCompaction() {
    List<List<String>> dataDirLists = new ArrayList<>();
    dataDirLists.add(TierManager.getInstance().getAllLocalSequenceFileFolders());
    dataDirLists.add(TierManager.getInstance().getAllLocalUnSequenceFileFolders());

    for (List<String> dataDirs : dataDirLists) {
      for (String dir : dataDirs) {
        File databaseDir =
            new File(dir + File.separator + logicalDatabaseName + File.separator + dataRegionId);
        logger.info(
            StorageEngineMessages
                .STORAGE_LOG_COMPACTION_RECOVER_RECOVER_COMPACTION_IN_DATA_REGION_DIR_ABD144CC,
            logicalDatabaseName,
            databaseDir.getAbsolutePath());
        if (!databaseDir.exists()) {
          return;
        }
        File[] timePartitionDirs = databaseDir.listFiles();
        if (timePartitionDirs == null) {
          return;
        }
        for (File timePartitionDir : timePartitionDirs) {
          if (!timePartitionDir.isDirectory()
              || !Pattern.compile("-?\\d+").matcher(timePartitionDir.getName()).matches()) {
            continue;
          }
          long timePartition = Long.parseLong(timePartitionDir.getName());
          logger.info(
              StorageEngineMessages
                  .STORAGE_LOG_COMPACTION_RECOVER_RECOVER_COMPACTION_IN_TIME_PARTITION_FA2FC44D,
              logicalDatabaseName,
              timePartitionDir.getAbsolutePath());
          // including repair task
          recoverCompaction(CompactionTaskType.INNER_SEQ, timePartitionDir, timePartition);
          recoverCompaction(CompactionTaskType.INNER_UNSEQ, timePartitionDir, timePartition);
          recoverCompaction(CompactionTaskType.CROSS, timePartitionDir, timePartition);
          recoverCompaction(CompactionTaskType.INSERTION, timePartitionDir, timePartition);
          recoverCompaction(CompactionTaskType.SETTLE, timePartitionDir, timePartition);

          // recover temporary files generated during .mods file settled
          recoverModSettleFile(timePartitionDir.toPath());
        }
      }
    }
  }

  public void recoverModSettleFile(Path timePartitionDir) {
    try (Stream<Path> settlesStream = Files.list(timePartitionDir)) {
      settlesStream
          .filter(path -> path.toString().endsWith(MODS_SETTLE_FILE_SUFFIX))
          .forEach(
              modsSettle -> {
                Path originModFile =
                    modsSettle.resolveSibling(
                        modsSettle.getFileName().toString().replace(SETTLE_SUFFIX, BLANK));
                try {
                  if (Files.exists(originModFile)) {
                    Files.deleteIfExists(modsSettle);
                  } else {
                    Files.move(modsSettle, originModFile);
                  }
                } catch (IOException e) {
                  logger.error(
                      StorageEngineMessages
                          .STORAGE_LOG_RECOVER_MODS_FILE_ERROR_ON_DELETE_ORIGIN_FILE_OR_RENAME_7033152A,
                      e);
                }
              });
    } catch (IOException e) {
      logger.error(StorageEngineMessages.RECOVER_MODS_FILE_ERROR, timePartitionDir, e);
    }
  }

  private void recoverCompaction(
      CompactionTaskType type, File timePartitionDir, long timePartition) {
    File[] compactionLogs = CompactionLogger.findCompactionLogs(type, timePartitionDir);
    for (File compactionLog : compactionLogs) {
      switch (type) {
        case INNER_SEQ:
        case INNER_UNSEQ:
        case REPAIR:
          new InnerSpaceCompactionTask(
                  logicalDatabaseName,
                  dataRegionId,
                  timePartition,
                  tsFileManager,
                  compactionLog)
              .recover();
          break;
        case CROSS:
          new CompactionRecoverTask(
                  logicalDatabaseName, dataRegionId, tsFileManager, compactionLog, false)
              .doCompaction();
          break;
        case INSERTION:
          new InsertionCrossSpaceCompactionTask(
                  logicalDatabaseName, dataRegionId, tsFileManager, compactionLog)
              .recover();
          break;
        case SETTLE:
          new SettleCompactionTask(
                  logicalDatabaseName,
                  dataRegionId,
                  timePartition,
                  tsFileManager,
                  compactionLog)
              .recover();
          break;
        default:
          logger.warn(StorageEngineMessages.UNKNOWN_COMPACTION_TASK_TYPE, type);
          return;
      }
    }
  }
}
