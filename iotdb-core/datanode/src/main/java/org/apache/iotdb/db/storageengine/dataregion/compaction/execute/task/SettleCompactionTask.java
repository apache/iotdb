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
package org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task;

import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.service.metrics.FileMetrics;
import org.apache.iotdb.db.storageengine.dataregion.compaction.constant.CompactionTaskType;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.adaptor.CompactionComponentFactory;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.exception.CompactionRecoverException;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.performer.ICompactionPerformer;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.CompactionUtils;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.log.CompactionLogAnalyzer;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.log.CompactionLogger;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.log.SimpleCompactionLogger;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.log.TsFileIdentifier;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileManager;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * This settle task contains fully_dirty files and partially_dirty files. This task will do the
 * following two things respectively: 1. Settle all fully_dirty files by deleting them directly. 2.
 * Settle partially_dirty files by cleaning them with inner space compaction task. The
 * partially_dirty files will be compacted into one target file.
 */
public class SettleCompactionTask extends InnerSpaceCompactionTask {
  private List<TsFileResource> fullyDirtyFiles;
  private double fullyDirtyFileSize = 0;
  private double partiallyDirtyFileSize = 0;

  private int fullyDeletedSuccessNum = 0;

  private long totalModsFileSize;

  public SettleCompactionTask(
      long timePartition,
      TsFileManager tsFileManager,
      List<TsFileResource> fullyDirtyFiles,
      List<TsFileResource> partiallyDirtyFiles,
      boolean isSequence,
      ICompactionPerformer performer,
      long serialId) {
    this(
        timePartition,
        tsFileManager,
        fullyDirtyFiles,
        partiallyDirtyFiles,
        isSequence,
        performer,
        CompactionTaskSerialID.fromPacked(serialId));
  }

  public SettleCompactionTask(
      long timePartition,
      TsFileManager tsFileManager,
      List<TsFileResource> fullyDirtyFiles,
      List<TsFileResource> partiallyDirtyFiles,
      boolean isSequence,
      ICompactionPerformer performer,
      CompactionTaskSerialID serialId) {
    super(timePartition, tsFileManager, partiallyDirtyFiles, isSequence, performer, serialId);
    this.fullyDirtyFiles = fullyDirtyFiles;
    fullyDirtyFiles.forEach(x -> fullyDirtyFileSize += x.getTsFileSize());
    partiallyDirtyFiles.forEach(
        x -> {
          partiallyDirtyFileSize += x.getTsFileSize();
          totalModsFileSize += x.getTotalModSizeInByte();
        });
    this.hashCode = this.toString().hashCode();
  }

  public SettleCompactionTask(
      String databaseName, String dataRegionId, TsFileManager tsFileManager, File logFile) {
    this(
        databaseName,
        dataRegionId,
        Long.parseLong(logFile.getParentFile().getName()),
        tsFileManager,
        logFile);
  }

  public SettleCompactionTask(
      String databaseName,
      String dataRegionId,
      long timePartition,
      TsFileManager tsFileManager,
      File logFile) {
    super(databaseName, dataRegionId, timePartition, tsFileManager, logFile);
  }

  @Override
  public List<TsFileResource> getAllSourceTsFiles() {
    List<TsFileResource> allSourceFiles = new ArrayList<>(fullyDirtyFiles);
    allSourceFiles.addAll(filesView.sourceFilesInCompactionPerformer);
    return allSourceFiles;
  }

  @Override
  protected void calculateSourceFilesAndTargetFiles() throws IOException {
    filesView.setTargetFilesForCompaction(
        filesView.sourceFilesInCompactionPerformer.isEmpty()
            ? Collections.emptyList()
            : Collections.singletonList(
                taskAdaptor.createSettleCompactionTargetTsFileResource(
                    filesView.sourceFilesInCompactionPerformer)),
        Collections.emptyList(),
        getCompactionTaskType());
  }

  @Override
  protected boolean doCompaction() {
    recoverMemoryStatus = true;
    boolean isSuccess = false;

    if (!taskAdaptor.isCompactionAdmissionAllowed()) {
      return true;
    }
    if (fullyDirtyFiles.isEmpty() && filesView.sourceFilesInCompactionPerformer.isEmpty()) {
      LOGGER.info(
          StorageEngineMessages
              .STORAGE_LOG_COMPACTION_SETTLE_COMPACTION_FILE_LIST_IS_EMPTY_END_IT_56CF079D,
          taskContext.databaseName,
          taskContext.dataRegionId);
    }
    long startTime = System.currentTimeMillis();

    LOGGER.info(
        StorageEngineMessages
            .STORAGE_LOG_COMPACTION_SETTLECOMPACTION_TASK_STARTS_WITH_FULLY_DIRTY_0962C95A,
        taskContext.databaseName,
        taskContext.dataRegionId,
        fullyDirtyFiles.size(),
        filesView.sourceFilesInCompactionPerformer.size(),
        fullyDirtyFiles,
        filesView.sourceFilesInCompactionPerformer,
        fullyDirtyFileSize / 1024 / 1024,
        partiallyDirtyFileSize / 1024 / 1024,
        memoryCost == 0 ? 0 : (double) memoryCost / 1024 / 1024);

    List<TsFileResource> allSourceFiles = getAllSourceTsFiles();
    logFile =
        new File(
            allSourceFiles.get(0).getTsFile().getAbsolutePath()
                + CompactionLogger.SETTLE_COMPACTION_LOG_NAME_SUFFIX);

    try (SimpleCompactionLogger compactionLogger = new SimpleCompactionLogger(logFile)) {
      filesView.prepareForExecution();
      calculateSourceFilesAndTargetFiles();
      CompactionUtils.prepareCompactionModFiles(
          filesView.targetFilesForCompactionMods, filesView.sourceFilesInCompactionPerformer);

      filesView.isHoldingWriteLock = new boolean[filesView.sourceFilesInLog.size()];
      taskAdaptor.logSettleCompactionFiles(
          compactionLogger,
          fullyDirtyFiles,
          filesView.sourceFilesInCompactionPerformer,
          filesView.targetFilesInLog);

      isSuccess = settleWithFullyDirtyFiles();
      // In order to prevent overlap of sequence files after settle task, partially_dirty files can
      // only be settled after fully_dirty files are settled successfully, because multiple
      // partially_dirty files will be settled into one file.
      if (isSuccess) {
        settleWithPartiallyDirtyFiles(compactionLogger);
      }

      double costTime = (System.currentTimeMillis() - startTime) / 1000.0d;
      if (isSuccess) {
        if (partiallyDirtyFileSize == 0) {
          LOGGER.info(
              StorageEngineMessages
                  .STORAGE_LOG_COMPACTION_SETTLECOMPACTION_TASK_FINISHES_SUCCESSFULLY_TIME_2BD3839A,
              taskContext.databaseName,
              taskContext.dataRegionId,
              String.format("%.2f", costTime),
              fullyDirtyFiles.size());
        } else {
          LOGGER.info(
              StorageEngineMessages
                  .STORAGE_LOG_COMPACTION_SETTLECOMPACTION_TASK_FINISHES_SUCCESSFULLY_TIME_4FEB0F56,
              taskContext.databaseName,
              taskContext.dataRegionId,
              String.format("%.2f", costTime),
              String.format("%.2f", (partiallyDirtyFileSize) / 1024.0d / 1024.0d / costTime),
              fullyDirtyFiles.size(),
              filesView.sourceFilesInCompactionPerformer.size());
        }
      } else {
        LOGGER.info(
            StorageEngineMessages
                .STORAGE_LOG_COMPACTION_SETTLECOMPACTION_TASK_FINISHES_WITH_SOME_ERROR_A8A15439,
            taskContext.databaseName,
            taskContext.dataRegionId,
            String.format("%.2f", costTime),
            fullyDirtyFiles.size(),
            allSourceFiles.size() - fullyDeletedSuccessNum);
      }
    } catch (Exception e) {
      isSuccess = false;
      handleException(LOGGER, e);
      recover();
    } finally {
      releaseAllLocks();
      if (isSuccess) {
        deleteCompactionLog();
      }
      // may fail to set status if the status of target resource is DELETED
      for (TsFileResource resource : filesView.targetFilesInLog) {
        resource.toNormalStatus();
      }
      filesView.cleanup();
    }
    return isSuccess;
  }

  public boolean settleWithFullyDirtyFiles() throws IllegalPathException, IOException {
    if (fullyDirtyFiles.isEmpty()) {
      return true;
    }
    boolean isSuccess = true;
    for (TsFileResource resource : fullyDirtyFiles) {
      if (recoverMemoryStatus) {
        taskContext.tsFileManager.remove(resource, resource.isSeq());
      }

      boolean res = taskAdaptor.retireSource(resource);
      if (res) {
        fullyDeletedSuccessNum++;
        LOGGER.debug(
            StorageEngineMessages
                .STORAGE_LOG_SETTLE_TASK_DELETES_FULLY_DIRTY_TSFILE_SUCCESSFULLY_18D81225,
            resource.getTsFile().getAbsolutePath());
        if (recoverMemoryStatus) {
          FileMetrics.getInstance().deleteTsFile(Collections.singletonList(resource));
        }
      } else {
        LOGGER.error(
            StorageEngineMessages
                .STORAGE_LOG_SETTLE_TASK_FAIL_TO_DELETE_FULLY_DIRTY_TSFILE_B7DAEA8D,
            resource.getTsFile().getAbsolutePath());
      }
      isSuccess = isSuccess && res;
    }
    taskAdaptor.retireSourcesWithoutTargets();
    return isSuccess;
  }

  /** Use inner compaction task to compact the partially_dirty files. */
  private void settleWithPartiallyDirtyFiles(SimpleCompactionLogger logger) throws Exception {
    if (filesView.sourceFilesInCompactionPerformer.isEmpty()) {
      return;
    }
    LOGGER.info(
        StorageEngineMessages
            .STORAGE_LOG_COMPACTION_START_TO_SETTLE_PARTIALLY_DIRTY_FILES_TOTAL_FILE_BAC113C4,
        taskContext.databaseName,
        taskContext.dataRegionId,
        filesView.sourceFilesInCompactionPerformer.size(),
        filesView.sequence ? "Sequence" : "Unsequence",
        filesView.selectedFileSize / 1024 / 1024);
    long startTime = System.currentTimeMillis();
    compact(logger);
    double costTime = (System.currentTimeMillis() - startTime) / 1000.0d;
    LOGGER.info(
        StorageEngineMessages
            .STORAGE_LOG_COMPACTION_FINISH_TO_SETTLE_PARTIALLY_DIRTY_FILES_SUCCESSFULLY_9ACFD5C0,
        taskContext.databaseName,
        taskContext.dataRegionId,
        filesView.sourceFilesInCompactionPerformer.size(),
        filesView.sequence ? "Sequence" : "Unsequence",
        filesView.targetFilesInLog.get(0).getTsFile().getName(),
        String.format("%.2f", costTime),
        String.format("%.2f", filesView.selectedFileSize / 1024.0d / 1024.0d / costTime),
        taskContext.summary);
  }

  @Override
  public void recover() {
    LOGGER.info(
        StorageEngineMessages
            .STORAGE_LOG_COMPACTION_RECOVER_START_TO_RECOVER_SETTLE_COMPACTION_C342241D,
        taskContext.databaseName,
        taskContext.dataRegionId);
    try {
      if (needRecoverTaskInfoFromLogFile) {
        recoverSettleTaskInfoFromLogFile();
      }
      recoverFullyDirtyFiles();
      recoverPartiallyDirtyFiles();
      LOGGER.info(
          StorageEngineMessages
              .STORAGE_LOG_COMPACTION_RECOVER_FINISH_TO_RECOVER_SETTLE_COMPACTION_SUCCESSFULLY_714EF642,
          taskContext.databaseName,
          taskContext.dataRegionId);
      deleteCompactionLog();
    } catch (Exception e) {
      handleRecoverException(e);
    } finally {
      releaseAllLocks();
    }
  }

  public void recoverFullyDirtyFiles() throws IllegalPathException, IOException {
    if (!settleWithFullyDirtyFiles()) {
      throw new CompactionRecoverException(StorageEngineMessages.FAILED_DELETE_FULLY_DIRTY_SOURCE);
    }
  }

  private void recoverPartiallyDirtyFiles() throws IOException {
    if (shouldRollback()) {
      rollback();
    } else {
      finishTask();
    }
  }

  public void recoverSettleTaskInfoFromLogFile() throws IOException {
    LOGGER.info(
        StorageEngineMessages.STORAGE_LOG_COMPACTION_RECOVER_COMPACTION_LOG_IS_DF6FD183,
        taskContext.databaseName,
        taskContext.dataRegionId,
        logFile);
    CompactionLogAnalyzer logAnalyzer = new CompactionLogAnalyzer(this.logFile);
    logAnalyzer.analyze();
    List<TsFileIdentifier> sourceFileIdentifiers = logAnalyzer.getSourceFileInfos();
    List<TsFileIdentifier> targetFileIdentifiers = logAnalyzer.getTargetFileInfos();
    List<TsFileIdentifier> deletedTargetFileIdentifiers = logAnalyzer.getDeletedTargetFileInfos();

    fullyDirtyFiles = new ArrayList<>();
    List<TsFileResource> selectedTsFileResourceList = new ArrayList<>();
    // recover source files, including fully_dirty files and partially_dirty files
    for (TsFileIdentifier x : sourceFileIdentifiers) {
      TsFileResource resource = recoverTsFileResource(x);
      if (deletedTargetFileIdentifiers.contains(x)) {
        fullyDirtyFiles.add(resource);
      } else {
        selectedTsFileResourceList.add(resource);
      }
    }

    filesView.setSourceFilesForRecover(selectedTsFileResourceList);
    filesView.setSourceFilesInCompactionPerformerForRecover(selectedTsFileResourceList);
    // recover target file
    recoverTargetResource(targetFileIdentifiers, deletedTargetFileIdentifiers);
    taskAdaptor =
        CompactionComponentFactory.getInstance()
            .createTaskAdaptorForRecovery(filesView, taskContext, logAnalyzer);
    taskAdaptor.prepareRecovery(logAnalyzer);
  }

  @Override
  public CompactionTaskType getCompactionTaskType() {
    return CompactionTaskType.SETTLE;
  }

  public List<TsFileResource> getFullyDirtyFiles() {
    return fullyDirtyFiles;
  }

  public List<TsFileResource> getPartiallyDirtyFiles() {
    return filesView.sourceFilesInCompactionPerformer;
  }

  public double getFullyDirtyFileSize() {
    return fullyDirtyFileSize;
  }

  public double getPartiallyDirtyFileSize() {
    return partiallyDirtyFileSize;
  }

  public long getTotalModsSize() {
    return totalModsFileSize;
  }

  @Override
  public long getEstimatedMemoryCost() {
    if (filesView.sourceFilesInCompactionPerformer.isEmpty()) {
      return 0;
    }
    return super.getEstimatedMemoryCost();
  }

  @Override
  public String toString() {
    return taskContext.databaseName
        + "-"
        + taskContext.dataRegionId
        + "-"
        + taskContext.timePartition
        + " fully_dirty file num is "
        + fullyDirtyFiles.size()
        + ", partially_dirty file num is "
        + filesView.sourceFilesInCompactionPerformer.size()
        + ", fully_dirty files is "
        + fullyDirtyFiles
        + ", partially_dirty files is "
        + filesView.sourceFilesInCompactionPerformer;
  }

  @Override
  public boolean equals(Object other) {
    if (!(other instanceof SettleCompactionTask)) {
      return false;
    }

    return equalsOtherTask((SettleCompactionTask) other);
  }

  @Override
  public boolean equalsOtherTask(AbstractCompactionTask otherTask) {
    if (!(otherTask instanceof SettleCompactionTask)) {
      return false;
    }
    SettleCompactionTask otherSettleCompactionTask = (SettleCompactionTask) otherTask;
    return this.fullyDirtyFiles.equals(otherSettleCompactionTask.fullyDirtyFiles)
        && filesView.sourceFilesInCompactionPerformer.equals(
            otherSettleCompactionTask.filesView.sourceFilesInCompactionPerformer)
        && taskContext
            .performer
            .getClass()
            .isInstance(otherSettleCompactionTask.taskContext.performer);
  }

  @Override
  public long getSelectedFileSize() {
    return (long) (partiallyDirtyFileSize + fullyDirtyFileSize);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        fullyDirtyFiles, filesView.sourceFilesInCompactionPerformer, taskContext.performer);
  }
}
