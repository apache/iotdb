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

import org.apache.iotdb.commons.exception.DiskSpaceInsufficientException;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.service.metrics.CompactionMetrics;
import org.apache.iotdb.db.storageengine.dataregion.compaction.constant.CompactionTaskType;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.adaptor.CompactionComponentFactory;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.adaptor.IInnerSpaceCompactionTaskAdaptor;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.exception.CompactionRecoverException;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.exception.CompactionSourceFileDeletedException;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.performer.ICompactionPerformer;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.performer.IInnerCompactionPerformer;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.performer.impl.FastCompactionPerformer;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.subtask.FastCompactionTaskSummary;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.CompactionUtils;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.log.CompactionLogAnalyzer;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.log.CompactionLogger;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.log.SimpleCompactionLogger;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.log.TsFileIdentifier;
import org.apache.iotdb.db.storageengine.dataregion.compaction.selector.estimator.AbstractInnerSpaceEstimator;
import org.apache.iotdb.db.storageengine.dataregion.compaction.selector.estimator.CompactionEstimateUtils;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileManager;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResourceStatus;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.generator.TsFileNameGenerator;
import org.apache.iotdb.db.storageengine.dataregion.utils.tableDiskUsageIndex.TableDiskUsageIndex;

import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.exception.StopReadTsFileByInterruptException;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;

public class InnerSpaceCompactionTask extends AbstractCompactionTask {
  protected InnerCompactionTaskFilesView filesView;
  protected IInnerSpaceCompactionTaskAdaptor taskAdaptor;
  protected File logFile;
  protected AbstractInnerSpaceEstimator innerSpaceEstimator;

  public InnerSpaceCompactionTask(
      long timePartition,
      TsFileManager tsFileManager,
      List<TsFileResource> selectedTsFileResourceList,
      boolean sequence,
      ICompactionPerformer performer,
      long serialId) {
    this(
        timePartition,
        tsFileManager,
        selectedTsFileResourceList,
        sequence,
        performer,
        CompactionTaskSerialID.fromPacked(serialId));
  }

  public InnerSpaceCompactionTask(
      long timePartition,
      TsFileManager tsFileManager,
      List<TsFileResource> selectedTsFileResourceList,
      boolean sequence,
      ICompactionPerformer performer,
      CompactionTaskSerialID serialId) {
    super(
        tsFileManager.getDatabaseName(),
        tsFileManager.getDataRegionId(),
        timePartition,
        tsFileManager,
        serialId);
    filesView =
        CompactionComponentFactory.getInstance()
            .createFilesView(selectedTsFileResourceList, sequence);
    taskAdaptor =
        CompactionComponentFactory.getInstance().createTaskAdaptor(filesView, taskContext);
    taskContext.performer = performer;
    this.hashCode = this.hashCode();
    createSummary();
  }

  public InnerSpaceCompactionTask(
      long timePartition,
      TsFileManager tsFileManager,
      List<TsFileResource> selectedTsFileResourceList,
      List<TsFileResource> skippedTsFileResourceList,
      boolean sequence,
      ICompactionPerformer performer,
      long serialId) {
    this(
        timePartition,
        tsFileManager,
        selectedTsFileResourceList,
        skippedTsFileResourceList,
        sequence,
        performer,
        CompactionTaskSerialID.fromPacked(serialId));
  }

  public InnerSpaceCompactionTask(
      long timePartition,
      TsFileManager tsFileManager,
      List<TsFileResource> selectedTsFileResourceList,
      List<TsFileResource> skippedTsFileResourceList,
      boolean sequence,
      ICompactionPerformer performer,
      CompactionTaskSerialID serialId) {
    super(
        tsFileManager.getDatabaseName(),
        tsFileManager.getDataRegionId(),
        timePartition,
        tsFileManager,
        serialId);
    this.filesView =
        CompactionComponentFactory.getInstance()
            .createFilesView(selectedTsFileResourceList, skippedTsFileResourceList, sequence);
    taskAdaptor =
        CompactionComponentFactory.getInstance().createTaskAdaptor(filesView, taskContext);
    // may be modified later
    taskContext.performer = performer;
    this.hashCode = this.hashCode();
    createSummary();
  }

  public InnerSpaceCompactionTask(
      String databaseName, String dataRegionId, TsFileManager tsFileManager, File logFile) {
    this(
        databaseName,
        dataRegionId,
        Long.parseLong(logFile.getParentFile().getName()),
        tsFileManager,
        logFile);
  }

  public InnerSpaceCompactionTask(
      String databaseName,
      String dataRegionId,
      long timePartition,
      TsFileManager tsFileManager,
      File logFile) {
    super(databaseName, dataRegionId, timePartition, tsFileManager, CompactionTaskSerialID.ZERO);
    this.logFile = logFile;
    this.needRecoverTaskInfoFromLogFile = true;
    this.filesView =
        CompactionComponentFactory.getInstance().createFilesView(Collections.emptyList(), false);
    taskAdaptor =
        CompactionComponentFactory.getInstance().createTaskAdaptor(filesView, taskContext);
  }

  protected void prepare() throws IOException, DiskSpaceInsufficientException {
    filesView.prepareForExecution();
    calculateSourceFilesAndTargetFiles();
    CompactionUtils.prepareCompactionModFiles(
        filesView.targetFilesForCompactionMods, filesView.sourceFilesInLog);
    filesView.isHoldingWriteLock = new boolean[filesView.sourceFilesInLog.size()];
    String dataDirectory =
        filesView.sourceFilesInCompactionPerformer.get(0).getTsFile().getParent();
    String logSuffix =
        CompactionLogger.getLogSuffix(
            isSequence() ? CompactionTaskType.INNER_SEQ : CompactionTaskType.INNER_UNSEQ);
    logFile =
        new File(
            dataDirectory
                + File.separator
                + filesView.targetFilesInLog.get(0).getTsFile().getName()
                + logSuffix);
  }

  @Override
  @SuppressWarnings({"squid:S6541", "squid:S3776", "squid:S2142"})
  protected boolean doCompaction() {
    if ((this.getCompactionTaskType() != CompactionTaskType.REPAIR)
        && ((filesView.sequence
                && !IoTDBDescriptor.getInstance().getConfig().isEnableSeqSpaceCompaction())
            || (!filesView.sequence
                && !IoTDBDescriptor.getInstance().getConfig().isEnableUnseqSpaceCompaction()))) {
      return true;
    }
    if (!taskAdaptor.isCompactionAdmissionAllowed()) {
      return true;
    }
    long startTime = System.currentTimeMillis();
    // get resource of target file
    recoverMemoryStatus = true;
    LOGGER.info(
        StorageEngineMessages
            .STORAGE_LOG_COMPACTION_INNERSPACECOMPACTION_TASK_STARTS_WITH_FILES_TOTAL_934B562F,
        taskContext.databaseName,
        taskContext.dataRegionId,
        filesView.sequence ? "Sequence" : "Unsequence",
        filesView.sourceFilesInCompactionPerformer.size(),
        filesView.selectedFileSize / 1024 / 1024,
        memoryCost == 0 ? 0 : (double) memoryCost / 1024 / 1024);
    boolean isSuccess = true;

    try {
      prepare();
      try (SimpleCompactionLogger compactionLogger = new SimpleCompactionLogger(logFile)) {
        taskAdaptor.logInnerCompactionFiles(
            compactionLogger, filesView.sourceFilesInLog, filesView.targetFilesInLog);
        LOGGER.info(
            StorageEngineMessages
                .STORAGE_LOG_COMPACTION_COMPACTION_WITH_SELECTED_FILES_SKIPPED_FILES_ACC66872,
            taskContext.databaseName,
            taskContext.dataRegionId,
            filesView.sourceFilesInCompactionPerformer,
            filesView.skippedSourceFiles);
        compact(compactionLogger);
        double costTime = (System.currentTimeMillis() - startTime) / 1000.0d;
        LOGGER.info(
            StorageEngineMessages
                .STORAGE_LOG_COMPACTION_INNERSPACECOMPACTION_TASK_FINISHES_SUCCESSFULLY_08475DE4,
            taskContext.databaseName,
            taskContext.dataRegionId,
            filesView.sequence ? "Sequence" : "Unsequence",
            filesView.targetFilesInLog,
            String.format("%.2f", costTime),
            String.format("%.2f", filesView.selectedFileSize / 1024.0d / 1024.0d / costTime),
            taskContext.summary);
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
      for (TsFileResource targetTsFileResource : filesView.targetFilesInLog) {
        targetTsFileResource.toNormalStatus();
      }
      filesView.cleanup();
    }
    return isSuccess;
  }

  protected void calculateSourceFilesAndTargetFiles()
      throws DiskSpaceInsufficientException, IOException {
    LinkedList<TsFileResource> availablePositionForTargetFiles = new LinkedList<>();
    for (int i = filesView.sourceFilesInCompactionPerformer.size() - 1; i >= 0; i--) {
      TsFileResource resource1 = filesView.sourceFilesInCompactionPerformer.get(i);
      TsFileResource resource2 =
          filesView.sortedAllSourceFilesInTask.get(
              filesView.sortedAllSourceFilesInTask.size()
                  - 1
                  - availablePositionForTargetFiles.size());
      if (resource1 != resource2) {
        break;
      }
      availablePositionForTargetFiles.addFirst(resource1);
    }

    int requiredPositionNum =
        Math.min(
            (int)
                    (filesView.selectedFileSize
                        / IoTDBDescriptor.getInstance().getConfig().getTargetCompactionFileSize())
                + 1,
            filesView.sortedAllSourceFilesInTask.size());
    boolean needToAdjustSourceFilesPosition =
        requiredPositionNum > availablePositionForTargetFiles.size();

    if (needToAdjustSourceFilesPosition) {
      filesView.sourceFilesInLog = filesView.sortedAllSourceFilesInTask;
    } else {
      filesView.sourceFilesInLog = filesView.sourceFilesInCompactionPerformer;
    }
    // To avoid increasing the inner compaction cnt for skipped files, we increase the cross
    // compaction cnt. These skipped files will not be actually compacted, and increasing the level
    // may affect subsequent compaction task selections. The number of cross space compaction has
    // no practical effect, so we choose to modify the number of cross space compaction to avoid the
    // problem of the same file name.
    List<TsFileResource> renamedTargetFilesForReplacement =
        calculateRenamedTargetFiles(needToAdjustSourceFilesPosition);

    List<TsFileResource> targetFilesInPerformerForReplacement;
    if (needToAdjustSourceFilesPosition) {
      targetFilesInPerformerForReplacement =
          taskAdaptor.createInnerCompactionTargetTsFileResources(
              filesView.sortedAllSourceFilesInTask.subList(
                  renamedTargetFilesForReplacement.size(),
                  Math.min(
                      renamedTargetFilesForReplacement.size() + requiredPositionNum,
                      filesView.sortedAllSourceFilesInTask.size())));
    } else {
      targetFilesInPerformerForReplacement =
          taskAdaptor.createInnerCompactionTargetTsFileResources(
              availablePositionForTargetFiles.subList(0, requiredPositionNum));
    }
    filesView.setTargetFilesForCompaction(
        targetFilesInPerformerForReplacement,
        renamedTargetFilesForReplacement,
        getCompactionTaskType());
  }

  private List<TsFileResource> calculateRenamedTargetFiles(boolean needAdjustSourceFilePosition)
      throws IOException {
    List<TsFileResource> renamedTargetFilesForReplacement = new ArrayList<>();
    if (!needAdjustSourceFilePosition) {
      return renamedTargetFilesForReplacement;
    }
    for (int i = 0; i < filesView.skippedSourceFiles.size(); i++) {
      TsFileResource resource = filesView.sortedAllSourceFilesInTask.get(i);
      File file = resource.getTsFile();
      File skippedSourceFile = filesView.skippedSourceFiles.get(i).getTsFile();
      TsFileNameGenerator.TsFileName skippedSourceFileName =
          TsFileNameGenerator.getTsFileName(skippedSourceFile.getName());
      TsFileNameGenerator.TsFileName tsFileName = TsFileNameGenerator.getTsFileName(file.getName());
      String newFileName =
          String.format(
              "%s-%s-%s-%s" + TsFileConstant.TSFILE_SUFFIX,
              tsFileName.getTime(),
              tsFileName.getVersion(),
              skippedSourceFileName.getInnerCompactionCnt(),
              tsFileName.getCrossCompactionCnt() + 1);
      renamedTargetFilesForReplacement.add(
          new TsFileResource(
              new File(skippedSourceFile.getParentFile().getPath() + File.separator + newFileName),
              TsFileResourceStatus.COMPACTING));
    }
    return renamedTargetFilesForReplacement;
  }

  protected void compact(SimpleCompactionLogger compactionLogger) throws Exception {
    taskAdaptor.perform();

    prepareTargetFiles();

    if (Thread.currentThread().isInterrupted() || taskContext.summary.isCancel()) {
      throw new InterruptedException(
          String.format(
              StorageEngineMessages.STORAGE_EXCEPTION_S_S_COMPACTION_ABORT_7D0CB1E5,
              taskContext.databaseName,
              taskContext.dataRegionId));
    }

    validateTargets();

    taskAdaptor.publishTargets();

    replace();

    processTargets(compactionLogger);

    taskAdaptor.retireSources(recoverMemoryStatus);

    updateTableSizeCache();

    CompactionMetrics.getInstance().recordSummaryInfo(taskContext.summary);
  }

  protected void prepareTargetFiles() throws IOException {
    CompactionUtils.updateProgressIndexAndMark(
        filesView.targetFilesInPerformer,
        filesView.sequence ? filesView.sourceFilesInCompactionPerformer : Collections.emptyList(),
        filesView.sequence ? Collections.emptyList() : filesView.sourceFilesInCompactionPerformer);
    for (int i = 0; i < filesView.renamedTargetFiles.size(); i++) {
      TsFileResource oldFile = filesView.skippedSourceFiles.get(i);
      TsFileResource newFile = filesView.renamedTargetFiles.get(i);

      fileOperationAdaptor.link(oldFile, newFile);

      newFile.deserialize();
    }
    CompactionUtils.moveTargetFile(
        filesView.targetFilesInPerformer,
        getCompactionTaskType(),
        taskContext.databaseName + "-" + taskContext.dataRegionId);

    CompactionUtils.combineModsInInnerCompaction(
        filesView.sourceFilesInCompactionPerformer, filesView.targetFilesForCompactionMods);
  }

  protected void validateTargets() throws IOException {
    validateCompactionResult(
        filesView.sequence ? filesView.sourceFilesInLog : Collections.emptyList(),
        filesView.sequence ? Collections.emptyList() : filesView.sourceFilesInLog,
        filesView.targetFilesBeforePublish);
  }

  protected void replace() throws IOException {
    taskContext.tsFileManager.replace(
        filesView.sequence ? filesView.sourceFilesInLog : Collections.emptyList(),
        filesView.sequence ? Collections.emptyList() : filesView.sourceFilesInLog,
        filesView.targetFilesInLog,
        taskContext.timePartition);
  }

  protected void processTargets(SimpleCompactionLogger compactionLogger) throws IOException {
    // Some target files are not used in the performer, so these files are not generated during
    // compaction.
    // If we delete source files before recording the deleted target files and encounter a crash
    // after this operation, the recovery task cannot find complete source files or target files.
    // Therefore, we should log the deleted target files before removing the source files.
    for (TsFileResource targetTsFileResource : filesView.targetFilesInLog) {
      if (!targetTsFileResource.isDeleted()) {
        CompactionUtils.addFilesToFileMetrics(targetTsFileResource);
      } else {
        // target resource is empty after compaction, then delete it
        compactionLogger.logEmptyTargetFile(targetTsFileResource);
        compactionLogger.force();
        if (!fileOperationAdaptor.remove(targetTsFileResource)) {
          throw new IOException(
              String.format(
                  StorageEngineMessages
                      .STORAGE_EXCEPTION_FAILED_TO_DELETE_EMPTY_TARGET_FILE_S_324EF900,
                  targetTsFileResource));
        }
      }
    }
  }

  protected void updateTableSizeCache() {
    if (!PathUtils.isTableModelDatabase(this.taskContext.databaseName)) {
      return;
    }
    for (int i = 0; i < filesView.renamedTargetFiles.size(); i++) {
      TableDiskUsageIndex.getInstance()
          .write(
              this.taskContext.databaseName,
              filesView.skippedSourceFiles.get(i).getTsFileID(),
              filesView.targetFilesInLog.get(i).getTsFileID());
    }
    for (int i = 0; i < filesView.targetFilesInPerformer.size(); i++) {
      TsFileResource temporaryTargetFile = filesView.targetFilesInPerformer.get(i);
      if (!temporaryTargetFile.isDeleted()) {
        TsFileResource replacementTargetFile =
            filesView.targetFilesInLog.get(filesView.renamedTargetFiles.size() + i);
        TableDiskUsageIndex.getInstance()
            .write(
                this.taskContext.databaseName,
                replacementTargetFile.getTsFileID(),
                taskContext.summary.getTableSizeMapOfTargetResource(
                    temporaryTargetFile.getTsFileID()));
      }
    }
  }

  public void recover() {
    try {
      if (needRecoverTaskInfoFromLogFile) {
        recoverTaskInfoFromLogFile();
      }
      if (shouldRollback()) {
        rollback();
      } else {
        finishTask();
      }
      deleteCompactionLog();
    } catch (Exception e) {
      handleRecoverException(e);
    } finally {
      releaseAllLocks();
    }
  }

  private void recoverTaskInfoFromLogFile() throws IOException {
    CompactionLogAnalyzer logAnalyzer = new CompactionLogAnalyzer(this.logFile);
    logAnalyzer.analyze();
    List<TsFileIdentifier> sourceFileIdentifiers = logAnalyzer.getSourceFileInfos();
    List<TsFileIdentifier> targetFileIdentifiers = logAnalyzer.getTargetFileInfos();
    List<TsFileIdentifier> deletedTargetFileIdentifiers = logAnalyzer.getDeletedTargetFileInfos();

    // recover source files
    List<TsFileResource> selectedTsFileResourceList = new ArrayList<>();
    for (TsFileIdentifier sourceFileIdentifier : sourceFileIdentifiers) {
      selectedTsFileResourceList.add(recoverTsFileResource(sourceFileIdentifier));
    }

    filesView.setSourceFilesForRecover(selectedTsFileResourceList);
    // recover target files
    recoverTargetResource(targetFileIdentifiers, deletedTargetFileIdentifiers);
    this.taskStage = logAnalyzer.getTaskStage();
    taskAdaptor =
        CompactionComponentFactory.getInstance()
            .createTaskAdaptorForRecovery(filesView, taskContext, logAnalyzer);
    taskAdaptor.prepareRecovery(logAnalyzer);
  }

  protected void recoverTargetResource(
      List<TsFileIdentifier> targetFileIdentifiers,
      List<TsFileIdentifier> deletedTargetFileIdentifiers)
      throws IOException {
    List<TsFileResource> targetResources = new ArrayList<>(targetFileIdentifiers.size());
    for (TsFileIdentifier targetIdentifier : targetFileIdentifiers) {
      File tmpTargetFile = targetIdentifier.getFileFromDataDirsIfAnyAdjuvantFileExists();
      targetIdentifier.setFilename(
          targetIdentifier
              .getFilename()
              .replace(
                  CompactionUtils.getTmpFileSuffix(getCompactionTaskType()),
                  TsFileConstant.TSFILE_SUFFIX));
      boolean targetFileDeleted = deletedTargetFileIdentifiers.contains(targetIdentifier);
      File targetFile = targetIdentifier.getFileFromDataDirsIfAnyAdjuvantFileExists();
      TsFileResource resource;
      if (tmpTargetFile != null) {
        resource = recoverTsFileResource(tmpTargetFile);
      } else if (targetFile != null) {
        resource = recoverTsFileResource(targetFile);
      } else {
        // target file does not exist, then create empty resource
        resource = new TsFileResource(new File(targetIdentifier.getFilePath()));
      }
      // check if target file is deleted after compaction or not
      targetResources.add(resource);
      if (targetFileDeleted) {
        // target file is deleted after compaction
        resource.forceMarkDeleted();
      }
    }
    filesView.setTargetFileForRecover(targetResources);
  }

  protected TsFileResource recoverTsFileResource(TsFileIdentifier identifier) throws IOException {
    File file = identifier.getFileFromDataDirsIfAnyAdjuvantFileExists();
    return file == null
        ? new TsFileResource(new File(identifier.getFilePath()))
        : recoverTsFileResource(file);
  }

  private TsFileResource recoverTsFileResource(File file) throws IOException {
    TsFileResource resource = new TsFileResource(file);
    if (resource.resourceFileExists()) {
      resource.deserialize();
    }
    return resource;
  }

  protected void deleteCompactionLog() {
    try {
      if (logFile != null) {
        Files.deleteIfExists(logFile.toPath());
      }
    } catch (IOException e) {
      handleException(LOGGER, e);
    }
  }

  protected void rollback() throws IOException {
    List<TsFileResource> targetFiles =
        filesView.targetFilesInLog == null ? Collections.emptyList() : filesView.targetFilesInLog;
    // if the task has started,
    // delete target file
    if (recoverMemoryStatus) {
      replaceTsFileInMemory(targetFiles, filesView.sourceFilesInLog);
    }
    deleteCompactionModsFile(filesView.sortedAllSourceFilesInTask);
    taskAdaptor.rollbackTargets();
  }

  protected void finishTask() throws IOException {
    for (TsFileResource targetTsFileResource : filesView.targetFilesInLog) {
      if (targetTsFileResource.isDeleted()) {
        // it means the target file is empty after compaction
        if (!fileOperationAdaptor.remove(targetTsFileResource)) {
          throw new CompactionRecoverException(
              String.format(
                  StorageEngineMessages
                      .STORAGE_EXCEPTION_FAILED_TO_DELETE_EMPTY_TARGET_FILE_S_324EF900,
                  targetTsFileResource));
        }
      } else {
        if (!fileOperationAdaptor.resourceFileExists(targetTsFileResource)
            || !fileOperationAdaptor.isTsFileComplete(targetTsFileResource)) {
          throw new CompactionRecoverException(
              String.format(
                  StorageEngineMessages.STORAGE_EXCEPTION_TARGET_FILE_IS_NOT_COMPLETED_S_E65150DB,
                  targetTsFileResource.getTsFile()));
        }
        if (recoverMemoryStatus) {
          targetTsFileResource.toNormalStatus();
        }
      }
    }
    if (!taskAdaptor.retireSources(recoverMemoryStatus)) {
      throw new CompactionRecoverException(StorageEngineMessages.SOURCE_FILES_CANNOT_BE_DELETED);
    }
  }

  protected boolean shouldRollback() {
    return checkAllSourceFileExists(filesView.sourceFilesInLog);
  }

  @Override
  public boolean equalsOtherTask(AbstractCompactionTask otherTask) {
    if (!(otherTask instanceof InnerSpaceCompactionTask)) {
      return false;
    }
    InnerSpaceCompactionTask task = (InnerSpaceCompactionTask) otherTask;
    return getAllSourceTsFiles().equals(task.getAllSourceTsFiles())
        && taskContext.performer.getClass().isInstance(task.taskContext.performer);
  }

  @Override
  public List<TsFileResource> getAllSourceTsFiles() {
    return filesView.sortedAllSourceFilesInTask;
  }

  public List<TsFileResource> getSelectedTsFileResourceList() {
    return filesView.sourceFilesInCompactionPerformer;
  }

  public double getAvgCompactionCount() {
    return (double) filesView.sumOfCompactionCount
        / filesView.sourceFilesInCompactionPerformer.size();
  }

  public double getAvgFileSize() {
    return (double) filesView.selectedFileSize / filesView.sourceFilesInCompactionPerformer.size();
  }

  @TestOnly
  public void setTargetTsFileResource(TsFileResource targetTsFileResource) {
    this.filesView.setTargetFileForRecover(targetTsFileResource);
  }

  public boolean isSequence() {
    return filesView.sequence;
  }

  public long getSelectedFileSize() {
    return filesView.selectedFileSize;
  }

  public int getSumOfCompactionCount() {
    return filesView.sumOfCompactionCount;
  }

  public long getMaxFileVersion() {
    return filesView.maxFileVersion;
  }

  @Override
  public String toString() {
    return taskContext.databaseName
        + "-"
        + taskContext.dataRegionId
        + "-"
        + taskContext.timePartition
        + " task file num is "
        + filesView.sourceFilesInCompactionPerformer.size()
        + ", files is "
        + filesView.sourceFilesInCompactionPerformer
        + ", total compaction count is "
        + filesView.sumOfCompactionCount;
  }

  @Override
  public int hashCode() {
    return this.hashCode;
  }

  @Override
  public boolean equals(Object other) {
    if (!(other instanceof InnerSpaceCompactionTask)) {
      return false;
    }
    return equalsOtherTask((InnerSpaceCompactionTask) other);
  }

  /**
   * release the read lock and write lock of files if it is held, and set the merging status of
   * selected files to false.
   */
  protected void releaseAllLocks() {
    if (filesView.isHoldingWriteLock == null) {
      return;
    }
    for (int i = 0; i < filesView.sourceFilesInLog.size(); ++i) {
      TsFileResource resource = filesView.sourceFilesInLog.get(i);
      if (filesView.isHoldingWriteLock[i]) {
        resource.writeUnlock();
        filesView.isHoldingWriteLock[i] = false;
      }
    }
  }

  @Override
  public long getEstimatedMemoryCost() {
    if (innerSpaceEstimator == null) {
      innerSpaceEstimator =
          ((IInnerCompactionPerformer) taskContext.performer).getInnerSpaceEstimator().orElse(null);
    }
    if (innerSpaceEstimator != null && memoryCost == 0L) {
      try {
        memoryCost =
            CompactionEstimateUtils.shouldUseRoughEstimatedResult(roughMemoryCost)
                ? roughMemoryCost
                : innerSpaceEstimator.estimateInnerCompactionMemory(
                    filesView.sourceFilesInCompactionPerformer);
      } catch (CompactionSourceFileDeletedException e) {
        innerSpaceEstimator.cleanup();
        return -1;
      } catch (Exception e) {
        if (e instanceof StopReadTsFileByInterruptException || Thread.interrupted()) {
          Thread.currentThread().interrupt();
          return -1;
        }
        innerSpaceEstimator.cleanup();
        // This exception may be caused by drop database
        if (!taskContext.tsFileManager.isAllowCompaction()) {
          return -1;
        }
        LOGGER.error(StorageEngineMessages.ERROR_ESTIMATE_INNER_COMPACTION_MEMORY, e);
        return -1;
      }
    }
    return memoryCost;
  }

  @Override
  public int getProcessedFileNum() {
    return filesView.sourceFilesInCompactionPerformer.size();
  }

  @Override
  protected void createSummary() {
    if (taskContext.performer instanceof FastCompactionPerformer) {
      taskContext.summary = new FastCompactionTaskSummary();
    } else {
      taskContext.summary = new CompactionTaskSummary();
    }
  }

  @Override
  public CompactionTaskType getCompactionTaskType() {
    if (filesView.sequence) {
      return CompactionTaskType.INNER_SEQ;
    } else {
      return CompactionTaskType.INNER_UNSEQ;
    }
  }

  @Override
  public long getCompactionConfigVersion() {
    return taskContext.compactionConfigVersion;
  }

  @Override
  public void setCompactionConfigVersion(long compactionConfigVersion) {
    taskContext.compactionConfigVersion =
        Math.min(taskContext.compactionConfigVersion, compactionConfigVersion);
  }
}
