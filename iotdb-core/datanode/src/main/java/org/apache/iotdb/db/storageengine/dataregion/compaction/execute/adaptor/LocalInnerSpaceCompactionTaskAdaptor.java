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

package org.apache.iotdb.db.storageengine.dataregion.compaction.execute.adaptor;

import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.MinimumProgressIndex;
import org.apache.iotdb.commons.exception.DiskSpaceInsufficientException;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.service.metrics.FileMetrics;
import org.apache.iotdb.db.storageengine.dataregion.compaction.constant.CompactionTaskType;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.exception.CompactionRecoverException;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.AbstractCompactionTask.CompactionTaskContext;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.InnerCompactionTaskFilesView;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.log.CompactionLogAnalyzer;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.log.SimpleCompactionLogger;
import org.apache.iotdb.db.storageengine.dataregion.compaction.schedule.CompactionTaskManager;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.generator.TsFileNameGenerator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

/** Performs task-level inner-space compaction operations with local file semantics. */
public class LocalInnerSpaceCompactionTaskAdaptor implements IInnerSpaceCompactionTaskAdaptor {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(IoTDBConstant.COMPACTION_LOGGER_NAME);

  protected final InnerCompactionTaskFilesView filesView;
  protected final CompactionTaskContext taskContext;
  protected final ICompactionFileOperationAdaptor fileOperationAdaptor;

  public LocalInnerSpaceCompactionTaskAdaptor(
      InnerCompactionTaskFilesView filesView, CompactionTaskContext taskContext) {
    this.filesView = filesView;
    this.taskContext = taskContext;
    this.fileOperationAdaptor = ICompactionFileOperationAdaptor.getInstance();
  }

  @Override
  public boolean isCompactionAdmissionAllowed() {
    if (!taskContext.tsFileManager.isAllowCompaction()
        || taskContext.compactionConfigVersion
            < CompactionTaskManager.getInstance().getCurrentCompactionConfigVersion()) {
      return false;
    }

    // Compaction replaces the source TsFiles with a new target. Do not delete the sources until
    // every replica of this data region has received them through the consensus pipe. Otherwise
    // a follower that is temporarily down can lose data when the leader compacts the sources.
    final ProgressIndex maxSourceProgressIndex =
        filesView.sourceFilesInCompactionPerformer.stream()
            .map(TsFileResource::getMaxProgressIndex)
            .reduce(
                MinimumProgressIndex.INSTANCE,
                ProgressIndex::updateToMinimumEqualOrIsAfterProgressIndex);
    return PipeDataNodeAgent.task()
        .isConsensusDataRegionReplicationCompleted(
            Integer.parseInt(taskContext.dataRegionId), maxSourceProgressIndex);
  }

  @Override
  public void logInnerCompactionFiles(
      SimpleCompactionLogger compactionLogger,
      List<TsFileResource> sourceFiles,
      List<TsFileResource> targetFiles)
      throws IOException {
    compactionLogger.logSourceFiles(sourceFiles);
    compactionLogger.logTargetFiles(targetFiles);
    compactionLogger.force();
  }

  @Override
  public void logSettleCompactionFiles(
      SimpleCompactionLogger compactionLogger,
      List<TsFileResource> fullyDirtyFiles,
      List<TsFileResource> partiallyDirtyFiles,
      List<TsFileResource> targetFiles)
      throws IOException {
    compactionLogger.logSourceFiles(fullyDirtyFiles);
    compactionLogger.logEmptyTargetFiles(fullyDirtyFiles);
    compactionLogger.logSourceFiles(partiallyDirtyFiles);
    compactionLogger.logTargetFiles(targetFiles);
    compactionLogger.force();
  }

  @Override
  public List<TsFileResource> createInnerCompactionTargetTsFileResources(
      List<TsFileResource> orderedTargetPositionSources)
      throws IOException, DiskSpaceInsufficientException {
    CompactionTaskType taskType = taskContext.getCompactionTaskType();
    return TsFileNameGenerator.createLocalInnerCompactionTargetTsFileResources(
        orderedTargetPositionSources,
        filesView.sourceFilesInCompactionPerformer,
        filesView.sequence,
        filesView.getTargetFileSuffix(taskType));
  }

  @Override
  public TsFileResource createSettleCompactionTargetTsFileResource(
      List<TsFileResource> partiallyDirtyFiles) throws IOException {
    return TsFileNameGenerator.getSettleCompactionTargetFileResources(
        partiallyDirtyFiles,
        filesView.sequence,
        filesView.getTargetFileSuffix(taskContext.getCompactionTaskType()));
  }

  @Override
  public void prepareRecovery(CompactionLogAnalyzer logAnalyzer) {}

  @Override
  public void perform() throws Exception {
    taskContext.performer.setSourceFiles(filesView.sourceFilesInCompactionPerformer);
    taskContext.performer.setTargetFiles(filesView.targetFilesInPerformer);
    taskContext.performer.setSummary(taskContext.summary);
    taskContext.performer.perform();
  }

  @Override
  public void publishTargets() throws IOException {}

  @Override
  public boolean retireForInnerCompaction(boolean updateFileMetrics) throws IOException {
    return retireLockedSources(filesView.sourceFilesInLog, updateFileMetrics)
        == filesView.sourceFilesInLog.size();
  }

  @Override
  public int retireForSettleFullyDirty(List<TsFileResource> sources, boolean updateFileMetrics)
      throws IOException {
    return retireLockedSources(sources, updateFileMetrics);
  }

  protected int retireLockedSources(List<TsFileResource> sources, boolean updateFileMetrics) {
    int deletedSourceCount = 0;
    for (TsFileResource source : sources) {
      if (fileOperationAdaptor.remove(source)) {
        deletedSourceCount++;
        LOGGER.info(
            StorageEngineMessages.COMPACTION_DELETE_FILE, source.getTsFile().getAbsolutePath());
        if (updateFileMetrics) {
          FileMetrics.getInstance().deleteTsFile(Collections.singletonList(source));
        }
      } else {
        LOGGER.warn(
            StorageEngineMessages.STORAGE_LOG_COMPACTION_DELETE_FILE_FAILED_FILE_PATH_IS_6E1D2670,
            source.getTsFile().getAbsolutePath());
      }
    }
    return deletedSourceCount;
  }

  @Override
  public void rollbackTargets() throws IOException {
    CompactionRecoverException deletionException = null;
    for (TsFileResource targetFile : filesView.targetFilesInLog) {
      if (targetFile == null) {
        continue;
      }
      targetFile.writeLock();
      try {
        if (!fileOperationAdaptor.remove(targetFile)) {
          CompactionRecoverException exception =
              new CompactionRecoverException(
                  String.format(StorageEngineMessages.FAILED_TO_DELETE_TARGET_FILE, targetFile));
          if (deletionException == null) {
            deletionException = exception;
          } else {
            deletionException.addSuppressed(exception);
          }
        }
      } finally {
        targetFile.writeUnlock();
      }
    }
    if (deletionException != null) {
      throw deletionException;
    }
  }
}
