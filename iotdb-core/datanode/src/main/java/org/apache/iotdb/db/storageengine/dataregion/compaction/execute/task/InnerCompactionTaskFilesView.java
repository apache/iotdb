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

import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.storageengine.dataregion.compaction.constant.CompactionTaskType;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.CompactionUtils;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.generator.TsFileNameGenerator;

import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Holds the source and target file state used by an inner-space compaction task. */
public class InnerCompactionTaskFilesView {
  public List<TsFileResource> sortedAllSourceFilesInTask = Collections.emptyList();
  public List<TsFileResource> sourceFilesInCompactionPerformer = Collections.emptyList();
  public List<TsFileResource> skippedSourceFiles = Collections.emptyList();
  public boolean sequence;
  public List<TsFileResource> sourceFilesInLog = Collections.emptyList();

  /** Final targets used by compaction logging, replacement, and recovery. */
  public List<TsFileResource> targetFilesInLog = Collections.emptyList();

  /** Targets prepared and validated before they are published to targetFilesInLog. */
  public List<TsFileResource> targetFilesBeforePublish = Collections.emptyList();

  public List<TsFileResource> targetFilesForCompactionMods = Collections.emptyList();
  public List<TsFileResource> targetFilesInPerformer = Collections.emptyList();
  public List<TsFileResource> renamedTargetFiles = Collections.emptyList();
  public boolean[] isHoldingWriteLock;

  public long selectedFileSize;
  public int sumOfCompactionCount;
  public long maxFileVersion;
  public int maxCompactionCount;

  public String getTargetFileSuffix(CompactionTaskType taskType) {
    return CompactionUtils.getTmpFileSuffix(taskType);
  }

  public String getPerformerTargetFileSuffix(CompactionTaskType taskType) {
    return CompactionUtils.getTmpFileSuffix(taskType);
  }

  public void cleanup() {}

  public void setTargetFilesForCompaction(
      List<TsFileResource> targetFilesInPerformerForCompaction,
      List<TsFileResource> renamedTargetFilesForCompaction,
      CompactionTaskType taskType)
      throws IOException {
    renamedTargetFiles = renamedTargetFilesForCompaction;
    targetFilesInLog = new ArrayList<>(renamedTargetFiles);
    targetFilesInLog.addAll(targetFilesInPerformerForCompaction);
    targetFilesInPerformer = targetFilesInPerformerForCompaction;
    targetFilesForCompactionMods = targetFilesInPerformer;
    targetFilesBeforePublish = new ArrayList<>(renamedTargetFiles);
    targetFilesBeforePublish.addAll(targetFilesInPerformer);
  }

  public InnerCompactionTaskFilesView(
      List<TsFileResource> selectedFiles, List<TsFileResource> skippedFiles, boolean sequence) {
    this.sourceFilesInCompactionPerformer = selectedFiles;
    this.skippedSourceFiles = skippedFiles;
    this.sequence = sequence;
    this.sortedAllSourceFilesInTask =
        Stream.concat(sourceFilesInCompactionPerformer.stream(), skippedSourceFiles.stream())
            .sorted(TsFileResource::compareFileName)
            .collect(Collectors.toList());
  }

  public InnerCompactionTaskFilesView(List<TsFileResource> selectedFiles, boolean sequence) {
    this(selectedFiles, Collections.emptyList(), sequence);
    this.sourceFilesInLog = selectedFiles;
  }

  public void initialize() {
    collectSelectedFilesInfo();
  }

  /** Prepares task-scoped resources that should only be allocated once execution starts. */
  public void prepareForExecution() throws IOException {}

  public void collectSelectedFilesInfo() {
    selectedFileSize = 0L;
    sumOfCompactionCount = 0;
    maxFileVersion = -1L;
    maxCompactionCount = -1;
    if (sourceFilesInCompactionPerformer == null) {
      return;
    }
    for (TsFileResource resource : sourceFilesInCompactionPerformer) {
      collectInfoFromTsFileResource(resource);
    }
  }

  public void collectInfoFromTsFileResource(TsFileResource resource) {
    try {
      selectedFileSize += resource.getTsFileSize();
      TsFileNameGenerator.TsFileName fileName =
          TsFileNameGenerator.getTsFileName(resource.getTsFile().getName());
      sumOfCompactionCount += fileName.getInnerCompactionCnt();
      if (fileName.getInnerCompactionCnt() > maxCompactionCount) {
        maxCompactionCount = fileName.getInnerCompactionCnt();
      }
      if (fileName.getVersion() > maxFileVersion) {
        maxFileVersion = fileName.getVersion();
      }
    } catch (IOException e) {
      LoggerFactory.getLogger(IoTDBConstant.COMPACTION_LOGGER_NAME)
          .warn(StorageEngineMessages.FAIL_TO_GET_TSFILE_NAME, resource.getTsFile(), e);
    }
  }

  public void setSourceFilesForRecover(List<TsFileResource> sourceFiles) {
    sourceFilesInLog = sourceFiles;
    sortedAllSourceFilesInTask = sourceFiles;
    isHoldingWriteLock = new boolean[sourceFiles.size()];
  }

  public void setSourceFilesInCompactionPerformerForRecover(List<TsFileResource> sourceFiles) {
    sourceFilesInCompactionPerformer = sourceFiles;
  }

  public void setTargetFileForRecover(TsFileResource resource) {
    targetFilesInLog = Collections.singletonList(resource);
    targetFilesInPerformer = targetFilesInLog;
    targetFilesForCompactionMods = targetFilesInPerformer;
    renamedTargetFiles = Collections.emptyList();
  }

  public void setTargetFileForRecover(List<TsFileResource> resources) {
    targetFilesInLog = resources;
    targetFilesInPerformer = resources;
    targetFilesForCompactionMods = targetFilesInPerformer;
    renamedTargetFiles = Collections.emptyList();
  }
}
