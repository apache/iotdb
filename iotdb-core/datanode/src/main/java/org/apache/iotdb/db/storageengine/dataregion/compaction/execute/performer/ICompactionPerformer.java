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

package org.apache.iotdb.db.storageengine.dataregion.compaction.execute.performer;

import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.exception.IllegalSourceFileTypeException;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.CompactionTaskSummary;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;

import java.io.File;
import java.util.List;
import java.util.Map;

/**
 * CompactionPerformer is used to compact multiple files into one or multiple files. Different
 * performers may use different implementation to achieve this goal. Some may read chunk directly
 * from tsfile, and some may using read tools to read data point by point from tsfile. Notice, not
 * all kinds of Performer can be used for all kinds of compaction tasks!
 */
public interface ICompactionPerformer {

  @SuppressWarnings("squid:S112")
  void perform() throws Exception;

  void setTargetFiles(List<TsFileResource> targetFiles);

  void setSummary(CompactionTaskSummary summary);

  /** Overrides the physical files opened by compaction readers while keeping source resources. */
  default void setSourceFileReaderOverrides(Map<TsFileResource, File> sourceFileReaderOverrides) {}

  default void setSourceFiles(List<TsFileResource> files) {
    throw new IllegalSourceFileTypeException(
        StorageEngineMessages
            .STORAGE_EXCEPTION_CANNOT_SET_SINGLE_TYPE_OF_SOURCE_FILES_TO_THIS_KIND_OF_PERFORMER_6B422172);
  }

  default void setSourceFiles(List<TsFileResource> seqFiles, List<TsFileResource> unseqFiles) {
    throw new IllegalSourceFileTypeException(
        StorageEngineMessages
            .STORAGE_EXCEPTION_CANNOT_SET_BOTH_SEQ_FILES_AND_UNSEQ_FILES_TO_THIS_KIND_OF_F68F629E);
  }
}
