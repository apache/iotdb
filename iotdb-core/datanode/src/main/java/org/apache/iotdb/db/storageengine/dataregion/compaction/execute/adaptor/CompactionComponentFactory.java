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

import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.AbstractCompactionTask.CompactionTaskContext;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.InnerCompactionTaskFilesView;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.log.CompactionLogAnalyzer;
import org.apache.iotdb.db.storageengine.dataregion.compaction.schedule.CompactionScheduleContext;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;

import org.apache.tsfile.encrypt.EncryptParameter;

import java.util.List;

/** Provides replaceable components used throughout compaction. */
public class CompactionComponentFactory {
  public static CompactionComponentFactory getInstance() {
    return InstanceHolder.INSTANCE;
  }

  private static class InstanceHolder {
    private static final CompactionComponentFactory INSTANCE =
        CompactionTaskFileExecutionServiceProvider.getInstance().createCompactionComponentFactory();
  }

  public ICompactionFileOperationAdaptor createFileOperationAdaptor() {
    return new LocalCompactionFileOperationAdaptor();
  }

  public CompactionScheduleContext createScheduleContext(EncryptParameter encryptParameter) {
    return new CompactionScheduleContext(encryptParameter);
  }

  public InnerCompactionTaskFilesView createFilesView(
      List<TsFileResource> selectedFiles, boolean sequence) {
    InnerCompactionTaskFilesView filesView =
        new InnerCompactionTaskFilesView(selectedFiles, sequence);
    filesView.initialize();
    return filesView;
  }

  public InnerCompactionTaskFilesView createFilesView(
      List<TsFileResource> selectedFiles, List<TsFileResource> skippedFiles, boolean sequence) {
    InnerCompactionTaskFilesView filesView =
        new InnerCompactionTaskFilesView(selectedFiles, skippedFiles, sequence);
    filesView.initialize();
    return filesView;
  }

  public IInnerSpaceCompactionTaskAdaptor createTaskAdaptor(
      InnerCompactionTaskFilesView filesView, CompactionTaskContext taskContext) {
    return new LocalInnerSpaceCompactionTaskAdaptor(filesView, taskContext);
  }

  public IInnerSpaceCompactionTaskAdaptor createTaskAdaptorForRecovery(
      InnerCompactionTaskFilesView filesView,
      CompactionTaskContext taskContext,
      CompactionLogAnalyzer logAnalyzer) {
    return createTaskAdaptor(filesView, taskContext);
  }
}
