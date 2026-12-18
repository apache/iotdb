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

import org.apache.iotdb.commons.exception.DiskSpaceInsufficientException;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.log.CompactionLogAnalyzer;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;

import java.io.IOException;
import java.util.List;

/** Defines task-level operations for inner-space compaction. */
public interface IInnerSpaceCompactionTaskAdaptor extends IInnerCompactionTaskLogAdaptor {

  /** Returns whether the current task-level admission checks permit compaction. */
  boolean isCompactionAdmissionAllowed();

  /** Prepares adaptor-specific recovery data; the analyzer is null for in-process recovery. */
  void prepareRecovery(CompactionLogAnalyzer logAnalyzer) throws IOException;

  /**
   * Creates one final target TsFileResource for each ordered target-position source.
   *
   * <p>The supplied source resources determine the target count, order, time/version-based naming,
   * and target tier placement when applicable. The concrete adaptor determines the storage-specific
   * metadata of the created targets.
   *
   * @param orderedTargetPositionSources ordered source resources that determine target count and
   *     naming
   * @return newly created target TsFileResources in the same order as {@code
   *     orderedTargetPositionSources}
   * @throws IOException if a target path cannot be prepared
   * @throws DiskSpaceInsufficientException if a suitable target directory cannot be allocated
   */
  List<TsFileResource> createInnerCompactionTargetTsFileResources(
      List<TsFileResource> orderedTargetPositionSources)
      throws IOException, DiskSpaceInsufficientException;

  /**
   * Creates the final target TsFileResource for a settle compaction task.
   *
   * <p>The supplied source resources determine the target time/version and file name. The concrete
   * adaptor determines where the settle target is allocated and what storage-specific metadata it
   * carries.
   *
   * @param partiallyDirtyFiles sources that are compacted into the settle target
   * @return newly created settle target TsFileResource
   * @throws IOException if a target path cannot be prepared
   */
  TsFileResource createSettleCompactionTargetTsFileResource(
      List<TsFileResource> partiallyDirtyFiles) throws IOException;

  /** Publishes performer output to its final target location. */
  void publishTargets() throws IOException;

  /** Runs the configured compaction performer. */
  void perform() throws Exception;

  /** Retires one source file that has no corresponding target. */
  boolean retireSource(TsFileResource sourceFile) throws IOException;

  /** Completes retirement for sources that have no corresponding target. */
  void retireSourcesWithoutTargets() throws IOException;

  /**
   * Retires source files after successful target publication and replacement.
   *
   * @param updateFileMetrics whether to update FileMetrics after retiring the source files
   * @return whether all source files were retired successfully
   */
  boolean retireSources(boolean updateFileMetrics) throws IOException;

  /** Removes targets belonging to an abandoned compaction attempt. */
  void rollbackTargets() throws IOException;
}
