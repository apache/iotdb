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

import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.log.SimpleCompactionLogger;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;

import java.io.IOException;
import java.util.List;

/** Writes the files involved in an inner-space compaction task to its recovery log. */
public interface IInnerCompactionTaskLogAdaptor {
  /** Logs the source and target files of a regular inner-space compaction. */
  void logInnerCompactionFiles(
      SimpleCompactionLogger compactionLogger,
      List<TsFileResource> sourceFiles,
      List<TsFileResource> targetFiles)
      throws IOException;

  /**
   * Logs both settle source groups and their target files. Fully-dirty files are also recorded as
   * empty targets so recovery can distinguish them from partially-dirty files.
   */
  void logSettleCompactionFiles(
      SimpleCompactionLogger compactionLogger,
      List<TsFileResource> fullyDirtyFiles,
      List<TsFileResource> partiallyDirtyFiles,
      List<TsFileResource> targetFiles)
      throws IOException;
}
