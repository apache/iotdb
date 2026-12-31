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

package org.apache.iotdb.db.pipe.source.dataregion.realtime.assigner;

import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.MinimumProgressIndex;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;

import javax.annotation.Nonnull;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

public class PipeTsFileEpochProgressIndexAndFlushManager {

  // data region id -> task scope id -> tsFile path -> max progress index
  private final Map<Integer, Map<String, Map<String, TsFileResource>>> progressIndexKeeper =
      new ConcurrentHashMap<>();

  // Progress indexes of committed events that could not be reported yet because an older TsFile
  // was still pending. They are merged into a later commit after the older files retire.
  private final Map<Integer, Map<String, List<ProgressIndex>>> deferredProgressKeeper =
      new ConcurrentHashMap<>();

  public synchronized void registerResource(
      final int dataRegionId, final String taskScopeID, final TsFileResource resource) {
    progressIndexKeeper
        .computeIfAbsent(dataRegionId, k -> new ConcurrentHashMap<>())
        .computeIfAbsent(taskScopeID, k -> new ConcurrentHashMap<>())
        .putIfAbsent(resource.getTsFilePath(), resource);
  }

  public synchronized void eliminateProgressIndex(
      final int dataRegionId, final @Nonnull String taskScopeID, final String filePath) {
    final Map<String, Map<String, TsFileResource>> scopeProgressIndexKeeper =
        progressIndexKeeper.get(dataRegionId);
    if (scopeProgressIndexKeeper != null) {
      final Map<String, TsFileResource> tsFileProgressIndexKeeper =
          scopeProgressIndexKeeper.get(taskScopeID);
      if (tsFileProgressIndexKeeper != null) {
        tsFileProgressIndexKeeper.remove(filePath);
        if (tsFileProgressIndexKeeper.isEmpty()) {
          scopeProgressIndexKeeper.remove(taskScopeID);
          if (scopeProgressIndexKeeper.isEmpty()) {
            progressIndexKeeper.remove(dataRegionId);
          }
        }
      }
    }
  }

  /**
   * Records a progress index that has been committed (or fully transferred) but cannot be reported
   * yet because an older TsFile is still pending. It will be merged into a later commit once the
   * blocking files retire.
   */
  public synchronized void registerDeferredProgress(
      final int dataRegionId,
      final @Nonnull String taskScopeID,
      final ProgressIndex progressIndex) {
    if (Objects.isNull(progressIndex)) {
      return;
    }
    final List<ProgressIndex> deferredProgress =
        deferredProgressKeeper
            .computeIfAbsent(dataRegionId, k -> new ConcurrentHashMap<>())
            .computeIfAbsent(taskScopeID, k -> new ArrayList<>());
    if (!deferredProgress.contains(progressIndex)) {
      deferredProgress.add(progressIndex);
    }
  }

  /**
   * Resolves the progress index to apply for a commit. If the committing event is after an older
   * pending TsFile, its progress is deferred and {@link MinimumProgressIndex} is returned, keeping
   * the reported progress safe. Once the older files retire, a later commit merges the deferred
   * progress into its own progress index, so both files are reported by one commit id in order.
   */
  public synchronized ProgressIndex resolveProgressIndexForCommit(
      final int dataRegionId,
      final @Nonnull String taskScopeID,
      final String tsFilePath,
      final ProgressIndex progressIndex) {
    if (Objects.isNull(progressIndex)) {
      return MinimumProgressIndex.INSTANCE;
    }

    if (isProgressIndexAfterOrEquals(dataRegionId, taskScopeID, tsFilePath, progressIndex)) {
      final List<ProgressIndex> deferredProgress =
          deferredProgressKeeper
              .computeIfAbsent(dataRegionId, k -> new ConcurrentHashMap<>())
              .computeIfAbsent(taskScopeID, k -> new ArrayList<>());
      if (!deferredProgress.contains(progressIndex)) {
        deferredProgress.add(progressIndex);
      }
      return MinimumProgressIndex.INSTANCE;
    }

    ProgressIndex resolvedProgressIndex = progressIndex;
    final Map<String, List<ProgressIndex>> scopeDeferredProgress =
        deferredProgressKeeper.get(dataRegionId);
    if (scopeDeferredProgress != null) {
      final List<ProgressIndex> deferredProgress = scopeDeferredProgress.get(taskScopeID);
      if (deferredProgress != null && !deferredProgress.isEmpty()) {
        final Iterator<ProgressIndex> iterator = deferredProgress.iterator();
        while (iterator.hasNext()) {
          final ProgressIndex deferred = iterator.next();
          if (!isProgressIndexAfterOrEquals(dataRegionId, taskScopeID, tsFilePath, deferred)) {
            resolvedProgressIndex =
                resolvedProgressIndex.updateToMinimumEqualOrIsAfterProgressIndex(deferred);
            iterator.remove();
          }
        }
        if (deferredProgress.isEmpty()) {
          scopeDeferredProgress.remove(taskScopeID);
          if (scopeDeferredProgress.isEmpty()) {
            deferredProgressKeeper.remove(dataRegionId);
          }
        }
      }
    }
    return resolvedProgressIndex;
  }

  public synchronized void clearProgressIndex(
      final int dataRegionId, final @Nonnull String taskScopeID) {
    final Map<String, Map<String, TsFileResource>> scopeProgressIndexKeeper =
        progressIndexKeeper.get(dataRegionId);
    if (scopeProgressIndexKeeper != null) {
      scopeProgressIndexKeeper.remove(taskScopeID);
      if (scopeProgressIndexKeeper.isEmpty()) {
        progressIndexKeeper.remove(dataRegionId);
      }
    }

    final Map<String, List<ProgressIndex>> scopeDeferredProgress =
        deferredProgressKeeper.get(dataRegionId);
    if (scopeDeferredProgress != null) {
      scopeDeferredProgress.remove(taskScopeID);
      if (scopeDeferredProgress.isEmpty()) {
        deferredProgressKeeper.remove(dataRegionId);
      }
    }
  }

  public synchronized boolean containsTsFile(
      final int dataRegionId, final @Nonnull String taskScopeID, final String tsFilePath) {
    final Map<String, Map<String, TsFileResource>> scopeProgressIndexKeeper =
        progressIndexKeeper.get(dataRegionId);
    if (scopeProgressIndexKeeper == null) {
      return false;
    }

    final Map<String, TsFileResource> tsFileProgressIndexKeeper =
        scopeProgressIndexKeeper.get(taskScopeID);
    return tsFileProgressIndexKeeper != null && tsFileProgressIndexKeeper.containsKey(tsFilePath);
  }

  public synchronized boolean isProgressIndexAfterOrEquals(
      final int dataRegionId,
      final String taskScopeID,
      final String tsFilePath,
      final ProgressIndex progressIndex) {
    final Map<String, Map<String, TsFileResource>> scopeProgressIndexKeeper =
        progressIndexKeeper.get(dataRegionId);
    if (scopeProgressIndexKeeper == null) {
      return false;
    }

    final Map<String, TsFileResource> tsFileProgressIndexKeeper =
        scopeProgressIndexKeeper.get(taskScopeID);
    if (tsFileProgressIndexKeeper == null) {
      return false;
    }

    return tsFileProgressIndexKeeper.entrySet().stream()
        .filter(entry -> !Objects.equals(entry.getKey(), tsFilePath))
        .map(Entry::getValue)
        .filter(Objects::nonNull)
        .anyMatch(resource -> progressIndex.isEqualOrAfter(resource.getMaxProgressIndex()));
  }

  //////////////////////////// singleton ////////////////////////////

  private static class PipeTimePartitionProgressIndexKeeperHolder {

    private static final PipeTsFileEpochProgressIndexAndFlushManager INSTANCE =
        new PipeTsFileEpochProgressIndexAndFlushManager();

    private PipeTimePartitionProgressIndexKeeperHolder() {
      // empty constructor
    }
  }

  public static PipeTsFileEpochProgressIndexAndFlushManager getInstance() {
    return PipeTsFileEpochProgressIndexAndFlushManager.PipeTimePartitionProgressIndexKeeperHolder
        .INSTANCE;
  }

  private PipeTsFileEpochProgressIndexAndFlushManager() {
    // empty constructor
  }
}
