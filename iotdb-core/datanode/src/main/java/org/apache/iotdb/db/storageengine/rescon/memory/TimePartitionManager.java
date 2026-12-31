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

package org.apache.iotdb.db.storageengine.rescon.memory;

import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.memory.IMemoryBlock;
import org.apache.iotdb.commons.memory.MemoryBlockType;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.listener.PipeTimePartitionListener;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;

import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;

/** Manage all the time partitions for all data regions and control the total memory of them */
public class TimePartitionManager {
  private static final Logger logger = LoggerFactory.getLogger(TimePartitionManager.class);

  private enum DegradationResult {
    DEGRADED,
    ALREADY_DEGRADED,
    FAILED
  }

  final Map<DataRegionId, Map<Long, TimePartitionInfo>> timePartitionInfoMap;

  IMemoryBlock timePartitionInfoMemoryBlock;

  /**
   * Entries replaced in timePartitionInfoMap whose LastFlushTimeMap is still alive because it
   * failed to be degraded. Their memory is still accounted, and is released exactly once: after
   * they are degraded by a later eviction, after their DataRegion is garbage collected, or when the
   * data region id is removed. Guarded by timePartitionInfoMap.
   */
  private final List<TimePartitionInfo> replacedTimePartitionInfos = new ArrayList<>();

  private TimePartitionManager() {
    timePartitionInfoMap = new HashMap<>();
    timePartitionInfoMemoryBlock =
        IoTDBDescriptor.getInstance()
            .getMemoryConfig()
            .getTimePartitionInfoMemoryManager()
            .exactAllocate("TimePartitionInfoMemoryBlock", MemoryBlockType.DYNAMIC);
  }

  public void registerTimePartitionInfo(TimePartitionInfo timePartitionInfo) {
    synchronized (timePartitionInfoMap) {
      TreeMap<Long, TimePartitionInfo> timePartitionInfoMapForRegion =
          (TreeMap<Long, TimePartitionInfo>)
              timePartitionInfoMap.computeIfAbsent(
                  timePartitionInfo.dataRegionId, k -> new TreeMap<>());

      TimePartitionInfo previous =
          timePartitionInfoMapForRegion.put(timePartitionInfo.partitionId, timePartitionInfo);

      // Account the memory of the registered partition. The memory of the replaced entry is only
      // released when the LastFlushTimeMap it accounts for is gone or degraded.
      long releasedMemSize = 0;
      if (previous != null) {
        if (canReleaseReplacedTimePartitionInfo(previous, timePartitionInfo)) {
          releasedMemSize = previous.memSize;
        } else {
          // keep it charged, and keep it reachable so that it can be degraded or released later
          replacedTimePartitionInfos.add(previous);
        }
      }
      long memSizeDelta = timePartitionInfo.memSize - releasedMemSize;
      if (memSizeDelta != 0) {
        timePartitionInfoMemoryBlock.forceAllocateWithoutLimitation(memSizeDelta);
      }

      // We need to ensure that the following method is called before
      // PipeInsertionDataNodeListener.listenToInsertNode.
      PipeTimePartitionListener.getInstance()
          .listenToTimePartitionGrow(
              timePartitionInfo.dataRegionId.getId(),
              new Pair<>(
                  timePartitionInfoMapForRegion.firstKey(),
                  timePartitionInfoMapForRegion.lastKey()));
    }
  }

  /**
   * Called when {@code current} replaces {@code previous} in timePartitionInfoMap.
   *
   * @return whether the flush-time map is degraded or its owning DataRegion was collected
   */
  private boolean canReleaseReplacedTimePartitionInfo(
      TimePartitionInfo previous, TimePartitionInfo current) {
    DataRegion previousDataRegion = previous.getDataRegion();
    if (previousDataRegion == null || previousDataRegion == current.getDataRegion()) {
      // Either the same region registers the partition again (its memory is accounted by the new
      // entry), or the previous entry has no live region reference (garbage collected together
      // with its map, or registered via the @TestOnly constructor without a region).
      return true;
    }
    // The previous entry belongs to another region with the same id that is still alive, e.g. the
    // old region kept in StorageEngine while its replacement is recovered for snapshot loading.
    // Its LastFlushTimeMap is still on the heap and can no longer be found through
    // timePartitionInfoMap, so degrade it now instead of only dropping its accounting.
    final DegradationResult result = degradeReplacedTimePartitionInfo(previous);
    if (result == DegradationResult.DEGRADED) {
      logDegradedTimePartitionInfo(
          previous, timePartitionInfoMemoryBlock.getUsedMemoryInBytes() - previous.memSize);
    }
    return result != DegradationResult.FAILED;
  }

  /**
   * Degrade the LastFlushTimeMap accounted by an entry that is no longer in timePartitionInfoMap.
   * The fallback to StorageEngine is not used, because the region registered there is the one that
   * replaced this entry.
   *
   * @return whether the entry's LastFlushTimeMap was degraded, was already degraded, or the owning
   *     DataRegion was garbage collected
   */
  private DegradationResult degradeReplacedTimePartitionInfo(TimePartitionInfo replaced) {
    DataRegion replacedDataRegion = replaced.getDataRegion();
    if (replacedDataRegion == null) {
      // garbage collected together with its LastFlushTimeMap
      return DegradationResult.ALREADY_DEGRADED;
    }
    boolean degraded;
    try {
      degraded = replacedDataRegion.degradeFlushTimeMap(replaced.partitionId);
      if (!degraded && !replacedDataRegion.isFlushTimeMapDegraded(replaced.partitionId)) {
        return DegradationResult.FAILED;
      }
    } catch (RuntimeException e) {
      logger.warn(
          StorageEngineMessages.STORAGE_LOG_FAILED_TO_DEGRADE_LASTFLUSHTIMEMAP_OF_REPLACED_47B56998,
          replaced.dataRegionId,
          replaced.partitionId,
          e);
      return DegradationResult.FAILED;
    }
    return degraded ? DegradationResult.DEGRADED : DegradationResult.ALREADY_DEGRADED;
  }

  public void updateAfterFlushing(
      DataRegionId dataRegionId,
      long timePartitionId,
      long systemFlushTime,
      long memSize,
      boolean isActive) {
    synchronized (timePartitionInfoMap) {
      TimePartitionInfo timePartitionInfo =
          timePartitionInfoMap
              .computeIfAbsent(dataRegionId, k -> new TreeMap<>())
              .get(timePartitionId);
      if (timePartitionInfo != null) {
        final DataRegion dataRegion = getDataRegionForTimePartitionInfo(timePartitionInfo);
        if (dataRegion != null && dataRegion.isFlushTimeMapDegraded(timePartitionId)) {
          removeTimePartitionInfoAndRelease(timePartitionInfo);
        } else {
          timePartitionInfo.lastSystemFlushTime = systemFlushTime;
          timePartitionInfoMemoryBlock.forceAllocateWithoutLimitation(
              memSize - timePartitionInfo.memSize);
          timePartitionInfo.memSize = memSize;
          timePartitionInfo.isActive = isActive;
        }
        releaseCollectedReplacedTimePartitionInfos();
        if (isMemoryExceeded()) {
          degradeLastFlushTime();
        }
      }
    }
  }

  /** Retry a deferred flush-time-map degradation after its DataRegion releases the insert lock. */
  public void retryDegradeLastFlushTime(DataRegion dataRegion, long timePartitionId) {
    synchronized (timePartitionInfoMap) {
      final DataRegionId dataRegionId = new DataRegionId(dataRegion.getDataRegionId());
      final Map<Long, TimePartitionInfo> timePartitionInfoMapForRegion =
          timePartitionInfoMap.get(dataRegionId);
      if (timePartitionInfoMapForRegion != null) {
        final TimePartitionInfo timePartitionInfo =
            timePartitionInfoMapForRegion.get(timePartitionId);
        if (timePartitionInfo != null && timePartitionInfo.getDataRegion() == dataRegion) {
          final DegradationResult result = degradeTimePartitionInfo(timePartitionInfo);
          if (result != DegradationResult.FAILED
              && removeTimePartitionInfoAndRelease(timePartitionInfo)
              && result == DegradationResult.DEGRADED) {
            logDegradedTimePartitionInfo(
                timePartitionInfo, timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
          }
        }
      }

      for (final TimePartitionInfo replaced : new ArrayList<>(replacedTimePartitionInfos)) {
        if (replaced.dataRegionId.equals(dataRegionId)
            && replaced.partitionId == timePartitionId
            && replaced.getDataRegion() == dataRegion) {
          final DegradationResult result = degradeReplacedTimePartitionInfo(replaced);
          if (result != DegradationResult.FAILED
              && removeReplacedTimePartitionInfoAndRelease(replaced)
              && result == DegradationResult.DEGRADED) {
            logDegradedTimePartitionInfo(
                replaced, timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
          }
        }
      }

      if (isMemoryExceeded()) {
        degradeLastFlushTime();
      }
    }
  }

  /** Release the memory of the replaced entries whose DataRegion has been garbage collected. */
  private void releaseCollectedReplacedTimePartitionInfos() {
    if (replacedTimePartitionInfos.isEmpty()) {
      return;
    }
    Iterator<TimePartitionInfo> replacedIterator = replacedTimePartitionInfos.iterator();
    while (replacedIterator.hasNext()) {
      TimePartitionInfo replaced = replacedIterator.next();
      if (replaced.getDataRegion() == null) {
        timePartitionInfoMemoryBlock.release(replaced.memSize);
        replacedIterator.remove();
      }
    }
  }

  public void updateAfterOpeningTsFileProcessor(DataRegionId dataRegionId, long timePartitionId) {
    synchronized (timePartitionInfoMap) {
      TimePartitionInfo timePartitionInfo =
          timePartitionInfoMap
              .computeIfAbsent(dataRegionId, k -> new TreeMap<>())
              .get(timePartitionId);
      if (timePartitionInfo != null) {
        timePartitionInfo.isActive = true;
      }
    }
  }

  private void degradeLastFlushTime() {
    synchronized (timePartitionInfoMap) {
      // Replaced entries first: they belong to regions that have been replaced, and are retried
      // here because their previous degradation failed.
      degradeReplacedTimePartitionInfos();
      if (!isMemoryExceeded()) {
        return;
      }

      TreeSet<TimePartitionInfo> treeSet = new TreeSet<>(TimePartitionInfo::comparePriority);
      collectLiveTimePartitionInfosAndReleaseCollected(treeSet);

      while (isMemoryExceeded()) {
        TimePartitionInfo timePartitionInfo = treeSet.pollFirst();
        if (timePartitionInfo == null) {
          return;
        }
        final DegradationResult result = degradeTimePartitionInfo(timePartitionInfo);
        if (result != DegradationResult.FAILED
            && removeTimePartitionInfoAndRelease(timePartitionInfo)
            && result == DegradationResult.DEGRADED) {
          logDegradedTimePartitionInfo(
              timePartitionInfo, timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
        }
      }
    }
  }

  private void collectLiveTimePartitionInfosAndReleaseCollected(
      TreeSet<TimePartitionInfo> livePartitionInfos) {
    Iterator<Map.Entry<DataRegionId, Map<Long, TimePartitionInfo>>> regionIterator =
        timePartitionInfoMap.entrySet().iterator();
    while (regionIterator.hasNext()) {
      Map<Long, TimePartitionInfo> timePartitionInfoMapForRegion = regionIterator.next().getValue();
      Iterator<TimePartitionInfo> partitionIterator =
          timePartitionInfoMapForRegion.values().iterator();
      while (partitionIterator.hasNext()) {
        TimePartitionInfo info = partitionIterator.next();
        if (info.isDataRegionCollected()) {
          timePartitionInfoMemoryBlock.release(info.memSize);
          partitionIterator.remove();
        } else {
          livePartitionInfos.add(info);
        }
      }
      if (timePartitionInfoMapForRegion.isEmpty()) {
        regionIterator.remove();
      }
    }
  }

  private boolean isMemoryExceeded() {
    return timePartitionInfoMemoryBlock.getUsedMemoryInBytes()
        > timePartitionInfoMemoryBlock.getTotalMemorySizeInBytes();
  }

  private void degradeReplacedTimePartitionInfos() {
    for (TimePartitionInfo replaced : new ArrayList<>(replacedTimePartitionInfos)) {
      if (!isMemoryExceeded()) {
        return;
      }
      final DegradationResult result = degradeReplacedTimePartitionInfo(replaced);
      if (result != DegradationResult.FAILED
          && removeReplacedTimePartitionInfoAndRelease(replaced)
          && result == DegradationResult.DEGRADED) {
        logDegradedTimePartitionInfo(replaced, timePartitionInfoMemoryBlock.getUsedMemoryInBytes());
      }
    }
  }

  /**
   * Degrade the LastFlushTimeMap accounted by a registered entry.
   *
   * @return the result of attempting to degrade the LastFlushTimeMap
   */
  private DegradationResult degradeTimePartitionInfo(TimePartitionInfo timePartitionInfo) {
    // When the entry holds a WeakReference to its owning DataRegion, never fall back to
    // StorageEngine if the reference has been cleared: that owner was garbage collected together
    // with its map, and StorageEngine may now hold a different replacement region with the same
    // DataRegionId.
    DataRegion dataRegion = getDataRegionForTimePartitionInfo(timePartitionInfo);
    boolean degraded = false;
    if (dataRegion != null) {
      try {
        degraded = dataRegion.degradeFlushTimeMap(timePartitionInfo.partitionId);
        if (!degraded && !dataRegion.isFlushTimeMapDegraded(timePartitionInfo.partitionId)) {
          // The region is inserting, so its flush-time map was left unchanged. Keep its memory
          // accounting and retry degradation during a later memory-manager pass.
          return DegradationResult.FAILED;
        }
      } catch (RuntimeException e) {
        // The LastFlushTimeMap is not degraded, so its memory is still occupied. Keep the entry
        // and its memory accounting, it can be degraded again later.
        logger.warn(
            StorageEngineMessages.STORAGE_LOG_FAILED_TO_DEGRADE_LASTFLUSHTIMEMAP_OF_2B2924D0,
            timePartitionInfo.dataRegionId,
            timePartitionInfo.partitionId,
            e);
        return DegradationResult.FAILED;
      }
    }
    return degraded ? DegradationResult.DEGRADED : DegradationResult.ALREADY_DEGRADED;
  }

  private DataRegion getDataRegionForTimePartitionInfo(TimePartitionInfo timePartitionInfo) {
    return timePartitionInfo.hasDataRegionRef()
        ? timePartitionInfo.getDataRegion()
        : StorageEngine.getInstance().getDataRegion(timePartitionInfo.dataRegionId);
  }

  private boolean removeTimePartitionInfoAndRelease(TimePartitionInfo timePartitionInfo) {
    final Map<Long, TimePartitionInfo> timePartitionInfoMapForRegion =
        timePartitionInfoMap.get(timePartitionInfo.dataRegionId);
    if (timePartitionInfoMapForRegion == null
        || !timePartitionInfoMapForRegion.remove(
            timePartitionInfo.partitionId, timePartitionInfo)) {
      return false;
    }
    timePartitionInfoMemoryBlock.release(timePartitionInfo.memSize);
    return true;
  }

  private boolean removeReplacedTimePartitionInfoAndRelease(TimePartitionInfo timePartitionInfo) {
    if (!replacedTimePartitionInfos.remove(timePartitionInfo)) {
      return false;
    }
    timePartitionInfoMemoryBlock.release(timePartitionInfo.memSize);
    return true;
  }

  private void logDegradedTimePartitionInfo(
      TimePartitionInfo timePartitionInfo, long memorySizeAfterDegradation) {
    logger.info(
        StorageEngineMessages
            .STORAGE_LOG_DEGRADE_LASTFLUSHTIMEMAP_OF_OLD_TIMEPARTITIONINFO_MEM_SIZE_BED053EE,
        timePartitionInfo.dataRegionId,
        timePartitionInfo.partitionId,
        timePartitionInfo.memSize,
        memorySizeAfterDegradation);
  }

  public void removeTimePartitionInfo(DataRegionId dataRegionId) {
    synchronized (timePartitionInfoMap) {
      Map<Long, TimePartitionInfo> timePartitionInfoMapForRegion =
          timePartitionInfoMap.remove(dataRegionId);
      if (timePartitionInfoMapForRegion != null) {
        for (TimePartitionInfo timePartitionInfo : timePartitionInfoMapForRegion.values()) {
          if (timePartitionInfo != null) {
            timePartitionInfoMemoryBlock.release(timePartitionInfo.memSize);
          }
        }
      }
      // The data region id is removed, so the replaced entries of it are no longer accounted.
      Iterator<TimePartitionInfo> replacedIterator = replacedTimePartitionInfos.iterator();
      while (replacedIterator.hasNext()) {
        TimePartitionInfo replaced = replacedIterator.next();
        if (replaced.dataRegionId.equals(dataRegionId)) {
          timePartitionInfoMemoryBlock.release(replaced.memSize);
          replacedIterator.remove();
        }
      }
    }
  }

  @TestOnly
  public TimePartitionInfo getTimePartitionInfo(DataRegionId dataRegionId, long timePartitionId) {
    synchronized (timePartitionInfoMap) {
      Map<Long, TimePartitionInfo> timePartitionInfoMapForDataRegion =
          timePartitionInfoMap.get(dataRegionId);
      if (timePartitionInfoMapForDataRegion == null) {
        return null;
      }
      return timePartitionInfoMapForDataRegion.get(timePartitionId);
    }
  }

  @TestOnly
  public void clear() {
    synchronized (timePartitionInfoMap) {
      timePartitionInfoMap.clear();
      replacedTimePartitionInfos.clear();
      timePartitionInfoMemoryBlock.setUsedMemoryInBytes(0L);
    }
  }

  @TestOnly
  public void setTimePartitionInfoMemoryThreshold(long timePartitionInfoMemoryThreshold) {
    timePartitionInfoMemoryBlock.setTotalMemorySizeInBytes(timePartitionInfoMemoryThreshold);
  }

  public static TimePartitionManager getInstance() {
    return TimePartitionManager.InstanceHolder.instance;
  }

  private static class InstanceHolder {
    private InstanceHolder() {}

    private static TimePartitionManager instance = new TimePartitionManager();
  }

  //////////////////////////// APIs provided for pipe engine ////////////////////////////

  public Pair<Long, Long> getTimePartitionIdBound(DataRegionId dataRegionId) {
    synchronized (timePartitionInfoMap) {
      Map<Long, TimePartitionInfo> timePartitionInfoMapForDataRegion =
          timePartitionInfoMap.get(dataRegionId);
      if (Objects.nonNull(timePartitionInfoMapForDataRegion)
          && !timePartitionInfoMapForDataRegion.isEmpty()
          && timePartitionInfoMapForDataRegion instanceof TreeMap) {
        return new Pair<>(
            ((TreeMap<Long, TimePartitionInfo>) timePartitionInfoMapForDataRegion).firstKey(),
            ((TreeMap<Long, TimePartitionInfo>) timePartitionInfoMapForDataRegion).lastKey());
      }
    }
    return null;
  }
}
