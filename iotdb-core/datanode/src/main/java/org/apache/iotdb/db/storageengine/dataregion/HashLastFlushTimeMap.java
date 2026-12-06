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

package org.apache.iotdb.db.storageengine.dataregion;

import org.apache.tsfile.file.metadata.IDeviceID;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class HashLastFlushTimeMap implements ILastFlushTimeMap {

  long LONG_SIZE = 24;

  long HASHMAP_NODE_BASIC_SIZE = 14 + LONG_SIZE;

  /**
   * time partition id -> map, which contains device -> largest timestamp of the latest memtable to
   * be submitted to asyncTryToFlush partitionLatestFlushedTimeForEachDevice determines whether a
   * data point should be put into a sequential file or an unsequential file. Data of some device
   * with timestamp less than or equals to the device's latestFlushedTime should go into an
   * unsequential file.
   *
   * <p>It is used to separate sequence and unsequence data.
   */
  private final Map<Long, ILastFlushTime> partitionLatestFlushedTime = new ConcurrentHashMap<>();

  /** record memory cost of map for each partitionId */
  private final Map<Long, Long> memCostForEachPartition = new ConcurrentHashMap<>();

  /*
   * Concurrency note: every mutation of an ILastFlushTime (and of the memory cost of its partition)
   * is performed inside partitionLatestFlushedTime.compute(partitionId, ...). The degradation
   * triggered by TimePartitionManager may run in another thread (e.g. the recovery thread of
   * another DataRegion, or a flush thread that does not hold this region's write lock), and it
   * replaces the ILastFlushTime inside computeIfPresent(partitionId, ...). Serializing both on the
   * same key guarantees that the degradation never iterates a DeviceLastFlushTime that is being
   * modified, and that no update is applied to a stale DeviceLastFlushTime after it was replaced.
   */

  // For sync recover resource without fileTimeIndexCache and load
  @Override
  public void updateMultiDeviceFlushedTime(
      long timePartitionId, Map<IDeviceID, Long> flushedTimeMap) {
    if (flushedTimeMap.isEmpty()) {
      return;
    }
    partitionLatestFlushedTime.compute(
        timePartitionId,
        (id, lastFlushTime) -> {
          ILastFlushTime flushTimeMapForPartition =
              lastFlushTime == null ? new DeviceLastFlushTime() : lastFlushTime;
          // a degraded partition only keeps one long, so device entries cost no extra memory
          boolean isDeviceLevel = flushTimeMapForPartition instanceof DeviceLastFlushTime;
          long memIncr = 0L;
          for (Map.Entry<IDeviceID, Long> entry : flushedTimeMap.entrySet()) {
            if (isDeviceLevel
                && flushTimeMapForPartition.getLastFlushTime(entry.getKey()) == Long.MIN_VALUE) {
              memIncr += HASHMAP_NODE_BASIC_SIZE + entry.getKey().ramBytesUsed();
            }
            flushTimeMapForPartition.updateLastFlushTime(entry.getKey(), entry.getValue());
          }
          memCostForEachPartition.merge(id, memIncr, Long::sum);
          return flushTimeMapForPartition;
        });
  }

  // For async recover resource with fileTimeIndexCache
  @Override
  public void upgradeAndUpdateMultiDeviceFlushedTime(
      long timePartitionId, Map<IDeviceID, Long> flushedTimeMap) {
    if (flushedTimeMap.isEmpty()) {
      return;
    }
    partitionLatestFlushedTime.compute(
        timePartitionId,
        (id, lastFlushTime) -> {
          ILastFlushTime flushTimeMapForPartition =
              lastFlushTime == null ? new DeviceLastFlushTime() : lastFlushTime;
          if (flushTimeMapForPartition instanceof PartitionLastFlushTime) {
            // The partition only keeps a partition-level flush time, either because it was
            // recovered from the FileTimeIndexCache, or because TimePartitionManager has degraded
            // it to release memory. Keep it degraded, but merge the recovered maximum into it so
            // that the partition flush time is never lower than the real max end time.
            for (long flushedTime : flushedTimeMap.values()) {
              flushTimeMapForPartition.updateLastFlushTime(null, flushedTime);
            }
          } else {
            // go here when DeviceLastFlushTime was recovered by wal recovery
            long memIncr = 0;
            for (Map.Entry<IDeviceID, Long> entry : flushedTimeMap.entrySet()) {
              if (flushTimeMapForPartition.getLastFlushTime(entry.getKey()) == Long.MIN_VALUE) {
                memIncr += HASHMAP_NODE_BASIC_SIZE + entry.getKey().ramBytesUsed();
              }
              flushTimeMapForPartition.updateLastFlushTime(entry.getKey(), entry.getValue());
            }
            memCostForEachPartition.merge(id, memIncr, Long::sum);
          }
          return flushTimeMapForPartition;
        });
  }

  // For fileTimeIndexCache recovered before the async resource recover start
  @Override
  public void updatePartitionFlushedTime(long timePartitionId, long maxFlushedTime) {
    partitionLatestFlushedTime.compute(
        timePartitionId,
        (id, lastFlushTime) -> {
          // If the partition already holds a DeviceLastFlushTime (e.g. from sync-recovered seq
          // files in the same partition), degrade it to PartitionLastFlushTime and merge
          // maxFlushedTime. Per-device end times of async-recovered files are unknown until their
          // .resource files are read, so keeping a DeviceLastFlushTime without maxFlushedTime
          // would misroute concurrent writes arriving before async recovery finishes.
          ILastFlushTime partitionLastFlushTime =
              lastFlushTime == null
                  ? new PartitionLastFlushTime(maxFlushedTime)
                  : lastFlushTime.degradeLastFlushTime();
          partitionLastFlushTime.updateLastFlushTime(null, maxFlushedTime);
          memCostForEachPartition.put(id, (long) Long.BYTES);
          return partitionLastFlushTime;
        });
  }

  @Override
  public boolean checkAndCreateFlushedTimePartition(
      long timePartitionId, boolean usingDeviceFlushTime) {
    // fast path without allocation, this method is called for every insertion
    if (partitionLatestFlushedTime.containsKey(timePartitionId)) {
      return true;
    }
    // putIfAbsent keeps the creation atomic when several threads meet a new partition together
    return partitionLatestFlushedTime.putIfAbsent(
            timePartitionId,
            usingDeviceFlushTime
                ? new DeviceLastFlushTime()
                : new PartitionLastFlushTime(Long.MIN_VALUE))
        != null;
  }

  // For insert
  @Override
  public void updateLatestFlushTime(long partitionId, Map<IDeviceID, Long> updateMap) {
    if (updateMap.isEmpty()) {
      return;
    }
    partitionLatestFlushedTime.compute(
        partitionId,
        (id, lastFlushTime) -> {
          ILastFlushTime flushTimeMapForPartition =
              lastFlushTime == null ? new DeviceLastFlushTime() : lastFlushTime;
          for (Map.Entry<IDeviceID, Long> entry : updateMap.entrySet()) {
            flushTimeMapForPartition.updateLastFlushTime(entry.getKey(), entry.getValue());
          }
          return flushTimeMapForPartition;
        });
  }

  @Override
  public long getFlushedTime(long timePartitionId, IDeviceID deviceId) {
    return partitionLatestFlushedTime.get(timePartitionId).getLastFlushTime(deviceId);
  }

  @Override
  public boolean isPartitionLastFlushTime(long timePartitionId) {
    return partitionLatestFlushedTime.get(timePartitionId) instanceof PartitionLastFlushTime;
  }

  @Override
  public void clearFlushedTime() {
    partitionLatestFlushedTime.clear();
    memCostForEachPartition.clear();
  }

  @Override
  public boolean degradeLastFlushTime(long partitionId) {
    // Fast path: absent or already degraded, avoid taking the bin lock and rewriting
    // memCostForEachPartition under TimePartitionManager's global monitor.
    if (!(partitionLatestFlushedTime.get(partitionId) instanceof DeviceLastFlushTime)) {
      return false;
    }
    boolean[] degraded = {false};
    partitionLatestFlushedTime.computeIfPresent(
        partitionId,
        (id, lastFlushTime) -> {
          if (!(lastFlushTime instanceof DeviceLastFlushTime)) {
            return lastFlushTime;
          }
          ILastFlushTime degradedLastFlushTime = lastFlushTime.degradeLastFlushTime();
          memCostForEachPartition.put(id, (long) Long.BYTES);
          degraded[0] = true;
          return degradedLastFlushTime;
        });
    return degraded[0];
  }

  @Override
  public long getMemSize(long partitionId) {
    if (memCostForEachPartition.containsKey(partitionId)) {
      return memCostForEachPartition.get(partitionId);
    }
    return 0;
  }
}
