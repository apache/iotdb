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
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;

import java.lang.ref.WeakReference;

/** Time partition info records necessary info of a time partition for a data region */
public class TimePartitionInfo {
  DataRegionId dataRegionId;

  long partitionId;

  boolean isActive;

  long lastSystemFlushTime;

  long memSize;

  /**
   * The DataRegion that owns this time partition. It is used to degrade the LastFlushTimeMap of the
   * region when the region is not (or not yet) the one registered in StorageEngine, e.g. while the
   * region is being constructed and recovered. A weak reference is used so that a region whose
   * construction failed is not pinned in memory by TimePartitionManager.
   */
  private final WeakReference<DataRegion> dataRegionRef;

  /**
   * Production code should always pass the owning DataRegion, otherwise the LastFlushTimeMap of a
   * region that is not registered in StorageEngine cannot be degraded.
   */
  @TestOnly
  public TimePartitionInfo(
      DataRegionId dataRegionId,
      long partitionId,
      boolean isActive,
      long lastSystemFlushTime,
      long memsize) {
    this(dataRegionId, partitionId, isActive, lastSystemFlushTime, memsize, null);
  }

  public TimePartitionInfo(
      DataRegionId dataRegionId,
      long partitionId,
      boolean isActive,
      long lastSystemFlushTime,
      long memsize,
      DataRegion dataRegion) {
    this.dataRegionId = dataRegionId;
    this.partitionId = partitionId;
    this.isActive = isActive;
    this.lastSystemFlushTime = lastSystemFlushTime;
    this.memSize = memsize;
    this.dataRegionRef = dataRegion == null ? null : new WeakReference<>(dataRegion);
  }

  DataRegion getDataRegion() {
    return dataRegionRef == null ? null : dataRegionRef.get();
  }

  boolean hasDataRegionRef() {
    return dataRegionRef != null;
  }

  boolean isDataRegionCollected() {
    return dataRegionRef != null && dataRegionRef.get() == null;
  }

  public int comparePriority(TimePartitionInfo timePartitionInfo) {
    int cmp = Boolean.compare(isActive, timePartitionInfo.isActive);
    if (cmp != 0) {
      return cmp;
    }
    cmp = Long.compare(partitionId, timePartitionInfo.partitionId);
    if (cmp != 0) {
      return cmp;
    }
    cmp = Long.compare(lastSystemFlushTime, timePartitionInfo.lastSystemFlushTime);
    if (cmp != 0) {
      return cmp;
    }
    // Entries of different DataRegions may share the partition id and the flush time (e.g. when
    // several regions are recovered in parallel). Tie-break by the region so that sorted sets used
    // for eviction keep all of them.
    return Integer.compare(dataRegionId.getId(), timePartitionInfo.dataRegionId.getId());
  }
}
