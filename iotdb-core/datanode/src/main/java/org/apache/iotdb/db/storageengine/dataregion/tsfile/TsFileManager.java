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

package org.apache.iotdb.db.storageengine.dataregion.tsfile;

import org.apache.iotdb.commons.utils.TimePartitionUtils;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.CompactionTaskSerialID;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModFileManagement;
import org.apache.iotdb.db.storageengine.dataregion.modification.PartitionLevelModFileManager;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex.FileTimeIndexCacheRecorder;
import org.apache.iotdb.db.storageengine.rescon.memory.TsFileResourceManager;

import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.utils.Pair;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class TsFileManager {
  private final String databaseName;
  private String dataRegionId;
  private final String dataRegionSysDir;

  /** Serialize queries, delete resource files, compaction cleanup files */
  private final ReadWriteLock resourceListLock = new ReentrantReadWriteLock();

  private final ReadWriteLock tsFileLifecycleLock = new ReentrantReadWriteLock();

  /**
   * Changes to the sealed TsFile set that can invalidate a historical extraction snapshot. Adding a
   * new resource does not invalidate an existing snapshot because the realtime source observes it
   * separately. The version is read after the snapshot is pinned and is used to trigger a bounded
   * refresh instead of holding {@code tsFileLifecycleLock} while every file is processed.
   */
  private final AtomicLong tsFileLifecycleVersion = new AtomicLong();

  private String writeLockHolder;
  // time partition -> double linked list of tsfiles
  private final TreeMap<Long, TsFileResourceList> sequenceFiles = new TreeMap<>();
  private final TreeMap<Long, TsFileResourceList> unsequenceFiles = new TreeMap<>();
  private final TreeMap<Long, ModFileManagement> modFileManagementMap = new TreeMap<>();

  private volatile boolean allowCompaction = true;

  // Per-DataRegion enqueue sequence used for fair cross-Region compaction scheduling.
  private final AtomicInteger currentCompactionTaskSerialId = new AtomicInteger(0);

  public TsFileManager(String databaseName, String dataRegionId, String dataRegionSysDir) {
    this.databaseName = databaseName;
    this.dataRegionSysDir = dataRegionSysDir;
    this.dataRegionId = dataRegionId;
  }

  public List<TsFileResource> getTsFileList(boolean sequence) {
    return getTsFileList(sequence, null, null);
  }

  /**
   * @param sequence {@code true} for sequence, {@code false} for unsequence
   * @param timePartitions {@code null} for all time partitions, empty for zero time partitions
   */
  public List<TsFileResource> getTsFileList(
      boolean sequence, List<Long> timePartitions, Filter timeFilter) {
    // the iteration of ConcurrentSkipListMap is not concurrent secure
    // so we must add read lock here
    readLock();
    try {
      List<TsFileResource> allResources = new ArrayList<>();
      Map<Long, TsFileResourceList> chosenMap = sequence ? sequenceFiles : unsequenceFiles;
      if (timePartitions == null) {
        for (Map.Entry<Long, TsFileResourceList> entry : chosenMap.entrySet()) {
          if (TimePartitionUtils.satisfyTimePartition(timeFilter, entry.getKey())) {
            allResources.addAll(entry.getValue().getArrayList());
          }
        }
      } else {
        for (Long timePartitionId : timePartitions) {
          TsFileResourceList tsFileResources = chosenMap.get(timePartitionId);
          if (tsFileResources != null) {
            allResources.addAll(tsFileResources.getArrayList());
          }
        }
      }
      return allResources;
    } finally {
      readUnlock();
    }
  }

  /**
   * don't need to acquire lock again, caller should guarantee the lock has been acquired
   *
   * @return left is seq resource list, right is unSeq resource list
   */
  public Pair<List<TsFileResource>, List<TsFileResource>> getAllTsFileListForQuery(
      List<Long> timePartitions, Filter timeFilter) {
    List<TsFileResource> seq = new ArrayList<>();
    List<TsFileResource> unSeq = new ArrayList<>();
    if (timePartitions == null) {
      for (Map.Entry<Long, TsFileResourceList> entry : sequenceFiles.entrySet()) {
        if (TimePartitionUtils.satisfyTimePartition(timeFilter, entry.getKey())) {
          seq.addAll(entry.getValue().getArrayList());
        }
      }
      for (Map.Entry<Long, TsFileResourceList> entry : unsequenceFiles.entrySet()) {
        if (TimePartitionUtils.satisfyTimePartition(timeFilter, entry.getKey())) {
          unSeq.addAll(entry.getValue().getArrayList());
        }
      }
    } else {
      for (Long timePartitionId : timePartitions) {
        TsFileResourceList tsFileResources = sequenceFiles.get(timePartitionId);
        if (tsFileResources != null) {
          seq.addAll(tsFileResources.getArrayList());
        }
        tsFileResources = unsequenceFiles.get(timePartitionId);
        if (tsFileResources != null) {
          unSeq.addAll(tsFileResources.getArrayList());
        }
      }
    }
    return new Pair<>(seq, unSeq);
  }

  public List<TsFileResource> getTsFileListSnapshot(long timePartition, boolean sequence) {
    readLock();
    try {
      Map<Long, TsFileResourceList> chosenMap = sequence ? sequenceFiles : unsequenceFiles;
      return new ArrayList<>(chosenMap.getOrDefault(timePartition, new TsFileResourceList()));
    } finally {
      readUnlock();
    }
  }

  public Pair<List<TsFileResource>, List<TsFileResource>> getTsFileListSnapshot(
      long timePartition) {
    readLock();
    try {
      return new Pair<>(
          new ArrayList<>(sequenceFiles.getOrDefault(timePartition, new TsFileResourceList())),
          new ArrayList<>(unsequenceFiles.getOrDefault(timePartition, new TsFileResourceList())));
    } finally {
      readUnlock();
    }
  }

  public List<TsFileResource> getTsFileList(boolean sequence, long startTime, long endTime) {
    // the iteration of ConcurrentSkipListMap is not concurrent secure
    // so we must add read lock here
    readLock();
    try {
      List<TsFileResource> allResources = new ArrayList<>();
      Map<Long, TsFileResourceList> chosenMap = sequence ? sequenceFiles : unsequenceFiles;
      for (Map.Entry<Long, TsFileResourceList> entry : chosenMap.entrySet()) {
        if (TimePartitionUtils.satisfyPartitionId(startTime, endTime, entry.getKey())) {
          allResources.addAll(entry.getValue().getArrayList());
        }
      }
      return allResources;
    } finally {
      readUnlock();
    }
  }

  public TsFileResourceList getOrCreateSequenceListByTimePartition(long timePartition) {
    writeLock("getOrCreateSequenceListByTimePartition");
    try {
      return sequenceFiles.computeIfAbsent(timePartition, l -> new TsFileResourceList());
    } finally {
      writeUnlock();
    }
  }

  public TsFileResourceList getOrCreateUnsequenceListByTimePartition(long timePartition) {
    writeLock("getOrCreateUnsequenceListByTimePartition");
    try {
      return unsequenceFiles.computeIfAbsent(timePartition, l -> new TsFileResourceList());
    } finally {
      writeUnlock();
    }
  }

  public Iterator<TsFileResource> getIterator(boolean sequence) {
    readLock();
    try {
      return getTsFileList(sequence).iterator();
    } finally {
      readUnlock();
    }
  }

  public void remove(TsFileResource tsFileResource, boolean sequence) {
    writeLock("remove");
    try {
      removeFromPartitionFileList(tsFileResource, sequence);
    } finally {
      writeUnlock();
    }
  }

  public void removeAll(List<TsFileResource> tsFileResourceList, boolean sequence) {
    writeLock("removeAll");
    try {
      for (TsFileResource resource : tsFileResourceList) {
        removeFromPartitionFileList(resource, sequence);
      }
    } finally {
      writeUnlock();
    }
  }

  private void removeFromPartitionFileList(TsFileResource tsFileResource, boolean sequence) {
    Map<Long, TsFileResourceList> selectedMap = sequence ? sequenceFiles : unsequenceFiles;
    TsFileResourceList tsFileResources = selectedMap.get(tsFileResource.getTimePartition());
    if (tsFileResources != null && tsFileResources.remove(tsFileResource)) {
      TsFileResourceManager.getInstance().removeTsFileResource(tsFileResource);
      tsFileLifecycleVersion.incrementAndGet();
    }
  }

  /**
   * Insert tsFileResource to a target pos(targetPos = insertPos) e.g. if insertPos = 0, then to the
   * first, if insert Pos = 1, then to the second.
   */
  public void insertToPartitionFileList(
      TsFileResource tsFileResource, long timePartition, boolean sequence, int insertPos) {
    registerTsFileResourceToResourceManager(tsFileResource);
    writeLock("add");
    try {
      Map<Long, TsFileResourceList> selectedMap = sequence ? sequenceFiles : unsequenceFiles;
      TsFileResourceList tsFileResources =
          selectedMap.computeIfAbsent(timePartition, o -> new TsFileResourceList());
      tsFileResources.set(insertPos, tsFileResource);
      if (tsFileResource.getModFileManagement() == null) {
        tsFileResource.setModFileManagement(
            modFileManagementMap.computeIfAbsent(
                timePartition, t -> new PartitionLevelModFileManager()));
      }
    } finally {
      writeUnlock();
    }
  }

  public void add(TsFileResource tsFileResource, boolean sequence) {
    registerTsFileResourceToResourceManager(tsFileResource);
    writeLock("add");
    try {
      Map<Long, TsFileResourceList> selectedMap = sequence ? sequenceFiles : unsequenceFiles;
      selectedMap
          .computeIfAbsent(tsFileResource.getTimePartition(), o -> new TsFileResourceList())
          .add(tsFileResource);
      if (tsFileResource.getModFileManagement() == null) {
        tsFileResource.setModFileManagement(
            modFileManagementMap.computeIfAbsent(
                tsFileResource.getTimePartition(), t -> new PartitionLevelModFileManager()));
      }
    } finally {
      writeUnlock();
    }
  }

  public void keepOrderInsert(TsFileResource tsFileResource, boolean sequence) throws IOException {
    registerTsFileResourceToResourceManager(tsFileResource);
    writeLock("keepOrderInsert");
    try {
      Map<Long, TsFileResourceList> selectedMap = sequence ? sequenceFiles : unsequenceFiles;
      selectedMap
          .computeIfAbsent(tsFileResource.getTimePartition(), o -> new TsFileResourceList())
          .keepOrderInsert(tsFileResource);
      if (tsFileResource.getModFileManagement() == null) {
        tsFileResource.setModFileManagement(
            modFileManagementMap.computeIfAbsent(
                tsFileResource.getTimePartition(), t -> new PartitionLevelModFileManager()));
      }
    } finally {
      writeUnlock();
    }
  }

  public void addAll(List<TsFileResource> tsFileResourceList, boolean sequence) {
    writeLock("add");
    try {
      for (TsFileResource resource : tsFileResourceList) {
        add(resource, sequence);
      }
    } finally {
      writeUnlock();
    }
  }

  private void registerTsFileResourceToResourceManager(TsFileResource resource) {
    TsFileResourceStatus status = resource.getStatus();
    if (status != TsFileResourceStatus.UNCLOSED && status != TsFileResourceStatus.DELETED) {
      TsFileResourceManager.getInstance().registerSealedTsFileResource(resource);
    }
  }

  /** This method is called after compaction to update memory. */
  public void replace(
      List<TsFileResource> seqFileResources,
      List<TsFileResource> unseqFileResources,
      List<TsFileResource> targetFileResources,
      long timePartition)
      throws IOException {
    writeLock("replace");
    try {
      for (TsFileResource tsFileResource : seqFileResources) {
        if (sequenceFiles.get(timePartition).remove(tsFileResource)) {
          TsFileResourceManager.getInstance().removeTsFileResource(tsFileResource);
        }
      }
      for (TsFileResource tsFileResource : unseqFileResources) {
        if (unsequenceFiles.get(timePartition).remove(tsFileResource)) {
          TsFileResourceManager.getInstance().removeTsFileResource(tsFileResource);
        }
      }
      for (TsFileResource resource : targetFileResources) {
        if (!resource.isDeleted()) {
          TsFileResourceManager.getInstance().registerSealedTsFileResource(resource);
          if (resource.isSeq()) {
            sequenceFiles
                .computeIfAbsent(timePartition, t -> new TsFileResourceList())
                .keepOrderInsert(resource);
          } else {
            unsequenceFiles
                .computeIfAbsent(timePartition, t -> new TsFileResourceList())
                .keepOrderInsert(resource);
          }
          FileTimeIndexCacheRecorder.getInstance().logFileTimeIndex(resource);
          if (resource.getModFileManagement() == null) {
            resource.setModFileManagement(
                modFileManagementMap.computeIfAbsent(
                    resource.getTimePartition(), t -> new PartitionLevelModFileManager()));
          }
        }
      }
      tsFileLifecycleVersion.incrementAndGet();
    } finally {
      writeUnlock();
    }

    // Currently disable
    if (false) {
      PipeDataNodeResourceManager.compaction()
          .emitResult(
              databaseName,
              dataRegionId,
              timePartition,
              seqFileResources,
              unseqFileResources,
              targetFileResources);
    }
  }

  public boolean contains(TsFileResource tsFileResource, boolean sequence) {
    readLock();
    try {
      Map<Long, TsFileResourceList> selectedMap = sequence ? sequenceFiles : unsequenceFiles;
      TsFileResourceList list = selectedMap.getOrDefault(tsFileResource.getTimePartition(), null);
      return list != null && list.contains(tsFileResource);
    } finally {
      readUnlock();
    }
  }

  public void clear() {
    writeLock("clear");
    try {
      sequenceFiles.clear();
      unsequenceFiles.clear();
      tsFileLifecycleVersion.incrementAndGet();
    } finally {
      writeUnlock();
    }
  }

  public boolean isEmpty(boolean sequence) {
    readLock();
    try {
      Map<Long, TsFileResourceList> selectedMap = sequence ? sequenceFiles : unsequenceFiles;
      for (Map.Entry<Long, TsFileResourceList> entry : selectedMap.entrySet()) {
        if (!entry.getValue().isEmpty()) {
          return false;
        }
      }
      return true;
    } finally {
      readUnlock();
    }
  }

  public int size(boolean sequence) {
    readLock();
    try {
      int totalSize = 0;
      Map<Long, TsFileResourceList> selectedMap = sequence ? sequenceFiles : unsequenceFiles;
      for (Map.Entry<Long, TsFileResourceList> entry : selectedMap.entrySet()) {
        totalSize += entry.getValue().size();
      }
      return totalSize;
    } finally {
      readUnlock();
    }
  }

  public void readLock() {
    resourceListLock.readLock().lock();
  }

  public boolean tryReadLock(long waitMillis) throws InterruptedException {
    return resourceListLock.readLock().tryLock(waitMillis, TimeUnit.MILLISECONDS);
  }

  public void readUnlock() {
    resourceListLock.readLock().unlock();
  }

  public void writeLock(String holder) {
    resourceListLock.writeLock().lock();
    writeLockHolder = holder;
  }

  public void writeUnlock() {
    resourceListLock.writeLock().unlock();
    writeLockHolder = "";
  }

  public void lockForHistoricalTsFileExtraction() {
    // Historical extraction only holds this exclusive barrier while it flushes and captures the
    // resource list. Pinning and sorting happen after the barrier is released.
    tsFileLifecycleLock.writeLock().lock();
  }

  public void unlockForHistoricalTsFileExtraction() {
    tsFileLifecycleLock.writeLock().unlock();
  }

  public void lockForCompaction() {
    tsFileLifecycleLock.readLock().lock();
  }

  public void unlockForCompaction() {
    tsFileLifecycleLock.readLock().unlock();
  }

  public boolean tryLockForDirectTsFileDeletion() {
    return tsFileLifecycleLock.readLock().tryLock();
  }

  public void unlockForDirectTsFileDeletion() {
    tsFileLifecycleLock.readLock().unlock();
  }

  public long getTsFileLifecycleVersion() {
    return tsFileLifecycleVersion.get();
  }

  public String getDatabaseName() {
    return databaseName;
  }

  public String getDataRegionSysDir() {
    return dataRegionSysDir;
  }

  public Set<Long> getTimePartitions() {
    readLock();
    try {
      Set<Long> timePartitions = new HashSet<>(sequenceFiles.keySet());
      timePartitions.addAll(unsequenceFiles.keySet());
      return timePartitions;
    } finally {
      readUnlock();
    }
  }

  public boolean isAllowCompaction() {
    return allowCompaction;
  }

  public void setAllowCompaction(boolean allowCompaction) {
    this.allowCompaction = allowCompaction;
  }

  public String getDataRegionId() {
    return dataRegionId;
  }

  public void setDataRegionId(String dataRegionId) {
    this.dataRegionId = dataRegionId;
  }

  public boolean hasNextTimePartition(long timePartition, boolean sequence) {
    try {
      return sequence
          ? sequenceFiles.higherKey(timePartition) != null
          : unsequenceFiles.higherKey(timePartition) != null;
    } catch (NullPointerException e) {
      return false;
    }
  }

  // determine whether time partition is the latest(largest) or not
  public boolean isLatestTimePartition(long timePartitionId) {
    return (sequenceFiles.higherKey(timePartitionId) == null
        && unsequenceFiles.higherKey(timePartitionId) == null);
  }

  public void compactFileTimeIndexCache() {
    int currentResourceSize = size(true) + size(false);
    readLock();
    try {
      FileTimeIndexCacheRecorder.getInstance()
          .compactFileTimeIndexIfNeeded(
              databaseName,
              Integer.parseInt(dataRegionId),
              currentResourceSize,
              sequenceFiles,
              unsequenceFiles);
    } finally {
      readUnlock();
    }
  }

  public CompactionTaskSerialID getNextCompactionTaskId() {
    return new CompactionTaskSerialID(
        CompactionTaskSerialID.nextGlobalSerialId(),
        currentCompactionTaskSerialId.getAndIncrement());
  }

  public long getMaxFileTimestampOfUnSequenceFile() {
    long maxFileTimestamp = -1;
    resourceListLock.readLock().lock();
    try {
      for (TsFileResourceList resourceList : unsequenceFiles.values()) {
        TsFileResource lastResource = resourceList.get(resourceList.size() - 1);
        maxFileTimestamp = Math.max(maxFileTimestamp, lastResource.getTimePartition());
      }
    } finally {
      resourceListLock.readLock().unlock();
    }
    return maxFileTimestamp;
  }
}
