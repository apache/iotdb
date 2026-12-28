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

package org.apache.iotdb.db.storageengine.rescon.memory;

import org.apache.iotdb.commons.concurrent.IoTDBThreadPoolFactory;
import org.apache.iotdb.commons.concurrent.ThreadName;
import org.apache.iotdb.commons.memory.IMemoryBlock;
import org.apache.iotdb.commons.memory.MemoryBlockType;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.conf.DataNodeMemoryConfig;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.WriteProcessRejectException;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.service.metrics.WritingMetrics;
import org.apache.iotdb.db.storageengine.dataregion.DataRegionInfo;
import org.apache.iotdb.db.storageengine.dataregion.compaction.constant.CompactionTaskType;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.exception.CompactionFileCountExceededException;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.exception.CompactionMemoryNotEnoughException;
import org.apache.iotdb.db.storageengine.dataregion.memtable.IMemTable;
import org.apache.iotdb.db.storageengine.dataregion.memtable.TsFileProcessor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class SystemInfo {
  private static final Logger logger = LoggerFactory.getLogger(SystemInfo.class);

  private static final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
  private static final DataNodeMemoryConfig memoryConfig =
      IoTDBDescriptor.getInstance().getMemoryConfig();

  private long totalDatabaseMemCost = 0L;
  private volatile boolean rejected = false;

  private long memorySizeForMemtable;
  // Flush reservations reduce the MemTable budget; they must not also enter DataRegion usage.
  private final WriteMemoryManager flushMemoryManager = new WriteMemoryManager("FlushTasks");
  private final Map<DataRegionInfo, Long> reportedDatabaseMemCostMap = new HashMap<>();

  private long flushingMemTablesCost = 0L;
  private IMemoryBlock walBufferQueueMemoryBlock;
  private IMemoryBlock directBufferMemoryBlock;
  private IMemoryBlock compactionMemoryBlock;
  private final AtomicLong seqInnerSpaceCompactionMemoryCost = new AtomicLong(0L);
  private final AtomicLong unseqInnerSpaceCompactionMemoryCost = new AtomicLong(0L);
  private final AtomicLong crossSpaceCompactionMemoryCost = new AtomicLong(0L);
  private final AtomicLong settleCompactionMemoryCost = new AtomicLong(0L);

  private final AtomicInteger compactionFileNumCost = new AtomicInteger(0);

  private int totalFileLimitForCompactionTask = config.getTotalFileLimitForCompactionTask();

  private final ExecutorService flushTaskSubmitThreadPool =
      IoTDBThreadPoolFactory.newSingleThreadExecutor(ThreadName.FLUSH_TASK_SUBMIT.getName());
  private double FLUSH_THRESHOLD = memorySizeForMemtable * config.getFlushProportion();
  private double REJECT_THRESHOLD = memorySizeForMemtable * memoryConfig.getRejectProportion();

  private volatile boolean isEncodingFasterThanIo = true;

  private SystemInfo() {
    compactionMemoryBlock =
        memoryConfig
            .getCompactionMemoryManager()
            .exactAllocate("Compaction", MemoryBlockType.DYNAMIC);
    walBufferQueueMemoryBlock =
        memoryConfig
            .getWalBufferQueueMemoryManager()
            .exactAllocate("WalBufferQueue", MemoryBlockType.DYNAMIC);
    directBufferMemoryBlock =
        memoryConfig
            .getDirectBufferMemoryManager()
            .exactAllocate("DirectBuffer", MemoryBlockType.DYNAMIC);
    loadWriteMemory();
  }

  /**
   * Report current mem cost of database to system. Called when the memory of database newly
   * accumulates to IoTDBConfig.getStorageGroupSizeReportThreshold()
   *
   * @param dataRegionInfo database
   * @throws WriteProcessRejectException
   */
  public synchronized boolean reportDatabaseStatus(
      DataRegionInfo dataRegionInfo, TsFileProcessor tsFileProcessor)
      throws WriteProcessRejectException {
    long currentDataRegionMemCost = dataRegionInfo.getMemCost();
    long delta =
        currentDataRegionMemCost - reportedDatabaseMemCostMap.getOrDefault(dataRegionInfo, 0L);
    totalDatabaseMemCost += delta;
    if (logger.isDebugEnabled()) {
      logger.debug(
          StorageEngineMessages
              .STORAGE_LOG_REPORT_DATABASE_STATUS_TO_THE_SYSTEM_AFTER_ADDING_CURRENT_8982BBD7,
          delta,
          totalDatabaseMemCost);
    }
    reportedDatabaseMemCostMap.put(dataRegionInfo, currentDataRegionMemCost);
    dataRegionInfo.setLastReportedSize(currentDataRegionMemCost);
    if (totalDatabaseMemCost < FLUSH_THRESHOLD) {
      return true;
    } else if (totalDatabaseMemCost < REJECT_THRESHOLD) {
      logger.debug(
          StorageEngineMessages
              .STORAGE_LOG_THE_TOTAL_DATABASE_MEM_COSTS_ARE_TOO_LARGE_CALL_FOR_FLUSHING_26AD8CDF,
          totalDatabaseMemCost);
      chooseMemTablesToMarkFlush(tsFileProcessor);
      return true;
    } else {
      logger.info(
          StorageEngineMessages
              .STORAGE_LOG_CHANGE_SYSTEM_TO_REJECT_STATUS_TRIGGERED_BY_LOGICAL_SG_MEM_6F9BCBD3,
          dataRegionInfo.getDataRegion().getDatabaseName(),
          delta,
          totalDatabaseMemCost,
          REJECT_THRESHOLD);
      rejected = true;
      if (chooseMemTablesToMarkFlush(tsFileProcessor)) {
        if (totalDatabaseMemCost < memorySizeForMemtable) {
          return true;
        } else {
          throw new WriteProcessRejectException(
              String.format(
                  StorageEngineMessages
                      .STORAGE_EXCEPTION_TOTAL_DATABASE_MEMCOST_S_IS_OVER_THAN_MEMORYSIZEFORWRITING_C63E4D72,
                  totalDatabaseMemCost,
                  memorySizeForMemtable));
        }
      } else {
        return false;
      }
    }
  }

  /**
   * Report resetting the mem cost of sg to system. It will be called after flushing, closing and
   * failed to insert
   *
   * @param dataRegionInfo database
   */
  public synchronized void resetDatabaseStatus(DataRegionInfo dataRegionInfo) {
    long currentDataRegionMemCost = dataRegionInfo.getMemCost();
    long delta = 0;
    if (reportedDatabaseMemCostMap.containsKey(dataRegionInfo)) {
      delta = reportedDatabaseMemCostMap.get(dataRegionInfo) - currentDataRegionMemCost;
      this.totalDatabaseMemCost -= delta;
      dataRegionInfo.setLastReportedSize(currentDataRegionMemCost);
      // report after reset sg status, because slow write may not reach the report threshold
      dataRegionInfo.setNeedToReportToSystem(true);
      reportedDatabaseMemCostMap.put(dataRegionInfo, currentDataRegionMemCost);
    }

    if (totalDatabaseMemCost >= FLUSH_THRESHOLD && totalDatabaseMemCost < REJECT_THRESHOLD) {
      logger.debug(
          StorageEngineMessages
              .STORAGE_LOG_SG_RELEASED_MEMORY_DELTA_BUT_STILL_EXCEEDING_FLUSH_PROPORTION_DB68D9D5,
          dataRegionInfo.getDataRegion().getDatabaseName(),
          delta,
          totalDatabaseMemCost);
      if (rejected) {
        logger.info(
            StorageEngineMessages
                .STORAGE_LOG_SG_RELEASED_MEMORY_DELTA_SET_SYSTEM_TO_NORMAL_STATUS_TOTALSGMEMCOST_0F714668,
            dataRegionInfo.getDataRegion().getDatabaseName(),
            delta,
            totalDatabaseMemCost);
      }
      logCurrentTotalDatabaseMemory();
      rejected = false;
    } else if (totalDatabaseMemCost >= REJECT_THRESHOLD) {
      logger.warn(
          StorageEngineMessages
              .STORAGE_LOG_SG_RELEASED_MEMORY_DELTA_BUT_SYSTEM_IS_STILL_IN_REJECT_STATUS_AD5E475C,
          dataRegionInfo.getDataRegion().getDatabaseName(),
          delta,
          totalDatabaseMemCost);
      logCurrentTotalDatabaseMemory();
      rejected = true;
    } else {
      logger.debug(
          StorageEngineMessages
              .STORAGE_LOG_SG_RELEASED_MEMORY_DELTA_SYSTEM_IS_IN_NORMAL_STATUS_TOTALSGMEMCOST_600A4A8D,
          dataRegionInfo.getDataRegion().getDatabaseName(),
          delta,
          totalDatabaseMemCost);
      logCurrentTotalDatabaseMemory();
      rejected = false;
    }
    if (!rejected) {
      notifyAll();
    }
  }

  public synchronized void addFlushingMemTableCost(
      TsFileProcessor tsFileProcessor, IMemTable memTable) {
    this.flushingMemTablesCost += memTable.getTVListsRamCost();
    tsFileProcessor.clearWorkMemTableIfMatches(memTable);
  }

  public synchronized void resetFlushingMemTableCost(long flushingMemTableCost) {
    this.flushingMemTablesCost -= flushingMemTableCost;
  }

  public boolean addDirectBufferMemoryCost(long size) {
    return directBufferMemoryBlock.allocate(size);
  }

  public void decreaseDirectBufferMemoryCost(long size) {
    directBufferMemoryBlock.release(size);
  }

  public long getTotalDirectBufferMemorySizeLimit() {
    return memoryConfig.getDirectBufferMemoryManager().getTotalMemorySizeInBytes();
  }

  public long getDirectBufferMemoryCost() {
    return directBufferMemoryBlock.getUsedMemoryInBytes();
  }

  public boolean addCompactionFileNum(int fileNum, long timeOutInSecond)
      throws InterruptedException, CompactionFileCountExceededException {
    if (fileNum > totalFileLimitForCompactionTask) {
      // source file num is greater than the max file num for compaction
      throw new CompactionFileCountExceededException(
          String.format(
              StorageEngineMessages
                  .STORAGE_EXCEPTION_REQUIRED_FILE_NUM_D_IS_GREATER_THAN_THE_MAX_FILE_NUM_D_FOR_AB6DE95B,
              fileNum,
              totalFileLimitForCompactionTask));
    }
    long startTime = System.currentTimeMillis();
    int originFileNum = this.compactionFileNumCost.get();
    while (originFileNum + fileNum > totalFileLimitForCompactionTask
        || !compactionFileNumCost.compareAndSet(originFileNum, originFileNum + fileNum)) {
      if (System.currentTimeMillis() - startTime >= timeOutInSecond * 1000L) {
        throw new CompactionFileCountExceededException(
            String.format(
                StorageEngineMessages
                    .STORAGE_EXCEPTION_FAILED_TO_ALLOCATE_D_FILES_FOR_COMPACTION_AFTER_D_SECONDS_C701F750,
                fileNum,
                timeOutInSecond,
                totalFileLimitForCompactionTask,
                originFileNum));
      }
      Thread.sleep(100);
      originFileNum = this.compactionFileNumCost.get();
    }
    return true;
  }

  public void addCompactionFileNum(int fileNum, boolean waitUntilAcquired)
      throws CompactionFileCountExceededException, InterruptedException {
    if (fileNum > totalFileLimitForCompactionTask) {
      // source file num is greater than the max file num for compaction
      throw new CompactionFileCountExceededException(
          String.format(
              StorageEngineMessages
                  .STORAGE_EXCEPTION_REQUIRED_FILE_NUM_D_IS_GREATER_THAN_THE_MAX_FILE_NUM_D_FOR_AB6DE95B,
              fileNum,
              totalFileLimitForCompactionTask));
    }
    int originFileNum = this.compactionFileNumCost.get();
    while (true) {
      boolean canUpdate = originFileNum + fileNum <= totalFileLimitForCompactionTask;
      if (!canUpdate && !waitUntilAcquired) {
        throw new CompactionFileCountExceededException(
            String.format(
                StorageEngineMessages
                    .STORAGE_EXCEPTION_FAILED_TO_ALLOCATE_D_FILES_FOR_COMPACTION_MAX_FILE_NUM_FOR_9B954F8C,
                fileNum,
                totalFileLimitForCompactionTask,
                originFileNum));
      }
      if (canUpdate
          && compactionFileNumCost.compareAndSet(originFileNum, originFileNum + fileNum)) {
        return;
      }
      Thread.sleep(TimeUnit.MILLISECONDS.toMillis(100));
      originFileNum = this.compactionFileNumCost.get();
    }
  }

  public void addCompactionMemoryCost(
      CompactionTaskType taskType, long memoryCost, boolean waitUntilAcquired)
      throws CompactionMemoryNotEnoughException, InterruptedException {
    if (memoryCost > compactionMemoryBlock.getTotalMemorySizeInBytes()) {
      // required memory cost is greater than the total memory budget for compaction
      throw new CompactionMemoryNotEnoughException(
          String.format(
              StorageEngineMessages
                  .STORAGE_EXCEPTION_REQUIRED_MEMORY_COST_D_BYTES_IS_GREATER_THAN_THE_TOTAL_MEMORY_444D8FE4,
              memoryCost,
              compactionMemoryBlock.getTotalMemorySizeInBytes()));
    }
    boolean allocateResult =
        waitUntilAcquired
            ? compactionMemoryBlock.allocateUntilAvailable(memoryCost, 100)
            : compactionMemoryBlock.allocate(memoryCost);
    if (!allocateResult) {
      throw new CompactionMemoryNotEnoughException(
          String.format(
              StorageEngineMessages
                  .STORAGE_EXCEPTION_FAILED_TO_ALLOCATE_D_BYTES_MEMORY_FOR_COMPACTION_TOTAL_MEMORY_33BE3C71,
              memoryCost,
              compactionMemoryBlock.getTotalMemorySizeInBytes(),
              compactionMemoryBlock.getUsedMemoryInBytes()));
    }
    switch (taskType) {
      case INNER_SEQ:
        seqInnerSpaceCompactionMemoryCost.addAndGet(memoryCost);
        break;
      case INNER_UNSEQ:
        unseqInnerSpaceCompactionMemoryCost.addAndGet(memoryCost);
        break;
      case CROSS:
        crossSpaceCompactionMemoryCost.addAndGet(memoryCost);
        break;
      case SETTLE:
        settleCompactionMemoryCost.addAndGet(memoryCost);
        break;
      default:
    }
  }

  public synchronized void resetCompactionMemoryCost(
      CompactionTaskType taskType, long compactionMemoryCost) {
    this.compactionMemoryBlock.release(compactionMemoryCost);
    switch (taskType) {
      case INNER_SEQ:
        seqInnerSpaceCompactionMemoryCost.addAndGet(-compactionMemoryCost);
        break;
      case INNER_UNSEQ:
        unseqInnerSpaceCompactionMemoryCost.addAndGet(-compactionMemoryCost);
        break;
      case CROSS:
        crossSpaceCompactionMemoryCost.addAndGet(-compactionMemoryCost);
        break;
      case SETTLE:
        settleCompactionMemoryCost.addAndGet(-compactionMemoryCost);
        break;
      default:
        break;
    }
  }

  public synchronized void decreaseCompactionFileNumCost(int fileNum) {
    this.compactionFileNumCost.addAndGet(-fileNum);
  }

  public long getMemorySizeForCompaction() {
    return compactionMemoryBlock.getTotalMemorySizeInBytes();
  }

  public synchronized void loadWriteMemory() {
    memorySizeForMemtable =
        memoryConfig.getMemtableMemoryManager().getTotalMemorySizeInBytes()
            - flushMemoryManager.getMemoryUsageInBytes();
    FLUSH_THRESHOLD = memorySizeForMemtable * config.getFlushProportion();
    REJECT_THRESHOLD = memorySizeForMemtable * memoryConfig.getRejectProportion();
    WritingMetrics.getInstance().recordFlushThreshold(FLUSH_THRESHOLD);
    WritingMetrics.getInstance().recordRejectThreshold(REJECT_THRESHOLD);
    WritingMetrics.getInstance()
        .recordWALQueueMaxMemorySize(walBufferQueueMemoryBlock.getTotalMemorySizeInBytes());
  }

  @TestOnly
  public void setMemorySizeForCompaction(long size) {
    compactionMemoryBlock.setTotalMemorySizeInBytes(size);
  }

  @TestOnly
  public void setTotalFileLimitForCompactionTask(int totalFileLimitForCompactionTask) {
    this.totalFileLimitForCompactionTask = totalFileLimitForCompactionTask;
  }

  public int getTotalFileLimitForCompaction() {
    return totalFileLimitForCompactionTask;
  }

  public IMemoryBlock getCompactionMemoryBlock() {
    return compactionMemoryBlock;
  }

  public AtomicLong getSeqInnerSpaceCompactionMemoryCost() {
    return seqInnerSpaceCompactionMemoryCost;
  }

  public AtomicLong getUnseqInnerSpaceCompactionMemoryCost() {
    return unseqInnerSpaceCompactionMemoryCost;
  }

  public AtomicLong getCrossSpaceCompactionMemoryCost() {
    return crossSpaceCompactionMemoryCost;
  }

  public AtomicLong getSettleCompactionMemoryCost() {
    return settleCompactionMemoryCost;
  }

  @TestOnly
  public AtomicInteger getCompactionFileNumCost() {
    return compactionFileNumCost;
  }

  private void logCurrentTotalDatabaseMemory() {
    logger.debug(StorageEngineMessages.CURRENT_SG_COST, totalDatabaseMemCost);
  }

  /**
   * Order all working memtables in system by memory cost of actual data points in memtable. Mark
   * the top K TSPs as to be flushed, so that after flushing the K TSPs, the memory cost should be
   * less than FLUSH_THRESHOLD
   */
  private boolean chooseMemTablesToMarkFlush(TsFileProcessor currentTsFileProcessor) {
    // If invoke flush by replaying logs, do not flush now!
    if (reportedDatabaseMemCostMap.isEmpty()) {
      return false;
    }
    PriorityQueue<TsFileProcessor> allTsFileProcessors =
        new PriorityQueue<>(
            (o1, o2) -> Long.compare(o2.getWorkMemTableRamCost(), o1.getWorkMemTableRamCost()));
    for (DataRegionInfo dataRegionInfo : reportedDatabaseMemCostMap.keySet()) {
      allTsFileProcessors.addAll(dataRegionInfo.getAllReportedTsp());
    }
    boolean isCurrentTsFileProcessorSelected = false;
    long memCost = 0;
    long activeMemSize = totalDatabaseMemCost - flushingMemTablesCost;
    while (activeMemSize - memCost > FLUSH_THRESHOLD) {
      if (allTsFileProcessors.isEmpty()) {
        return false;
      }
      TsFileProcessor selectedTsFileProcessor = allTsFileProcessors.peek();
      IMemTable workMemTable = selectedTsFileProcessor.getWorkMemTable();
      // An asynchronous flush may clear a candidate after queue construction. Consume that stale
      // entry and continue so it cannot prevent other processors from being selected.
      if (workMemTable != null) {
        TsFileProcessor.MemTableFlushSelection selection =
            selectedTsFileProcessor.trySelectWorkMemTableForFlush(workMemTable);
        if (selection != null) {
          memCost += selection.memoryCost();
          // A marked memtable already has a flush pending. Count its memory towards the target,
          // but do not enqueue another task on every report while the region write lock is held.
          if (selection.shouldSubmitFlushTask()) {
            flushTaskSubmitThreadPool.submit(selectedTsFileProcessor::submitAFlushTask);
          }
          if (selectedTsFileProcessor == currentTsFileProcessor) {
            isCurrentTsFileProcessorSelected = true;
          }
        }
      }
      allTsFileProcessors.poll();
    }
    return isCurrentTsFileProcessorSelected;
  }

  /**
   * Blocks until the reject status changes or the timeout elapses. The caller re-checks {@link
   * #isRejected()} in its loop, so a wake-up from a memory release avoids waiting for the next
   * polling period after the flush has already freed enough memory.
   */
  public synchronized void awaitRejectStatusChange(long timeoutInMs) throws InterruptedException {
    if (rejected) {
      wait(timeoutInMs);
    }
  }

  public boolean isRejected() {
    return rejected;
  }

  public void setEncodingFasterThanIo(boolean isEncodingFasterThanIo) {
    this.isEncodingFasterThanIo = isEncodingFasterThanIo;
  }

  public boolean isEncodingFasterThanIo() {
    return isEncodingFasterThanIo;
  }

  public void close() {
    reportedDatabaseMemCostMap.clear();
    totalDatabaseMemCost = 0;
    rejected = false;
  }

  public static SystemInfo getInstance() {
    return InstanceHolder.instance;
  }

  private static class InstanceHolder {

    private InstanceHolder() {}

    private static final SystemInfo instance = new SystemInfo();
  }

  public synchronized FlushMemoryReservation reserveTemporaryMemoryForFlushing(
      String name, long estimatedBytes) {
    WriteMemoryBlock block =
        flushMemoryManager.createBlock(name, WriteMemoryBlock.Category.FLUSH_TEMPORARY);
    try {
      block.add(estimatedBytes);
      loadWriteMemory();
      return new FlushMemoryReservation(block);
    } catch (RuntimeException e) {
      block.close();
      loadWriteMemory();
      throw e;
    }
  }

  public WriteMemoryManager getFlushMemoryManager() {
    return flushMemoryManager;
  }

  public final class FlushMemoryReservation implements AutoCloseable {
    private final WriteMemoryBlock block;

    private FlushMemoryReservation(WriteMemoryBlock block) {
      this.block = block;
    }

    @Override
    public void close() {
      synchronized (SystemInfo.this) {
        block.close();
        loadWriteMemory();
      }
    }
  }

  public long getTotalMemTableSize() {
    return totalDatabaseMemCost;
  }

  public double getFlushThreshold() {
    return FLUSH_THRESHOLD;
  }

  public double getRejectThreshold() {
    return REJECT_THRESHOLD;
  }

  public IMemoryBlock getWalBufferQueueMemoryBlock() {
    return walBufferQueueMemoryBlock;
  }
}
