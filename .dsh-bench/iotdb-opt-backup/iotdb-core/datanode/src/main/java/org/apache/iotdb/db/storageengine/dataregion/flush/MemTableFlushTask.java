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
package org.apache.iotdb.db.storageengine.dataregion.flush;

import org.apache.iotdb.commons.service.metric.MetricService;
import org.apache.iotdb.commons.service.metric.enums.Metric;
import org.apache.iotdb.commons.service.metric.enums.Tag;
import org.apache.iotdb.commons.utils.CommonDateTimeUtils;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.service.metrics.DataNodeExceptionMetrics;
import org.apache.iotdb.db.service.metrics.WritingMetrics;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.flush.pool.FlushSubTaskPoolManager;
import org.apache.iotdb.db.storageengine.dataregion.memtable.AlignedWritableMemChunk;
import org.apache.iotdb.db.storageengine.dataregion.memtable.IMemTable;
import org.apache.iotdb.db.storageengine.dataregion.memtable.IWritableMemChunk;
import org.apache.iotdb.db.storageengine.dataregion.memtable.IWritableMemChunkGroup;
import org.apache.iotdb.db.storageengine.rescon.memory.SystemInfo;
import org.apache.iotdb.db.utils.datastructure.BatchEncodeInfo;
import org.apache.iotdb.metrics.utils.MetricLevel;

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.write.chunk.IChunkWriter;
import org.apache.tsfile.write.writer.RestorableTsFileIOWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * flush task to flush one memtable using a pipeline model to flush, which is sort memtable ->
 * encoding -> write to disk (io task)
 */
public class MemTableFlushTask {

  private static final Logger LOGGER = LoggerFactory.getLogger(MemTableFlushTask.class);
  private static final FlushSubTaskPoolManager SUB_TASK_POOL_MANAGER =
      FlushSubTaskPoolManager.getInstance();
  private static final WritingMetrics WRITING_METRICS = WritingMetrics.getInstance();
  private static final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
  private final int MAX_NUMBER_OF_POINTS_IN_PAGE =
      TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage();

  /* storage group name -> last time */
  private static final Map<String, Long> flushPointsCache = new ConcurrentHashMap<>();
  private final CompletableFuture<Void> subTaskFailure = new CompletableFuture<>();
  private FlushSubTask encodingSubTask;
  private FlushSubTask ioSubTask;
  private final boolean encodingFasterThanIo = SystemInfo.getInstance().isEncodingFasterThanIo();
  private RestorableTsFileIOWriter writer;

  private final BlockingQueue<Object> encodingTaskQueue = new LinkedBlockingQueue<>();
  private final BlockingQueue<Object> ioTaskQueue =
      encodingFasterThanIo
          ? new LinkedBlockingQueue<>(config.getIoTaskQueueSizeForFlushing())
          : new LinkedBlockingQueue<>();

  private String storageGroup;
  private String dataRegionId;

  /**
   * Whether rows whose values are all null should be ignored when flushing. All-null rows are only
   * meaningful for table model databases, so it is the negation of {@code isTableModel}.
   */
  private final boolean ignoreAllNullRows;

  private IMemTable memTable;

  private volatile long memSerializeTime = 0L;
  private volatile long ioTime = 0L;

  private final BatchEncodeInfo encodeInfo;
  private long[] times;

  /**
   * @param memTable the memTable to flush
   * @param writer the writer where memTable will be flushed to (current tsfile writer or vm writer)
   * @param storageGroup current database
   * @param dataRegionId current data region id
   * @param isTableModel whether the memTable belongs to a table model database, it cannot be
   *     inferred when the caller does not know the database, e.g. the pipe tsfile builders
   */
  public MemTableFlushTask(
      IMemTable memTable,
      RestorableTsFileIOWriter writer,
      String storageGroup,
      String dataRegionId,
      boolean isTableModel) {
    this.memTable = memTable;
    this.writer = writer;
    this.storageGroup = storageGroup;
    this.dataRegionId = dataRegionId;
    this.ignoreAllNullRows = !isTableModel;

    long MAX_NUMBER_OF_POINTS_IN_CHUNK = config.getTargetChunkPointNum();
    long TARGET_CHUNK_SIZE = config.getTargetChunkSize();
    this.encodeInfo =
        new BatchEncodeInfo(
            0,
            0,
            0,
            MAX_NUMBER_OF_POINTS_IN_PAGE,
            MAX_NUMBER_OF_POINTS_IN_CHUNK,
            TARGET_CHUNK_SIZE);
    LOGGER.debug(
        StorageEngineMessages
            .STORAGE_LOG_FLUSH_TASK_OF_DATABASE_MEMTABLE_IS_CREATED_FLUSHING_TO_FILE_E44B3AA0,
        storageGroup,
        writer.getFile().getName());
  }

  /**
   * Headroom of the queued chunk buffers over the raw data counted by {@code memSize}, as a
   * fraction (5/2 = 2.5): the encoded data can be up to 1.25 times the raw values (variable-length
   * integers take 5 bytes for an {@code int} and 10 for a {@code long}; the other encodings stay
   * within about 6%), and the buffers grow by doubling, so their capacity can reach twice the
   * encoded data.
   */
  private static final long CHUNK_BUFFER_HEADROOM_NUMERATOR = 5;

  private static final long CHUNK_BUFFER_HEADROOM_DENOMINATOR = 2;

  /**
   * Temporary memory of a flush: the bounded IO queue holds up to {@code ioTaskQueueSize} encoded
   * chunks of average size. With no more series than queue slots the queue can't hold more than the
   * memtable, so the raw share is capped at {@code memSize}; without the cap a memtable of 3 series
   * reserved 3.3 times its size, which can exceed the whole MemTable budget and make the reject
   * threshold negative. The share is multiplied by 2.5 for the encoding expansion and the growth
   * slack of the chunk buffers.
   */
  static long estimateTemporaryMemory(
      long memSize, int seriesNumber, int ioTaskQueueSize, boolean encodingFasterThanIo) {
    if (!encodingFasterThanIo || seriesNumber == 0) {
      return 0;
    }
    long queuedShare =
        seriesNumber <= ioTaskQueueSize ? memSize : memSize / seriesNumber * ioTaskQueueSize;
    return queuedShare * CHUNK_BUFFER_HEADROOM_NUMERATOR / CHUNK_BUFFER_HEADROOM_DENOMINATOR;
  }

  /** the function for flushing memtable. */
  @SuppressWarnings("squid:S3776")
  public void syncFlushMemTable() throws ExecutionException, InterruptedException {
    long estimatedBytes =
        estimateTemporaryMemory(
            memTable.memSize(),
            memTable.getSeriesNumber(),
            config.getIoTaskQueueSizeForFlushing(),
            encodingFasterThanIo);
    try (SystemInfo.FlushMemoryReservation ignored =
        SystemInfo.getInstance()
            .reserveTemporaryMemoryForFlushing(
                "Flush[" + storageGroup + "/" + dataRegionId + "/" + memTable.getMemTableId() + "]",
                estimatedBytes)) {
      encodingSubTask = new FlushSubTask(encodingTask);
      ioSubTask = new FlushSubTask(ioTask);
      try {
        SUB_TASK_POOL_MANAGER.submit(encodingSubTask);
        SUB_TASK_POOL_MANAGER.submit(ioSubTask);
        doSyncFlushMemTable();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw e;
      } finally {
        // Future.cancel/get alone does not establish that a running task has exited.
        encodingSubTask.cancel();
        ioSubTask.cancel();
        boolean interrupted = Thread.interrupted();
        interrupted |= encodingSubTask.awaitExit();
        interrupted |= ioSubTask.awaitExit();
        encodingTaskQueue.clear();
        ioTaskQueue.clear();
        times = null;
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
      }
    }
  }

  private void doSyncFlushMemTable() throws ExecutionException, InterruptedException {
    long avgSeriesPointsNum =
        memTable.getSeriesNumber() == 0
            ? 0
            : memTable.getTotalPointsNum() / memTable.getSeriesNumber();
    WRITING_METRICS.recordFlushingMemTableStatus(
        storageGroup,
        memTable.memSize(),
        memTable.getSeriesNumber(),
        memTable.getTotalPointsNum(),
        avgSeriesPointsNum);

    long start = System.currentTimeMillis();
    long sortTime = 0;

    // for map do not use get(key) to iterate
    Map<IDeviceID, IWritableMemChunkGroup> memTableMap = memTable.getMemTableMap();
    List<IDeviceID> deviceIDList = new ArrayList<>(memTableMap.keySet());
    // sort the IDeviceID in lexicographical order
    Collections.sort(deviceIDList);
    for (IDeviceID deviceID : deviceIDList) {
      final Map<String, IWritableMemChunk> value =
          memTableMap.get(deviceID).getMemChunkMap(ignoreAllNullRows);
      // skip the empty device/chunk group
      if (memTableMap.get(deviceID).isEmpty(ignoreAllNullRows) || value.isEmpty()) {
        continue;
      }
      encodingTaskQueue.put(new StartFlushGroupIOTask(deviceID));
      List<String> seriesInOrder = new ArrayList<>(value.keySet());
      Collections.sort(seriesInOrder);
      for (String seriesId : seriesInOrder) {
        long startTime = System.currentTimeMillis();
        IWritableMemChunk series = value.get(seriesId);
        if (series.count(ignoreAllNullRows) == 0) {
          continue;
        }
        /*
         * sort task (first task of flush pipeline)
         */
        series.sortTvListForFlush();
        long subTaskTime = System.currentTimeMillis() - startTime;
        sortTime += subTaskTime;
        WRITING_METRICS.recordFlushSubTaskCost(WritingMetrics.SORT_TASK, subTaskTime);
        encodingTaskQueue.put(series);
      }

      encodingTaskQueue.put(new EndChunkGroupIoTask());
    }
    encodingTaskQueue.put(new TaskEnd());
    LOGGER.debug(
        StorageEngineMessages
            .STORAGE_LOG_DATABASE_MEMTABLE_FLUSHING_INTO_FILE_DATA_SORT_TIME_COST_3D39AA17,
        storageGroup,
        writer.getFile().getName(),
        sortTime);
    WRITING_METRICS.recordFlushCost(WritingMetrics.FLUSH_STAGE_SORT, sortTime);

    CompletableFuture.anyOf(
            subTaskFailure, CompletableFuture.allOf(encodingSubTask.finished, ioSubTask.finished))
        .get();

    try {
      long writePlanIndicesStartTime = System.currentTimeMillis();
      writer.writePlanIndices();
      if (writer.getEncryptParameter() != null && writer.getEncryptParameter().isTdePageAead()) {
        // The file header and data must be durable before the WAL checkpoint can be released.
        writer.getTsFileOutput().force();
      }
      WRITING_METRICS.recordFlushCost(
          WritingMetrics.WRITE_PLAN_INDICES,
          System.currentTimeMillis() - writePlanIndicesStartTime);
    } catch (IOException e) {
      DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e);
      throw new ExecutionException(e);
    }

    SystemInfo.getInstance().setEncodingFasterThanIo(ioTime >= memSerializeTime);

    MetricService.getInstance()
        .timer(
            System.currentTimeMillis() - start,
            TimeUnit.MILLISECONDS,
            Metric.COST_TASK.toString(),
            MetricLevel.CORE,
            Tag.NAME.toString(),
            "flush");
  }

  /** encoding task (second task of pipeline) */
  private Runnable encodingTask =
      new Runnable() {

        @SuppressWarnings("squid:S135")
        @Override
        public void run() {
          LOGGER.debug(
              StorageEngineMessages
                  .STORAGE_LOG_DATABASE_MEMTABLE_FLUSHING_TO_FILE_STARTS_TO_ENCODING_DATA_6A89F32E,
              storageGroup,
              writer.getFile().getName());
          while (true) {
            if (encodingSubTask.isCancelled()) {
              return;
            }
            Object task;
            try {
              task = encodingTaskQueue.take();
            } catch (InterruptedException e1) {
              LOGGER.error(StorageEngineMessages.TAKE_TASK_INTO_IO_QUEUE_INTERRUPTED);
              Thread.currentThread().interrupt();
              throw new CompletionException(e1);
            }
            if (task instanceof StartFlushGroupIOTask || task instanceof EndChunkGroupIoTask) {
              try {
                ioTaskQueue.put(task);
              } catch (
                  @SuppressWarnings("squid:S2142")
                  InterruptedException e) {
                LOGGER.error(
                    StorageEngineMessages
                        .STORAGE_LOG_DATABASE_MEMTABLE_FLUSHING_TO_FILE_ENCODING_TASK_IS_INTERRUPTED_9D7BF4EF,
                    storageGroup,
                    writer.getFile().getName(),
                    e);
                Thread.currentThread().interrupt();
                throw new CompletionException(e);
              }
            } else if (task instanceof TaskEnd) {
              break;
            } else {
              long starTime = System.currentTimeMillis();
              IWritableMemChunk writableMemChunk = (IWritableMemChunk) task;
              if (writableMemChunk instanceof AlignedWritableMemChunk && times == null) {
                times = new long[MAX_NUMBER_OF_POINTS_IN_PAGE];
              }
              // A pooled writer keeps its page buffers alive while it is queued, so only recycle
              // writers for series that will produce more than one chunk.
              ChunkWriterPool chunkWriterPool =
                  writableMemChunk.rowCount() > encodeInfo.maxNumberOfPointsInChunk
                      ? new ChunkWriterPool(2, writableMemChunk::createIChunkWriter)
                      : null;
              writableMemChunk.encode(
                  ioTaskQueue, encodeInfo, times, ignoreAllNullRows, chunkWriterPool);
              long subTaskTime = System.currentTimeMillis() - starTime;
              WRITING_METRICS.recordFlushSubTaskCost(WritingMetrics.ENCODING_TASK, subTaskTime);
              memSerializeTime += subTaskTime;
            }
          }
          try {
            ioTaskQueue.put(new TaskEnd());
          } catch (InterruptedException e) {
            LOGGER.error(StorageEngineMessages.PUT_TASK_INTO_IO_QUEUE_INTERRUPTED);
            Thread.currentThread().interrupt();
            throw new CompletionException(e);
          }

          DataRegion.getNonSystemDatabaseName(storageGroup)
              .ifPresent(
                  databaseName ->
                      recordFlushPointsMetricInternal(
                          memTable.getTotalPointsNum(), databaseName, dataRegionId));
          WRITING_METRICS.recordFlushCost(WritingMetrics.FLUSH_STAGE_ENCODING, memSerializeTime);
        }
      };

  public static void recordFlushPointsMetricInternal(
      long totalPointsNum, String storageGroupName, String dataRegionId) {
    long currentTime = CommonDateTimeUtils.currentTime();
    // compute the flush points
    long writeTime =
        flushPointsCache.compute(
            storageGroupName,
            (storageGroup, lastTime) -> {
              if (lastTime == null || lastTime != currentTime) {
                return currentTime;
              } else {
                return currentTime + 1;
              }
            });
    // record the flush points
    MetricService.getInstance()
        .gaugeWithInternalReportAsync(
            totalPointsNum,
            Metric.POINTS.toString(),
            MetricLevel.CORE,
            writeTime,
            Tag.DATABASE.toString(),
            storageGroupName,
            Tag.TYPE.toString(),
            "flush",
            Tag.REGION.toString(),
            dataRegionId);
  }

  /** io task (third task of pipeline) */
  @SuppressWarnings("squid:S135")
  private Runnable ioTask =
      () -> {
        LOGGER.debug(
            StorageEngineMessages.STORAGE_LOG_DATABASE_MEMTABLE_FLUSHING_TO_FILE_START_IO_CB72C2DA,
            storageGroup,
            writer.getFile().getName());
        while (true) {
          if (ioSubTask.isCancelled()) {
            return;
          }
          Object ioMessage = null;
          try {
            ioMessage = ioTaskQueue.take();
          } catch (InterruptedException e1) {
            LOGGER.error(StorageEngineMessages.TAKE_TASK_FROM_IO_QUEUE_INTERRUPTED);
            Thread.currentThread().interrupt();
            throw new CompletionException(e1);
          }
          long starTime = System.currentTimeMillis();
          try {
            if (ioMessage instanceof StartFlushGroupIOTask) {
              this.writer.startChunkGroup(((StartFlushGroupIOTask) ioMessage).deviceId);
            } else if (ioMessage instanceof TaskEnd) {
              break;
            } else if (ioMessage instanceof EndChunkGroupIoTask) {
              this.writer.setMinPlanIndex(memTable.getMinPlanIndex());
              this.writer.setMaxPlanIndex(memTable.getMaxPlanIndex());
              this.writer.endChunkGroup();
            } else if (ioMessage instanceof PooledChunkWriterTask) {
              PooledChunkWriterTask pooledTask = (PooledChunkWriterTask) ioMessage;
              pooledTask.getChunkWriter().writeToFileWriter(this.writer);
              pooledTask.getPool().release(pooledTask.getChunkWriter());
            } else {
              ((IChunkWriter) ioMessage).writeToFileWriter(this.writer);
            }
          } catch (IOException e) {
            LOGGER.error(
                StorageEngineMessages.STORAGE_LOG_DATABASE_MEMTABLE_IO_TASK_MEETS_ERROR_EC383D33,
                storageGroup,
                memTable,
                e);
            DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e);
            throw new UncheckedIOException(e);
          }
          long subTaskTime = System.currentTimeMillis() - starTime;
          ioTime += subTaskTime;
          WRITING_METRICS.recordFlushSubTaskCost(WritingMetrics.IO_TASK, subTaskTime);
        }
        LOGGER.debug(
            StorageEngineMessages
                .STORAGE_LOG_FLUSHING_A_MEMTABLE_TO_FILE_IN_DATABASE_IO_COST_MS_2306578A,
            writer.getFile().getName(),
            storageGroup,
            ioTime);
        WRITING_METRICS.recordFlushTsFileSize(storageGroup, writer.getFile().length());
        WRITING_METRICS.recordFlushCost(WritingMetrics.FLUSH_STAGE_IO, ioTime);
      };

  /** Tracks actual worker exit, including cancellation before the executor starts it. */
  private final class FlushSubTask implements Runnable {
    private final Runnable task;
    private final CompletableFuture<Void> finished = new CompletableFuture<>();
    private final CountDownLatch exited = new CountDownLatch(1);
    private Thread runner;
    private boolean cancelled;

    private FlushSubTask(Runnable task) {
      this.task = task;
    }

    @Override
    public void run() {
      synchronized (this) {
        if (cancelled) {
          return;
        }
        runner = Thread.currentThread();
      }
      try {
        task.run();
      } catch (Throwable failure) {
        subTaskFailure.completeExceptionally(
            failure instanceof CompletionException || failure instanceof UncheckedIOException
                ? failure.getCause()
                : failure);
      } finally {
        synchronized (this) {
          runner = null;
          finished.complete(null);
          exited.countDown();
        }
      }
    }

    private synchronized boolean isCancelled() {
      return cancelled;
    }

    private synchronized void cancel() {
      cancelled = true;
      if (runner != null) {
        runner.interrupt();
      } else {
        finished.complete(null);
        exited.countDown();
      }
    }

    private boolean awaitExit() {
      boolean interrupted = false;
      while (true) {
        try {
          exited.await();
          return interrupted;
        } catch (InterruptedException e) {
          // Cancellation has already interrupted the worker. It may still own buffers or the
          // writer, so cleanup must wait for its actual exit before releasing the reservation.
          // Restore the caller's interrupt flag after both workers have exited.
          interrupted = true;
        }
      }
    }
  }

  static class TaskEnd {

    TaskEnd() {}
  }

  static class EndChunkGroupIoTask {

    EndChunkGroupIoTask() {}
  }

  static class StartFlushGroupIOTask {

    private final IDeviceID deviceId;

    StartFlushGroupIOTask(IDeviceID deviceId) {
      this.deviceId = deviceId;
    }
  }
}
