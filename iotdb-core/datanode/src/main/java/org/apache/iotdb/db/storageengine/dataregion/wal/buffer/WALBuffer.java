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

package org.apache.iotdb.db.storageengine.dataregion.wal.buffer;

import org.apache.iotdb.commons.concurrent.IoTDBThreadPoolFactory;
import org.apache.iotdb.commons.concurrent.ThreadName;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.SearchNode;
import org.apache.iotdb.db.service.metrics.DataNodeExceptionMetrics;
import org.apache.iotdb.db.service.metrics.WritingMetrics;
import org.apache.iotdb.db.storageengine.dataregion.wal.checkpoint.Checkpoint;
import org.apache.iotdb.db.storageengine.dataregion.wal.checkpoint.CheckpointManager;
import org.apache.iotdb.db.storageengine.dataregion.wal.exception.BrokenWALFileException;
import org.apache.iotdb.db.storageengine.dataregion.wal.exception.WALNodeClosedException;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALMetaData;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALWriter;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.MemoryControlledWALEntryQueue;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileStatus;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileUtils;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALMode;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.listener.WALFlushListener;
import org.apache.iotdb.db.utils.MmapUtil;

import org.apache.tsfile.compress.ICompressor;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

import static org.apache.iotdb.db.storageengine.dataregion.wal.node.WALNode.DEFAULT_SEARCH_INDEX;
import static org.apache.iotdb.rpc.TSStatusCode.WAL_ENTRY_TOO_LARGE;

/**
 * This buffer guarantees the concurrent safety and uses double buffers mechanism to accelerate
 * writes and avoid waiting for buffer syncing to disk.
 */
public class WALBuffer extends AbstractWALBuffer {
  private static final Logger logger = LoggerFactory.getLogger(WALBuffer.class);
  private static final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
  public static final int ONE_THIRD_WAL_BUFFER_SIZE = config.getWalBufferSize() / 3;
  private static final double FSYNC_BUFFER_RATIO = 0.95;
  private static final WritingMetrics WRITING_METRICS = WritingMetrics.getInstance();

  // whether close method is called
  private volatile boolean isClosed = false;
  // manage checkpoints
  private final CheckpointManager checkpointManager;
  // WALEntries
  private final MemoryControlledWALEntryQueue walEntries = new MemoryControlledWALEntryQueue();
  // lock to provide synchronization for double buffers mechanism, protecting buffers status
  private final Lock buffersLock = new ReentrantLock();
  // condition to guarantee correctness of switching buffers
  private final Condition idleBufferReadyCondition = buffersLock.newCondition();
  private final Condition rollLogWriterCondition = buffersLock.newCondition();
  // Guarded by buffersLock. The writer version advances before the file list is published.
  private long publishedWALFileVersion;
  // last writer position when fsync is called, help record each entry's position
  private long lastFsyncPosition;

  // region these variables should be protected by buffersLock
  /** two buffers switch between three statuses (there is always 1 buffer working). */
  // buffer in working status, only updated by serializeThread
  // it's safe to use volatile here to make this reference thread-safe.
  @SuppressWarnings("squid:S3077")
  private volatile ByteBuffer workingBuffer;

  // buffer in idle status
  // it's safe to use volatile here to make this reference thread-safe.
  @SuppressWarnings("squid:S3077")
  private volatile ByteBuffer idleBuffer;

  // buffer in syncing status, serializeThread makes sure no more writes to syncingBuffer
  // it's safe to use volatile here to make this reference thread-safe.
  @SuppressWarnings("squid:S3077")
  private volatile ByteBuffer syncingBuffer;

  private ByteBuffer compressedByteBuffer;

  // endregion
  // file status of working buffer, updating file writer's status when syncing
  protected volatile WALFileStatus currentFileStatus;
  // single thread to serialize WALEntry to workingBuffer
  private final ExecutorService serializeThread;
  // single thread to sync syncingBuffer to disk
  private final ExecutorService syncBufferThread;

  // manage wal files which have MemTableIds
  private final Map<Long, Set<Long>> memTableIdsOfWal = new ConcurrentHashMap<>();
  private final BiConsumer<File, File> walFileRolledListener;

  // Published by the single sync thread only after a batch containing replicated entries succeeds.
  private volatile long replicatedWalVersion;

  public long getReplicatedWalVersion() {
    return replicatedWalVersion;
  }

  // An entry may span several sync tasks. Never acknowledge its final chunk after an earlier
  // chunk failed. Failures before writing a pending successor can be cleared at the batch boundary;
  // failures while writing the active WAL require recovery because its record boundary is unknown.
  private Exception syncFailure;
  private boolean retryAfterFailedBatch;

  public WALBuffer(String identifier, String logDirectory) throws IOException {
    this(
        identifier,
        logDirectory,
        new CheckpointManager(identifier, logDirectory),
        0,
        0L,
        (sealedWalFile, currentWalFile) -> {});
  }

  public WALBuffer(
      String identifier,
      String logDirectory,
      CheckpointManager checkpointManager,
      long startFileVersion,
      long startSearchIndex)
      throws IOException {
    this(
        identifier,
        logDirectory,
        checkpointManager,
        startFileVersion,
        startSearchIndex,
        (sealedWalFile, currentWalFile) -> {});
  }

  public WALBuffer(
      String identifier,
      String logDirectory,
      CheckpointManager checkpointManager,
      long startFileVersion,
      long startSearchIndex,
      BiConsumer<File, File> walFileRolledListener)
      throws IOException {
    super(identifier, logDirectory, startFileVersion, startSearchIndex);
    this.checkpointManager = checkpointManager;
    this.walFileRolledListener = walFileRolledListener;
    publishedWALFileVersion = startFileVersion;
    currentFileStatus = WALFileStatus.CONTAINS_NONE_SEARCH_INDEX;
    allocateBuffers();
    currentWALFileWriter.setCompressedByteBuffer(compressedByteBuffer);
    serializeThread =
        IoTDBThreadPoolFactory.newSingleThreadExecutor(
            ThreadName.WAL_SERIALIZE.getName() + "(node-" + identifier + ")");
    syncBufferThread =
        IoTDBThreadPoolFactory.newSingleThreadExecutor(
            ThreadName.WAL_SYNC.getName() + "(node-" + identifier + ")");
    // start receiving serialize tasks
    serializeThread.submit(new SerializeTask());
  }

  private void allocateBuffers() {
    try {
      workingBuffer = ByteBuffer.allocateDirect(ONE_THIRD_WAL_BUFFER_SIZE);
      idleBuffer = ByteBuffer.allocateDirect(ONE_THIRD_WAL_BUFFER_SIZE);
      compressedByteBuffer =
          ByteBuffer.allocateDirect(getCompressedByteBufferSize(ONE_THIRD_WAL_BUFFER_SIZE));
    } catch (OutOfMemoryError e) {
      logger.error(StorageEngineMessages.FAIL_TO_ALLOCATE_WAL_BUFFER_OOM, identifier, e);
      close();
      throw e;
    }
  }

  private int getCompressedByteBufferSize(int size) {
    return ICompressor.getCompressor(CompressionType.LZ4).getMaxBytesForCompression(size);
  }

  @Override
  protected File rollLogWriter(long searchIndex, WALFileStatus fileStatus) throws IOException {
    File sealedWalFile = super.rollLogWriter(searchIndex, fileStatus);
    currentWALFileWriter.setCompressedByteBuffer(compressedByteBuffer);
    // Update the WAL node's ordered file index before waking readers waiting for this roll.
    walFileRolledListener.accept(sealedWalFile, currentWALFileWriter.getLogFile());
    buffersLock.lock();
    try {
      publishedWALFileVersion = currentWALFileVersion;
      rollLogWriterCondition.signalAll();
    } finally {
      buffersLock.unlock();
    }
    return sealedWalFile;
  }

  @TestOnly
  public void setBufferSize(int size) {
    int capacity = size / 3;
    buffersLock.lock();
    try {
      MmapUtil.clean(workingBuffer);
      MmapUtil.clean(idleBuffer);
      MmapUtil.clean(syncingBuffer);
      MmapUtil.clean(compressedByteBuffer);
      workingBuffer = ByteBuffer.allocateDirect(capacity);
      idleBuffer = ByteBuffer.allocateDirect(capacity);
      syncingBuffer = null;
      compressedByteBuffer = ByteBuffer.allocateDirect(getCompressedByteBufferSize(capacity));
      currentWALFileWriter.setCompressedByteBuffer(compressedByteBuffer);
    } catch (OutOfMemoryError e) {
      logger.error(StorageEngineMessages.FAIL_TO_ALLOCATE_WAL_BUFFER_OOM, identifier, e);
      close();
      throw e;
    } finally {
      buffersLock.unlock();
    }
  }

  @Override
  public void write(WALEntry walEntry) {
    if (isClosed) {
      logger.warn(
          StorageEngineMessages
              .STORAGE_LOG_FAIL_TO_WRITE_WALENTRY_INTO_WAL_NODE_BECAUSE_THIS_NODE_IS_5D45E73F,
          identifier);
      walEntry.getWalFlushListener().fail(new WALNodeClosedException(identifier));
      return;
    }
    if (!walEntry.isSignal() && walEntry.getType() != WALEntryType.MEMORY_TABLE_CHECKPOINT) {
      final int serializedSize = walEntry.serializedSize();
      final int entrySizeLimit = config.getWalEntrySizeLimitInByte();
      if (serializedSize > entrySizeLimit) {
        walEntry
            .getWalFlushListener()
            .fail(
                new IoTDBRuntimeException(
                    String.format(
                        StorageEngineMessages
                            .EXCEPTION_THE_WAL_ENTRY_SIZE_ARG_EXCEEDS_WAL_ENTRY_SIZE_LIMIT_IN_BYTE_ARG_691BB408,
                        serializedSize,
                        entrySizeLimit),
                    WAL_ENTRY_TOO_LARGE.getStatusCode()));
        return;
      }
    }
    // just add this WALEntry to queue
    try {
      walEntries.put(walEntry);
    } catch (InterruptedException e) {
      logger.warn(StorageEngineMessages.INTERRUPTED_WAITING_ADD_WAL_ENTRY);
      Thread.currentThread().interrupt();
    }
  }

  // region Task of serializeThread
  /** This info class traverses some extra info from serializeThread to syncBufferThread. */
  private static class SerializeInfo {
    final WALMetaData metaData = new WALMetaData();
    final Map<Long, Long> memTableId2WalDiskUsage = new HashMap<>();
    final List<Checkpoint> checkpoints = new ArrayList<>();
    final List<WALFlushListener> fsyncListeners = new ArrayList<>();
    boolean containsReplicatedEntries;
    WALFlushListener rollWALFileWriterListener = null;
  }

  /** This task serializes WALEntry to workingBuffer and will call fsync at last. */
  private class SerializeTask implements Runnable {
    private final ByteBufferView byteBufferView = new ByteBufferView();
    private final SerializeInfo info = new SerializeInfo();
    private int totalSize = 0;

    @Override
    public void run() {
      try {
        serialize();
      } finally {
        if (!isClosed) {
          serializeThread.submit(new SerializeTask());
        }
      }
    }

    // In order to control memory usage of blocking queue, get 1 and then serialize 1
    private void serialize() {
      // try to get first WALEntry with blocking interface
      long start = System.nanoTime();
      try {
        WALEntry firstWALEntry = walEntries.take();
        boolean returnFlag = handleWALEntry(firstWALEntry);
        if (returnFlag) {
          WRITING_METRICS.recordSerializeWALEntryTotalCost(System.nanoTime() - start);
          return;
        }
      } catch (InterruptedException e) {
        logger.warn(
            StorageEngineMessages
                .STORAGE_LOG_INTERRUPTED_WHEN_WAITING_FOR_TAKING_WALENTRY_FROM_BLOCKING_0765C068);
        Thread.currentThread().interrupt();
      }

      // try to get more WALEntries with blocking interface to enlarge write batch
      while (totalSize < ONE_THIRD_WAL_BUFFER_SIZE * FSYNC_BUFFER_RATIO) {
        WALEntry walEntry = null;
        try {
          // for better fsync performance, wait a while to enlarge write batch
          if (config.getWalMode().equals(WALMode.ASYNC)) {
            walEntry =
                walEntries.poll(config.getWalAsyncModeFsyncDelayInMs(), TimeUnit.MILLISECONDS);
          } else {
            walEntry =
                walEntries.poll(config.getWalSyncModeFsyncDelayInMs(), TimeUnit.MILLISECONDS);
          }
        } catch (InterruptedException e) {
          logger.warn(
              StorageEngineMessages
                  .STORAGE_LOG_INTERRUPTED_WHEN_WAITING_FOR_TAKING_WALENTRY_FROM_BLOCKING_0765C068);
          Thread.currentThread().interrupt();
        }

        if (walEntry == null) {
          break;
        }
        boolean returnFlag = handleWALEntry(walEntry);
        if (returnFlag) {
          WRITING_METRICS.recordSerializeWALEntryTotalCost(System.nanoTime() - start);
          return;
        }
      }
      WRITING_METRICS.recordSerializeWALEntryTotalCost(System.nanoTime() - start);

      // call fsync at last and set fsyncListeners
      if (totalSize > 0 || !info.checkpoints.isEmpty()) {
        fsyncWorkingBuffer(currentSearchIndex, currentFileStatus, info);
      }
    }

    /**
     * Handle wal info and signal entry.
     *
     * @return true if fsyncWorkingBuffer has been called, which means this serialization task
     *     should be ended.
     */
    private boolean handleWALEntry(WALEntry walEntry) {
      if (walEntry.isSignal()) {
        return handleSignalEntry((WALSignalEntry) walEntry);
      }

      handleInfoEntry(walEntry);
      return false;
    }

    /** Handle a normal info WALEntry. */
    private void handleInfoEntry(WALEntry walEntry) {
      if (walEntry.getType() == WALEntryType.MEMORY_TABLE_CHECKPOINT) {
        info.checkpoints.add((Checkpoint) walEntry.getValue());
        return;
      }

      int startPosition = byteBufferView.position();
      int size;
      try {
        walEntry.serialize(byteBufferView);
        size = byteBufferView.position() - startPosition;
      } catch (Exception e) {
        logger.error(
            StorageEngineMessages
                .STORAGE_LOG_FAIL_TO_SERIALIZE_WALENTRY_TO_WAL_NODE_S_BUFFER_DISCARD_F0948835,
            identifier,
            e);
        walEntry.getWalFlushListener().fail(e);
        return;
      }
      // parse search index and writer-progress metadata
      long searchIndex = DEFAULT_SEARCH_INDEX;
      long syncIndex = DEFAULT_SEARCH_INDEX;
      long physicalTime = 0;
      int nodeId = -1;
      if (walEntry.getType().needSearch()) {
        searchIndex = ((WALInfoEntry) walEntry).getSearchIndex();
        final SearchNode searchNode = (SearchNode) walEntry.getValue();
        syncIndex = searchNode.getSyncIndex();
        physicalTime = searchNode.getPhysicalTime();
        nodeId = searchNode.getNodeId();
        if (searchIndex == DEFAULT_SEARCH_INDEX && syncIndex >= 0) {
          info.containsReplicatedEntries = true;
        }
        if (searchIndex != DEFAULT_SEARCH_INDEX) {
          currentSearchIndex = searchIndex;
          currentFileStatus = WALFileStatus.CONTAINS_SEARCH_INDEX;
        }
      }
      // For Leader writes: syncIndex stays -1, use searchIndex as the ordering key
      // For Follower writes: searchIndex is -1, syncIndex carries source's searchIndex
      long effectiveLocalSeq = (syncIndex >= 0) ? syncIndex : searchIndex;
      // update related info
      totalSize += size;
      info.metaData.add(
          size, searchIndex, walEntry.getMemTableId(), physicalTime, nodeId, effectiveLocalSeq);
      info.memTableId2WalDiskUsage.compute(
          walEntry.getMemTableId(), (k, v) -> v == null ? size : v + size);
      info.fsyncListeners.add(walEntry.getWalFlushListener());
    }

    /**
     * Handle a signal entry.
     *
     * @return true if fsyncWorkingBuffer has been called, which means this serialization task
     *     should be ended.
     */
    private boolean handleSignalEntry(WALSignalEntry walSignalEntry) {
      switch (walSignalEntry.getType()) {
        case ROLL_WAL_LOG_WRITER_SIGNAL:
          if (logger.isDebugEnabled()) {
            logger.debug(StorageEngineMessages.HANDLE_ROLL_LOG_WRITER_SIGNAL, identifier);
          }
          info.rollWALFileWriterListener = walSignalEntry.getWalFlushListener();
          fsyncWorkingBuffer(currentSearchIndex, currentFileStatus, info);
          return true;
        case CLOSE_SIGNAL:
          if (logger.isDebugEnabled()) {
            logger.debug(
                StorageEngineMessages
                    .STORAGE_LOG_HANDLE_CLOSE_SIGNAL_FOR_WAL_NODE_THERE_ARE_ENTRIES_LEFT_393393D0,
                identifier,
                walEntries.size());
          }
          // end this batch now. Returning false without data made serialize() wait out
          // the async fsync delay (1 s by default) for entries that can no longer come, on every
          // close. Pending data or checkpoints are synced here instead of after that wait.
          if (totalSize > 0 || !info.checkpoints.isEmpty()) {
            fsyncWorkingBuffer(currentSearchIndex, currentFileStatus, info);
          }
          isClosed = true;
          return true;
        default:
          return false;
      }
    }
  }

  /**
   * This view uses workingBuffer lock-freely because workingBuffer is only updated by
   * serializeThread and this class is only used by serializeThread.
   */
  private class ByteBufferView extends IWALByteBufferView {
    private int flushedBytesNum = 0;

    @Override
    public void write(int b) {
      put((byte) b);
    }

    @Override
    public void write(byte[] b) {
      put(b);
    }

    private void ensureEnoughSpace(int bytesNum) {
      if (workingBuffer.remaining() < bytesNum) {
        rollBuffer();
      }
    }

    private void rollBuffer() {
      flushedBytesNum += workingBuffer.position();
      syncWorkingBuffer(currentSearchIndex, currentFileStatus);
    }

    @Override
    public void put(byte b) {
      ensureEnoughSpace(Byte.BYTES);
      workingBuffer.put(b);
    }

    @Override
    public void put(byte[] src) {
      put(src, 0, src.length);
    }

    @Override
    public void put(byte[] src, int offset, int length) {
      int end = offset + length;
      while (offset < end) {
        int leftCapacity = workingBuffer.remaining();
        int needCapacity = end - offset;
        if (leftCapacity >= needCapacity) {
          workingBuffer.put(src, offset, needCapacity);
          break;
        } else {
          workingBuffer.put(src, offset, leftCapacity);
          offset += leftCapacity;
          rollBuffer();
        }
      }
    }

    @Override
    public void putChar(char value) {
      ensureEnoughSpace(Character.BYTES);
      workingBuffer.putChar(value);
    }

    @Override
    public void putShort(short value) {
      ensureEnoughSpace(Short.BYTES);
      workingBuffer.putShort(value);
    }

    @Override
    public void putInt(int value) {
      ensureEnoughSpace(Integer.BYTES);
      workingBuffer.putInt(value);
    }

    @Override
    public void putLong(long value) {
      ensureEnoughSpace(Long.BYTES);
      workingBuffer.putLong(value);
    }

    @Override
    public void putFloat(float value) {
      ensureEnoughSpace(Float.BYTES);
      workingBuffer.putFloat(value);
    }

    @Override
    public void putDouble(double value) {
      ensureEnoughSpace(Double.BYTES);
      workingBuffer.putDouble(value);
    }

    @Override
    public void putIntWithBoolean(int value, boolean flag) {
      if (workingBuffer.remaining() < Integer.BYTES) {
        rollBuffer();
      }
      workingBuffer.putInt(value);
      if (workingBuffer.remaining() < Byte.BYTES) {
        rollBuffer();
      }
      workingBuffer.put(flag ? (byte) 1 : (byte) 0);
    }

    @Override
    public void putLongWithBoolean(long value, boolean flag) {
      if (workingBuffer.remaining() < Long.BYTES) {
        rollBuffer();
      }
      workingBuffer.putLong(value);
      if (workingBuffer.remaining() < Byte.BYTES) {
        rollBuffer();
      }
      workingBuffer.put(flag ? (byte) 1 : (byte) 0);
    }

    @Override
    public void putFloatWithBoolean(float value, boolean flag) {
      if (workingBuffer.remaining() < Float.BYTES) {
        rollBuffer();
      }
      workingBuffer.putFloat(value);
      if (workingBuffer.remaining() < Byte.BYTES) {
        rollBuffer();
      }
      workingBuffer.put(flag ? (byte) 1 : (byte) 0);
    }

    @Override
    public void putDoubleWithBoolean(double value, boolean flag) {
      if (workingBuffer.remaining() < Double.BYTES) {
        rollBuffer();
      }
      workingBuffer.putDouble(value);
      if (workingBuffer.remaining() < Byte.BYTES) {
        rollBuffer();
      }
      workingBuffer.put(flag ? (byte) 1 : (byte) 0);
    }

    @Override
    public void putByteWithBoolean(byte value, boolean flag) {
      if (workingBuffer.remaining() < Byte.BYTES) {
        rollBuffer();
      }
      workingBuffer.put(value);
      if (workingBuffer.remaining() < Byte.BYTES) {
        rollBuffer();
      }
      workingBuffer.put(flag ? (byte) 1 : (byte) 0);
    }

    @Override
    public int position() {
      return flushedBytesNum + workingBuffer.position();
    }
  }

  /** Notice: this method only called when buffer is exhausted by SerializeTask. */
  private void syncWorkingBuffer(long searchIndex, WALFileStatus fileStatus) {
    switchWorkingBufferToFlushing();
    syncBufferThread.submit(new SyncBufferTask(searchIndex, fileStatus, false));
    currentFileStatus = WALFileStatus.CONTAINS_NONE_SEARCH_INDEX;
  }

  /** Notice: this method only called at the last of SerializeTask. */
  private void fsyncWorkingBuffer(long searchIndex, WALFileStatus fileStatus, SerializeInfo info) {
    switchWorkingBufferToFlushing();
    syncBufferThread.submit(new SyncBufferTask(searchIndex, fileStatus, true, info));
    currentFileStatus = WALFileStatus.CONTAINS_NONE_SEARCH_INDEX;
  }

  // only called by serializeThread
  private void switchWorkingBufferToFlushing() {
    buffersLock.lock();
    try {
      while (idleBuffer == null) {
        idleBufferReadyCondition.await();
      }
      syncingBuffer = workingBuffer;
      workingBuffer = idleBuffer;
      workingBuffer.clear();
      idleBuffer = null;
    } catch (InterruptedException e) {
      logger.warn(StorageEngineMessages.INTERRUPTED_WAITING_WORKING_BUFFER);
      Thread.currentThread().interrupt();
    } finally {
      buffersLock.unlock();
    }
  }

  // endregion

  // region Task of syncBufferThread
  /**
   * This task syncs syncingBuffer to disk. The precondition is that syncingBuffer cannot be null.
   */
  private class SyncBufferTask implements Runnable {
    private final long searchIndex;
    private final WALFileStatus fileStatus;
    private final boolean forceFlag;
    private final SerializeInfo info;

    public SyncBufferTask(long searchIndex, WALFileStatus fileStatus, boolean forceFlag) {
      this(searchIndex, fileStatus, forceFlag, null);
    }

    public SyncBufferTask(
        long searchIndex, WALFileStatus fileStatus, boolean forceFlag, SerializeInfo info) {
      this.searchIndex = searchIndex;
      this.fileStatus = fileStatus;
      this.forceFlag = forceFlag;
      this.info = info == null ? new SerializeInfo() : info;
    }

    @Override
    public void run() {
      final long startTime = System.nanoTime();

      if (syncFailure != null) {
        failListeners(syncFailure);
        // SET SYSTEM TO RUNNING does not repair a failed batch or an unknown record boundary.
        if (CommonDescriptor.getInstance().getConfig().isRunning()) {
          CommonDescriptor.getInstance().getConfig().handleUnrecoverableError(syncFailure);
        }
        if (forceFlag && retryAfterFailedBatch) {
          syncFailure = null;
        }
        switchSyncingBufferToIdle();
        return;
      }

      boolean resumedRoll = false;
      final boolean hasData = syncingBuffer.position() > 0;
      try {
        if (hasPendingRoll()) {
          // The previous task sealed the old file. Finish opening its successor before touching
          // this buffer, so no bytes or metadata can be appended after the old WAL's end marker.
          rollLogWriter(searchIndex, fileStatus);
          resumedRoll = true;
        }
      } catch (IOException e) {
        logger.error(
            StorageEngineMessages
                .STORAGE_LOG_FAIL_TO_ROLL_WAL_NODE_S_LOG_WRITER_CHANGE_SYSTEM_MODE_TO_A384AA54,
            identifier,
            e);
        if (!forceFlag) {
          syncFailure = e;
          retryAfterFailedBatch = true;
        }
        failListeners(e);
        DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e);
        CommonDescriptor.getInstance().getConfig().handleUnrecoverableError(e);
        switchSyncingBufferToIdle();
        return;
      }

      long walFileVersionId = currentWALFileVersion;
      currentWALFileWriter.updateFileStatus(fileStatus);

      // calculate buffer used ratio
      double usedRatio = (double) syncingBuffer.position() / syncingBuffer.capacity();
      WRITING_METRICS.recordWALBufferUsedRatio(usedRatio);
      logger.debug(
          StorageEngineMessages.STORAGE_LOG_SYNC_WAL_BUFFER_FORCEFLAG_BUFFER_USED_C2A75C99,
          forceFlag,
          syncingBuffer.position(),
          syncingBuffer.capacity(),
          usedRatio * 100);

      // flush buffer to os
      double compressionRatio = 1.0;
      try {
        makeMemTableCheckpoints();
        checkpointManager.checkCheckpointPublication();
        compressionRatio = currentWALFileWriter.write(syncingBuffer, info.metaData);
      } catch (Throwable e) {
        logger.error(
            StorageEngineMessages
                .STORAGE_LOG_FAIL_TO_SYNC_WAL_NODE_S_BUFFER_CHANGE_SYSTEM_MODE_TO_ERROR_8C379D57,
            identifier,
            e);
        syncFailure = e instanceof Exception exception ? exception : new IOException(e);
        retryAfterFailedBatch = false;
        failListeners(syncFailure);
        CommonDescriptor.getInstance().getConfig().handleUnrecoverableError(e);
        return;
      } finally {
        switchSyncingBufferToIdle();
      }

      // update info
      memTableIdsOfWal
          .computeIfAbsent(currentWALFileVersion, memTableIds -> new HashSet<>())
          .addAll(info.metaData.getMemTablesId());
      checkpointManager.updateCostOfActiveMemTables(info.memTableId2WalDiskUsage, compressionRatio);

      boolean forceSuccess = false;
      // try to roll log writer
      if ((info.rollWALFileWriterListener != null && (!resumedRoll || hasData))
          // TODO: Control the wal file by the number of WALEntry
          || (forceFlag
              && currentWALFileWriter.originalSize() >= config.getWalFileSizeThresholdInByte())) {
        try {
          rollLogWriter(searchIndex, currentWALFileWriter.getWalFileStatus());
          forceSuccess = true;
        } catch (IOException e) {
          logger.error(
              StorageEngineMessages
                  .STORAGE_LOG_FAIL_TO_ROLL_WAL_NODE_S_LOG_WRITER_CHANGE_SYSTEM_MODE_TO_A384AA54,
              identifier,
              e);
          failListeners(e);
          if (!hasPendingRoll()) {
            // A failed seal has no known durable boundary from which to resume rotation.
            syncFailure = e;
            retryAfterFailedBatch = false;
          }
          DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e);
          CommonDescriptor.getInstance().getConfig().handleUnrecoverableError(e);
        }
      } else if (forceFlag) { // force os cache to the storage device, avoid force twice by judging
        // after rolling file
        try {
          currentWALFileWriter.force();
          forceSuccess = true;
        } catch (IOException e) {
          logger.error(
              StorageEngineMessages
                  .STORAGE_LOG_FAIL_TO_FSYNC_WAL_NODE_S_LOG_WRITER_CHANGE_SYSTEM_MODE_TO_7930160B,
              identifier,
              e);
          DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e);
          failListeners(e);
          syncFailure = e;
          retryAfterFailedBatch = false;
          CommonDescriptor.getInstance().getConfig().handleUnrecoverableError(e);
        }
      }

      // notify all waiting listeners
      if (forceSuccess) {
        if (info.containsReplicatedEntries) {
          replicatedWalVersion++;
        }
        if (info.rollWALFileWriterListener != null) {
          info.rollWALFileWriterListener.succeed();
        }
        for (WALFlushListener fsyncListener : info.fsyncListeners) {
          fsyncListener.succeed();
        }
        lastFsyncPosition = currentWALFileWriter.originalSize();
      }
      WRITING_METRICS.recordWALBufferEntriesCount(info.fsyncListeners.size());
      WRITING_METRICS.recordSyncWALBufferCost(System.nanoTime() - startTime, forceFlag);
    }

    private void failListeners(Exception e) {
      if (info.rollWALFileWriterListener != null) {
        info.rollWALFileWriterListener.fail(e);
      }
      for (WALFlushListener fsyncListener : info.fsyncListeners) {
        fsyncListener.fail(e);
      }
    }

    private void makeMemTableCheckpoints() throws IOException {
      if (info.checkpoints.isEmpty()) {
        return;
      }
      for (Checkpoint checkpoint : info.checkpoints) {
        switch (checkpoint.getType()) {
          case CREATE_MEMORY_TABLE:
            checkpointManager.makeCreateMemTableCPOnDisk(
                checkpoint.getMemTableInfos().get(0).getMemTableId());
            break;
          case FLUSH_MEMORY_TABLE:
            checkpointManager.makeFlushMemTableCP(
                checkpoint.getMemTableInfos().get(0).getMemTableId());
            break;
          default:
            throw new RuntimeException(
                String.format(
                    StorageEngineMessages
                        .STORAGE_EXCEPTION_CANNOT_MAKE_OTHER_CHECKPOINT_TYPES_IN_THE_WAL_BUFFER_TYPE_E9053BC1,
                    checkpoint.getType()));
        }
      }
      checkpointManager.fsyncCheckpointFile();
    }
  }

  // only called by syncBufferThread
  private void switchSyncingBufferToIdle() {
    buffersLock.lock();
    try {
      // No need to judge whether idleBuffer is null because syncingBuffer is not null
      // and there is only one buffer can be null between syncingBuffer and idleBuffer
      idleBuffer = syncingBuffer;
      syncingBuffer = null;
      idleBufferReadyCondition.signalAll();
    } finally {
      buffersLock.unlock();
    }
  }

  @Override
  public void waitForRollFile() throws InterruptedException {
    buffersLock.lock();
    try {
      idleBufferReadyCondition.await();
    } finally {
      buffersLock.unlock();
    }
  }

  @Override
  public void waitForRollFile(Predicate<WALBuffer> waitPredicate) throws InterruptedException {
    buffersLock.lock();
    try {
      if (waitPredicate.test(this)) {
        rollLogWriterCondition.await();
      }
    } finally {
      buffersLock.unlock();
    }
  }

  @Override
  public boolean waitForRollFile(long time, TimeUnit unit) throws InterruptedException {
    buffersLock.lock();
    try {
      return rollLogWriterCondition.await(time, unit);
    } finally {
      buffersLock.unlock();
    }
  }

  /** Wait for the file list to advance past the version the reader has already scanned. */
  public boolean waitForRollAfter(long version, long timeoutNanos) throws InterruptedException {
    buffersLock.lockInterruptibly();
    try {
      // A roll between the reader's last check and await must not be lost. A same-index
      // fragment can finish the request without advancing the search index.
      while (publishedWALFileVersion <= version) {
        if (timeoutNanos <= 0) {
          return false;
        }
        timeoutNanos = rollLogWriterCondition.awaitNanos(timeoutNanos);
      }
      return true;
    } finally {
      buffersLock.unlock();
    }
  }

  // endregion

  @Override
  public void close() {
    // first waiting serialize and sync tasks finished, then release all resources
    isClosed = true;
    if (serializeThread != null) {
      // add close signal WALEntry to notify serializeThread
      try {
        walEntries.put(new WALSignalEntry(WALEntryType.CLOSE_SIGNAL));
      } catch (InterruptedException e) {
        logger.error(StorageEngineMessages.FAIL_TO_PUT_CLOSE_SIGNAL, e);
        Thread.currentThread().interrupt();
      }
      shutdownThread(serializeThread, ThreadName.WAL_SERIALIZE);
    }
    if (syncBufferThread != null) {
      shutdownThread(syncBufferThread, ThreadName.WAL_SYNC);
    }

    if (currentWALFileWriter != null && !hasPendingRoll()) {
      try {
        currentWALFileWriter.close();
      } catch (IOException e) {
        logger.error(StorageEngineMessages.FAIL_TO_CLOSE_WAL_LOG_WRITER, identifier, e);
        DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e);
      }
    }
    checkpointManager.close();

    MmapUtil.clean(workingBuffer);
    MmapUtil.clean(idleBuffer);
    MmapUtil.clean(syncingBuffer);
    MmapUtil.clean(compressedByteBuffer);
    workingBuffer = null;
    idleBuffer = null;
    syncingBuffer = null;
    compressedByteBuffer = null;
  }

  private void shutdownThread(ExecutorService thread, ThreadName threadName) {
    thread.shutdown();
    try {
      if (!thread.awaitTermination(30, TimeUnit.SECONDS)) {
        logger.warn(StorageEngineMessages.WAITING_THREAD_TERMINATED_TIMEOUT, threadName.getName());
      }
    } catch (InterruptedException e) {
      logger.warn(StorageEngineMessages.THREAD_NOT_EXIT_AFTER_30S, threadName.getName());
      Thread.currentThread().interrupt();
    }
  }

  @Override
  public boolean isAllWALEntriesConsumed() {
    buffersLock.lock();
    try {
      return walEntries.isEmpty() && workingBuffer.position() == 0 && syncingBuffer == null;
    } finally {
      buffersLock.unlock();
    }
  }

  public WALMetaData getCurrentWALMetaDataSnapshot() {
    final WALWriter writer = currentWALFileWriter;
    return writer == null ? new WALMetaData() : writer.snapshotMetaData();
  }

  /** Returns null if rotation has already installed a writer for another file version. */
  public WALMetaData getWALMetaDataSnapshot(final long fileVersionId) {
    final WALWriter writer = currentWALFileWriter;
    // The writer and currentWALFileVersion are published separately during rotation. Bind the
    // snapshot to the captured writer itself, including while the version field is still old.
    return writer != null
            && WALFileUtils.parseVersionId(writer.getLogFile().getName()) == fileVersionId
        ? writer.snapshotMetaData()
        : null;
  }

  public CheckpointManager getCheckpointManager() {
    return checkpointManager;
  }

  public void removeMemTableIdsOfWal(Long walVersionId) {
    this.memTableIdsOfWal.remove(walVersionId);
  }

  public Set<Long> getMemTableIds(long fileVersionId) {
    if (fileVersionId >= currentWALFileVersion) {
      return null;
    }
    return memTableIdsOfWal.computeIfAbsent(
        fileVersionId,
        id -> {
          try {
            File file = WALFileUtils.getWALFile(new File(logDirectory), id);
            try (FileChannel channel = FileChannel.open(file.toPath(), StandardOpenOption.READ)) {
              return WALMetaData.readFromWALFile(file, channel).getMemTablesId();
            }
          } catch (BrokenWALFileException e) {
            logger.warn(
                StorageEngineMessages
                    .STORAGE_LOG_FAIL_TO_READ_MEMTABLE_IDS_FROM_THE_WAL_FILE_OF_WAL_NODE_54B0056E,
                id,
                identifier,
                e.getMessage(),
                e);
          } catch (IOException e) {
            logger.warn(
                StorageEngineMessages
                    .STORAGE_LOG_FAIL_TO_READ_MEMTABLE_IDS_FROM_THE_WAL_FILE_OF_WAL_NODE_D5287E27,
                id,
                identifier,
                e);
            DataNodeExceptionMetrics.getInstance().recordSuspiciousDiskException(e);
          }
          // An unreadable WAL may still contain memTables. Treat the ids as unknown so callers
          // retain the file instead of deleting it as if it were an empty WAL.
          return null;
        });
  }

  @TestOnly
  public Map<Long, Set<Long>> getMemTableIdsOfWal() {
    return memTableIdsOfWal;
  }
}
