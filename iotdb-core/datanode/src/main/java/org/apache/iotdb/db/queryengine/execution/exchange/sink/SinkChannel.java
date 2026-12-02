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

package org.apache.iotdb.db.queryengine.execution.exchange.sink;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.client.sync.MPPDataExchangeClientManager;
import org.apache.iotdb.commons.client.sync.SyncDataNodeMPPDataExchangeServiceClient;
import org.apache.iotdb.commons.exception.QueryTimeoutException;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.exception.exchange.GetTsBlockFromClosedOrAbortedChannelException;
import org.apache.iotdb.db.queryengine.execution.exchange.MPPDataExchangeManager.SinkListener;
import org.apache.iotdb.db.queryengine.execution.memory.LocalMemoryManager;
import org.apache.iotdb.db.queryengine.execution.memory.MemoryPool.MemoryReservationResult;
import org.apache.iotdb.db.queryengine.execution.memory.MemorySide;
import org.apache.iotdb.db.queryengine.metric.DataExchangeCostMetricSet;
import org.apache.iotdb.db.queryengine.metric.DataExchangeCountMetricSet;
import org.apache.iotdb.db.utils.SetThreadName;
import org.apache.iotdb.mpp.rpc.thrift.TEndOfDataBlockEvent;
import org.apache.iotdb.mpp.rpc.thrift.TFragmentInstanceId;
import org.apache.iotdb.mpp.rpc.thrift.TNewDataBlockEvent;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.thrift.TApplicationException;
import org.apache.thrift.TException;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.external.commons.lang3.Validate;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.TsBlockSerde;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

import static org.apache.iotdb.db.queryengine.common.FragmentInstanceId.createFullId;
import static org.apache.iotdb.db.queryengine.metric.DataExchangeCostMetricSet.SEND_NEW_DATA_BLOCK_EVENT_TASK_CALLER;
import static org.apache.iotdb.db.queryengine.metric.DataExchangeCostMetricSet.SINK_HANDLE_SEND_TSBLOCK_REMOTE;
import static org.apache.iotdb.db.queryengine.metric.DataExchangeCountMetricSet.SEND_NEW_DATA_BLOCK_NUM_CALLER;
import static org.apache.ratis.thirdparty.com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static org.apache.ratis.thirdparty.com.google.common.util.concurrent.Futures.nonCancellationPropagating;

public class SinkChannel implements ISinkChannel {

  private static class TsBlockInfo {
    private TsBlock tsBlock;
    private ByteBuffer serializedTsBlock;
    private final long tsBlockSize;

    // private Class, no need to do access control
    private TsBlockInfo(TsBlock tsBlock, ByteBuffer serializedTsBlock, long tsBlockSize) {
      this.tsBlock = tsBlock;
      this.serializedTsBlock = serializedTsBlock;
      this.tsBlockSize = tsBlockSize;
    }
  }

  private static final Logger LOGGER = LoggerFactory.getLogger(SinkChannel.class);

  public static final int MAX_ATTEMPT_TIMES = 3;
  private static final long DEFAULT_RETRY_INTERVAL_IN_MS = 1000L;

  private final TEndPoint remoteEndpoint;
  private final TFragmentInstanceId remoteFragmentInstanceId;
  private final String remotePlanNodeId;

  private final String localPlanNodeId;
  private final TFragmentInstanceId localFragmentInstanceId;

  private final String fullFragmentInstanceId;
  private final LocalMemoryManager localMemoryManager;
  private final ExecutorService executorService;
  private final TsBlockSerde serde;
  private final SinkListener sinkListener;
  private final String threadName;
  private long retryIntervalInMs;
  private final long queryDeadlineMs;
  // The value records whether this registration received a channel-owned interrupt.
  private final Map<Thread, Boolean> runningNotifications = new HashMap<>();
  // Guarded by runningNotifications.
  private CompletableFuture<Void> deadlineAlarm;
  private volatile boolean deadlineExpired;
  private volatile boolean notificationsStopped;

  private static final int DEFAULT_MAX_TSBLOCK_SIZE_IN_BYTES =
      TSFileDescriptor.getInstance().getConfig().getMaxTsBlockSizeInBytes();

  // Use LinkedHashMap to meet 2 needs,
  //   1. Predictable iteration order so that removing buffered TsBlocks can be efficient.
  //   2. Fast lookup.
  private final LinkedHashMap<Integer, TsBlockInfo> sequenceIdToTsBlock = new LinkedHashMap<>();

  // size for current TsBlock to reserve and free
  private long currentTsBlockSize;

  private final MPPDataExchangeClientManager mppDataExchangeServiceClientManager;

  @SuppressWarnings("squid:S3077")
  private volatile ListenableFuture<Void> blocked;

  private int nextSequenceId = 0;

  /** The actual buffered memory in bytes, including the amount of memory being reserved. */
  private long bufferRetainedSizeInBytes;

  // Volatile because isClosed(), isClosedNormally(), isAborted(), isNoMoreTsBlocks(), and
  // checkState() are read without synchronized(this) from Driver and ShuffleSinkHandle threads.
  private volatile boolean aborted = false;

  private volatile boolean closed = false;

  // Set when claimFailure() wins, before FragmentInstanceExecution asynchronously calls abort().
  // Prevents a late onCloseSinkChannelEvent from marking a failed channel as normally closed.
  private volatile boolean failed = false;

  private volatile boolean noMoreTsBlocks = false;

  // Guarded by this. Normal finish and notification failure compete for one terminal callback.
  private boolean terminalCallbackClaimed;

  /** max bytes this SinkChannel can reserve. */
  private long maxBytesCanReserve =
      IoTDBDescriptor.getInstance().getMemoryConfig().getMaxBytesPerFragmentInstance();

  private final boolean isHighestPriority;

  private static final DataExchangeCostMetricSet DATA_EXCHANGE_COST_METRIC_SET =
      DataExchangeCostMetricSet.getInstance();
  private static final DataExchangeCountMetricSet DATA_EXCHANGE_COUNT_METRIC_SET =
      DataExchangeCountMetricSet.getInstance();

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(SinkChannel.class)
          + RamUsageEstimator.shallowSizeOfInstance(TFragmentInstanceId.class) * 2;

  @TestOnly
  @SuppressWarnings("squid:S107")
  public SinkChannel(
      TEndPoint remoteEndpoint,
      TFragmentInstanceId remoteFragmentInstanceId,
      String remotePlanNodeId,
      String localPlanNodeId,
      TFragmentInstanceId localFragmentInstanceId,
      LocalMemoryManager localMemoryManager,
      ExecutorService executorService,
      TsBlockSerde serde,
      SinkListener sinkListener,
      MPPDataExchangeClientManager mppDataExchangeServiceClientManager) {
    this(
        remoteEndpoint,
        remoteFragmentInstanceId,
        remotePlanNodeId,
        localPlanNodeId,
        localFragmentInstanceId,
        localMemoryManager,
        executorService,
        serde,
        sinkListener,
        false,
        Long.MAX_VALUE,
        mppDataExchangeServiceClientManager);
  }

  @SuppressWarnings("squid:S107")
  public SinkChannel(
      TEndPoint remoteEndpoint,
      TFragmentInstanceId remoteFragmentInstanceId,
      String remotePlanNodeId,
      String localPlanNodeId,
      TFragmentInstanceId localFragmentInstanceId,
      LocalMemoryManager localMemoryManager,
      ExecutorService executorService,
      TsBlockSerde serde,
      SinkListener sinkListener,
      boolean isHighestPriority,
      long queryDeadlineMs,
      MPPDataExchangeClientManager mppDataExchangeServiceClientManager) {
    this.remoteEndpoint =
        Validate.notNull(
            remoteEndpoint,
            DataNodeQueryMessages.EXCEPTION_REMOTEENDPOINT_CAN_NOT_BE_NULL_DOT_83488ACF);
    this.remoteFragmentInstanceId =
        Validate.notNull(
            remoteFragmentInstanceId,
            DataNodeQueryMessages.EXCEPTION_REMOTEFRAGMENTINSTANCEID_CAN_NOT_BE_NULL_DOT_C2449A29);
    this.remotePlanNodeId =
        Validate.notNull(
            remotePlanNodeId,
            DataNodeQueryMessages.EXCEPTION_REMOTEPLANNODEID_CAN_NOT_BE_NULL_DOT_03956DE2);
    this.localPlanNodeId =
        Validate.notNull(
            localPlanNodeId,
            DataNodeQueryMessages.EXCEPTION_LOCALPLANNODEID_CAN_NOT_BE_NULL_DOT_44A34A33);
    this.localFragmentInstanceId =
        Validate.notNull(
            localFragmentInstanceId,
            DataNodeQueryMessages.EXCEPTION_LOCALFRAGMENTINSTANCEID_CAN_NOT_BE_NULL_DOT_37F5917D);
    this.fullFragmentInstanceId =
        FragmentInstanceId.createFragmentInstanceIdFromTFragmentInstanceId(localFragmentInstanceId);
    this.localMemoryManager =
        Validate.notNull(
            localMemoryManager,
            DataNodeQueryMessages.EXCEPTION_LOCALMEMORYMANAGER_CAN_NOT_BE_NULL_DOT_7A46C6CE);
    this.executorService =
        Validate.notNull(
            executorService,
            DataNodeQueryMessages.EXCEPTION_EXECUTORSERVICE_CAN_NOT_BE_NULL_DOT_BC459BD4);
    this.serde =
        Validate.notNull(serde, DataNodeQueryMessages.EXCEPTION_SERDE_CAN_NOT_BE_NULL_DOT_D46F66E7);
    this.sinkListener =
        Validate.notNull(
            sinkListener,
            DataNodeQueryMessages.EXCEPTION_SINKLISTENER_CAN_NOT_BE_NULL_DOT_32C9E7C0);
    this.isHighestPriority = isHighestPriority;
    this.queryDeadlineMs = queryDeadlineMs < 0 ? Long.MAX_VALUE : queryDeadlineMs;
    this.mppDataExchangeServiceClientManager = mppDataExchangeServiceClientManager;
    this.retryIntervalInMs = DEFAULT_RETRY_INTERVAL_IN_MS;
    this.threadName =
        createFullId(
            localFragmentInstanceId.queryId,
            localFragmentInstanceId.fragmentId,
            localFragmentInstanceId.instanceId);
    this.bufferRetainedSizeInBytes = 0;
    this.currentTsBlockSize = DEFAULT_MAX_TSBLOCK_SIZE_IN_BYTES;
    localMemoryManager
        .getQueryPool()
        .registerPlanNodeIdToQueryMemoryMap(
            localFragmentInstanceId.queryId,
            fullFragmentInstanceId,
            localPlanNodeId,
            MemorySide.OUTPUT);
  }

  @Override
  public synchronized ListenableFuture<?> isFull() {
    checkState();
    // blocked could be null if this channel is closed before it is opened by ShuffleSinkHandle
    // return immediateVoidFuture() to avoid NPE
    if (closed) {
      return immediateVoidFuture();
    }
    return nonCancellationPropagating(blocked);
  }

  private void submitSendNewDataBlockEventTask(int startSequenceId, List<Long> blockSizes) {
    executorService.submit(new SendNewDataBlockEventTask(startSequenceId, blockSizes));
  }

  @Override
  public synchronized void send(TsBlock tsBlock) {
    long startTime = System.nanoTime();
    try {
      Validate.notNull(tsBlock, DataNodeQueryMessages.EXCEPTION_TSBLOCKS_IS_NULL_02287FD8);
      if (closed) {
        // SinkChannel may have been closed by its downstream SourceHandle
        return;
      }
      checkState();
      if (!blocked.isDone()) {
        throw new IllegalStateException(DataNodeQueryMessages.SINK_HANDLE_IS_BLOCKED);
      }
      if (noMoreTsBlocks) {
        return;
      }
      long sizeInBytes = tsBlock.getSizeInBytes();
      int startSequenceId;
      startSequenceId = nextSequenceId;
      MemoryReservationResult reserveResult =
          localMemoryManager
              .getQueryPool()
              .reserveWithPriority(
                  localFragmentInstanceId.getQueryId(),
                  fullFragmentInstanceId,
                  localPlanNodeId,
                  sizeInBytes,
                  maxBytesCanReserve,
                  isHighestPriority);
      blocked = reserveResult.getFuture();
      bufferRetainedSizeInBytes += reserveResult.getReservedBytes();

      sequenceIdToTsBlock.put(nextSequenceId, new TsBlockInfo(tsBlock, null, currentTsBlockSize));
      nextSequenceId += 1;
      currentTsBlockSize = reserveResult.getReservedBytes();

      submitSendNewDataBlockEventTask(startSequenceId, ImmutableList.of(sizeInBytes));
    } finally {
      DATA_EXCHANGE_COST_METRIC_SET.recordDataExchangeCost(
          SINK_HANDLE_SEND_TSBLOCK_REMOTE, System.nanoTime() - startTime);
    }
  }

  @Override
  public synchronized void setNoMoreTsBlocks() {
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(DataNodeQueryMessages.START_SET_NO_MORE_TSBLOCKS);
    }
    if (aborted || closed) {
      return;
    }
    executorService.submit(new SendEndOfDataBlockEventTask());
  }

  @Override
  public synchronized boolean abort() {
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(DataNodeQueryMessages.START_ABORT_SINK_CHANNEL);
    }
    if (aborted || closed) {
      return false;
    }
    terminalCallbackClaimed = true;
    stopNotifications(true);
    sequenceIdToTsBlock.clear();
    if (blocked != null) {
      bufferRetainedSizeInBytes -= localMemoryManager.getQueryPool().tryCancel(blocked);
    }
    if (bufferRetainedSizeInBytes > 0) {
      localMemoryManager
          .getQueryPool()
          .free(
              localFragmentInstanceId.getQueryId(),
              fullFragmentInstanceId,
              localPlanNodeId,
              bufferRetainedSizeInBytes);
      bufferRetainedSizeInBytes = 0;
    }
    sinkListener.onAborted(this);
    aborted = true;
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(DataNodeQueryMessages.END_ABORT_SINK_CHANNEL);
    }
    return true;
  }

  @Override
  public boolean close() {
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(DataNodeQueryMessages.START_CLOSE_SINK_CHANNEL);
    }
    boolean shouldInvokeOnFinish = false;
    synchronized (this) {
      // Reject close() if claimFailure() has already won (failed == true), leaving cleanup and
      // aborted = true to the upcoming abort() call so ShuffleSinkHandle never treats a failed
      // channel as normally closed.
      if (closed || aborted || failed) {
        return false;
      }
      // If the channel already finished via endOfBlocksSent()/acknowledgeTsBlock(),
      // terminalCallbackClaimed is true: pass interruptRunning = false so any in-flight RPC can
      // return its socket cleanly to the client pool. Otherwise (early downstream close such as
      // LIMIT), claim the terminal callback and interrupt unneeded in-flight RPCs.
      boolean interruptRunning = !terminalCallbackClaimed;
      if (!terminalCallbackClaimed) {
        terminalCallbackClaimed = true;
        shouldInvokeOnFinish = true;
      }
      stopNotifications(interruptRunning);
      sequenceIdToTsBlock.clear();
      if (blocked != null) {
        bufferRetainedSizeInBytes -= localMemoryManager.getQueryPool().tryCancel(blocked);
      }
      if (bufferRetainedSizeInBytes > 0) {
        localMemoryManager
            .getQueryPool()
            .free(
                localFragmentInstanceId.getQueryId(),
                fullFragmentInstanceId,
                localPlanNodeId,
                bufferRetainedSizeInBytes);
        bufferRetainedSizeInBytes = 0;
      }
      // Set closed = true inside synchronized(this) after all MemoryPool buffers are freed so a
      // re-entrant close() is a no-op and any concurrent thread acquiring synchronized(this) only
      // observes closed == true after MemoryPool cleanup is complete.
      closed = true;
    }
    if (shouldInvokeOnFinish) {
      // Invoke outside synchronized(this) (matching endOfBlocksSent()/acknowledgeTsBlock()) because
      // onFinish may re-enter the owning ShuffleSinkHandle and close sibling channels.
      sinkListener.onFinish(this);
    }
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(DataNodeQueryMessages.END_CLOSE_SINK_CHANNEL);
    }
    return true;
  }

  private void invokeOnFinished() {
    if (claimFinish()) {
      sinkListener.onFinish(this);
    }
  }

  private synchronized boolean claimFinish() {
    if (terminalCallbackClaimed) {
      return false;
    }
    terminalCallbackClaimed = true;
    stopNotifications(false);
    return true;
  }

  private synchronized boolean claimFailure() {
    synchronized (runningNotifications) {
      if (terminalCallbackClaimed || notificationsStopped) {
        return false;
      }
      failed = true;
      terminalCallbackClaimed = true;
      stopNotifications(true);
      return true;
    }
  }

  private void endOfBlocksSent() {
    synchronized (this) {
      if (notificationsStopped || noMoreTsBlocks) {
        return;
      }
      noMoreTsBlocks = true;
      if (!sequenceIdToTsBlock.isEmpty()) {
        // The final ACK can still finish this channel. Publish the end before a failure can win.
        sinkListener.onEndOfBlocks(this);
        return;
      }
      if (!claimFinish()) {
        return;
      }
    }
    // onFinish may re-enter the owning shuffle handle and close other channels.
    sinkListener.onFinish(this);
    sinkListener.onEndOfBlocks(this);
  }

  @Override
  public boolean isClosed() {
    return closed;
  }

  @Override
  public boolean isClosedNormally() {
    return closed;
  }

  @Override
  public boolean isAborted() {
    return aborted;
  }

  @Override
  public synchronized boolean isFinished() {
    return noMoreTsBlocks && sequenceIdToTsBlock.isEmpty();
  }

  @Override
  public synchronized long getBufferRetainedSizeInBytes() {
    return bufferRetainedSizeInBytes;
  }

  @Override
  public long ramBytesUsed() {
    return INSTANCE_SIZE
        + RamUsageEstimator.sizeOf(threadName)
        + RamUsageEstimator.sizeOf(localPlanNodeId)
        + RamUsageEstimator.sizeOf(remotePlanNodeId)
        + RamUsageEstimator.sizeOf(fullFragmentInstanceId);
  }

  public ByteBuffer getSerializedTsBlock(int partition, int sequenceId) {
    throw new UnsupportedOperationException();
  }

  public synchronized ByteBuffer getSerializedTsBlock(int sequenceId) throws IOException {
    if (aborted || closed) {
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(
            DataNodeQueryMessages
                .SINKCHANNEL_STILL_RECEIVE_GETTING_TSBLOCK_REQUEST_AFTER_BEING_ABORTED_ARG_OR_CLOSED_ARG,
            aborted,
            closed);
      }
      throw new GetTsBlockFromClosedOrAbortedChannelException(
          DataNodeQueryMessages.SINKCHANNEL_IS_ABORTED_OR_CLOSED);
    }
    TsBlockInfo tsBlockInfo = sequenceIdToTsBlock.get(sequenceId);
    if (tsBlockInfo == null) {
      LOGGER.warn(
          DataNodeQueryMessages.THE_TSBLOCK_DOESNT_EXIST_SEQUENCE_ID_REMAINING,
          sequenceId,
          sequenceIdToTsBlock.entrySet());
      throw new IllegalStateException(
          DataNodeQueryMessages.THE_DATA_BLOCK_DOESN_T_EXIST_SEQUENCE_ID + sequenceId);
    }
    ByteBuffer serializedTsBlock = tsBlockInfo.serializedTsBlock;
    if (serializedTsBlock != null) {
      return serializedTsBlock.duplicate();
    }
    if (tsBlockInfo.tsBlock == null) {
      LOGGER.warn(
          DataNodeQueryMessages.THE_TSBLOCK_DOESNT_EXIST_SEQUENCE_ID_REMAINING,
          sequenceId,
          sequenceIdToTsBlock.entrySet());
      throw new IllegalStateException(
          DataNodeQueryMessages.THE_DATA_BLOCK_DOESN_T_EXIST_SEQUENCE_ID + sequenceId);
    }
    serializedTsBlock = serde.serialize(tsBlockInfo.tsBlock);
    tsBlockInfo.serializedTsBlock = serializedTsBlock;
    tsBlockInfo.tsBlock = null;
    return serializedTsBlock.duplicate();
  }

  public void acknowledgeTsBlock(int startSequenceId, int endSequenceId) {
    long freedBytes = 0L;
    synchronized (this) {
      if (aborted || closed) {
        return;
      }
      Iterator<Entry<Integer, TsBlockInfo>> iterator = sequenceIdToTsBlock.entrySet().iterator();
      while (iterator.hasNext()) {
        Entry<Integer, TsBlockInfo> entry = iterator.next();
        if (entry.getKey() < startSequenceId) {
          continue;
        }
        if (entry.getKey() >= endSequenceId) {
          break;
        }

        freedBytes += entry.getValue().tsBlockSize;
        bufferRetainedSizeInBytes -= entry.getValue().tsBlockSize;
        iterator.remove();
        if (LOGGER.isDebugEnabled()) {
          LOGGER.debug(DataNodeQueryMessages.ACK_TSBLOCK, entry.getKey());
        }
      }

      // there may exist duplicate ack message in network caused by caller retrying, if so duplicate
      // ack message's freedBytes may be zero
      if (freedBytes > 0) {
        localMemoryManager
            .getQueryPool()
            .free(
                localFragmentInstanceId.getQueryId(),
                fullFragmentInstanceId,
                localPlanNodeId,
                freedBytes);
      }
    }
    if (isFinished()) {
      invokeOnFinished();
    }
  }

  @Override
  public TFragmentInstanceId getLocalFragmentInstanceId() {
    return localFragmentInstanceId;
  }

  @Override
  public void setMaxBytesCanReserve(long maxBytesCanReserve) {
    this.maxBytesCanReserve = Math.min(this.maxBytesCanReserve, maxBytesCanReserve);
  }

  @Override
  public String toString() {
    return String.format(
        "Query[%s]-[%s-%s-SinkChannel]:",
        localFragmentInstanceId.queryId,
        localFragmentInstanceId.fragmentId,
        localFragmentInstanceId.instanceId);
  }

  @Override
  public void checkState() {
    if (aborted) {
      throw new IllegalStateException(DataNodeQueryMessages.SINKCHANNEL_IS_ABORTED);
    }
  }

  // region ============ ISinkChannel related ============

  @Override
  public synchronized void open() {
    if (aborted || closed) {
      return;
    }
    // SinkChannel is opened when ShuffleSinkHandle choose it as the next channel
    MemoryReservationResult reserveResult =
        localMemoryManager
            .getQueryPool()
            .reserveWithPriority(
                localFragmentInstanceId.getQueryId(),
                fullFragmentInstanceId,
                localPlanNodeId,
                DEFAULT_MAX_TSBLOCK_SIZE_IN_BYTES,
                maxBytesCanReserve,
                isHighestPriority); // actually we only know maxBytesCanReserve after
    // the handle is created, so we use DEFAULT here. It is ok to use DEFAULT here because
    // at first this SinkChannel has not reserved memory.
    this.blocked = reserveResult.getFuture();
    this.bufferRetainedSizeInBytes = reserveResult.getReservedBytes();
    this.currentTsBlockSize = reserveResult.getReservedBytes();
  }

  @Override
  public boolean isNoMoreTsBlocks() {
    return noMoreTsBlocks;
  }

  @Override
  public int getNumOfBufferedTsBlocks() {
    return sequenceIdToTsBlock.size();
  }

  // endregion

  /**
   * A {@link TApplicationException} means the downstream received the RPC but failed while handling
   * it. Retrying the same data-block notification cannot recover that failure. The sync client may
   * wrap it in multiple {@code TException}s, so inspect the complete cause chain.
   */
  private static boolean containsTApplicationException(Throwable throwable) {
    Throwable current = throwable;
    while (current != null) {
      if (current instanceof TApplicationException) {
        return true;
      }
      Throwable cause = current.getCause();
      if (cause == current) {
        return false;
      }
      current = cause;
    }
    return false;
  }

  // region ============ TestOnly ============
  @TestOnly
  public void setRetryIntervalInMs(long retryIntervalInMs) {
    this.retryIntervalInMs = retryIntervalInMs;
  }

  // endregion

  @FunctionalInterface
  private interface Notification {
    void send(SyncDataNodeMPPDataExchangeServiceClient client) throws TException;
  }

  private void checkNotificationActive(Exception previousFailure) throws InterruptedException {
    if (deadlineReached()) {
      throw queryTimeout(previousFailure);
    }
    if (notificationsStopped || Thread.currentThread().isInterrupted()) {
      InterruptedException interrupted = new InterruptedException();
      interrupted.initCause(previousFailure);
      throw interrupted;
    }
  }

  private static QueryTimeoutException queryTimeout(Exception cause) {
    if (cause instanceof QueryTimeoutException timeout) {
      return timeout;
    }
    QueryTimeoutException timeout = new QueryTimeoutException();
    timeout.initCause(cause);
    return timeout;
  }

  private boolean deadlineReached() {
    return deadlineExpired || System.currentTimeMillis() >= queryDeadlineMs;
  }

  private void registerNotification() throws InterruptedException {
    synchronized (runningNotifications) {
      checkNotificationActive(null);
      if (queryDeadlineMs != Long.MAX_VALUE && deadlineAlarm == null) {
        deadlineAlarm = new CompletableFuture<>();
        deadlineAlarm
            .orTimeout(
                MPPDataExchangeClientManager.remainingMillis(queryDeadlineMs),
                TimeUnit.MILLISECONDS)
            .whenComplete(
                (unused, failure) -> {
                  if (failure != null) {
                    deadlineExpired = true;
                    interruptNotifications();
                  }
                });
      }
      runningNotifications.put(Thread.currentThread(), false);
    }
  }

  private void interruptNotifications() {
    synchronized (runningNotifications) {
      for (Entry<Thread, Boolean> registration : runningNotifications.entrySet()) {
        Thread worker = registration.getKey();
        if (!worker.isInterrupted()) {
          registration.setValue(true);
          worker.interrupt();
        }
      }
    }
  }

  /**
   * Stop new attempts. On normal completion, in-flight RPCs can return their sockets to the pool.
   */
  public void stopNotifications(boolean interruptRunning) {
    synchronized (runningNotifications) {
      notificationsStopped = true;
      if (interruptRunning || runningNotifications.isEmpty()) {
        cancelDeadlineAlarm();
      }
      if (interruptRunning) {
        interruptNotifications();
      }
    }
  }

  private void cancelDeadlineAlarm() {
    if (deadlineAlarm != null) {
      deadlineAlarm.complete(null);
    }
  }

  private boolean sendNotification(Notification notification, int blockCount) {
    if (notificationsStopped) {
      return false;
    }
    try {
      registerNotification();
      try {
        sendWithRetry(notification, blockCount);
      } finally {
        synchronized (runningNotifications) {
          if (Boolean.TRUE.equals(runningNotifications.remove(Thread.currentThread()))) {
            // Only consume a wakeup we issued. An independently interrupted worker keeps its flag.
            Thread.interrupted();
          }
          if (notificationsStopped && runningNotifications.isEmpty()) {
            cancelDeadlineAlarm();
          }
        }
      }
      checkNotificationActive(null);
      return true;
    } catch (Exception e) {
      if (claimFailure()) {
        sinkListener.onFailure(this, deadlineReached() ? queryTimeout(e) : e);
      }
      return false;
    }
  }

  private void sendWithRetry(Notification notification, int blockCount)
      throws ClientManagerException, InterruptedException, TException {
    Exception previousFailure = null;
    for (int attempt = 1; ; attempt++) {
      checkNotificationActive(previousFailure);
      long startTime = System.nanoTime();
      try (SyncDataNodeMPPDataExchangeServiceClient client =
          mppDataExchangeServiceClientManager.borrowClient(remoteEndpoint, queryDeadlineMs)) {
        checkNotificationActive(previousFailure);
        notification.send(client);
        checkNotificationActive(null);
        return;
      } catch (ClientManagerException | TException | RuntimeException failure) {
        checkNotificationActive(failure);
        LOGGER.warn(
            blockCount == 0
                ? DataNodeQueryMessages.FAILED_TO_SEND_END_OF_DATA_BLOCK_EVENT
                : DataNodeQueryMessages.FAILED_TO_SEND_NEW_DATA_BLOCK_EVENT_ATTEMPT,
            attempt,
            failure);
        if (attempt == MAX_ATTEMPT_TIMES
            || (blockCount > 0 && containsTApplicationException(failure))) {
          throw failure;
        }
        previousFailure = failure;
        waitBeforeRetry(failure);
      } finally {
        if (blockCount > 0) {
          DATA_EXCHANGE_COST_METRIC_SET.recordDataExchangeCost(
              SEND_NEW_DATA_BLOCK_EVENT_TASK_CALLER, System.nanoTime() - startTime);
          DATA_EXCHANGE_COUNT_METRIC_SET.recordDataBlockNum(
              SEND_NEW_DATA_BLOCK_NUM_CALLER, blockCount);
        }
      }
    }
  }

  private void waitBeforeRetry(Exception failure) throws InterruptedException {
    long remaining = Math.max(0, queryDeadlineMs - System.currentTimeMillis());
    try {
      Thread.sleep(Math.min(retryIntervalInMs, remaining));
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      interrupted.initCause(failure);
      throw interrupted;
    }
  }

  // region ============ inner class ============
  /**
   * Send a {@link org.apache.iotdb.mpp.rpc.thrift.TNewDataBlockEvent} to downstream fragment
   * instance.
   */
  class SendNewDataBlockEventTask implements Runnable {

    private final int startSequenceId;
    private final List<Long> blockSizes;

    SendNewDataBlockEventTask(int startSequenceId, List<Long> blockSizes) {
      Validate.isTrue(
          startSequenceId >= 0,
          DataNodeQueryMessages
                  .EXCEPTION_START_SEQUENCE_ID_SHOULD_BE_GREATER_THAN_OR_EQUAL_TO_ZERO_COMMA_BUT_WAS_COLON_4D2D708E
              + startSequenceId
              + DataNodeQueryMessages.EXCEPTION_DOT_9D9B854A);
      this.startSequenceId = startSequenceId;
      this.blockSizes = Validate.notNull(blockSizes);
    }

    @Override
    public void run() {
      try (SetThreadName sinkChannelName = new SetThreadName(threadName)) {
        if (LOGGER.isDebugEnabled()) {
          LOGGER.debug(
              DataNodeQueryMessages.NOTIFYNEWTSBLOCK_ARG_ARG_TO_ARG_ARG,
              startSequenceId,
              startSequenceId + blockSizes.size(),
              remoteFragmentInstanceId,
              remotePlanNodeId);
        }
        TNewDataBlockEvent newDataBlockEvent =
            new TNewDataBlockEvent(
                remoteFragmentInstanceId,
                remotePlanNodeId,
                localFragmentInstanceId,
                startSequenceId,
                blockSizes);
        sendNotification(
            client -> client.onNewDataBlockEvent(newDataBlockEvent), blockSizes.size());
      }
    }
  }

  /**
   * Send a {@link org.apache.iotdb.mpp.rpc.thrift.TEndOfDataBlockEvent} to downstream fragment
   * instance.
   */
  class SendEndOfDataBlockEventTask implements Runnable {

    @Override
    public void run() {
      try (SetThreadName sinkChannelName = new SetThreadName(threadName)) {
        if (LOGGER.isDebugEnabled()) {
          LOGGER.debug(DataNodeQueryMessages.NOTIFY_NO_MORE_TSBLOCK);
        }
        TEndOfDataBlockEvent endOfDataBlockEvent =
            new TEndOfDataBlockEvent(
                remoteFragmentInstanceId,
                remotePlanNodeId,
                localFragmentInstanceId,
                nextSequenceId - 1);
        if (!sendNotification(client -> client.onEndOfDataBlockEvent(endOfDataBlockEvent), 0)) {
          return;
        }
        endOfBlocksSent();
      }
    }
  }
  // endregion

}
