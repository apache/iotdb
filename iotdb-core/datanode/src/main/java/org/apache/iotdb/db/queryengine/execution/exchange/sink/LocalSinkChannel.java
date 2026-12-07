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

import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.execution.exchange.MPPDataExchangeManager.SinkListener;
import org.apache.iotdb.db.queryengine.execution.exchange.SharedTsBlockQueue;
import org.apache.iotdb.db.queryengine.metric.DataExchangeCostMetricSet;
import org.apache.iotdb.mpp.rpc.thrift.TFragmentInstanceId;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.tsfile.external.commons.lang3.Validate;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;
import java.util.concurrent.ExecutionException;

import static org.apache.iotdb.db.queryengine.metric.DataExchangeCostMetricSet.SINK_HANDLE_SEND_TSBLOCK_LOCAL;
import static org.apache.ratis.thirdparty.com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static org.apache.ratis.thirdparty.com.google.common.util.concurrent.Futures.nonCancellationPropagating;

public class LocalSinkChannel implements ISinkChannel {

  private static final Logger LOGGER = LoggerFactory.getLogger(LocalSinkChannel.class);

  private TFragmentInstanceId localFragmentInstanceId;
  private final SinkListener sinkListener;

  private final SharedTsBlockQueue queue;

  @SuppressWarnings("squid:S3077")
  private volatile ListenableFuture<Void> blocked;

  private volatile boolean aborted = false;
  // True only after close() has completed queue.close() (including MemoryPool cleanup).
  private volatile boolean closed = false;
  // Re-entry guard while close() -> queue.close() -> sinkChannel.close() is on the call stack,
  // kept separate from closed so a failed MemoryPool.free() can be retried before reporting
  // isClosedNormally() == true.
  private boolean closing = false;

  private boolean invokedOnFinished = false;
  private boolean invokedOnAborted = false;
  private Optional<Throwable> abortCause = Optional.empty();

  private static final DataExchangeCostMetricSet DATA_EXCHANGE_COST_METRIC_SET =
      DataExchangeCostMetricSet.getInstance();

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(LocalSinkChannel.class)
          + +RamUsageEstimator.shallowSizeOfInstance(TFragmentInstanceId.class)
          + RamUsageEstimator.shallowSizeOfInstance(SharedTsBlockQueue.class);

  public LocalSinkChannel(SharedTsBlockQueue queue, SinkListener sinkListener) {
    this.sinkListener =
        Validate.notNull(
            sinkListener,
            DataNodeQueryMessages.EXCEPTION_SINKLISTENER_CAN_NOT_BE_NULL_DOT_32C9E7C0);
    this.queue =
        Validate.notNull(queue, DataNodeQueryMessages.EXCEPTION_QUEUE_CAN_NOT_BE_NULL_DOT_9BB286B1);
    this.blocked = this.queue.getCanAddTsBlock();
    attachToQueue();
  }

  public LocalSinkChannel(
      TFragmentInstanceId localFragmentInstanceId,
      SharedTsBlockQueue queue,
      SinkListener sinkListener) {
    this.localFragmentInstanceId =
        Validate.notNull(
            localFragmentInstanceId,
            DataNodeQueryMessages.EXCEPTION_LOCALFRAGMENTINSTANCEID_CAN_NOT_BE_NULL_DOT_37F5917D);
    this.sinkListener =
        Validate.notNull(
            sinkListener,
            DataNodeQueryMessages.EXCEPTION_SINKLISTENER_CAN_NOT_BE_NULL_DOT_32C9E7C0);
    this.queue =
        Validate.notNull(queue, DataNodeQueryMessages.EXCEPTION_QUEUE_CAN_NOT_BE_NULL_DOT_9BB286B1);
    // SinkChannel can send data after SourceHandle asks it to
    this.blocked = this.queue.getCanAddTsBlock();
    attachToQueue();
  }

  // Coordinate attachment with SharedTsBlockQueue.close() under synchronized(queue) after all
  // fields of this channel are initialized: either queue.close() runs afterwards and sees the fully
  // initialized sinkChannel, or queue.close() already completed while sinkChannel was null and this
  // thread delivers close() (and onFinish) once. Aborted or failed-cleanup queues do not satisfy
  // queue.isClosedNormally(), preserving abort and retry semantics.
  private void attachToQueue() {
    synchronized (queue) {
      queue.setSinkChannel(this);
      if (queue.isClosedNormally()) {
        close();
      }
    }
  }

  @Override
  public TFragmentInstanceId getLocalFragmentInstanceId() {
    return localFragmentInstanceId;
  }

  @Override
  public long getBufferRetainedSizeInBytes() {
    synchronized (queue) {
      return queue.getBufferRetainedSizeInBytes();
    }
  }

  @Override
  public synchronized ListenableFuture<?> isFull() {
    checkState();
    if (closed) {
      return immediateVoidFuture();
    }
    return nonCancellationPropagating(blocked);
  }

  @Override
  public boolean isAborted() {
    return aborted;
  }

  @Override
  public boolean isFinished() {
    synchronized (queue) {
      return !queue.isAborted() && queue.hasNoMoreTsBlocks() && queue.isEmpty();
    }
  }

  public void checkAndInvokeOnFinished() {
    synchronized (queue) {
      boolean shouldInvokeOnFinish = false;
      synchronized (this) {
        // Claim invokedOnFinished before calling onFinish so a re-entrant close() triggered by
        // sinkListener.onFinish(this) -> ShuffleSinkHandle.close() cannot fire onFinish twice.
        if (!aborted && isFinished() && !invokedOnFinished) {
          invokedOnFinished = true;
          shouldInvokeOnFinish = true;
        }
      }
      // Keep synchronized(queue) held across onFinish so a consumer calling
      // LocalSourceHandle.isFinished()/close() cannot observe completion and return to the client
      // before ShuffleSinkHandle.close() releases the fragment's operator memory reservation.
      if (shouldInvokeOnFinish) {
        sinkListener.onFinish(this);
      }
    }
  }

  @Override
  public void send(TsBlock tsBlock) {
    long startTime = System.nanoTime();
    try {
      Validate.notNull(tsBlock, DataNodeQueryMessages.EXCEPTION_TSBLOCKS_IS_NULL_02287FD8);
      synchronized (this) {
        checkState();
        if (closed) {
          return;
        }
        if (!blocked.isDone()) {
          throw new IllegalStateException(DataNodeQueryMessages.SINK_HANDLE_IS_BLOCKED);
        }
      }

      synchronized (queue) {
        if (queue.hasNoMoreTsBlocks()) {
          return;
        }
        if (LOGGER.isDebugEnabled()) {
          LOGGER.debug(DataNodeQueryMessages.START_SEND_TSBLOCK_ON_LOCAL);
        }
        synchronized (this) {
          blocked = queue.add(tsBlock);
        }
      }
    } finally {
      DATA_EXCHANGE_COST_METRIC_SET.recordDataExchangeCost(
          SINK_HANDLE_SEND_TSBLOCK_LOCAL, System.nanoTime() - startTime);
    }
  }

  @Override
  public void setNoMoreTsBlocks() {
    synchronized (queue) {
      boolean shouldInvokeOnFinish = false;
      synchronized (this) {
        if (LOGGER.isDebugEnabled()) {
          LOGGER.debug(DataNodeQueryMessages.START_SET_NO_MORE_TSBLOCKS_ON_LOCAL);
        }
        if (aborted || closed) {
          return;
        }
        queue.setNoMoreTsBlocks(true);
        sinkListener.onEndOfBlocks(this);
        // Check the full isFinished() predicate (!queue.isAborted() && queue.hasNoMoreTsBlocks() &&
        // queue.isEmpty()): if LocalSourceHandle.abort() already closed the queue,
        // queue.setNoMoreTsBlocks(true) returns early without setting noMoreTsBlocks, so an empty
        // aborted queue must not claim normal finish.
        if (isFinished() && !invokedOnFinished) {
          invokedOnFinished = true;
          shouldInvokeOnFinish = true;
        }
      }
      // Keep synchronized(queue) held across onFinish so an awakened consumer cannot return from
      // LocalSourceHandle.isFinished()/close() before ShuffleSinkHandle.close() releases the
      // fragment's operator memory reservation.
      if (shouldInvokeOnFinish) {
        sinkListener.onFinish(this);
      }
    }
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(DataNodeQueryMessages.END_SET_NO_MORE_TSBLOCKS_ON_LOCAL);
    }
  }

  @Override
  public boolean abort() {
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(DataNodeQueryMessages.START_ABORT_LOCAL_SINK_CHANNEL);
    }
    synchronized (queue) {
      synchronized (this) {
        if (aborted || closed) {
          return false;
        }
        if (!invokedOnAborted) {
          abortCause = sinkListener.onAborted(this);
          invokedOnAborted = true;
        }
        if (abortCause.isPresent()) {
          queue.abort(abortCause.get());
        } else {
          queue.abort();
        }
        aborted = true;
      }
    }
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(DataNodeQueryMessages.END_ABORT_LOCAL_SINK_CHANNEL);
    }
    return true;
  }

  @Override
  public boolean close() {
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(DataNodeQueryMessages.START_CLOSE_LOCAL_SINK_CHANNEL);
    }
    synchronized (queue) {
      boolean shouldInvokeOnFinish = false;
      synchronized (this) {
        if (aborted || closed || closing || queue.isAborted()) {
          return false;
        }
        // Keep the mutual-recursion guard (closing) separate from completed cleanup (closed):
        // 1. queue.close() re-enters sinkChannel.close() on the same thread; closing == true makes
        //    that inner call a safe no-op.
        // 2. closed (read by isClosedNormally()) is only set after queue.close() has released all
        //    MemoryPool reservations without throwing, so a failed free() can be retried on a
        //    subsequent close() before ShuffleSinkHandle reports FINISHED.
        closing = true;
        try {
          queue.close();
          closed = true;
          if (!invokedOnFinished) {
            invokedOnFinished = true;
            shouldInvokeOnFinish = true;
          }
        } finally {
          closing = false;
        }
      }
      if (shouldInvokeOnFinish) {
        sinkListener.onFinish(this);
      }
    }
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(DataNodeQueryMessages.END_CLOSE_LOCAL_SINK_CHANNEL);
    }
    return true;
  }

  public SharedTsBlockQueue getSharedTsBlockQueue() {
    return queue;
  }

  @Override
  public void checkState() {
    if (aborted) {
      Optional<Throwable> abortedCause = queue.getAbortedCause();
      if (abortedCause.isPresent()) {
        throw new IllegalStateException(abortedCause.get());
      }
      if (queue.isBlocked().isDone()) {
        // try throw underlying exception
        try {
          queue.isBlocked().get();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        } catch (ExecutionException e) {
          throw new IllegalStateException(e.getCause() == null ? e : e.getCause());
        }
      }
      throw new IllegalStateException(DataNodeQueryMessages.LOCALSINKCHANNEL_IS_ABORTED);
    }
  }

  @Override
  public void setMaxBytesCanReserve(long maxBytesCanReserve) {
    if (maxBytesCanReserve < queue.getMaxBytesCanReserve()) {
      queue.setMaxBytesCanReserve(maxBytesCanReserve);
    }
  }

  @Override
  public long ramBytesUsed() {
    return INSTANCE_SIZE;
  }

  // region ============ ISinkChannel related ============

  @Override
  public void open() {
    // do nothing
  }

  @Override
  public boolean isNoMoreTsBlocks() {
    synchronized (queue) {
      return queue.hasNoMoreTsBlocks();
    }
  }

  @Override
  public int getNumOfBufferedTsBlocks() {
    synchronized (queue) {
      return queue.getNumOfBufferedTsBlocks();
    }
  }

  @Override
  public boolean isClosed() {
    synchronized (queue) {
      return queue.isClosed();
    }
  }

  // Return this.closed rather than queue.isClosed(): queue.isClosed() is also true after
  // queue.abort() (kept in isClosed() so pipeline Drivers stop), whereas this.closed is only true
  // when LocalSinkChannel.close() completed normal cleanup.
  @Override
  public boolean isClosedNormally() {
    return closed;
  }

  // end region
}
