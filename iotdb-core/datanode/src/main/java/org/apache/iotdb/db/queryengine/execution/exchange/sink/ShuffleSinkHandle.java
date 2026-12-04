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

import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.execution.exchange.MPPDataExchangeManager;
import org.apache.iotdb.db.queryengine.metric.DataExchangeCostMetricSet;
import org.apache.iotdb.mpp.rpc.thrift.TFragmentInstanceId;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.tsfile.external.commons.lang3.Validate;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import static org.apache.iotdb.db.queryengine.metric.DataExchangeCostMetricSet.SINK_HANDLE_SEND_TSBLOCK_REMOTE;

public class ShuffleSinkHandle implements ISinkHandle {

  private static final Logger LOGGER = LoggerFactory.getLogger(ShuffleSinkHandle.class);

  /** Each ISinkChannel in the list matches one downstream ISourceHandle. */
  private final List<ISinkChannel> downStreamChannelList;

  private final boolean[] hasSetNoMoreTsBlocks;

  private final boolean[] channelOpened;

  private final DownStreamChannelIndex downStreamChannelIndex;

  private final int channelNum;

  private final ShuffleStrategy shuffleStrategy;

  private final TFragmentInstanceId localFragmentInstanceId;

  private final MPPDataExchangeManager.SinkListener sinkListener;

  private volatile boolean aborted = false;

  private volatile boolean closed = false;

  // close() and abort() invoke channel callbacks, so they cannot be protected by this handle's
  // lock. An abort caller that loses the claim waits for the owner to finish; otherwise it may
  // release fragment memory while the owner is still releasing channel buffers.
  private final AtomicReference<TerminationClaim> terminationClaim = new AtomicReference<>();

  private static final DataExchangeCostMetricSet DATA_EXCHANGE_COST_METRIC_SET =
      DataExchangeCostMetricSet.getInstance();
  private final Lock lock = new ReentrantLock();

  /** max bytes this ShuffleSinkHandle can reserve. */
  private long maxBytesCanReserve =
      IoTDBDescriptor.getInstance().getMemoryConfig().getMaxBytesPerFragmentInstance();

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(ShuffleSinkHandle.class)
          + RamUsageEstimator.shallowSizeOfInstance(TFragmentInstanceId.class)
          + RamUsageEstimator.shallowSizeOfInstance(DownStreamChannelIndex.class);

  private static final class TerminationClaim {
    private final Thread owner = Thread.currentThread();
    private final CompletableFuture<Void> completion = new CompletableFuture<>();
  }

  public ShuffleSinkHandle(
      TFragmentInstanceId localFragmentInstanceId,
      List<ISinkChannel> downStreamChannelList,
      DownStreamChannelIndex downStreamChannelIndex,
      ShuffleStrategyEnum shuffleStrategyEnum,
      MPPDataExchangeManager.SinkListener sinkListener) {
    this.localFragmentInstanceId =
        Validate.notNull(
            localFragmentInstanceId,
            DataNodeQueryMessages.EXCEPTION_LOCALFRAGMENTINSTANCEID_CAN_NOT_BE_NULL_DOT_37F5917D);
    this.downStreamChannelList =
        Validate.notNull(
            downStreamChannelList,
            DataNodeQueryMessages.EXCEPTION_DOWNSTREAMCHANNELLIST_CAN_NOT_BE_NULL_DOT_417AD5A3);
    this.downStreamChannelIndex =
        Validate.notNull(
            downStreamChannelIndex,
            DataNodeQueryMessages.EXCEPTION_DOWNSTREAMCHANNELINDEX_CAN_NOT_BE_NULL_DOT_A1D5A266);
    this.sinkListener =
        Validate.notNull(
            sinkListener,
            DataNodeQueryMessages.EXCEPTION_SINKLISTENER_CAN_NOT_BE_NULL_DOT_32C9E7C0);
    this.channelNum = downStreamChannelList.size();
    this.shuffleStrategy = getShuffleStrategy(shuffleStrategyEnum);
    this.hasSetNoMoreTsBlocks = new boolean[channelNum];
    this.channelOpened = new boolean[channelNum];
  }

  @Override
  public TFragmentInstanceId getLocalFragmentInstanceId() {
    return localFragmentInstanceId;
  }

  public ISinkChannel getChannel(int index) {
    return downStreamChannelList.get(index);
  }

  @Override
  public synchronized ListenableFuture<?> isFull() {
    int currentIndex = downStreamChannelIndex.getCurrentIndex();
    // try open channel
    tryOpenChannel(currentIndex);
    // It is safe to use currentChannel.isFull() to judge whether we can send a TsBlock only when
    // downStreamChannelIndex will not be changed between we call isFull() and send() of
    // ShuffleSinkHandle
    return downStreamChannelList.get(currentIndex).isFull();
  }

  @Override
  public synchronized void send(TsBlock tsBlock) {
    long startTime = System.nanoTime();
    try {
      checkState();
      if (closed) {
        return;
      }
      ISinkChannel currentChannel =
          downStreamChannelList.get(downStreamChannelIndex.getCurrentIndex());
      currentChannel.send(tsBlock);
    } finally {
      switchChannelIfNecessary();
      DATA_EXCHANGE_COST_METRIC_SET.recordDataExchangeCost(
          SINK_HANDLE_SEND_TSBLOCK_REMOTE, System.nanoTime() - startTime);
    }
  }

  @Override
  public void setNoMoreTsBlocks() {
    if (closed || aborted || terminationClaim.get() != null) {
      return;
    }
    try {
      lock.lock();
      if (closed || aborted || terminationClaim.get() != null) {
        return;
      }
      for (int i = 0; i < downStreamChannelList.size(); i++) {
        if (!hasSetNoMoreTsBlocks[i]) {
          downStreamChannelList.get(i).setNoMoreTsBlocks();
          hasSetNoMoreTsBlocks[i] = true;
        }
      }
      sinkListener.onEndOfBlocks(this);
    } finally {
      lock.unlock();
    }
  }

  @Override
  public void setNoMoreTsBlocksOfOneChannel(int channelIndex) {
    if (closed || aborted || terminationClaim.get() != null) {
      // if this ShuffleSinkHandle has been closed, Driver.close() will attempt to setNoMoreTsBlocks
      // for all the channels
      return;
    }
    try {
      lock.lock();
      if (closed || aborted || terminationClaim.get() != null) {
        return;
      }
      if (!hasSetNoMoreTsBlocks[channelIndex]) {
        downStreamChannelList.get(channelIndex).setNoMoreTsBlocks();
        hasSetNoMoreTsBlocks[channelIndex] = true;
      }
    } finally {
      lock.unlock();
    }
  }

  @Override
  public boolean isClosed() {
    return closed;
  }

  // aborted is volatile (matching isClosed()), so reading it without synchronized avoids
  // unnecessary monitor contention or lock-order inversion with send()/isFull().
  @Override
  public boolean isAborted() {
    return aborted;
  }

  @Override
  public synchronized boolean isFinished() {
    for (ISink channel : downStreamChannelList) {
      if (!channel.isFinished()) {
        return false;
      }
    }
    return true;
  }

  @Override
  public boolean abort() {
    TerminationClaim claim = claimTermination(true);
    if (claim == null) {
      return false;
    }
    try {
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(DataNodeQueryMessages.START_ABORT_SHUFFLE_SINK_HANDLE);
      }
      boolean meetError = false;
      Exception firstException = null;
      boolean allChannelsTerminated = true;
      for (ISinkChannel channel : downStreamChannelList) {
        try {
          // Always invoke channel.abort() on every channel (using non-short-circuiting &=) so that
          // acquiring each channel's monitor acts as a barrier if another thread is still inside
          // channel.close()/abort() freeing MemoryPool buffers before the fragment is deregistered.
          // Aggregate across all channels rather than overwriting with the last channel's result:
          // in multi-channel handles (or if abort() wins terminationClaim right after a channel
          // closed), an already-closed channel returns false from abort() but isClosedNormally() is
          // true, which must not mask other aborted channels or leave this handle non-terminal.
          boolean channelTerminated =
              channel.abort() || channel.isAborted() || channel.isClosedNormally();
          allChannelsTerminated &= channelTerminated;
        } catch (Exception e) {
          allChannelsTerminated = false;
          if (!meetError) {
            firstException = e;
            meetError = true;
          }
        }
      }
      if (meetError) {
        LOGGER.warn(DataNodeQueryMessages.ERROR_OCCURRED_WHEN_TRY_TO_ABORT_CHANNEL, firstException);
      }
      if (allChannelsTerminated) {
        sinkListener.onAborted(this);
        aborted = true;
        if (LOGGER.isDebugEnabled()) {
          LOGGER.debug(DataNodeQueryMessages.END_ABORT_SHUFFLE_SINK_HANDLE);
        }
        return true;
      } else {
        return false;
      }
    } finally {
      releaseTerminationClaim(claim);
    }
  }

  // Add synchronized on this method may lead to Dead Lock
  // It is possible that when LocalSinkChannel revokes this close method and try to get Lock
  // ShuffleSinkHandle while synchronized methods of ShuffleSinkHandle
  // Lock ShuffleSinkHandle and wait to lock LocalSinkChannel
  @Override
  public boolean close() {
    TerminationClaim claim = claimTermination(false);
    if (claim == null) {
      return false;
    }
    try {
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(DataNodeQueryMessages.START_CLOSE_SHUFFLE_SINK_HANDLE);
      }
      boolean meetError = false;
      Exception firstException = null;
      boolean allChannelsClosed = true;
      for (ISinkChannel channel : downStreamChannelList) {
        try {
          // 1. Always call channel.close() first (with non-short-circuiting &=) so acquiring each
          //    channel's monitor waits for any concurrent close()/abort() on another thread to
          //    finish freeing MemoryPool buffers before this handle transitions to FINISHED.
          // 2. When downstream closes early or races after the final TsBlock (LocalSourceHandle
          //    .close() -> LocalSinkChannel.close() -> onFinish -> ShuffleSinkHandle.close()),
          //    re-entering channel.close() on the same thread returns false because the channel is
          //    already closed; likewise, in multi-channel handles some channels may have closed
          //    earlier. Checking channel.isClosedNormally() accepts channels that completed normal
          //    close() while still rejecting aborted or failed channels, ensuring
          // context.finished()
          //    fires immediately instead of delaying operator memory release for 1000 ms.
          boolean channelClosed = channel.close() || channel.isClosedNormally();
          allChannelsClosed &= channelClosed;
        } catch (Exception e) {
          allChannelsClosed = false;
          if (!meetError) {
            firstException = e;
            meetError = true;
          }
        }
      }
      if (meetError) {
        LOGGER.warn(DataNodeQueryMessages.ERROR_OCCURRED_WHEN_TRY_TO_CLOSE_CHANNEL, firstException);
      }
      if (allChannelsClosed) {
        sinkListener.onFinish(this);
        closed = true;
        if (LOGGER.isDebugEnabled()) {
          LOGGER.debug(DataNodeQueryMessages.END_CLOSE_SHUFFLE_SINK_HANDLE);
        }
        return true;
      } else {
        return false;
      }
    } finally {
      releaseTerminationClaim(claim);
    }
  }

  @Override
  public void setMaxBytesCanReserve(long maxBytesCanReserve) {
    this.maxBytesCanReserve = maxBytesCanReserve;
    downStreamChannelList.forEach(
        sinkHandle -> sinkHandle.setMaxBytesCanReserve(maxBytesCanReserve));
  }

  @Override
  public long ramBytesUsed() {
    return INSTANCE_SIZE
        + downStreamChannelList.stream().map(ISink::ramBytesUsed).reduce(Long::sum).orElse(0L)
        + RamUsageEstimator.sizeOf(channelOpened)
        + RamUsageEstimator.sizeOf(hasSetNoMoreTsBlocks);
  }

  private void checkState() {
    if (aborted) {
      for (ISinkChannel channel : downStreamChannelList) {
        channel.checkState();
      }
      throw new IllegalStateException(DataNodeQueryMessages.SHUFFLESINKHANDLE_IS_ABORTED);
    }
  }

  private TerminationClaim claimTermination(boolean waitForCurrentClaim) {
    TerminationClaim claim = new TerminationClaim();
    while (!aborted && !closed) {
      onBeforeAcquireTerminationClaim();
      TerminationClaim currentClaim = terminationClaim.get();
      if (currentClaim == null) {
        if (terminationClaim.compareAndSet(null, claim)) {
          // Re-validate terminal flags after winning the CAS: this thread may have passed the
          // while (!aborted && !closed) check, paused while another thread completed close() or
          // abort() and cleared terminationClaim, and then acquired a redundant claim.
          if (aborted || closed) {
            releaseTerminationClaim(claim);
            return null;
          }
          return claim;
        }
      } else {
        // A channel callback can re-enter close() while holding the channel lock. Therefore close()
        // must not wait for another termination operation. Abort callers are not invoked under a
        // channel lock and need the completion barrier before fragment memory is deregistered.
        if (!waitForCurrentClaim || currentClaim.owner == Thread.currentThread()) {
          return null;
        }
        currentClaim.completion.join();
      }
    }
    return null;
  }

  private void releaseTerminationClaim(TerminationClaim claim) {
    terminationClaim.compareAndSet(claim, null);
    claim.completion.complete(null);
  }

  @TestOnly
  protected void onBeforeAcquireTerminationClaim() {
    // Hook for deterministic concurrency testing of the TOCTOU window after checking !aborted &&
    // !closed.
  }

  private void switchChannelIfNecessary() {
    shuffleStrategy.shuffle();
  }

  public void tryOpenChannel(int channelIndex) {
    if (!channelOpened[channelIndex]) {
      downStreamChannelList.get(channelIndex).open();
      channelOpened[channelIndex] = true;
    }
  }

  @Override
  public boolean isChannelClosed(int index) {
    return downStreamChannelList.get(index).isClosed();
  }

  // region ============ Shuffle Related ============
  public enum ShuffleStrategyEnum {
    PLAIN,
    SIMPLE_ROUND_ROBIN,
  }

  @FunctionalInterface
  interface ShuffleStrategy {
    /**
     * SinkHandle may have multiple channels. we need to choose the next channel each time we send a
     * TsBlock.
     */
    void shuffle();
  }

  class PlainShuffleStrategy implements ShuffleStrategy {

    @Override
    public void shuffle() {
      // do nothing
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(
            DataNodeQueryMessages
                .PLAINSHUFFLESTRATEGY_NEEDS_TO_DO_NOTHING_CURRENT_CHANNEL_INDEX_IS_ARG,
            downStreamChannelIndex.getCurrentIndex());
      }
    }
  }

  class SimpleRoundRobinStrategy implements ShuffleStrategy {

    private final long channelMemoryThreshold = maxBytesCanReserve / channelNum * 3;

    @Override
    public void shuffle() {
      int currentIndex = downStreamChannelIndex.getCurrentIndex();
      for (int i = 1; i < channelNum; i++) {
        int nextIndex = (currentIndex + i) % channelNum;
        if (satisfy(nextIndex)) {
          downStreamChannelIndex.setCurrentIndex(nextIndex);
          return;
        }
      }
    }

    private boolean satisfy(int channelIndex) {
      // downStreamChannel is always an ISinkChannel
      ISinkChannel channel = downStreamChannelList.get(channelIndex);
      if (channel.isNoMoreTsBlocks() || channel.isClosed()) {
        return false;
      }
      return channel.getBufferRetainedSizeInBytes() <= channelMemoryThreshold
          && channel.getNumOfBufferedTsBlocks() < 3;
    }
  }

  private ShuffleStrategy getShuffleStrategy(ShuffleStrategyEnum strategyEnum) {
    switch (strategyEnum) {
      case PLAIN:
        return new PlainShuffleStrategy();
      case SIMPLE_ROUND_ROBIN:
        return new SimpleRoundRobinStrategy();
      default:
        throw new UnsupportedOperationException(
            DataNodeQueryMessages.UNSUPPORTED_TYPE_OF_SHUFFLE_STRATEGY);
    }
  }

  // endregion
  @Override
  public long getBufferRetainedSizeInBytes() {
    return downStreamChannelList.stream()
        .map(ISink::getBufferRetainedSizeInBytes)
        .reduce(Long::sum)
        .orElse(0L);
  }
}
