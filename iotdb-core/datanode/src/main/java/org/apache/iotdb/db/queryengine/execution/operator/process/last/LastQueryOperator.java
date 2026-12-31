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

package org.apache.iotdb.db.queryengine.execution.operator.process.last;

import org.apache.iotdb.calc.execution.operator.Operator;
import org.apache.iotdb.calc.execution.operator.process.ProcessOperator;
import org.apache.iotdb.commons.queryengine.execution.MemoryEstimationHelper;
import org.apache.iotdb.db.queryengine.execution.operator.OperatorContext;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.Futures;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.utils.RamUsageEstimator;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.apache.ratis.thirdparty.com.google.common.util.concurrent.Futures.successfulAsList;

// collect all last query result in the same data region and there is no order guarantee
public class LastQueryOperator implements ProcessOperator {

  private static final int MAX_DETECT_COUNT =
      TSFileDescriptor.getInstance().getConfig().getMaxTsBlockLineNumber();

  private static final int DEFAULT_MAX_TSBLOCK_SIZE_IN_BYTES =
      TSFileDescriptor.getInstance().getConfig().getMaxTsBlockSizeInBytes();

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(LastQueryOperator.class);

  private final OperatorContext operatorContext;

  private final List<Operator> children;

  private final int inputOperatorsCount;

  private int currentIndex;

  private TsBlockBuilder tsBlockBuilder;

  private final long cachedTsBlockRetainedSize;

  // TsBlock whose rows have not been fully copied into tsBlockBuilder, it is the TsBlock of values
  // hitting the last cache at first, and then the last TsBlock got from children. Rows are copied
  // into tsBlockBuilder in slices bounded by max_tsblock_size_in_bytes, so that the output TsBlock
  // won't exceed it even if there are lots of series hitting the last cache in one DataRegion.
  private TsBlock pendingTsBlock;

  // read index for pendingTsBlock
  private int pendingTsBlockRowIndex;

  public LastQueryOperator(
      OperatorContext operatorContext, List<Operator> children, TsBlock cachedTsBlock) {
    this.operatorContext = operatorContext;
    this.children = children;
    this.inputOperatorsCount = children.size();
    this.currentIndex = 0;
    this.tsBlockBuilder = LastQueryUtil.createTsBlockBuilder();
    this.cachedTsBlockRetainedSize = cachedTsBlock.getRetainedSizeInBytes();
    this.pendingTsBlock = cachedTsBlock.isEmpty() ? null : cachedTsBlock;
    this.pendingTsBlockRowIndex = 0;
  }

  @Override
  public OperatorContext getOperatorContext() {
    return operatorContext;
  }

  @Override
  public ListenableFuture<?> isBlocked() {
    if (currentIndex < inputOperatorsCount) {
      int endIndex = getEndIndex();
      List<ListenableFuture<?>> listenableFutures = new ArrayList<>();
      for (int i = currentIndex; i < endIndex; i++) {
        ListenableFuture<?> blocked = children.get(i).isBlocked();
        if (!blocked.isDone()) {
          listenableFutures.add(blocked);
        }
      }
      return listenableFutures.isEmpty() ? NOT_BLOCKED : successfulAsList(listenableFutures);
    } else {
      return Futures.immediateVoidFuture();
    }
  }

  @Override
  public TsBlock next() throws Exception {
    if (canReturnPendingTsBlockDirectly()) {
      TsBlock res = pendingTsBlock;
      pendingTsBlock = null;
      return res;
    }

    // copy remaining rows of the cached TsBlock or of the last TsBlock got from children first
    if (appendPendingTsBlock()) {
      return buildResult();
    }

    // we have consumed up data from children Operator, just return all remaining cached data in
    // tsBlockBuilder
    if (currentIndex >= inputOperatorsCount) {
      return buildResult();
    }

    // start stopwatch
    long maxRuntime = operatorContext.getMaxRunTime().roundTo(TimeUnit.NANOSECONDS);
    long start = System.nanoTime();

    int endIndex = getEndIndex();

    while ((System.nanoTime() - start < maxRuntime)
        && (currentIndex < endIndex)
        && !tsBlockBuilder.isFull()) {
      if (children.get(currentIndex).hasNextWithTimer()) {
        TsBlock tsBlock = children.get(currentIndex).nextWithTimer();
        if (tsBlock != null && !tsBlock.isEmpty()) {
          pendingTsBlock = tsBlock;
          pendingTsBlockRowIndex = 0;
          if (appendPendingTsBlock()) {
            return buildResult();
          }
        }
        return null;
      } else {
        children.get(currentIndex).close();
        children.set(currentIndex, null);
      }

      currentIndex++;
    }

    return buildResult();
  }

  private boolean canReturnPendingTsBlockDirectly() {
    return currentIndex >= inputOperatorsCount
        && tsBlockBuilder.isEmpty()
        && pendingTsBlock != null
        && pendingTsBlockRowIndex == 0
        && pendingTsBlock.getPositionCount() <= tsBlockBuilder.getMaxTsBlockLineNumber()
        && pendingTsBlock.getSizeInBytes() <= DEFAULT_MAX_TSBLOCK_SIZE_IN_BYTES;
  }

  /**
   * Copy rows of pendingTsBlock into tsBlockBuilder until tsBlockBuilder is full or there is no
   * more row in pendingTsBlock.
   *
   * @return true if tsBlockBuilder is full, which means the result should be returned now
   */
  private boolean appendPendingTsBlock() {
    if (pendingTsBlock == null) {
      return tsBlockBuilder.isFull();
    }
    pendingTsBlockRowIndex =
        LastQueryUtil.appendLastValueUntilFull(
            tsBlockBuilder, pendingTsBlock, pendingTsBlockRowIndex);
    if (pendingTsBlockRowIndex >= pendingTsBlock.getPositionCount()) {
      pendingTsBlock = null;
      pendingTsBlockRowIndex = 0;
    }
    return tsBlockBuilder.isFull();
  }

  private TsBlock buildResult() {
    TsBlock res = tsBlockBuilder.build();
    tsBlockBuilder.reset();
    return res;
  }

  @Override
  public boolean hasNext() throws Exception {
    return currentIndex < inputOperatorsCount
        || pendingTsBlock != null
        || !tsBlockBuilder.isEmpty();
  }

  @Override
  public boolean isFinished() throws Exception {
    return !hasNextWithTimer();
  }

  @Override
  public void close() throws Exception {
    for (Operator child : children) {
      if (child != null) {
        child.close();
      }
    }
    tsBlockBuilder = null;
    pendingTsBlock = null;
  }

  private int getEndIndex() {
    return currentIndex + Math.min(MAX_DETECT_COUNT, inputOperatorsCount - currentIndex);
  }

  @Override
  public long calculateMaxPeekMemory() {
    long maxPeekMemory = DEFAULT_MAX_TSBLOCK_SIZE_IN_BYTES + cachedTsBlockRetainedSize;
    long res = maxPeekMemory;
    for (Operator child : children) {
      res = Math.max(res, maxPeekMemory + child.calculateMaxPeekMemory());
    }
    return res;
  }

  @Override
  public long calculateMaxReturnSize() {
    return DEFAULT_MAX_TSBLOCK_SIZE_IN_BYTES;
  }

  @Override
  public long calculateRetainedSizeAfterCallingNext() {
    long childrenMaxReturnSize = 0;
    long childrenMaxRetainedSize = 0;
    for (Operator child : children) {
      childrenMaxReturnSize = Math.max(childrenMaxReturnSize, child.calculateMaxReturnSize());
      childrenMaxRetainedSize =
          Math.max(childrenMaxRetainedSize, child.calculateRetainedSizeAfterCallingNext());
    }
    // pendingTsBlock holds either the cached TsBlock or one child's TsBlock at a time
    return Math.max(cachedTsBlockRetainedSize, childrenMaxReturnSize) + childrenMaxRetainedSize;
  }

  @Override
  public long ramBytesUsed() {
    return INSTANCE_SIZE
        + MemoryEstimationHelper.getEstimatedSizeOfAccountableObject(operatorContext)
        + (children == null
            ? 0
            : children.stream()
                .mapToLong(MemoryEstimationHelper::getEstimatedSizeOfAccountableObject)
                .sum())
        + (tsBlockBuilder == null ? 0 : tsBlockBuilder.getRetainedSizeInBytes())
        + (pendingTsBlock == null ? 0 : pendingTsBlock.getRetainedSizeInBytes());
  }
}
