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

package org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped;

import org.apache.iotdb.calc.execution.operator.AbstractOperator;
import org.apache.iotdb.calc.execution.operator.CommonOperatorContext;
import org.apache.iotdb.calc.execution.operator.Operator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped.builder.HashAggregationBuilder;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped.builder.InMemoryHashAggregationBuilder;
import org.apache.iotdb.calc.i18n.CalcMessages;
import org.apache.iotdb.calc.plan.planner.memory.MemoryReservationManager;
import org.apache.iotdb.calc.utils.datastructure.SortKey;
import org.apache.iotdb.commons.queryengine.execution.MemoryEstimationHelper;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.ratis.thirdparty.com.google.common.primitives.Ints;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.DictionaryColumn;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumn;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.RamUsageEstimator;

import java.util.Comparator;
import java.util.Deque;
import java.util.LinkedList;
import java.util.List;
import java.util.Optional;

import static java.util.Objects.requireNonNull;
import static org.apache.iotdb.calc.plan.planner.CommonOperatorUtils.CURRENT_USED_MEMORY;
import static org.apache.iotdb.calc.plan.planner.CommonOperatorUtils.MAX_USED_MEMORY;
import static org.apache.iotdb.commons.queryengine.execution.operator.source.relational.aggregation.grouped.UpdateMemory.NOOP;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;

public class StreamingHashAggregationOperator extends AbstractOperator {
  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(StreamingHashAggregationOperator.class);

  private final Operator child;

  private final int[] preGroupedChannels;

  // used for build result
  private final int[] preGroupedIndexInResult;
  private final int[] unPreGroupedIndexInResult;
  // declared (refined) types of the pre-grouped group keys, matching preGroupedChannels
  private final List<Type> preGroupedTypes;

  private final int valueColumnsCount;
  private final int resultColumnsCount;

  private HashAggregationBuilder aggregationBuilder;

  private final MemoryReservationManager memoryReservationManager;
  // memory already occupied by aggregationBuilder
  private long previousRetainedSize = 0;

  private boolean finished = false;

  // cached current group to judge row equality and construct preGroupedColumn in result
  private SortKey currentGroup;
  private final Comparator<SortKey> groupKeyComparator;

  // We limit the size of output block, but the process of one input block may produce more than one
  // output because:
  // 1. Input columns can be reused by multiple aggregations, so size of each row maybe larger than
  // input;
  // 2. There are many input has been added into HashAggregationBuilder before result produced of
  // this process, it may produce many rows which number is larger than limit.
  private final Deque<TsBlock> outputs = new LinkedList<>();

  private long maxUsedMemory;

  public StreamingHashAggregationOperator(
      CommonOperatorContext operatorContext,
      Operator child,
      List<Integer> preGroupedChannels,
      List<Integer> preGroupedIndexInResult,
      List<Type> preGroupedTypes,
      List<Type> unPreGroupedTypes,
      List<Integer> unPreGroupedChannels,
      List<Integer> unPreGroupedIndexInResult,
      Comparator<SortKey> groupKeyComparator,
      List<GroupedAggregator> aggregators,
      AggregationNode.Step step,
      int expectedGroups,
      long maxPartialMemory,
      boolean spillEnabled,
      long unSpillMemoryLimit) {
    super.operatorContext = operatorContext;
    this.child = child;

    this.preGroupedChannels = Ints.toArray(preGroupedChannels);
    this.preGroupedIndexInResult = Ints.toArray(preGroupedIndexInResult);
    this.unPreGroupedIndexInResult = Ints.toArray(unPreGroupedIndexInResult);
    this.preGroupedTypes = ImmutableList.copyOf(preGroupedTypes);

    this.groupKeyComparator = groupKeyComparator;

    this.valueColumnsCount = aggregators.size();
    this.resultColumnsCount =
        this.preGroupedIndexInResult.length
            + this.unPreGroupedIndexInResult.length
            + aggregators.size();
    checkArgument(!spillEnabled, CalcMessages.EXCEPTION_SPILL_IS_NOT_SUPPORTED_E6E35549);
    aggregationBuilder =
        new InMemoryHashAggregationBuilder(
            aggregators,
            step,
            expectedGroups,
            unPreGroupedTypes,
            unPreGroupedChannels,
            Optional.empty(),
            operatorContext,
            maxPartialMemory,
            NOOP);
    this.memoryReservationManager = operatorContext.getMemoryReservationContext();
    updateOccupiedMemorySize();
  }

  @Override
  public ListenableFuture<?> isBlocked() {
    return child.isBlocked();
  }

  @Override
  public boolean hasNext() throws Exception {
    return !finished || retainedTsBlock != null || !outputs.isEmpty();
  }

  @Override
  public TsBlock next() throws Exception {
    if (retainedTsBlock != null) {
      return getResultFromRetainedTsBlock();
    }

    if (!outputs.isEmpty()) {
      resultTsBlock = outputs.removeFirst();
      return checkTsBlockSizeAndGetResult();
    }

    TsBlock block;
    if (child.hasNextWithTimer()) {
      block = child.nextWithTimer();
      if (block == null || block.isEmpty()) {
        return null;
      }

      processInput(block);
    } else {
      // last evaluate
      if (currentGroup != null) {
        evaluateAndFlushGroup(currentGroup.tsBlock, currentGroup.rowIndex);
        currentGroup = null;
      }
      finished = true;
      closeAggregationBuilder();
    }

    if (outputs.isEmpty()) {
      return null;
    }

    resultTsBlock = outputs.removeFirst();
    return checkTsBlockSizeAndGetResult();
  }

  private void processInput(TsBlock page) {
    requireNonNull(page, CalcMessages.EXCEPTION_PAGE_IS_NULL_4AA19E1C);

    if (currentGroup != null) {
      if (groupKeyComparator.compare(currentGroup, new SortKey(page, 0)) != 0) {
        // page starts with new group, so flush it
        evaluateAndFlushGroup(currentGroup.tsBlock, currentGroup.rowIndex);
      }
      currentGroup = null;
    }

    int startPosition = 0;
    while (true) {
      // may be equal to page.getPositionCount() if the end is not found in this page
      int nextGroupStart = findNextGroupStart(startPosition, page);
      addRowsToAggregationBuilder(page, startPosition, nextGroupStart - 1);

      if (nextGroupStart < page.getPositionCount()) {
        // current group stops somewhere in the middle of the page, so flush it
        evaluateAndFlushGroup(page, startPosition);
        startPosition = nextGroupStart;
      } else {
        // late materialization requires that page being locally stored is materialized before the
        // next one is fetched
        currentGroup = new SortKey(page, page.getPositionCount() - 1);
        return;
      }
    }
  }

  private void addRowsToAggregationBuilder(TsBlock page, int startPosition, int endPosition) {
    TsBlock region = page.getRegion(startPosition, endPosition - startPosition + 1);
    aggregationBuilder.processBlock(region);
    updateOccupiedMemorySize();
  }

  private void resetAggregationBuilder() {
    aggregationBuilder.reset();
    updateOccupiedMemorySize();
  }

  private void evaluateAndFlushGroup(TsBlock page, int position) {
    // offset of value columns index
    int offset = preGroupedIndexInResult.length + unPreGroupedIndexInResult.length;

    do {
      Column[] result = new Column[resultColumnsCount];

      // contains unPreGrouped group by columns and value columns
      TsBlock buildResult = aggregationBuilder.buildResult();

      // preGrouped Columns
      for (int i = 0; i < preGroupedIndexInResult.length; i++) {
        Column column = page.getColumn(preGroupedChannels[i]).getRegion(position, 1);
        result[preGroupedIndexInResult[i]] =
            new RunLengthEncodedColumn(
                materializeVariantKey(column, preGroupedTypes.get(i)),
                buildResult.getPositionCount());
      }

      // unPreGrouped Columns
      for (int i = 0; i < unPreGroupedIndexInResult.length; i++) {
        result[unPreGroupedIndexInResult[i]] = buildResult.getColumn(i);
      }

      // value Columns
      for (int i = 0; i < valueColumnsCount; i++) {
        result[offset + i] = buildResult.getColumn(i + unPreGroupedIndexInResult.length);
      }

      outputs.add(
          TsBlock.wrapBlocksWithoutCopy(
              buildResult.getPositionCount(), buildResult.getTimeColumn(), result));
    } while (!aggregationBuilder.finished());

    resetAggregationBuilder();
  }

  /**
   * A variant column group key is output with its declared (refined) type, matching the keys the
   * hash table appends for the un-pre-grouped keys. The given column holds a single position.
   *
   * <p>The wrapper is resolved structurally instead of through {@code getDataType()}, which is
   * unsupported by a {@code NullColumn} and would run a virtual call per group for non-variant
   * keys.
   */
  private Column materializeVariantKey(Column column, Type keyType) {
    Column source = column;
    int sourceIndex = 0;
    while (true) {
      if (source instanceof RunLengthEncodedColumn rle) {
        source = rle.getValue();
        sourceIndex = 0;
      } else if (source instanceof DictionaryColumn dictionary) {
        sourceIndex = dictionary.getId(sourceIndex);
        source = dictionary.getDictionary();
      } else {
        break;
      }
    }
    if (!(source instanceof VariantColumn)) {
      return column;
    }
    ColumnBuilder keyBuilder = keyType.createColumnBuilder(1);
    if (column.isNull(0)) {
      keyBuilder.appendNull();
    } else {
      keyType.write(keyBuilder, source, sourceIndex);
    }
    return keyBuilder.build();
  }

  private int findNextGroupStart(int startPosition, TsBlock page) {
    SortKey currentKey = new SortKey(page, startPosition);
    // 1. check if all rows have the same group key
    SortKey compareKey = new SortKey(page, page.getPositionCount() - 1);
    if (groupKeyComparator.compare(currentKey, compareKey) == 0) {
      return page.getPositionCount();
    }
    // 2. check the first row
    compareKey.rowIndex = startPosition + 1;
    if (groupKeyComparator.compare(currentKey, compareKey) != 0) {
      return startPosition + 1;
    }
    // 3. binary search to find the next different group key
    int low = startPosition + 1;
    int high = page.getPositionCount() - 1;
    int firstDiff = high;
    while (low <= high) {
      int mid = low + (high - low) / 2;
      compareKey.rowIndex = mid;
      int cmp = groupKeyComparator.compare(currentKey, compareKey);
      if (cmp == 0) {
        low = mid + 1;
      } else {
        // try to find earlier different row
        high = mid - 1;
        firstDiff = compareKey.rowIndex;
      }
    }
    return firstDiff;
  }

  private void updateOccupiedMemorySize() {
    long memorySize = aggregationBuilder.getEstimatedSize();
    operatorContext.recordSpecifiedInfo(CURRENT_USED_MEMORY, Long.toString(memorySize));
    if (memorySize > maxUsedMemory) {
      operatorContext.recordSpecifiedInfo(MAX_USED_MEMORY, Long.toString(memorySize));
      maxUsedMemory = memorySize;
    }
    long delta = memorySize - previousRetainedSize;
    if (delta > 0) {
      memoryReservationManager.reserveMemoryCumulatively(delta);
    } else if (delta < 0) {
      memoryReservationManager.releaseMemoryCumulatively(-delta);
    }
    previousRetainedSize = memorySize;
  }

  private void closeAggregationBuilder() {
    // outputPages = null;
    if (aggregationBuilder != null) {
      aggregationBuilder.close();
      // aggregationBuilder.close() will release all memory reserved in memory accounting.
      // The reference must be set to null afterward to avoid unaccounted memory.
      aggregationBuilder = null;
    }
    // memoryContext.setBytes(0);
  }

  @Override
  public boolean isFinished() throws Exception {
    return finished && retainedTsBlock == null && outputs.isEmpty();
  }

  @Override
  public void close() throws Exception {
    child.close();
  }

  @Override
  public CommonOperatorContext getOperatorContext() {
    return operatorContext;
  }

  @Override
  public long calculateMaxPeekMemory() {
    return Math.max(
        child.calculateMaxPeekMemoryWithCounter(),
        calculateRetainedSizeAfterCallingNext() + calculateMaxReturnSize());
  }

  @Override
  public long calculateMaxReturnSize() {
    return maxReturnSize;
  }

  @Override
  public long calculateRetainedSizeAfterCallingNext() {
    return child.calculateMaxReturnSize() + child.calculateRetainedSizeAfterCallingNext();
  }

  @Override
  public long ramBytesUsed() {
    return INSTANCE_SIZE
        + MemoryEstimationHelper.getEstimatedSizeOfAccountableObject(child)
        + MemoryEstimationHelper.getEstimatedSizeOfAccountableObject(operatorContext)
        + outputs.stream().mapToLong(TsBlock::getRetainedSizeInBytes).sum();
  }
}
