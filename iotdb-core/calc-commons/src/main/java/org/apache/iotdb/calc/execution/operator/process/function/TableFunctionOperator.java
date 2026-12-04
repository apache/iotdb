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

package org.apache.iotdb.calc.execution.operator.process.function;

import org.apache.iotdb.calc.execution.operator.AbstractOperator;
import org.apache.iotdb.calc.execution.operator.CommonOperatorContext;
import org.apache.iotdb.calc.execution.operator.Operator;
import org.apache.iotdb.calc.execution.operator.process.ProcessOperator;
import org.apache.iotdb.calc.execution.operator.process.function.partition.PartitionCache;
import org.apache.iotdb.calc.execution.operator.process.function.partition.PartitionState;
import org.apache.iotdb.calc.execution.operator.process.function.partition.Slice;
import org.apache.iotdb.calc.i18n.CalcMessages;
import org.apache.iotdb.calc.plan.planner.CommonOperatorUtils;
import org.apache.iotdb.commons.queryengine.execution.MemoryEstimationHelper;
import org.apache.iotdb.commons.queryengine.plan.relational.function.AsyncTableFunctionDataProcessor;
import org.apache.iotdb.udf.api.IoTDBLocal;
import org.apache.iotdb.udf.api.relational.access.Record;
import org.apache.iotdb.udf.api.relational.table.TableFunctionProcessorProvider;
import org.apache.iotdb.udf.api.relational.table.processor.TableFunctionDataProcessor;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.Futures;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.read.common.block.column.LongColumn;
import org.apache.tsfile.read.common.block.column.LongColumnBuilder;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.utils.RamUsageEstimator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Optional;
import java.util.Queue;

import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;

// only one input source is supported now
public class TableFunctionOperator extends AbstractOperator implements ProcessOperator {

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(TableFunctionOperator.class);

  private final Operator inputOperator;
  private final TableFunctionProcessorProvider processorProvider;
  private final PartitionRecognizer partitionRecognizer;
  private final TsBlockBuilder properBlockBuilder;
  private final int properChannelCount;
  private final boolean needPassThrough;
  private final PartitionCache partitionCache;
  private final boolean requireRecordSnapshot;
  private final boolean isDeclaredAsPassThrough;
  private final IoTDBLocal ioTDBLocal;
  private final long queryDeadlineMillis;

  private TableFunctionDataProcessor processor;
  private PartitionState partitionState;
  private ListenableFuture<?> isBlocked;
  private boolean finished = false;
  private ListenableFuture<?> finishFuture;
  private ColumnBuilder finishPassThroughIndexBuilder;

  private final Queue<TsBlock> resultTsBlocks;

  public TableFunctionOperator(
      CommonOperatorContext operatorContext,
      TableFunctionProcessorProvider processorProvider,
      Operator inputOperator,
      List<TSDataType> inputDataTypes,
      List<TSDataType> outputDataTypes,
      int properChannelCount,
      List<Integer> requiredChannels,
      List<Integer> passThroughChannels,
      boolean isDeclaredAsPassThrough,
      List<Integer> partitionChannels,
      boolean requireRecordSnapshot,
      IoTDBLocal ioTDBLocal,
      long queryDeadlineMillis) {
    checkArgument(
        ioTDBLocal != null,
        CalcMessages.EXCEPTION_IOTDBLOCAL_MUST_NOT_BE_NULL_FOR_TABLE_FUNCTION_5580D0A5);
    this.operatorContext = operatorContext;
    this.inputOperator = inputOperator;
    this.properChannelCount = properChannelCount;
    this.processorProvider = processorProvider;
    this.partitionRecognizer =
        new PartitionRecognizer(
            partitionChannels, requiredChannels, passThroughChannels, inputDataTypes);
    this.isDeclaredAsPassThrough = isDeclaredAsPassThrough;
    this.needPassThrough = properChannelCount != outputDataTypes.size();
    this.partitionState = null;
    this.properBlockBuilder = new TsBlockBuilder(outputDataTypes.subList(0, properChannelCount));
    this.partitionCache = new PartitionCache();
    this.resultTsBlocks = new LinkedList<>();
    this.requireRecordSnapshot = requireRecordSnapshot;
    this.ioTDBLocal = ioTDBLocal;
    this.queryDeadlineMillis = queryDeadlineMillis;
  }

  @Override
  public ListenableFuture<?> isBlocked() {
    if (finishFuture != null) {
      return finishFuture;
    }
    if (isBlocked == null) {
      isBlocked = tryGetNextTsBlock();
    }
    return isBlocked;
  }

  private ListenableFuture<?> tryGetNextTsBlock() {
    try {
      if (inputOperator.isFinished()) {
        partitionRecognizer.noMoreData();
        return NOT_BLOCKED;
      }
      if (!inputOperator.isBlocked().isDone()) {
        return inputOperator.isBlocked();
      }
      if (inputOperator.hasNextWithTimer()) {
        partitionRecognizer.addTsBlock(inputOperator.nextWithTimer());
      }
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
    return NOT_BLOCKED;
  }

  @Override
  public TsBlock next() throws Exception {
    if (retainedTsBlock != null || !resultTsBlocks.isEmpty()) {
      return getNextResultTsBlock();
    }
    if (partitionState == null) {
      partitionState = partitionRecognizer.nextState();
    }
    PartitionState.StateType stateType = partitionState.getStateType();
    Slice slice = partitionState.getSlice();
    if (stateType == PartitionState.StateType.INIT
        || stateType == PartitionState.StateType.NEED_MORE_DATA) {
      consumeCurrentPartitionState();
      consumeCurrentSourceTsBlock();
      return null;
    } else {
      List<ColumnBuilder> properColumnBuilders = getProperColumnBuilders();
      ColumnBuilder passThroughIndexBuilder =
          finishFuture == null ? getPassThroughIndexBuilder() : finishPassThroughIndexBuilder;
      if (stateType == PartitionState.StateType.FINISHED) {
        if (processor != null) {
          if (!finishProcessor(properColumnBuilders, passThroughIndexBuilder)) {
            return null;
          }
        }
        finished = true;
        resultTsBlocks.addAll(buildTsBlock(properColumnBuilders, passThroughIndexBuilder));
        partitionCache.clear();
        consumeCurrentPartitionState();
        return getNextResultTsBlock();
      }
      if (stateType == PartitionState.StateType.NEW_PARTITION) {
        if (processor != null) {
          // previous partition state has not finished consuming yet
          if (!finishProcessor(properColumnBuilders, passThroughIndexBuilder)) {
            return null;
          }
          resultTsBlocks.addAll(buildTsBlock(properColumnBuilders, passThroughIndexBuilder));
          partitionCache.clear();
          destroyProcessor(processor);
          processor = null;
          return getNextResultTsBlock();
        } else {
          processor = processorProvider.getDataProcessor();
          processor.beforeStart(ioTDBLocal);
        }
      }
      if (needPassThrough
          && (isDeclaredAsPassThrough || stateType == PartitionState.StateType.NEW_PARTITION)) {
        partitionCache.addSlice(slice);
      }
      Iterator<Record> recordIterator = slice.getRequiredRecordIterator(requireRecordSnapshot);
      while (recordIterator.hasNext()) {
        processor.process(
            recordIterator.next(), properColumnBuilders, passThroughIndexBuilder, ioTDBLocal);
      }
      consumeCurrentPartitionState();
      resultTsBlocks.addAll(buildTsBlock(properColumnBuilders, passThroughIndexBuilder));
      return getNextResultTsBlock();
    }
  }

  /**
   * Applies {@link AbstractOperator}'s low-cost row-count splitting after pass-through columns have
   * been appended. The configured byte size is a logical target rather than an exact serialized
   * limit; in particular, a single oversized row and highly variable binary payloads may exceed it.
   */
  private TsBlock getNextResultTsBlock() {
    if (retainedTsBlock != null) {
      return getResultFromRetainedTsBlock();
    }
    resultTsBlock = resultTsBlocks.poll();
    return resultTsBlock == null ? null : checkTsBlockSizeAndGetResult();
  }

  private boolean finishProcessor(
      List<ColumnBuilder> builders, ColumnBuilder passThroughIndexBuilder) throws Exception {
    if (!(processor instanceof AsyncTableFunctionDataProcessor asyncProcessor)) {
      processor.finish(builders, passThroughIndexBuilder, ioTDBLocal);
      return true;
    }
    if (finishFuture == null) {
      asyncProcessor.setQueryDeadline(queryDeadlineMillis);
      finishPassThroughIndexBuilder = passThroughIndexBuilder;
      finishFuture = asyncProcessor.finishAsync(builders, passThroughIndexBuilder);
    }
    if (!finishFuture.isDone()) {
      return false;
    }
    Futures.getDone(finishFuture);
    finishFuture = null;
    finishPassThroughIndexBuilder = null;
    return true;
  }

  private List<ColumnBuilder> getProperColumnBuilders() {
    return Arrays.asList(properBlockBuilder.getValueColumnBuilders());
  }

  private ColumnBuilder getPassThroughIndexBuilder() {
    return isDeclaredAsPassThrough ? new LongColumnBuilder(null, 1) : null;
  }

  private List<TsBlock> buildTsBlock(
      List<ColumnBuilder> properColumnBuilders, ColumnBuilder passThroughIndexBuilder) {
    int positionCount = 0;
    if (properChannelCount > 0) {
      // if there is proper column, use its position count
      positionCount = properColumnBuilders.get(0).getPositionCount();
    } else if (isDeclaredAsPassThrough) {
      // if there is no proper column, use pass through column's position count
      positionCount = passThroughIndexBuilder.getPositionCount();
    }
    if (positionCount == 0) {
      return Collections.emptyList();
    }
    properBlockBuilder.declarePositions(positionCount);
    TsBlock properBlock =
        properBlockBuilder.build(
            new RunLengthEncodedColumn(CommonOperatorUtils.TIME_COLUMN_TEMPLATE, positionCount));
    List<TsBlock> result = new ArrayList<>();
    if (needPassThrough) {
      // handle pass through column only if needed
      int builtCount = 0;
      Column passThroughIndex;
      if (isDeclaredAsPassThrough) {
        passThroughIndex = passThroughIndexBuilder.build();
      } else {
        passThroughIndex =
            new RunLengthEncodedColumn(
                new LongColumn(1, Optional.empty(), new long[] {0}), positionCount);
      }
      for (Column[] passThroughColumns : partitionCache.getPassThroughResult(passThroughIndex)) {
        int subBlockPositionCount = passThroughColumns[0].getPositionCount();
        TsBlock subProperBlock = properBlock.getRegion(builtCount, subBlockPositionCount);
        builtCount += subBlockPositionCount;
        result.add(subProperBlock.appendValueColumns(passThroughColumns));
      }
    } else {
      result.add(properBlock);
    }
    properBlockBuilder.reset();
    return result;
  }

  private void consumeCurrentPartitionState() {
    partitionState = null;
  }

  private void consumeCurrentSourceTsBlock() {
    isBlocked = null;
  }

  private void destroyProcessor(TableFunctionDataProcessor dataProcessor) {
    dataProcessor.beforeDestroy(ioTDBLocal);
  }

  @Override
  public boolean hasNext() throws Exception {
    return !finished || retainedTsBlock != null || !resultTsBlocks.isEmpty();
  }

  @Override
  public void close() throws Exception {
    if (finishFuture != null) {
      finishFuture.cancel(true);
      finishPassThroughIndexBuilder = null;
    }
    partitionCache.close();
    resultTsBlocks.clear();
    resultTsBlock = null;
    retainedTsBlock = null;
    try {
      inputOperator.close();
    } finally {
      try {
        if (processor != null) {
          destroyProcessor(processor);
          processor = null;
        }
      } finally {
        ioTDBLocal.close();
      }
    }
  }

  @Override
  public boolean isFinished() throws Exception {
    return finished && retainedTsBlock == null && resultTsBlocks.isEmpty();
  }

  @Override
  public long calculateMaxPeekMemory() {
    return inputOperator.calculateMaxPeekMemory()
        + Math.max(maxReturnSize, properBlockBuilder.getRetainedSizeInBytes());
  }

  @Override
  public long calculateMaxReturnSize() {
    return maxReturnSize;
  }

  @Override
  public long calculateRetainedSizeAfterCallingNext() {
    return inputOperator.calculateRetainedSizeAfterCallingNext();
  }

  @Override
  public long ramBytesUsed() {
    return INSTANCE_SIZE
        + MemoryEstimationHelper.getEstimatedSizeOfAccountableObject(operatorContext)
        + MemoryEstimationHelper.getEstimatedSizeOfAccountableObject(inputOperator)
        + properBlockBuilder.getRetainedSizeInBytes()
        + partitionCache.getEstimatedSize();
  }
}
