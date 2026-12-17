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

package org.apache.iotdb.db.queryengine.execution.operator.source.relational;

import org.apache.iotdb.calc.execution.operator.Operator;
import org.apache.iotdb.calc.execution.operator.process.AbstractConsumeAllOperator;
import org.apache.iotdb.commons.queryengine.execution.MemoryEstimationHelper;
import org.apache.iotdb.db.queryengine.execution.operator.OperatorContext;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.NullColumn;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.utils.RamUsageEstimator;

import java.util.List;

import static org.apache.iotdb.calc.plan.planner.CommonOperatorUtils.TIME_COLUMN_TEMPLATE;

/**
 * Converts single-measurement tree scans to table columns (time, value) in point order. The longest
 * series determines the row count. A child that yields or reaches a block boundary must be refilled
 * before emitting another row; only an exhausted child contributes null pairs.
 */
public final class PairedSeriesScanOperator extends AbstractConsumeAllOperator {
  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(PairedSeriesScanOperator.class);

  private final List<TSDataType> valueTypes;
  private boolean finished;

  public PairedSeriesScanOperator(
      OperatorContext context, List<Operator> scans, List<TSDataType> valueTypes) {
    super(context, scans);
    this.valueTypes = valueTypes;
    maxReturnSize =
        Math.min(maxReturnSize, scans.stream().mapToLong(Operator::calculateMaxReturnSize).sum());
  }

  @Override
  public ListenableFuture<?> isBlocked() {
    return retainedTsBlock != null ? NOT_BLOCKED : super.isBlocked();
  }

  @Override
  public boolean hasNext() {
    return !finished;
  }

  @Override
  public boolean isFinished() {
    return finished;
  }

  @Override
  public TsBlock next() throws Exception {
    if (retainedTsBlock != null) {
      return getResultFromRetainedTsBlock();
    }
    if (!prepareInput()) {
      return null;
    }
    int rows = Integer.MAX_VALUE;
    for (int i = 0; i < inputOperatorsCount; i++) {
      if (!isEmpty(i)) {
        rows = Math.min(rows, inputTsBlocks[i].getPositionCount());
      }
    }
    if (rows == Integer.MAX_VALUE) {
      finished = true;
      return null;
    }

    // Slice the existing columns without boxing or converting measurement values to a common type.
    Column[] columns = new Column[2 * inputOperatorsCount];
    for (int i = 0; i < inputOperatorsCount; i++) {
      if (isEmpty(i)) {
        columns[2 * i] = NullColumn.create(TSDataType.TIMESTAMP, rows);
        columns[2 * i + 1] = NullColumn.create(valueTypes.get(i), rows);
      } else {
        TsBlock block = inputTsBlocks[i];
        columns[2 * i] = block.getTimeColumn().getRegion(0, rows);
        columns[2 * i + 1] = block.getColumn(0).getRegion(0, rows);
        inputTsBlocks[i] = rows == block.getPositionCount() ? null : block.subTsBlock(rows);
      }
    }
    resultTsBlock =
        new TsBlock(rows, new RunLengthEncodedColumn(TIME_COLUMN_TEMPLATE, rows), columns);
    return checkTsBlockSizeAndGetResult();
  }

  @Override
  public long calculateMaxPeekMemory() {
    long peak = 0;
    long cached = 0;
    for (Operator child : children) {
      if (child == null) {
        continue;
      }
      peak = Math.max(peak, cached + child.calculateMaxPeekMemoryWithCounter());
      cached += child.calculateMaxReturnSize() + child.calculateRetainedSizeAfterCallingNext();
    }
    return Math.max(peak, cached + calculateMaxReturnSize());
  }

  @Override
  public long calculateMaxReturnSize() {
    return maxReturnSize;
  }

  @Override
  public long calculateRetainedSizeAfterCallingNext() {
    long retained = 0;
    for (Operator child : children) {
      if (child == null) {
        continue;
      }
      retained += child.calculateMaxReturnSize() + child.calculateRetainedSizeAfterCallingNext();
    }
    return retained;
  }

  @Override
  public long ramBytesUsed() {
    return INSTANCE_SIZE
        + MemoryEstimationHelper.getEstimatedSizeOfAccountableObject(operatorContext)
        + children.stream()
            .mapToLong(MemoryEstimationHelper::getEstimatedSizeOfAccountableObject)
            .sum()
        + RamUsageEstimator.sizeOf(canCallNext)
        + RamUsageEstimator.sizeOfCollection(valueTypes);
  }
}
