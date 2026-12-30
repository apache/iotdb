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

import org.apache.iotdb.calc.execution.operator.CommonOperatorContext;
import org.apache.iotdb.calc.execution.operator.Operator;
import org.apache.iotdb.calc.plan.planner.CommonOperatorUtils;
import org.apache.iotdb.calc.plan.planner.memory.MemoryReservationManager;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.SortOrder;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.IntColumn;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.utils.Pair;
import org.junit.Test;

import java.util.Collections;
import java.util.Optional;

import static org.apache.iotdb.calc.execution.operator.process.join.merge.MergeSortComparator.getComparatorForTable;
import static org.apache.iotdb.commons.queryengine.execution.operator.source.relational.aggregation.grouped.hash.GroupByHash.DEFAULT_GROUP_NUMBER;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class StreamingHashAggregationVariantKeyTest {

  private static final class Context extends CommonOperatorContext {
    private final MemoryReservationManager memoryReservationManager =
        new NoOpMemoryReservationManager();

    private Context() {
      super(0, new PlanNodeId("streaming-hash-agg"), "test");
    }

    @Override
    public MemoryReservationManager getMemoryReservationContext() {
      return memoryReservationManager;
    }

    @Override
    public int getFragmentId() {
      return 0;
    }

    @Override
    public int getPipelineId() {
      return 0;
    }

    @Override
    public long ramBytesUsed() {
      return 0;
    }
  }

  private static final class NoOpMemoryReservationManager implements MemoryReservationManager {
    @Override
    public void reserveMemoryCumulatively(long size) {}

    @Override
    public void reserveMemoryImmediately() {}

    @Override
    public void reserveMemoryImmediately(long size) {}

    @Override
    public void releaseMemoryCumulatively(long size) {}

    @Override
    public void releaseMemoryImmediately(long size) {}

    @Override
    public void releaseAllReservedMemory() {}

    @Override
    public Pair<Long, Long> releaseMemoryVirtually(long size) {
      return new Pair<>(0L, 0L);
    }

    @Override
    public void reserveMemoryVirtually(long bytesToBeReserved, long bytesAlreadyReserved) {}

    @Override
    public void setHighestPriority(boolean isHighestPriority) {}
  }

  private static final class ChildOperator implements Operator {
    private final Context context = new Context();
    private final TsBlock page;
    private boolean finished = false;

    private ChildOperator(TsBlock page) {
      this.page = page;
    }

    @Override
    public CommonOperatorContext getOperatorContext() {
      return context;
    }

    @Override
    public ListenableFuture<?> isBlocked() {
      return NOT_BLOCKED;
    }

    @Override
    public boolean hasNext() {
      return !finished;
    }

    @Override
    public TsBlock next() {
      finished = true;
      return page;
    }

    @Override
    public boolean isFinished() {
      return finished;
    }

    @Override
    public long calculateRetainedSizeAfterCallingNext() {
      return 0;
    }

    @Override
    public long calculateMaxPeekMemory() {
      return 0;
    }

    @Override
    public long calculateMaxReturnSize() {
      return 0;
    }

    @Override
    public long ramBytesUsed() {
      return 0;
    }

    @Override
    public void close() {}
  }

  @Test
  public void testPreGroupedVariantKeyMaterializedToSuperType() throws Exception {
    // one page, one pre-grouped key (variant column, declared INT64) and two un-pre-grouped keys
    VariantColumnBuilder keyBuilder = new VariantColumnBuilder(null, 2);
    keyBuilder.writeInt(5).writeInt(5);
    Column variantKey = keyBuilder.build();
    Column unPreGroupedKey = new IntColumn(2, Optional.empty(), new int[] {1, 2});
    TsBlock page =
        new TsBlock(
            2,
            new RunLengthEncodedColumn(CommonOperatorUtils.TIME_COLUMN_TEMPLATE, 2),
            new Column[] {variantKey, unPreGroupedKey});

    // pre-grouped key channel 0 is compared by its declared type INT64, un-pre-grouped key channel
    // 1 is hashed as INT32
    StreamingHashAggregationOperator operator =
        new StreamingHashAggregationOperator(
            new Context(),
            new ChildOperator(page),
            Collections.singletonList(0),
            Collections.singletonList(0),
            Collections.singletonList(INT64),
            Collections.singletonList(org.apache.tsfile.read.common.type.IntType.INT32),
            Collections.singletonList(1),
            Collections.singletonList(1),
            getComparatorForTable(
                ImmutableList.of(SortOrder.ASC_NULLS_LAST),
                ImmutableList.of(0),
                Collections.singletonList(TSDataType.INT64)),
            Collections.emptyList(),
            AggregationNode.Step.SINGLE,
            DEFAULT_GROUP_NUMBER,
            Long.MAX_VALUE,
            false,
            Long.MAX_VALUE);
    try {
      TsBlock result = operator.next();
      if (result == null) {
        result = operator.next();
      }
      while (result == null && operator.hasNext()) {
        result = operator.next();
      }
      assertFalse(result == null);
      // the variant pre-grouped key is rebuilt as its declared superType, not left VARIANT
      assertEquals(TSDataType.INT64, result.getColumn(0).getDataType());
      assertEquals(2, result.getPositionCount());
      assertEquals(5L, result.getColumn(0).getLong(0));
      assertEquals(5L, result.getColumn(0).getLong(1));
      assertEquals(1, result.getColumn(1).getInt(0));
      assertEquals(2, result.getColumn(1).getInt(1));
    } finally {
      operator.close();
    }
  }
}
