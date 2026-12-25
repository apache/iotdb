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

package org.apache.iotdb.calc.execution.operator.source.relational;

import org.apache.iotdb.calc.execution.operator.CommonOperatorContext;
import org.apache.iotdb.calc.execution.operator.Operator;
import org.apache.iotdb.calc.execution.operator.process.join.merge.comparator.JoinKeyComparatorFactory;
import org.apache.iotdb.calc.plan.planner.memory.MemoryReservationManager;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.read.common.type.IntType;
import org.apache.tsfile.utils.Pair;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Random;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class MergeSortSemiJoinOperatorTest {

  @Test
  public void testLeftValueBetweenTwoRightValuesIsReturnedOnce() throws Exception {
    assertSemiJoin(blocks(row(1, 7)), blocks(row(5, 9)), "1:false", "7:false");
    assertSemiJoin(
        blocks(row(1, 7, 7, 9)), blocks(row(5, 9)), "1:false", "7:false", "7:false", "9:true");
    assertSemiJoin(blocks(row(1, 7)), blocks(row(5), row(9)), "1:false", "7:false");
    assertSemiJoin(blocks(row(1, 7)), blocks(row(null, 5, 9)), "1:null", "7:null");
  }

  @Test
  public void testNullLeftValueWithNonEmptyRight() throws Exception {
    // left is consumed after right
    assertSemiJoin(blocks(row(9, null)), blocks(row(5)), "9:false", "null:null");
    assertSemiJoin(
        blocks(row(9), row(null, null)), blocks(row(5)), "9:false", "null:null", "null:null");
    // left is consumed before right
    assertSemiJoin(blocks(row(1, null)), blocks(row(5)), "1:false", "null:null");
    assertSemiJoin(blocks(row(null, null)), blocks(row(5)), "null:null", "null:null");
    assertSemiJoin(blocks(row(5, null)), blocks(row(5)), "5:true", "null:null");
  }

  @Test
  public void testRightWithOnlyNulls() throws Exception {
    assertSemiJoin(blocks(row(1, null)), blocks(row(null, null)), "1:null", "null:null");
  }

  @Test
  public void testEmptyRight() throws Exception {
    assertSemiJoin(blocks(row(1, null)), blocks(), "1:false", "null:false");
    assertSemiJoin(blocks(row(1, null)), blocks(row()), "1:false", "null:false");
  }

  @Test
  public void testRandomInput() throws Exception {
    Random random = new Random(0);
    for (int round = 0; round < 2000; round++) {
      Integer[] left = randomRow(random, Comparator.nullsLast(Comparator.naturalOrder()));
      Integer[] right = randomRow(random, Comparator.nullsFirst(Comparator.naturalOrder()));
      List<Integer> rightValues = Arrays.asList(right);
      String[] expected =
          Arrays.stream(left)
              .map(
                  value -> {
                    Boolean matches;
                    if (right.length == 0) {
                      matches = false;
                    } else if (value == null) {
                      matches = null;
                    } else if (rightValues.contains(value)) {
                      matches = true;
                    } else {
                      matches = rightValues.contains(null) ? null : false;
                    }
                    return value + ":" + matches;
                  })
              .toArray(String[]::new);
      assertSemiJoin(split(random, left), split(random, right), expected);
    }
  }

  private static Integer[] randomRow(Random random, Comparator<Integer> order) {
    Integer[] values = new Integer[random.nextInt(8)];
    for (int i = 0; i < values.length; i++) {
      values[i] = random.nextInt(6) == 0 ? null : random.nextInt(12);
    }
    Arrays.sort(values, order);
    return values;
  }

  private static TsBlock[] split(Random random, Integer[] values) {
    List<TsBlock> blocks = new ArrayList<>();
    for (int from = 0; from < values.length; ) {
      int to = from + 1 + random.nextInt(values.length - from);
      blocks.add(block(Arrays.copyOfRange(values, from, to)));
      from = to;
    }
    return blocks.toArray(new TsBlock[0]);
  }

  private static Integer[] row(Integer... values) {
    return values;
  }

  private static TsBlock[] blocks(Integer[]... values) {
    return Arrays.stream(values).map(MergeSortSemiJoinOperatorTest::block).toArray(TsBlock[]::new);
  }

  private static TsBlock block(Integer[] values) {
    TsBlockBuilder builder = new TsBlockBuilder(Collections.singletonList(TSDataType.INT32));
    for (Integer value : values) {
      builder.getTimeColumnBuilder().writeLong(0);
      if (value == null) {
        builder.getColumnBuilder(0).appendNull();
      } else {
        builder.getColumnBuilder(0).writeInt(value);
      }
      builder.declarePosition();
    }
    return builder.build();
  }

  private static void assertSemiJoin(TsBlock[] left, TsBlock[] right, String... expected)
      throws Exception {
    List<String> actual = new ArrayList<>();
    try (MergeSortSemiJoinOperator operator =
        new MergeSortSemiJoinOperator(
            new TestContext(),
            new Input(left),
            0,
            new int[] {0},
            new Input(right),
            0,
            JoinKeyComparatorFactory.getComparator(IntType.INT32, true),
            Arrays.asList(TSDataType.INT32, TSDataType.BOOLEAN))) {
      // the inputs are small, 1000 calls are far more than enough
      for (int calls = 0; operator.hasNext(); calls++) {
        assertTrue("semi join makes no progress", calls < 1000);
        TsBlock result = operator.next();
        for (int i = 0; result != null && i < result.getPositionCount(); i++) {
          Column value = result.getColumn(0);
          Column matches = result.getColumn(1);
          actual.add(
              (value.isNull(i) ? null : value.getInt(i))
                  + ":"
                  + (matches.isNull(i) ? null : matches.getBoolean(i)));
        }
      }
    }
    assertEquals(Arrays.asList(expected), actual);
  }

  private static final class TestContext extends CommonOperatorContext {
    private TestContext() {
      super(0, new PlanNodeId("semiJoin"), "test");
    }

    @Override
    public MemoryReservationManager getMemoryReservationContext() {
      return new NoOpMemoryReservationManager();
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

  private static final class Input implements Operator {
    private final CommonOperatorContext context = new TestContext();
    private final TsBlock[] blocks;
    private int index;

    private Input(TsBlock... blocks) {
      this.blocks = blocks;
    }

    @Override
    public CommonOperatorContext getOperatorContext() {
      return context;
    }

    @Override
    public boolean hasNext() {
      return index < blocks.length;
    }

    @Override
    public TsBlock next() {
      return blocks[index++];
    }

    @Override
    public boolean isFinished() {
      return !hasNext();
    }

    @Override
    public void close() {}

    @Override
    public long calculateMaxPeekMemory() {
      return 0;
    }

    @Override
    public long calculateMaxReturnSize() {
      return 0;
    }

    @Override
    public long calculateRetainedSizeAfterCallingNext() {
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
}
