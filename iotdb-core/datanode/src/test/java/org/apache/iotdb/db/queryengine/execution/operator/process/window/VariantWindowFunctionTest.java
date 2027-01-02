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

package org.apache.iotdb.db.queryengine.execution.operator.process.window;

import org.apache.iotdb.calc.execution.operator.process.window.function.WindowFunction;
import org.apache.iotdb.calc.execution.operator.process.window.function.aggregate.AggregationWindowFunction;
import org.apache.iotdb.calc.execution.operator.process.window.function.value.FirstValueFunction;
import org.apache.iotdb.calc.execution.operator.process.window.function.value.LagFunction;
import org.apache.iotdb.calc.execution.operator.process.window.partition.PartitionExecutor;
import org.apache.iotdb.calc.execution.operator.process.window.partition.frame.FrameInfo;
import org.apache.iotdb.calc.plan.planner.CommonOperatorUtils;
import org.apache.iotdb.common.rpc.thrift.TAggregationType;
import org.apache.iotdb.db.queryengine.execution.operator.process.window.function.FunctionTestUtils;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumn;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Window functions over VARIANT columns: value window functions preserve the row-level logical type
 * when the output column stays VARIANT; aggregation windows read a VariantColumn through the
 * refined superType; lag/lead defaults are written with the row-level type.
 */
public class VariantWindowFunctionTest {

  private static TsBlock variantBlock() {
    TsBlockBuilder input = new TsBlockBuilder(List.of(TSDataType.VARIANT));
    input.getColumnBuilder(0).writeInt(5);
    input.getColumnBuilder(0).appendNull();
    input.getColumnBuilder(0).writeLong(10L);
    input.declarePositions(3);
    return input.build(new RunLengthEncodedColumn(CommonOperatorUtils.TIME_COLUMN_TEMPLATE, 3));
  }

  private static TsBlock collect(PartitionExecutor executor, List<TSDataType> outputTypes) {
    TsBlockBuilder output = new TsBlockBuilder(outputTypes);
    while (executor.hasNext()) {
      executor.processNextRow(output);
    }
    return output.build(
        new RunLengthEncodedColumn(
            CommonOperatorUtils.TIME_COLUMN_TEMPLATE, output.getPositionCount()));
  }

  @Test
  public void testFirstValueOverVariantColumnKeepsRowLevelType() {
    FrameInfo frame =
        new FrameInfo(
            FrameInfo.FrameType.ROWS,
            FrameInfo.FrameBoundType.UNBOUNDED_PRECEDING,
            FrameInfo.FrameBoundType.CURRENT_ROW);
    WindowFunction firstValue = new FirstValueFunction(0, false);
    PartitionExecutor executor =
        FunctionTestUtils.createPartitionExecutor(
            variantBlock(), List.of(TSDataType.VARIANT), firstValue, frame);

    TsBlock result = collect(executor, List.of(TSDataType.VARIANT, TSDataType.VARIANT));

    // the pass-through column stays a VariantColumn with its per-row types
    Column passThrough = result.getColumn(0);
    assertTrue(passThrough instanceof VariantColumn);
    assertEquals(TSDataType.INT32, ((VariantColumn) passThrough).getType(0));
    assertEquals(TSDataType.INT64, ((VariantColumn) passThrough).getType(2));

    Column windowOutput = result.getColumn(1);
    assertTrue(windowOutput instanceof VariantColumn);
    for (int i = 0; i < 3; i++) {
      // first_value over UNBOUNDED PRECEDING..CURRENT_ROW is the INT32 5 at row 0
      assertEquals(TSDataType.INT32, ((VariantColumn) windowOutput).getType(i));
      assertEquals(5, windowOutput.getInt(i));
    }
  }

  @Test
  public void testAggregationWindowReadsVariantColumnThroughSuperType() {
    FrameInfo frame =
        new FrameInfo(
            FrameInfo.FrameType.ROWS,
            FrameInfo.FrameBoundType.UNBOUNDED_PRECEDING,
            FrameInfo.FrameBoundType.CURRENT_ROW);
    // the refined symbol type is INT64: sum accumulates the VariantColumn through getLong
    AggregationWindowFunction sum =
        FunctionTestUtils.createAggregationWindowFunction(
            TAggregationType.SUM, TSDataType.INT64, TSDataType.DOUBLE, true);
    PartitionExecutor executor =
        FunctionTestUtils.createPartitionExecutor(
            variantBlock(), List.of(TSDataType.INT64), sum, frame);

    TsBlock result = collect(executor, List.of(TSDataType.INT64, TSDataType.DOUBLE));

    // running sum of 5, (null), 10 = 5, 5, 15
    Column passThrough = result.getColumn(0);
    assertEquals(5L, passThrough.getLong(0));
    assertEquals(10L, passThrough.getLong(2));
    Column windowOutput = result.getColumn(1);
    assertEquals(5.0, windowOutput.getDouble(0), 0.0);
    assertEquals(5.0, windowOutput.getDouble(1), 0.0);
    assertEquals(15.0, windowOutput.getDouble(2), 0.0);
  }

  @Test
  public void testLagDefaultValueWrittenAsVariantRow() {
    TsBlockBuilder input = new TsBlockBuilder(List.of(TSDataType.VARIANT, TSDataType.INT32));
    input.getColumnBuilder(0).writeInt(5);
    input.getColumnBuilder(0).writeLong(10L);
    input.getColumnBuilder(1).writeInt(1);
    input.getColumnBuilder(1).writeInt(1);
    input.declarePositions(2);
    TsBlock block =
        input.build(new RunLengthEncodedColumn(CommonOperatorUtils.TIME_COLUMN_TEMPLATE, 2));

    // argument channels: value, offset, default value (channel 1 re-used for both offset/default)
    WindowFunction lag = new LagFunction(List.of(0, 1, 1), false);
    PartitionExecutor executor =
        FunctionTestUtils.createPartitionExecutor(
            block, List.of(TSDataType.VARIANT, TSDataType.INT32), lag);

    TsBlock result =
        collect(executor, List.of(TSDataType.VARIANT, TSDataType.INT32, TSDataType.VARIANT));

    Column windowOutput = result.getColumn(2);
    assertTrue(windowOutput instanceof VariantColumn);
    // row 0 has no previous row: the default value (INT32 1) is written with its own type
    assertEquals(TSDataType.INT32, ((VariantColumn) windowOutput).getType(0));
    assertEquals(1, windowOutput.getInt(0));
    // row 1 returns the previous row's value with its row-level type
    assertEquals(TSDataType.INT32, ((VariantColumn) windowOutput).getType(1));
    assertEquals(5, windowOutput.getInt(1));
  }
}
