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

package org.apache.iotdb.calc.execution.operator.source.relational.aggregation;

import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped.GroupedAccumulator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped.GroupedFirstAccumulator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped.GroupedFirstByAccumulator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped.GroupedLastAccumulator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped.GroupedMaxByAccumulator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped.GroupedMinByAccumulator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped.GroupedModeAccumulator;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.column.BinaryColumn;
import org.apache.tsfile.read.common.block.column.BinaryColumnBuilder;
import org.apache.tsfile.read.common.block.column.LongColumn;
import org.apache.tsfile.read.common.block.column.VariantColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.utils.Binary;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Optional;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class VariantGroupedAccumulatorTest {

  /** Group 0: INT32 10 @t5, INT64 7 @t3; group 1: TEXT 'a' @t1. */
  private static Column buildVariantValues() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.writeInt(10).writeLong(7L).writeBinary(new Binary("a", StandardCharsets.UTF_8));
    return builder.build();
  }

  private static final int[] GROUP_IDS = {0, 0, 1};

  private static Column buildTimes() {
    return new LongColumn(3, Optional.empty(), new long[] {5, 3, 1});
  }

  private static VariantColumn finishVariant(ColumnBuilder builder, int groupCount) {
    return (VariantColumn) builder.build();
  }

  @Test
  public void testFirstVariant() {
    GroupedFirstAccumulator accumulator = new GroupedFirstAccumulator(TSDataType.VARIANT);
    accumulator.setGroupCount(2);
    accumulator.addInput(
        GROUP_IDS,
        new Column[] {buildVariantValues(), buildTimes()},
        AggregationMask.createSelectAll(3));

    VariantColumnBuilder resultBuilder = new VariantColumnBuilder(null, 2);
    accumulator.evaluateFinal(0, resultBuilder);
    accumulator.evaluateFinal(1, resultBuilder);
    VariantColumn result = finishVariant(resultBuilder, 2);

    // earliest time in group 0 is t3 (the INT64 row)
    assertEquals(TSDataType.INT64, result.getType(0));
    assertEquals(7L, result.getLong(0));
    assertEquals(TSDataType.TEXT, result.getType(1));
    assertEquals("a", result.getBinary(1).getStringValue(StandardCharsets.UTF_8));
  }

  @Test
  public void testFirstVariantIntermediateRoundTrip() {
    GroupedFirstAccumulator left = new GroupedFirstAccumulator(TSDataType.VARIANT);
    left.setGroupCount(2);
    left.addInput(
        GROUP_IDS,
        new Column[] {buildVariantValues(), buildTimes()},
        AggregationMask.createSelectAll(3));

    BinaryColumnBuilder intermediateBuilder = new BinaryColumnBuilder(null, 2);
    left.evaluateIntermediate(0, intermediateBuilder);
    left.evaluateIntermediate(1, intermediateBuilder);
    BinaryColumn intermediate = (BinaryColumn) intermediateBuilder.build();

    GroupedFirstAccumulator right = new GroupedFirstAccumulator(TSDataType.VARIANT);
    right.setGroupCount(2);
    right.addIntermediate(new int[] {0, 1}, intermediate);

    VariantColumnBuilder resultBuilder = new VariantColumnBuilder(null, 2);
    right.evaluateFinal(0, resultBuilder);
    right.evaluateFinal(1, resultBuilder);
    VariantColumn result = finishVariant(resultBuilder, 2);

    assertEquals(TSDataType.INT64, result.getType(0));
    assertEquals(7L, result.getLong(0));
    assertEquals(TSDataType.TEXT, result.getType(1));
    assertEquals("a", result.getBinary(1).getStringValue(StandardCharsets.UTF_8));
  }

  @Test
  public void testLastVariant() {
    GroupedLastAccumulator accumulator = new GroupedLastAccumulator(TSDataType.VARIANT);
    accumulator.setGroupCount(2);
    accumulator.addInput(
        GROUP_IDS,
        new Column[] {buildVariantValues(), buildTimes()},
        AggregationMask.createSelectAll(3));

    VariantColumnBuilder resultBuilder = new VariantColumnBuilder(null, 2);
    accumulator.evaluateFinal(0, resultBuilder);
    accumulator.evaluateFinal(1, resultBuilder);
    VariantColumn result = finishVariant(resultBuilder, 2);

    // latest time in group 0 is t5 (the INT32 row)
    assertEquals(TSDataType.INT32, result.getType(0));
    assertEquals(10, result.getInt(0));
    assertEquals(TSDataType.TEXT, result.getType(1));
  }

  @Test
  public void testModeVariant() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 4);
    builder
        .writeLong(5L)
        .writeInt(7)
        .writeLong(5L)
        .writeBinary(new Binary("x", StandardCharsets.UTF_8));
    Column values = builder.build();

    GroupedModeAccumulator accumulator = new GroupedModeAccumulator(TSDataType.VARIANT);
    accumulator.setGroupCount(2);
    accumulator.addInput(
        new int[] {0, 0, 0, 1}, new Column[] {values}, AggregationMask.createSelectAll(4));

    VariantColumnBuilder resultBuilder = new VariantColumnBuilder(null, 2);
    accumulator.evaluateFinal(0, resultBuilder);
    accumulator.evaluateFinal(1, resultBuilder);
    VariantColumn result = finishVariant(resultBuilder, 2);

    assertEquals(TSDataType.INT64, result.getType(0));
    assertEquals(5L, result.getLong(0));
    assertEquals(TSDataType.TEXT, result.getType(1));
    assertEquals("x", result.getBinary(1).getStringValue(StandardCharsets.UTF_8));
  }

  @Test
  public void testModeVariantIntermediateRoundTrip() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.writeInt(3).writeInt(3).writeLong(9L);
    Column values = builder.build();

    GroupedModeAccumulator left = new GroupedModeAccumulator(TSDataType.VARIANT);
    left.setGroupCount(2);
    left.addInput(new int[] {0, 0, 1}, new Column[] {values}, AggregationMask.createSelectAll(3));

    BinaryColumnBuilder intermediateBuilder = new BinaryColumnBuilder(null, 2);
    left.evaluateIntermediate(0, intermediateBuilder);
    left.evaluateIntermediate(1, intermediateBuilder);

    GroupedModeAccumulator right = new GroupedModeAccumulator(TSDataType.VARIANT);
    right.setGroupCount(2);
    right.addIntermediate(new int[] {0, 1}, intermediateBuilder.build());

    VariantColumnBuilder resultBuilder = new VariantColumnBuilder(null, 2);
    right.evaluateFinal(0, resultBuilder);
    right.evaluateFinal(1, resultBuilder);
    VariantColumn result = finishVariant(resultBuilder, 2);

    assertEquals(TSDataType.INT32, result.getType(0));
    assertEquals(3, result.getInt(0));
    assertEquals(TSDataType.INT64, result.getType(1));
    assertEquals(9L, result.getLong(1));
  }

  @Test
  public void testMaxByVariantXIntermediateRoundTrip() {
    // group 0: (x=INT32(7), y=1L), (x=INT64(42), y=2L)
    VariantColumnBuilder xBuilder = new VariantColumnBuilder(null, 2);
    xBuilder.writeInt(7).writeLong(42L);
    Column xColumn = xBuilder.build();
    Column yColumn = new LongColumn(2, Optional.empty(), new long[] {1L, 2L});

    GroupedMaxByAccumulator left =
        new GroupedMaxByAccumulator(TSDataType.VARIANT, TSDataType.INT64);
    left.setGroupCount(1);
    left.addInput(
        new int[] {0, 0}, new Column[] {xColumn, yColumn}, AggregationMask.createSelectAll(2));

    VariantColumn directResult = finishVariant(evaluateFinal(left, 1), 1);
    assertEquals(TSDataType.INT64, directResult.getType(0));
    assertEquals(42L, directResult.getLong(0));

    BinaryColumnBuilder intermediateBuilder = new BinaryColumnBuilder(null, 1);
    left.evaluateIntermediate(0, intermediateBuilder);

    GroupedMaxByAccumulator right =
        new GroupedMaxByAccumulator(TSDataType.VARIANT, TSDataType.INT64);
    right.setGroupCount(1);
    right.addIntermediate(new int[] {0}, intermediateBuilder.build());

    VariantColumn result = finishVariant(evaluateFinal(right, 1), 1);
    assertEquals(TSDataType.INT64, result.getType(0));
    assertEquals(42L, result.getLong(0));
  }

  @Test
  public void testMinByVariantXIntermediateRoundTrip() {
    VariantColumnBuilder xBuilder = new VariantColumnBuilder(null, 2);
    xBuilder.writeInt(7).writeLong(42L);
    Column xColumn = xBuilder.build();
    Column yColumn = new LongColumn(2, Optional.empty(), new long[] {1L, 2L});

    GroupedMinByAccumulator left =
        new GroupedMinByAccumulator(TSDataType.VARIANT, TSDataType.INT64);
    left.setGroupCount(1);
    left.addInput(
        new int[] {0, 0}, new Column[] {xColumn, yColumn}, AggregationMask.createSelectAll(2));

    VariantColumn directResult = finishVariant(evaluateFinal(left, 1), 1);
    assertEquals(TSDataType.INT32, directResult.getType(0));
    assertEquals(7, directResult.getInt(0));

    BinaryColumnBuilder intermediateBuilder = new BinaryColumnBuilder(null, 1);
    left.evaluateIntermediate(0, intermediateBuilder);

    GroupedMinByAccumulator right =
        new GroupedMinByAccumulator(TSDataType.VARIANT, TSDataType.INT64);
    right.setGroupCount(1);
    right.addIntermediate(new int[] {0}, intermediateBuilder.build());

    VariantColumn result = finishVariant(evaluateFinal(right, 1), 1);
    assertEquals(TSDataType.INT32, result.getType(0));
    assertEquals(7, result.getInt(0));
  }

  private static ColumnBuilder evaluateFinal(GroupedAccumulator accumulator, int groupCount) {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, groupCount);
    for (int i = 0; i < groupCount; i++) {
      accumulator.evaluateFinal(i, builder);
    }
    return builder;
  }

  @Test
  public void testModeVariantDistinguishesLogicalTypes() {
    // group 0: STRING('ABC') x2 + BLOB('ABC') x2 + INT32(7) x3: STRING and BLOB share payload
    // bytes but are distinct logical types, so INT32(7) is the mode of group 0
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 7);
    Binary abc = new Binary("ABC", StandardCharsets.UTF_8);
    builder.writeBinary(TSDataType.STRING, abc);
    builder.writeBinary(TSDataType.STRING, abc);
    builder.writeBinary(TSDataType.BLOB, abc);
    builder.writeBinary(TSDataType.BLOB, abc);
    builder.writeInt(7).writeInt(7).writeInt(7);
    Column values = builder.build();

    GroupedModeAccumulator accumulator = new GroupedModeAccumulator(TSDataType.VARIANT);
    accumulator.setGroupCount(1);
    accumulator.addInput(
        new int[] {0, 0, 0, 0, 0, 0, 0}, new Column[] {values}, AggregationMask.createSelectAll(7));

    VariantColumnBuilder resultBuilder = new VariantColumnBuilder(null, 1);
    accumulator.evaluateFinal(0, resultBuilder);
    VariantColumn result = finishVariant(resultBuilder, 1);
    assertEquals(TSDataType.INT32, result.getType(0));
    assertEquals(7, result.getInt(0));
  }

  @Test
  public void testFirstByVariantX() {
    VariantColumnBuilder xBuilder = new VariantColumnBuilder(null, 3);
    xBuilder.writeInt(10).writeLong(7L).writeBinary(new Binary("a", StandardCharsets.UTF_8));
    Column xColumn = xBuilder.build();
    Column yColumn = new LongColumn(3, Optional.empty(), new long[] {100, 100, 100});
    Column timeColumn = buildTimes();

    GroupedFirstByAccumulator accumulator =
        new GroupedFirstByAccumulator(TSDataType.VARIANT, TSDataType.INT64);
    accumulator.setGroupCount(2);
    accumulator.addInput(
        GROUP_IDS, new Column[] {xColumn, yColumn, timeColumn}, AggregationMask.createSelectAll(3));

    VariantColumnBuilder resultBuilder = new VariantColumnBuilder(null, 2);
    accumulator.evaluateFinal(0, resultBuilder);
    accumulator.evaluateFinal(1, resultBuilder);
    VariantColumn result = finishVariant(resultBuilder, 2);

    assertEquals(TSDataType.INT64, result.getType(0));
    assertEquals(7L, result.getLong(0));
    assertTrue(result.getPositionCount() == 2);
  }
}
