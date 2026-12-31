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

import org.apache.tsfile.block.column.Column;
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

public class VariantAccumulatorTest {

  @Test
  public void testFirstAccumulatorKeepsRawVariantValue() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2);
    builder.writeLong(42L).writeInt(7);
    Column valueColumn = builder.build();
    Column timeColumn = new LongColumn(2, Optional.empty(), new long[] {5, 3});

    FirstAccumulator accumulator = new FirstAccumulator(TSDataType.VARIANT, false);
    accumulator.addInput(
        new Column[] {valueColumn, timeColumn}, AggregationMask.createSelectAll(2));

    VariantColumnBuilder output = new VariantColumnBuilder(null, 1);
    accumulator.evaluateFinal(output);
    VariantColumn result = (VariantColumn) output.build();
    assertEquals(TSDataType.INT32, result.getType(0));
    assertEquals(7, result.getInt(0));
  }

  @Test
  public void testFirstAccumulatorVariantIntermediateRoundTrip() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 1);
    builder.writeLong(42L);
    Column valueColumn = builder.build();
    Column timeColumn = new LongColumn(1, Optional.empty(), new long[] {5});

    FirstAccumulator left = new FirstAccumulator(TSDataType.VARIANT, false);
    left.addInput(new Column[] {valueColumn, timeColumn}, AggregationMask.createSelectAll(1));
    BinaryColumnBuilder intermediate = new BinaryColumnBuilder(null, 1);
    left.evaluateIntermediate(intermediate);
    Column intermediateColumn = intermediate.build();

    FirstAccumulator right = new FirstAccumulator(TSDataType.VARIANT, false);
    right.addIntermediate(intermediateColumn);

    VariantColumnBuilder output = new VariantColumnBuilder(null, 1);
    right.evaluateFinal(output);
    VariantColumn result = (VariantColumn) output.build();
    assertEquals(TSDataType.INT64, result.getType(0));
    assertEquals(42L, result.getLong(0));
  }

  @Test
  public void testLastAccumulatorVariantIntermediateRoundTrip() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2);
    builder.writeInt(7).writeLong(42L);
    Column valueColumn = builder.build();
    Column timeColumn = new LongColumn(2, Optional.empty(), new long[] {1, 2});

    LastAccumulator left = new LastAccumulator(TSDataType.VARIANT);
    left.addInput(new Column[] {valueColumn, timeColumn}, AggregationMask.createSelectAll(2));
    BinaryColumnBuilder intermediate = new BinaryColumnBuilder(null, 1);
    left.evaluateIntermediate(intermediate);

    LastAccumulator right = new LastAccumulator(TSDataType.VARIANT);
    right.addIntermediate(intermediate.build());

    VariantColumnBuilder output = new VariantColumnBuilder(null, 1);
    right.evaluateFinal(output);
    VariantColumn result = (VariantColumn) output.build();
    assertEquals(TSDataType.INT64, result.getType(0));
    assertEquals(42L, result.getLong(0));
  }

  @Test
  public void testModeAccumulatorVariantKeys() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.writeLong(5L).writeInt(7).writeLong(5L);
    Column valueColumn = builder.build();

    TableModeAccumulator accumulator = new TableModeAccumulator(TSDataType.VARIANT);
    accumulator.addInput(new Column[] {valueColumn}, AggregationMask.createSelectAll(3));

    VariantColumnBuilder output = new VariantColumnBuilder(null, 1);
    accumulator.evaluateFinal(output);
    VariantColumn result = (VariantColumn) output.build();
    assertEquals(TSDataType.INT64, result.getType(0));
    assertEquals(5L, result.getLong(0));
  }

  @Test
  public void testModeAccumulatorVariantIntermediateRoundTrip() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2);
    builder.writeInt(3).writeInt(3);
    Column valueColumn = builder.build();

    TableModeAccumulator left = new TableModeAccumulator(TSDataType.VARIANT);
    left.addInput(new Column[] {valueColumn}, AggregationMask.createSelectAll(2));
    BinaryColumnBuilder intermediate = new BinaryColumnBuilder(null, 1);
    left.evaluateIntermediate(intermediate);
    Column intermediateColumn = intermediate.build();

    TableModeAccumulator right = new TableModeAccumulator(TSDataType.VARIANT);
    right.addIntermediate((BinaryColumn) intermediateColumn);

    VariantColumnBuilder output = new VariantColumnBuilder(null, 1);
    right.evaluateFinal(output);
    VariantColumn result = (VariantColumn) output.build();
    assertEquals(TSDataType.INT32, result.getType(0));
    assertEquals(3, result.getInt(0));
  }

  @Test
  public void testModeAccumulatorVariantDistinguishesLogicalTypes() {
    // 2 STRING('ABC') and 2 BLOB(X'414243') carry the same bytes but distinct logical types; they
    // must not be counted together, so INT32(7) x3 is the mode.
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 7);
    Binary abc = new Binary("ABC", StandardCharsets.UTF_8);
    builder.writeBinary(TSDataType.STRING, abc);
    builder.writeBinary(TSDataType.STRING, abc);
    builder.writeBinary(TSDataType.BLOB, abc);
    builder.writeBinary(TSDataType.BLOB, abc);
    builder.writeInt(7).writeInt(7).writeInt(7);
    Column valueColumn = builder.build();

    TableModeAccumulator accumulator = new TableModeAccumulator(TSDataType.VARIANT);
    accumulator.addInput(new Column[] {valueColumn}, AggregationMask.createSelectAll(7));

    VariantColumnBuilder output = new VariantColumnBuilder(null, 1);
    accumulator.evaluateFinal(output);
    VariantColumn result = (VariantColumn) output.build();
    assertEquals(TSDataType.INT32, result.getType(0));
    assertEquals(7, result.getInt(0));
  }

  @Test
  public void testModeAccumulatorVariantDistinguishesLogicalTypesIntermediateRoundTrip() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 7);
    Binary abc = new Binary("ABC", StandardCharsets.UTF_8);
    builder.writeBinary(TSDataType.STRING, abc);
    builder.writeBinary(TSDataType.STRING, abc);
    builder.writeBinary(TSDataType.BLOB, abc);
    builder.writeBinary(TSDataType.BLOB, abc);
    builder.writeInt(7).writeInt(7).writeInt(7);
    Column valueColumn = builder.build();

    TableModeAccumulator left = new TableModeAccumulator(TSDataType.VARIANT);
    left.addInput(new Column[] {valueColumn}, AggregationMask.createSelectAll(7));
    BinaryColumnBuilder intermediate = new BinaryColumnBuilder(null, 1);
    left.evaluateIntermediate(intermediate);

    TableModeAccumulator right = new TableModeAccumulator(TSDataType.VARIANT);
    right.addIntermediate((BinaryColumn) intermediate.build());

    VariantColumnBuilder output = new VariantColumnBuilder(null, 1);
    right.evaluateFinal(output);
    VariantColumn result = (VariantColumn) output.build();
    assertEquals(TSDataType.INT32, result.getType(0));
    assertEquals(7, result.getInt(0));
  }

  @Test
  public void testModeAccumulatorVariantDistinguishesDateAndInt32() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 5);
    builder.writeInt(TSDataType.DATE, 20260101);
    builder.writeInt(TSDataType.DATE, 20260101);
    builder.writeInt(20260101).writeInt(20260101).writeInt(20260101);
    Column valueColumn = builder.build();

    TableModeAccumulator accumulator = new TableModeAccumulator(TSDataType.VARIANT);
    accumulator.addInput(new Column[] {valueColumn}, AggregationMask.createSelectAll(5));

    VariantColumnBuilder output = new VariantColumnBuilder(null, 1);
    accumulator.evaluateFinal(output);
    VariantColumn result = (VariantColumn) output.build();
    assertEquals(TSDataType.INT32, result.getType(0));
    assertEquals(20260101, result.getInt(0));
  }
}
