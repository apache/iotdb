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

import org.apache.iotdb.common.rpc.thrift.TAggregationType;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.column.DoubleColumnBuilder;
import org.apache.tsfile.read.common.block.column.LongColumn;
import org.apache.tsfile.read.common.block.column.LongColumnBuilder;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.junit.Test;

import java.util.Collections;
import java.util.List;

import static org.apache.iotdb.calc.execution.operator.source.relational.aggregation.AccumulatorFactory.createAccumulator;
import static org.junit.Assert.assertEquals;

/**
 * Aggregates whose values take part in a computation are built with the refined superType, so they
 * read the physical VariantColumn through the superType getters (e.g. INT64).
 */
public class VariantTypedAggregatorTest {

  /** The physical column is a VariantColumn; the symbols were refined to the INT64 superType. */
  private static Column variantColumn() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 4);
    builder.writeInt(5).writeLong(3L).appendNull().writeInt(7);
    return builder.build();
  }

  @Test
  public void testMinMaxReadVariantColumnThroughSuperType() {
    AggregationMask mask = AggregationMask.createSelectAll(4);

    MinAccumulator min = new MinAccumulator(TSDataType.INT64);
    min.addInput(new Column[] {variantColumn()}, mask);
    LongColumnBuilder minBuilder = new LongColumnBuilder(null, 1);
    min.evaluateFinal(minBuilder);
    assertEquals(3L, ((LongColumn) minBuilder.build()).getLong(0));

    MaxAccumulator max = new MaxAccumulator(TSDataType.INT64);
    max.addInput(new Column[] {variantColumn()}, mask);
    LongColumnBuilder maxBuilder = new LongColumnBuilder(null, 1);
    max.evaluateFinal(maxBuilder);
    assertEquals(7L, ((LongColumn) maxBuilder.build()).getLong(0));
  }

  @Test
  public void testSumAvgReadVariantColumnThroughSuperType() {
    AggregationMask mask = AggregationMask.createSelectAll(4);

    SumAccumulator sum = new SumAccumulator(TSDataType.INT64);
    sum.addInput(new Column[] {variantColumn()}, mask);
    DoubleColumnBuilder sumBuilder = new DoubleColumnBuilder(null, 1);
    sum.evaluateFinal(sumBuilder);
    assertEquals(15.0, sumBuilder.build().getDouble(0), 0.0);

    AvgAccumulator avg = new AvgAccumulator(TSDataType.INT64);
    avg.addInput(new Column[] {variantColumn()}, mask);
    DoubleColumnBuilder avgBuilder = new DoubleColumnBuilder(null, 1);
    avg.evaluateFinal(avgBuilder);
    assertEquals(5.0, avgBuilder.build().getDouble(0), 0.0);
  }

  @Test
  public void testCountDistinctHashesVariantColumnBySuperType() {
    // 5 (INT32) and 5 (INT64) are the same value under the INT64 superType, so count is 2
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 4);
    builder.writeInt(5).writeLong(5L).writeLong(7L).appendNull();
    Column values = builder.build();

    TableAccumulator accumulator =
        createAccumulator(
            "count",
            TAggregationType.COUNT,
            List.of(TSDataType.INT64),
            List.of(new SymbolReference("v")),
            Collections.emptyMap(),
            true,
            false,
            null,
            Collections.emptySet(),
            true,
            null);
    accumulator.addInput(new Column[] {values}, AggregationMask.createSelectAll(4));

    LongColumnBuilder resultBuilder = new LongColumnBuilder(null, 1);
    accumulator.evaluateFinal(resultBuilder);
    assertEquals(2L, ((LongColumn) resultBuilder.build()).getLong(0));
  }
}
