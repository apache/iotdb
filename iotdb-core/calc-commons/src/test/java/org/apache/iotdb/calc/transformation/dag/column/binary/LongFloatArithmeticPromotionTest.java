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

package org.apache.iotdb.calc.transformation.dag.column.binary;

import org.apache.iotdb.calc.transformation.dag.column.ColumnTransformer;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.read.common.block.column.DoubleColumn;
import org.apache.tsfile.read.common.block.column.FloatColumn;
import org.apache.tsfile.read.common.block.column.LongColumn;
import org.apache.tsfile.read.common.type.Type;
import org.junit.Test;

import java.util.Optional;

import static org.apache.tsfile.read.common.type.DoubleType.DOUBLE;
import static org.apache.tsfile.read.common.type.FloatType.FLOAT;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** INT64 mixed with FLOAT widens to DOUBLE before the operation, in either operand order. */
public class LongFloatArithmeticPromotionTest {

  private static final long LONG_VALUE = (1L << 24) + 1; // 16777217, not exact in FLOAT

  private static class FixedColumnTransformer extends ColumnTransformer {
    private final Column column;

    FixedColumnTransformer(Type type, Column column) {
      super(type);
      this.column = column;
      addReferenceCount();
    }

    @Override
    protected void evaluate() {
      initializeColumnCache(column);
    }

    @Override
    public void evaluateWithSelection(boolean[] selection) {
      initializeColumnCache(column);
    }

    @Override
    protected void checkType() {}
  }

  @Test
  public void testStaticTransformsPromoteToDouble() {
    assertEquals(
        (double) LONG_VALUE + 1.0,
        LongAdditionFloatColumnTransformer.transform(LONG_VALUE, 1.0f),
        0.0);
    assertEquals(
        1.0 + (double) LONG_VALUE,
        FloatAdditionLongColumnTransformer.transform(1.0f, LONG_VALUE),
        0.0);
    assertEquals(
        (double) LONG_VALUE - 1.0,
        LongSubtractionFloatColumnTransformer.transform(LONG_VALUE, 1.0f),
        0.0);
    assertEquals(
        1.0 - (double) LONG_VALUE,
        FloatSubtractionLongColumnTransformer.transform(1.0f, LONG_VALUE),
        0.0);
    assertEquals(
        (double) LONG_VALUE * 2.0,
        LongMultiplicationFloatColumnTransformer.transform(LONG_VALUE, 2.0f),
        0.0);
    assertEquals(
        2.0 * (double) LONG_VALUE,
        FloatMultiplicationLongColumnTransformer.transform(2.0f, LONG_VALUE),
        0.0);
    assertEquals(
        (double) LONG_VALUE / 2.0,
        LongDivisionFloatColumnTransformer.transform(LONG_VALUE, 2.0f),
        0.0);
    assertEquals(
        2.0 / (double) LONG_VALUE,
        FloatDivisionLongColumnTransformer.transform(2.0f, LONG_VALUE),
        0.0);
    assertEquals(
        (double) LONG_VALUE % 3.0,
        LongModulusFloatColumnTransformer.transform(LONG_VALUE, 3.0f),
        0.0);
    assertEquals(
        3.0 % (double) LONG_VALUE,
        FloatModulusLongColumnTransformer.transform(3.0f, LONG_VALUE),
        0.0);
  }

  @Test
  public void testTransformerWritesDoubleColumn() {
    Column longs = new LongColumn(1, Optional.empty(), new long[] {LONG_VALUE});
    Column floats = new FloatColumn(1, Optional.empty(), new float[] {1.0f});
    LongAdditionFloatColumnTransformer transformer =
        new LongAdditionFloatColumnTransformer(
            DOUBLE,
            new FixedColumnTransformer(INT64, longs),
            new FixedColumnTransformer(FLOAT, floats));
    transformer.addReferenceCount();
    transformer.tryEvaluate();

    Column result = transformer.getColumn();
    assertTrue(result instanceof DoubleColumn);
    assertEquals((double) LONG_VALUE + 1.0, result.getDouble(0), 0.0);
  }
}
