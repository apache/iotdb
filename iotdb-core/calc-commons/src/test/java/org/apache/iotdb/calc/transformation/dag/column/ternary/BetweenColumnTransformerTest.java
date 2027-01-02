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

package org.apache.iotdb.calc.transformation.dag.column.ternary;

import org.apache.iotdb.calc.transformation.dag.column.leaf.IdentityColumnTransformer;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.TimeColumn;
import org.apache.tsfile.read.common.type.Type;
import org.junit.Test;

import static org.apache.tsfile.read.common.type.BooleanType.BOOLEAN;
import static org.apache.tsfile.read.common.type.DoubleType.DOUBLE;
import static org.apache.tsfile.read.common.type.FloatType.FLOAT;
import static org.apache.tsfile.read.common.type.IntType.INT32;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.apache.tsfile.read.common.type.TimestampType.TIMESTAMP;
import static org.junit.Assert.assertEquals;

public class BetweenColumnTransformerTest {

  // 2^53 is the last long before doubles start to skip integers, 2^53 + 1 rounds to it
  private static final long EXACT = 1L << 53;
  private static final double TWO_POW_63 = 0x1p63;

  @Test
  public void testLongBoundsAbovePow53() {
    for (Type value : new Type[] {INT64, TIMESTAMP}) {
      for (Type bound : new Type[] {INT64, TIMESTAMP}) {
        assertBetween(true, value, EXACT + 1, bound, EXACT + 1, bound, EXACT + 1);
        assertBetween(false, value, EXACT + 1, bound, EXACT, bound, EXACT);
        assertBetween(false, value, EXACT, bound, EXACT + 1, bound, EXACT + 2);
        assertBetween(false, value, -EXACT - 1, bound, -EXACT, bound, 0L);
        assertBetween(true, value, Long.MIN_VALUE, bound, Long.MIN_VALUE, bound, Long.MAX_VALUE);
        assertBetween(
            false, value, Long.MAX_VALUE - 1, bound, Long.MAX_VALUE, bound, Long.MAX_VALUE);
      }
    }
  }

  @Test
  public void testLongValueWithFloatingPointBounds() {
    assertBetween(false, INT64, Long.MAX_VALUE, DOUBLE, TWO_POW_63, DOUBLE, TWO_POW_63);
    assertBetween(true, INT64, Long.MAX_VALUE, DOUBLE, 0.0, DOUBLE, TWO_POW_63);
    assertBetween(true, INT64, Long.MIN_VALUE, DOUBLE, -TWO_POW_63, DOUBLE, -TWO_POW_63);
    assertBetween(false, INT64, EXACT + 1, DOUBLE, 0.0, DOUBLE, (double) EXACT);
    assertBetween(false, TIMESTAMP, EXACT + 1, FLOAT, 0.0f, FLOAT, (float) EXACT);
    assertBetween(true, INT64, 2L, DOUBLE, 1.5, DOUBLE, 2.5);
    assertBetween(false, INT64, 2L, DOUBLE, 2.5, DOUBLE, 3.5);
    assertBetween(false, INT64, -2L, DOUBLE, -3.5, DOUBLE, -2.5);
    assertBetween(true, INT64, 2L, DOUBLE, Double.NEGATIVE_INFINITY, DOUBLE, 1e300);
  }

  @Test
  public void testFloatingPointValueWithLongBounds() {
    assertBetween(false, DOUBLE, (double) EXACT, INT64, EXACT + 1, INT64, EXACT + 2);
    assertBetween(false, DOUBLE, TWO_POW_63, INT64, 0L, INT64, Long.MAX_VALUE);
    assertBetween(true, DOUBLE, -TWO_POW_63, INT64, Long.MIN_VALUE, INT64, 0L);
    assertBetween(true, FLOAT, 2.5f, INT64, 2L, INT64, 3L);
    assertBetween(false, FLOAT, 2.5f, INT64, 3L, INT64, 4L);
  }

  @Test
  public void testMixedBoundTypes() {
    assertBetween(true, INT64, EXACT + 1, INT32, 1, INT64, EXACT + 1);
    assertBetween(false, INT64, EXACT + 1, INT32, 1, DOUBLE, (double) EXACT);
    assertBetween(true, INT32, 5, INT64, 5L, DOUBLE, 5.5);
    assertBetween(false, INT32, 1, INT64, 1L << 32, INT64, Long.MAX_VALUE);
  }

  @Test
  public void testNaNAndNegativeZeroOrderIsKept() {
    // Same as Double.compare: NaN is greater than everything, -0.0 is less than 0
    assertBetween(true, INT64, 1L, INT64, 1L, DOUBLE, Double.NaN);
    assertBetween(false, INT64, 1L, DOUBLE, Double.NaN, DOUBLE, Double.NaN);
    assertBetween(false, DOUBLE, Double.NaN, INT64, 1L, INT64, Long.MAX_VALUE);
    assertBetween(false, INT64, 0L, INT64, -1L, DOUBLE, -0.0);
    assertBetween(true, INT64, 0L, DOUBLE, -0.0, INT64, 0L);
  }

  @Test
  public void testNullsAndSelection() {
    Column values = column(INT64, EXACT + 1, null, EXACT + 1, EXACT + 1, EXACT + 1);
    Column mins = column(INT64, EXACT + 1, 0L, null, 0L, 0L);
    Column maxs = column(INT64, EXACT + 1, 1L, 1L, null, EXACT + 1);

    BetweenColumnTransformer between = between(false, INT64, values, INT64, mins, INT64, maxs);
    between.tryEvaluate();
    assertResult(between.getColumn(), true, null, null, null, true);

    between = between(false, INT64, values, INT64, mins, INT64, maxs);
    between.evaluateWithSelection(new boolean[] {true, true, true, true, false});
    assertResult(between.getColumn(), true, null, null, null, null);
  }

  private static void assertBetween(
      boolean expected,
      Type valueType,
      Object value,
      Type minType,
      Object min,
      Type maxType,
      Object max) {
    for (boolean isNotBetween : new boolean[] {false, true}) {
      BetweenColumnTransformer between =
          between(
              isNotBetween,
              valueType,
              column(valueType, value),
              minType,
              column(minType, min),
              maxType,
              column(maxType, max));
      between.tryEvaluate();
      assertEquals(
          String.format(
              "%s %s %sBETWEEN %s %s AND %s %s",
              valueType, value, isNotBetween ? "NOT " : "", minType, min, maxType, max),
          expected ^ isNotBetween,
          between.getColumn().getBoolean(0));
    }
  }

  private static BetweenColumnTransformer between(
      boolean isNotBetween,
      Type valueType,
      Column value,
      Type minType,
      Column min,
      Type maxType,
      Column max) {
    int size = value.getPositionCount();
    TsBlock block = new TsBlock(new TimeColumn(size, new long[size]), value, min, max);
    IdentityColumnTransformer first = new IdentityColumnTransformer(valueType, 0);
    IdentityColumnTransformer second = new IdentityColumnTransformer(minType, 1);
    IdentityColumnTransformer third = new IdentityColumnTransformer(maxType, 2);
    first.initFromTsBlock(block);
    second.initFromTsBlock(block);
    third.initFromTsBlock(block);
    BetweenColumnTransformer between =
        new BetweenColumnTransformer(BOOLEAN, first, second, third, isNotBetween);
    first.addReferenceCount();
    second.addReferenceCount();
    third.addReferenceCount();
    between.addReferenceCount();
    return between;
  }

  private static Column column(Type type, Object... values) {
    ColumnBuilder builder = type.createColumnBuilder(values.length);
    for (Object value : values) {
      if (value == null) {
        builder.appendNull();
      } else {
        builder.writeObject(value);
      }
    }
    return builder.build();
  }

  private static void assertResult(Column actual, Boolean... expected) {
    assertEquals(expected.length, actual.getPositionCount());
    for (int i = 0; i < expected.length; i++) {
      assertEquals("row " + i, expected[i], actual.isNull(i) ? null : actual.getBoolean(i));
    }
  }
}
