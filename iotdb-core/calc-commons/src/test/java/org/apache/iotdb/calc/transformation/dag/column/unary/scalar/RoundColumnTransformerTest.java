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

package org.apache.iotdb.calc.transformation.dag.column.unary.scalar;

import org.apache.iotdb.calc.transformation.dag.column.leaf.IdentityColumnTransformer;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.block.column.DoubleColumn;
import org.apache.tsfile.read.common.block.column.IntColumn;
import org.apache.tsfile.read.common.type.DoubleType;
import org.apache.tsfile.read.common.type.IntType;
import org.junit.Test;

import java.util.Optional;

import static org.junit.Assert.assertEquals;

public class RoundColumnTransformerTest {

  // {x, places, expected round(x, places)}
  private static final double[][] CASES = {
    {12.34, 2, 12.34},
    {123.456, 1, 123.5},
    {123.456, -1, 120.0},
    {2.5, 0, 2.0},
    {-2.5, 0, -2.0},
    {Double.NaN, 2, Double.NaN},
    {Double.POSITIVE_INFINITY, 2, Double.POSITIVE_INFINITY},
    // x * 10^places overflows
    {1.0E300, 10, 1.0E300},
    {1.0E290, 20, 1.0E290},
    {Double.MAX_VALUE, 1, Double.MAX_VALUE},
    // 10^places is Infinity or 0.0
    {123.456, 400, 123.456},
    {123.456, 309, 123.456},
    {123.456, -400, 0.0},
    {123.456, -324, 0.0},
    {Double.MIN_VALUE, 1074, Double.MIN_VALUE},
    {123.456, Integer.MAX_VALUE, 123.456},
    {123.456, Integer.MIN_VALUE, 0.0},
    // places beyond the exact range of 10^places must not move values that need no rounding
    {295.197, 18, 295.197},
    {11.823, 20, 11.823},
    {0.007, 23, 0.007},
    {123.456, 30, 123.456},
    {1.2345E-30, 32, 1.23E-30},
  };

  @Test
  public void testLiteralPlaces() {
    for (double[] c : CASES) {
      RoundFunctionColumnTransformer round =
          new RoundFunctionColumnTransformer(
              DoubleType.getInstance(),
              new IdentityColumnTransformer(DoubleType.getInstance(), 0),
              (int) c[1]);
      ColumnBuilder builder = DoubleType.getInstance().createColumnBuilder(1);
      round.doTransform(new DoubleColumn(1, Optional.empty(), new double[] {c[0]}), builder);
      assertEquals(
          "round(" + c[0] + ", " + (int) c[1] + ")", c[2], builder.build().getDouble(0), 0);
    }
  }

  @Test
  public void testColumnPlaces() {
    int n = CASES.length;
    double[] values = new double[n];
    int[] places = new int[n];
    for (int i = 0; i < n; i++) {
      values[i] = CASES[i][0];
      places[i] = (int) CASES[i][1];
    }
    RoundColumnTransformer round =
        new RoundColumnTransformer(
            DoubleType.getInstance(),
            new IdentityColumnTransformer(DoubleType.getInstance(), 0),
            new IdentityColumnTransformer(IntType.getInstance(), 1));
    ColumnBuilder builder = DoubleType.getInstance().createColumnBuilder(n);
    round.doTransform(
        new DoubleColumn(n, Optional.empty(), values),
        new IntColumn(n, Optional.empty(), places),
        builder,
        n);
    Column result = builder.build();
    for (int i = 0; i < n; i++) {
      assertEquals(
          "round(" + values[i] + ", " + places[i] + ")", CASES[i][2], result.getDouble(i), 0);
    }
  }
}
