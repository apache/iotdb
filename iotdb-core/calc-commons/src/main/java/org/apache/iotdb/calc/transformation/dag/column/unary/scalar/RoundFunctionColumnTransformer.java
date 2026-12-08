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

import org.apache.iotdb.calc.transformation.dag.column.ColumnTransformer;
import org.apache.iotdb.calc.transformation.dag.column.unary.UnaryColumnTransformer;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.type.Type;

import java.math.BigDecimal;
import java.math.RoundingMode;

public class RoundFunctionColumnTransformer extends UnaryColumnTransformer {

  protected int places;

  public RoundFunctionColumnTransformer(
      Type returnType, ColumnTransformer childColumnTransformer, int places) {
    super(returnType, childColumnTransformer);
    this.places = places;
  }

  @Override
  protected void doTransform(Column column, ColumnBuilder columnBuilder) {
    Type sourceType = childColumnTransformer.getType();
    for (int i = 0, n = column.getPositionCount(); i < n; i++) {
      if (!column.isNull(i)) {
        transform(column, columnBuilder, sourceType, i);
      } else {
        columnBuilder.appendNull();
      }
    }
  }

  @Override
  protected void doTransform(Column column, ColumnBuilder columnBuilder, boolean[] selection) {
    Type sourceType = childColumnTransformer.getType();
    for (int i = 0, n = column.getPositionCount(); i < n; i++) {
      if (selection[i] && !column.isNull(i)) {
        transform(column, columnBuilder, sourceType, i);
      } else {
        columnBuilder.appendNull();
      }
    }
  }

  private void transform(Column column, ColumnBuilder columnBuilder, Type sourceType, int i) {
    columnBuilder.writeDouble(round(sourceType.getDouble(column, i), places));
  }

  /**
   * Rounds {@code value} to {@code places} decimal places, half to even.
   *
   * <p>{@code rint(value * 10^places) / 10^places} is used while {@code 10^places} is exact and the
   * scaled value still has a fractional part. Otherwise the product could overflow, {@code
   * 10^places} could become Infinity or 0, or the multiply/divide round trip could shift digits
   * that need no rounding, so the exact decimal value is rounded instead.
   */
  public static double round(double value, int places) {
    // A finite double has at most 1074 fractional digits.
    if (!Double.isFinite(value) || value == 0 || places > 1074) {
      return value;
    }
    // |value| < 10^309, so it always rounds to zero.
    if (places < -308) {
      return Math.copySign(0.0, value);
    }
    if (places >= -22 && places <= 22) {
      double scale = Math.pow(10, places);
      double scaled = value * scale;
      if (Math.abs(scaled) < 0x1p52) {
        return Math.rint(scaled) / scale;
      }
    }
    return new BigDecimal(value).setScale(places, RoundingMode.HALF_EVEN).doubleValue();
  }
}
