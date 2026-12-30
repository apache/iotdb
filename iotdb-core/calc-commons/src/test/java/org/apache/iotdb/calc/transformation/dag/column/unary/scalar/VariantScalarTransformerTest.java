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
import org.apache.iotdb.calc.transformation.dag.column.unary.IsNullColumnTransformer;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.read.common.block.column.LongColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.read.common.type.Type;
import org.junit.Test;

import java.util.Optional;

import static org.apache.tsfile.read.common.type.BooleanType.BOOLEAN;
import static org.apache.tsfile.read.common.type.DoubleType.DOUBLE;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.apache.tsfile.read.common.type.VariantType.VARIANT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class VariantScalarTransformerTest {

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
  public void testSinDispatchesOnDeclaredType() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2);
    builder.writeInt(1).writeLong(2L);
    Column variantColumn = builder.build();

    // The symbol type was refined to the INT64 superType while the column stays a VariantColumn
    SinColumnTransformer sin =
        new SinColumnTransformer(DOUBLE, new FixedColumnTransformer(INT64, variantColumn));
    sin.addReferenceCount();
    sin.tryEvaluate();

    Column result = sin.getColumn();
    assertEquals(Math.sin(1), result.getDouble(0), 1e-9);
    assertEquals(Math.sin(2.0), result.getDouble(1), 1e-9);
  }

  @Test
  public void testIsNullDoesNotRequireVariantSuperType() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2);
    builder.writeInt(1).appendNull();
    IsNullColumnTransformer isNull =
        new IsNullColumnTransformer(
            BOOLEAN, new FixedColumnTransformer(VARIANT, builder.build()), false);
    isNull.addReferenceCount();
    isNull.tryEvaluate();

    Column result = isNull.getColumn();
    assertFalse(result.getBoolean(0));
    assertTrue(result.getBoolean(1));
  }

  @Test
  public void testSelectionPathDispatchesOnDeclaredType() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2);
    builder.writeDouble(1.5).writeDouble(2.5);
    Column variantColumn = builder.build();

    AbsColumnTransformer abs =
        new AbsColumnTransformer(DOUBLE, new FixedColumnTransformer(DOUBLE, variantColumn));
    abs.addReferenceCount();
    abs.evaluateWithSelection(new boolean[] {true, false});

    Column result = abs.getColumn();
    assertEquals(1.5, result.getDouble(0), 0.0);
    assertEquals(2, result.getPositionCount());
  }

  @Test
  public void testAllNullVariantColumnAdaptsThroughEncoding() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2);
    builder.appendNull().appendNull();
    // An all-null VARIANT block is returned as a RunLengthEncodedColumn wrapping a VariantColumn
    Column allNullColumn = builder.build();

    SinColumnTransformer sin =
        new SinColumnTransformer(DOUBLE, new FixedColumnTransformer(INT64, allNullColumn));
    sin.addReferenceCount();
    sin.tryEvaluate();

    Column result = sin.getColumn();
    assertEquals(2, result.getPositionCount());
    assertTrue(result.isNull(0));
    assertTrue(result.isNull(1));
  }

  @Test
  public void testBinaryBitwiseDispatchesOnDeclaredType() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2);
    builder.writeInt(1).writeLong(2L);
    Column variantColumn = builder.build();
    Column shiftColumn = new LongColumn(2, Optional.empty(), new long[] {1, 2});

    BitwiseLeftShift2ColumnTransformer shift =
        new BitwiseLeftShift2ColumnTransformer(
            INT64,
            new FixedColumnTransformer(INT64, variantColumn),
            new FixedColumnTransformer(INT64, shiftColumn));
    shift.addReferenceCount();
    shift.tryEvaluate();

    Column result = shift.getColumn();
    assertEquals(2L, result.getLong(0));
    assertEquals(8L, result.getLong(1));
  }
}
