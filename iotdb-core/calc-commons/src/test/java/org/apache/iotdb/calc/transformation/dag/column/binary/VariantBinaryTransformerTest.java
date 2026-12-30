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
import org.apache.iotdb.calc.transformation.dag.column.unary.scalar.UpperColumnTransformer;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.column.BooleanColumn;
import org.apache.tsfile.read.common.block.column.LongColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.time.ZoneId;
import java.util.Optional;

import static org.apache.tsfile.read.common.type.BooleanType.BOOLEAN;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.apache.tsfile.read.common.type.StringType.STRING;
import static org.apache.tsfile.read.common.type.VariantType.VARIANT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Binary/unary expression transformers read a VariantColumn through the declared superType: the
 * symbol type is refined to INT64/TEXT while the physical column stays a VariantColumn.
 */
public class VariantBinaryTransformerTest {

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

  private static Column variantNumericColumn() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.writeInt(5).writeLong(10L).appendNull();
    return builder.build();
  }

  @Test
  public void testComparisonReadsVariantColumnThroughSuperType() {
    Column values = variantNumericColumn();
    Column literal = new LongColumn(3, Optional.empty(), new long[] {7, 7, 7});

    CompareGreaterThanColumnTransformer compare =
        new CompareGreaterThanColumnTransformer(
            BOOLEAN,
            new FixedColumnTransformer(INT64, values),
            new FixedColumnTransformer(INT64, literal));
    compare.addReferenceCount();
    compare.tryEvaluate();

    Column result = compare.getColumn();
    assertTrue(result instanceof BooleanColumn);
    // INT32 5 > 7 is false; INT64 10 > 7 is true; null stays null
    assertEquals(false, result.getBoolean(0));
    assertEquals(true, result.getBoolean(1));
    assertTrue(result.isNull(2));
  }

  @Test
  public void testEqualityReadsVariantColumnThroughSuperType() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.writeInt(42).writeLong(42L).writeLong(41L);
    Column values = builder.build();
    Column literal = new LongColumn(3, Optional.empty(), new long[] {42, 42, 42});

    CompareEqualToColumnTransformer compare =
        new CompareEqualToColumnTransformer(
            BOOLEAN,
            new FixedColumnTransformer(INT64, values),
            new FixedColumnTransformer(INT64, literal));
    compare.addReferenceCount();
    compare.tryEvaluate();

    Column result = compare.getColumn();
    // INT32 42 and INT64 42 are equal under the INT64 superType
    assertEquals(true, result.getBoolean(0));
    assertEquals(true, result.getBoolean(1));
    assertEquals(false, result.getBoolean(2));
  }

  @Test
  public void testArithmeticAdditionReadsVariantColumnThroughSuperType() {
    Column values = variantNumericColumn();
    Column literal = new LongColumn(3, Optional.empty(), new long[] {3, 3, 3});

    ColumnTransformer addition =
        ArithmeticColumnTransformerApi.getAdditionTransformer(
            new FixedColumnTransformer(INT64, values),
            new FixedColumnTransformer(INT64, literal),
            ZoneId.systemDefault());
    addition.addReferenceCount();
    addition.tryEvaluate();

    Column result = addition.getColumn();
    assertEquals(8L, result.getLong(0));
    assertEquals(13L, result.getLong(1));
    assertTrue(result.isNull(2));
  }

  @Test
  public void testStringFunctionReadsVariantColumnThroughSuperType() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2);
    builder.writeBinary(TSDataType.TEXT, new Binary("ab", StandardCharsets.UTF_8));
    builder.writeBinary(TSDataType.TEXT, new Binary("cd", StandardCharsets.UTF_8));
    Column values = builder.build();

    UpperColumnTransformer upper =
        new UpperColumnTransformer(STRING, new FixedColumnTransformer(STRING, values));
    upper.addReferenceCount();
    upper.tryEvaluate();

    Column result = upper.getColumn();
    assertEquals("AB", result.getBinary(0).getStringValue(StandardCharsets.UTF_8));
    assertEquals("CD", result.getBinary(1).getStringValue(StandardCharsets.UTF_8));
  }

  @Test
  public void testOrderingKeepsOperatorSpecificTypeCheck() {
    FixedColumnTransformer left = new FixedColumnTransformer(VARIANT, variantNumericColumn());
    FixedColumnTransformer right =
        new FixedColumnTransformer(
            INT64, new LongColumn(3, Optional.empty(), new long[] {7, 7, 7}));
    CompareGreaterThanColumnTransformer compare =
        new CompareGreaterThanColumnTransformer(BOOLEAN, left, right);
    assertEquals(VARIANT, compare.getLeftTransformer().getType());

    Column booleans = new BooleanColumn(3, Optional.empty(), new boolean[] {true, false, true});
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            new CompareGreaterThanColumnTransformer(
                BOOLEAN, left, new FixedColumnTransformer(BOOLEAN, booleans)));
  }
}
