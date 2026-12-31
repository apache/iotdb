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
import org.apache.iotdb.commons.exception.SemanticException;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.read.common.block.column.DictionaryColumn;
import org.apache.tsfile.read.common.block.column.NullColumn;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.time.ZoneId;

import static org.apache.tsfile.read.common.type.BinaryType.TEXT;
import static org.apache.tsfile.read.common.type.DoubleType.DOUBLE;
import static org.apache.tsfile.read.common.type.IntType.INT32;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.apache.tsfile.read.common.type.VariantType.VARIANT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class VariantCastTransformerTest {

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

  private static Column buildMixedVariantColumn() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.writeInt(42).writeBinary(new Binary("RUN", StandardCharsets.UTF_8)).appendNull();
    return builder.build();
  }

  @Test
  public void testCastMixedVariantToText() {
    Column variantColumn = buildMixedVariantColumn();

    CastFunctionColumnTransformer cast =
        new CastFunctionColumnTransformer(
            TEXT, new FixedColumnTransformer(VARIANT, variantColumn), ZoneId.systemDefault());
    cast.addReferenceCount();
    cast.tryEvaluate();

    Column result = cast.getColumn();
    assertEquals(3, result.getPositionCount());
    assertEquals("42", result.getBinary(0).getStringValue(StandardCharsets.UTF_8));
    assertEquals("RUN", result.getBinary(1).getStringValue(StandardCharsets.UTF_8));
    assertTrue(result.isNull(2));
  }

  @Test
  public void testTryCastMixedVariantToDouble() {
    Column variantColumn = buildMixedVariantColumn();

    TryCastFunctionColumnTransformer cast =
        new TryCastFunctionColumnTransformer(
            DOUBLE, new FixedColumnTransformer(VARIANT, variantColumn), ZoneId.systemDefault());
    cast.addReferenceCount();
    cast.tryEvaluate();

    Column result = cast.getColumn();
    assertEquals(3, result.getPositionCount());
    assertEquals(42.0, result.getDouble(0), 0.0);
    assertTrue(result.isNull(1)); // "RUN" is not convertible
    assertTrue(result.isNull(2));
  }

  @Test
  public void testCastOnVariantPropagatesFailure() {
    // Plain CAST keeps its non-TRY semantics: an unconvertible row fails the query.
    Column variantColumn = buildMixedVariantColumn();

    CastFunctionColumnTransformer cast =
        new CastFunctionColumnTransformer(
            DOUBLE, new FixedColumnTransformer(VARIANT, variantColumn), ZoneId.systemDefault());
    cast.addReferenceCount();
    assertThrows(SemanticException.class, cast::tryEvaluate);
  }

  @Test
  public void testTryCastRefinedSuperTypeWithNumericRows() {
    // The symbol type was refined to the INT64 superType; the column stays a VariantColumn.
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2);
    builder.writeInt(5).writeLong(1L << 40);
    Column variantColumn = builder.build();

    TryCastFunctionColumnTransformer cast =
        new TryCastFunctionColumnTransformer(
            INT32, new FixedColumnTransformer(INT64, variantColumn), ZoneId.systemDefault());
    cast.addReferenceCount();
    cast.tryEvaluate();

    Column result = cast.getColumn();
    assertEquals(5, result.getInt(0));
    assertTrue(result.isNull(1)); // 2^40 overflows INT32
  }

  @Test
  public void testVariantCastWithSelection() {
    Column variantColumn = buildMixedVariantColumn();

    TryCastFunctionColumnTransformer cast =
        new TryCastFunctionColumnTransformer(
            DOUBLE, new FixedColumnTransformer(VARIANT, variantColumn), ZoneId.systemDefault());
    cast.addReferenceCount();
    cast.evaluateWithSelection(new boolean[] {true, false, false});

    Column result = cast.getColumn();
    assertEquals(3, result.getPositionCount());
    assertEquals(42.0, result.getDouble(0), 0.0);
    assertTrue(result.isNull(1));
  }

  @Test
  public void testCastOnRleWrappedVariantColumn() {
    // A single repeated variant value comes as an RLE column wrapping the VariantColumn.
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 1);
    builder.writeBinary(new Binary("RUN", StandardCharsets.UTF_8));
    Column rleColumn = new RunLengthEncodedColumn(builder.build(), 3);

    TryCastFunctionColumnTransformer cast =
        new TryCastFunctionColumnTransformer(
            DOUBLE, new FixedColumnTransformer(VARIANT, rleColumn), ZoneId.systemDefault());
    cast.addReferenceCount();
    cast.tryEvaluate();

    Column result = cast.getColumn();
    assertEquals(3, result.getPositionCount());
    // the row-level type of the wrapped value drives the cast: TEXT is not convertible to DOUBLE
    assertTrue(result.isNull(0));
    assertTrue(result.isNull(1));
    assertTrue(result.isNull(2));
  }

  @Test
  public void testCastRleWrappedNumericVariantToText() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 1);
    builder.writeInt(42);
    Column rleColumn = new RunLengthEncodedColumn(builder.build(), 2);

    CastFunctionColumnTransformer cast =
        new CastFunctionColumnTransformer(
            TEXT, new FixedColumnTransformer(INT64, rleColumn), ZoneId.systemDefault());
    cast.addReferenceCount();
    cast.tryEvaluate();

    Column result = cast.getColumn();
    assertEquals(2, result.getPositionCount());
    assertEquals("42", result.getBinary(0).getStringValue(StandardCharsets.UTF_8));
    assertEquals("42", result.getBinary(1).getStringValue(StandardCharsets.UTF_8));
  }

  @Test
  public void testCastDictionaryWrappedVariantToText() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2);
    builder.writeInt(7).writeLong(42L);
    Column dictionaryColumn = DictionaryColumn.create(2, builder.build(), new int[] {1, 0});

    CastFunctionColumnTransformer cast =
        new CastFunctionColumnTransformer(
            TEXT, new FixedColumnTransformer(VARIANT, dictionaryColumn), ZoneId.systemDefault());
    cast.addReferenceCount();
    cast.tryEvaluate();

    Column result = cast.getColumn();
    assertEquals("42", result.getBinary(0).getStringValue(StandardCharsets.UTF_8));
    assertEquals("7", result.getBinary(1).getStringValue(StandardCharsets.UTF_8));
  }

  @Test
  public void testCastNullColumnDoesNotReadItsDataType() {
    Column nullColumn = new NullColumn(2);
    CastFunctionColumnTransformer cast =
        new CastFunctionColumnTransformer(
            DOUBLE, new FixedColumnTransformer(DOUBLE, nullColumn), ZoneId.systemDefault());
    cast.addReferenceCount();
    cast.tryEvaluate();

    Column result = cast.getColumn();
    assertEquals(2, result.getPositionCount());
    assertTrue(result.isNull(0));
    assertTrue(result.isNull(1));
  }
}
