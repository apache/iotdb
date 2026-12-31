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

package org.apache.iotdb.calc.execution.operator.process.fill;

import org.apache.iotdb.calc.execution.operator.process.fill.constant.VariantConstantFill;
import org.apache.iotdb.calc.execution.operator.process.fill.linear.VariantLinearFill;
import org.apache.iotdb.calc.execution.operator.process.fill.next.VariantNextFill;
import org.apache.iotdb.calc.execution.operator.process.fill.previous.VariantPreviousFill;
import org.apache.iotdb.calc.plan.planner.CommonOperatorUtils;
import org.apache.iotdb.calc.utils.TypeServices;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BinaryLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LongLiteral;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.column.IntColumn;
import org.apache.tsfile.read.common.block.column.IntColumnBuilder;
import org.apache.tsfile.read.common.block.column.LongColumn;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.time.ZoneId;
import java.util.List;
import java.util.Optional;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class VariantFillTest {

  private static final Type VARIANT_TYPE = Type.fromTsDataType(TSDataType.VARIANT);

  private static Column buildVariantColumn() {
    // INT32 10, NULL, INT64 7, NULL
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 4);
    builder.writeInt(10).appendNull().writeLong(7L).appendNull();
    return builder.build();
  }

  @Test
  public void testPreviousFillKeepsRowLevelTypes() {
    Column values = buildVariantColumn();
    Column times = new LongColumn(4, Optional.empty(), new long[] {1, 2, 3, 4});

    IFill fill = TypeServices.PREVIOUS_FILL_SERVICE.call(VARIANT_TYPE).apply(null);
    assertTrue(fill instanceof VariantPreviousFill);
    Column result = fill.fill(times, values);

    assertEquals(TSDataType.INT32, result.getTsPrimitiveType(0).getDataType());
    assertEquals(10, result.getInt(0));
    // filled row keeps the previous value with its INT32 logical type
    assertEquals(TSDataType.INT32, result.getTsPrimitiveType(1).getDataType());
    assertEquals(10, result.getInt(1));
    assertEquals(TSDataType.INT64, result.getTsPrimitiveType(2).getDataType());
    assertEquals(7L, result.getLong(2));
    assertEquals(TSDataType.INT64, result.getTsPrimitiveType(3).getDataType());
    assertEquals(7L, result.getLong(3));
  }

  @Test
  public void testPreviousFillAllNullBlockUsesPreviousValue() {
    IFill fill = TypeServices.PREVIOUS_FILL_SERVICE.call(VARIANT_TYPE).apply(null);
    Column times = new LongColumn(4, Optional.empty(), new long[] {1, 2, 3, 4});

    VariantColumnBuilder first = new VariantColumnBuilder(null, 1);
    first.writeBinary(TSDataType.TEXT, new Binary("a", StandardCharsets.UTF_8));
    Column result = fill.fill(new LongColumn(1, Optional.empty(), new long[] {1}), first.build());
    assertEquals(TSDataType.TEXT, result.getTsPrimitiveType(0).getDataType());

    VariantColumnBuilder allNull = new VariantColumnBuilder(null, 4);
    allNull.appendNull().appendNull().appendNull().appendNull();
    Column filled = fill.fill(times, allNull.build());
    assertTrue(filled instanceof RunLengthEncodedColumn);
    assertEquals(TSDataType.TEXT, filled.getTsPrimitiveType(2).getDataType());
    assertEquals("a", filled.getBinary(2).getStringValue(StandardCharsets.UTF_8));

    // a fresh fill without a previous value leaves the all-null block null
    IFill fresh = TypeServices.PREVIOUS_FILL_SERVICE.call(VARIANT_TYPE).apply(null);
    Column stillNull = fresh.fill(times, allNull.build());
    assertTrue(stillNull.isNull(0));
  }

  @Test
  public void testNextFillKeepsRowLevelTypes() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 5);
    builder.appendNull().writeInt(5).appendNull();
    builder.writeBinary(TSDataType.TEXT, new Binary("a", StandardCharsets.UTF_8));
    builder.appendNull();
    Column values = builder.build();
    Column times = new LongColumn(5, Optional.empty(), new long[] {1, 2, 3, 4, 5});

    ILinearFill fill = TypeServices.NEXT_FILL_SERVICE.call(VARIANT_TYPE).apply(null);
    assertTrue(fill instanceof VariantNextFill);
    Column result = fill.fill(times, values, 0);

    // row 0 filled from the next non-null row (INT32)
    assertEquals(TSDataType.INT32, result.getTsPrimitiveType(0).getDataType());
    assertEquals(5, result.getInt(0));
    // row 2 filled from the next non-null row (TEXT)
    assertEquals(TSDataType.TEXT, result.getTsPrimitiveType(2).getDataType());
    assertEquals("a", result.getBinary(2).getStringValue(StandardCharsets.UTF_8));
    // row 4 has no following non-null value
    assertTrue(result.isNull(4));
  }

  @Test
  public void testConstantFillUsesLiteralType() {
    Column values = buildVariantColumn();
    IFill fill =
        TypeServices.VALUE_FILL_SERVICE
            .call(VARIANT_TYPE)
            .create(new LongLiteral("100"), ZoneId.systemDefault());
    assertTrue(fill instanceof VariantConstantFill);

    Column result = fill.fill(null, values);
    assertEquals(TSDataType.INT32, result.getTsPrimitiveType(0).getDataType());
    assertEquals(10, result.getInt(0));
    assertEquals(TSDataType.INT64, result.getTsPrimitiveType(1).getDataType());
    assertEquals(100L, result.getLong(1));
    assertEquals(TSDataType.INT64, result.getTsPrimitiveType(3).getDataType());
    assertEquals(100L, result.getLong(3));
  }

  @Test
  public void testConstantFillWithBinaryLiteralKeepsBlobType() {
    Column values = buildVariantColumn();
    IFill fill =
        TypeServices.VALUE_FILL_SERVICE
            .call(VARIANT_TYPE)
            .create(new BinaryLiteral("0102"), ZoneId.systemDefault());
    assertTrue(fill instanceof VariantConstantFill);

    Column result = fill.fill(null, values);
    // original rows keep their own types, null rows get the blob literal
    assertEquals(TSDataType.INT32, result.getTsPrimitiveType(0).getDataType());
    assertEquals(TSDataType.BLOB, result.getTsPrimitiveType(1).getDataType());
    assertArrayEquals(new byte[] {0x01, 0x02}, result.getBinary(1).getValues());
    assertEquals(TSDataType.BLOB, result.getTsPrimitiveType(3).getDataType());
    assertArrayEquals(new byte[] {0x01, 0x02}, result.getBinary(3).getValues());
  }

  @Test
  public void testLinearFillInterpolatesNumericPairWithDerivedType() {
    ILinearFill fill = TypeServices.LINEAR_FILL_SERVICE.call(VARIANT_TYPE).get();
    assertTrue(fill instanceof VariantLinearFill);

    // t=0 INT32 10, t=10 null, t=20 INT64 20 -> INT32+INT64 widens to INT64
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.writeInt(10).appendNull().writeLong(20L);
    Column values = builder.build();
    Column times = new LongColumn(3, Optional.empty(), new long[] {0, 10, 20});

    Column result = fill.fill(times, values, 0);
    assertEquals(TSDataType.INT32, result.getTsPrimitiveType(0).getDataType());
    assertEquals(10, result.getInt(0));
    assertEquals(TSDataType.INT64, result.getTsPrimitiveType(1).getDataType());
    assertEquals(15L, result.getLong(1));
    assertEquals(TSDataType.INT64, result.getTsPrimitiveType(2).getDataType());
    assertEquals(20L, result.getLong(2));
  }

  @Test
  public void testLinearFillWideningRules() {
    // INT32 + INT32 -> INT32
    VariantColumnBuilder same = new VariantColumnBuilder(null, 3);
    same.writeInt(10).appendNull().writeInt(20);
    Column sameResult =
        freshLinearFill()
            .fill(new LongColumn(3, Optional.empty(), new long[] {0, 10, 20}), same.build(), 0);
    assertEquals(TSDataType.INT32, sameResult.getTsPrimitiveType(1).getDataType());
    assertEquals(15, sameResult.getInt(1));

    // INT32 + DOUBLE -> DOUBLE
    VariantColumnBuilder dbl = new VariantColumnBuilder(null, 3);
    dbl.writeInt(10).appendNull().writeDouble(20.0);
    Column dblResult =
        freshLinearFill()
            .fill(new LongColumn(3, Optional.empty(), new long[] {0, 10, 20}), dbl.build(), 0);
    assertEquals(TSDataType.DOUBLE, dblResult.getTsPrimitiveType(1).getDataType());
    assertEquals(15.0, dblResult.getDouble(1), 0.0);

    // FLOAT + INT32 -> FLOAT
    VariantColumnBuilder flt = new VariantColumnBuilder(null, 3);
    flt.writeFloat(10.0f).appendNull().writeInt(20);
    Column fltResult =
        freshLinearFill()
            .fill(new LongColumn(3, Optional.empty(), new long[] {0, 10, 20}), flt.build(), 0);
    assertEquals(TSDataType.FLOAT, fltResult.getTsPrimitiveType(1).getDataType());
    assertEquals(15.0f, fltResult.getFloat(1), 0.0f);

    // INT64 + FLOAT -> DOUBLE: float cannot hold every long value, so the gap widens to double
    VariantColumnBuilder longFlt = new VariantColumnBuilder(null, 3);
    longFlt.writeLong(10L).appendNull().writeFloat(20.0f);
    Column longFltResult =
        freshLinearFill()
            .fill(new LongColumn(3, Optional.empty(), new long[] {0, 10, 20}), longFlt.build(), 0);
    assertEquals(TSDataType.DOUBLE, longFltResult.getTsPrimitiveType(1).getDataType());
    assertEquals(15.0, longFltResult.getDouble(1), 0.0);
  }

  @Test
  public void testLinearFillInt64MatchesTypedFormula() {
    // The INT64 branch computes (long) (p + (n - p) * factor) with the difference in long
    // arithmetic, exactly like LongLinearFill.
    long previous = (1L << 53) + 1;
    long next = (1L << 53) + 5;
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.writeLong(previous).appendNull().writeLong(next);
    Column times = new LongColumn(3, Optional.empty(), new long[] {0, 10, 20});

    Column result = freshLinearFill().fill(times, builder.build(), 0);
    long expected = (long) (previous + (next - previous) * 0.5);
    assertEquals(TSDataType.INT64, result.getTsPrimitiveType(1).getDataType());
    assertEquals(expected, result.getLong(1));
  }

  @Test
  public void testLinearFillSkipsNonNumericPair() {
    // t=0 TEXT 'a', t=10 null, t=20 INT32 20: one side is not numeric, no interpolation
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.writeBinary(TSDataType.TEXT, new Binary("a", StandardCharsets.UTF_8)).appendNull();
    builder.writeInt(20);
    Column values = builder.build();
    Column times = new LongColumn(3, Optional.empty(), new long[] {0, 10, 20});

    Column result = freshLinearFill().fill(times, values, 0);
    assertTrue(result.isNull(1));
    assertEquals(TSDataType.INT32, result.getTsPrimitiveType(2).getDataType());
    assertEquals(20, result.getInt(2));
  }

  @Test
  public void testLinearFillAcrossBlocks() {
    ILinearFill fill = freshLinearFill();
    // block 1: t=0 INT32 10 (no null, registered as previous)
    VariantColumnBuilder first = new VariantColumnBuilder(null, 1);
    first.writeInt(10);
    fill.fill(new LongColumn(1, Optional.empty(), new long[] {0}), first.build(), 0);

    // block 3 (prepared as next): t=30 INT64 20
    VariantColumnBuilder next = new VariantColumnBuilder(null, 1);
    next.writeLong(20L);
    Column nextTimes = new LongColumn(1, Optional.empty(), new long[] {30});
    assertTrue(fill.prepareForNext(3, 2, nextTimes, next.build()));

    // block 2: t=10, 20 all null (RLE null block), startRowIndex = 1
    VariantColumnBuilder allNull = new VariantColumnBuilder(null, 2);
    allNull.appendNull().appendNull();
    Column times = new LongColumn(2, Optional.empty(), new long[] {10, 20});
    Column result = fill.fill(times, allNull.build(), 1);

    // INT32 + INT64 -> INT64; 10 + 10/3 and 10 + 20/3
    assertEquals(TSDataType.INT64, result.getTsPrimitiveType(0).getDataType());
    assertEquals(13L, result.getLong(0));
    assertEquals(TSDataType.INT64, result.getTsPrimitiveType(1).getDataType());
    assertEquals(16L, result.getLong(1));
  }

  @Test
  public void testRefinedVariantColumnKeepsVariantColumnThroughFill() {
    // getOutputColumnTypes maps a refined variant column symbol to VARIANT (the physical column
    // is a VariantColumn carrying per-row logical types)
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.writeInt(10).appendNull().writeLong(20L);
    Column values = builder.build();
    Column times = new LongColumn(3, Optional.empty(), new long[] {1, 2, 3});

    IFill[] fills =
        CommonOperatorUtils.getPreviousFill(
            1, List.of(TSDataType.VARIANT), null, ZoneId.systemDefault());
    assertTrue(fills[0] instanceof VariantAwareFill);
    Column result = fills[0].fill(times, values);

    // the fill keeps the row-level type: the filled row is INT32 like its previous value
    assertEquals(TSDataType.INT32, result.getTsPrimitiveType(0).getDataType());
    assertEquals(TSDataType.INT32, result.getTsPrimitiveType(1).getDataType());
    assertEquals(10, result.getInt(1));
    assertEquals(TSDataType.INT64, result.getTsPrimitiveType(2).getDataType());
  }

  @Test
  public void testTypedColumnUsesBareTypedFill() {
    Column values =
        new LongColumn(
            3, Optional.of(new boolean[] {false, true, false}), new long[] {10L, 0L, 20L});
    Column times = new LongColumn(3, Optional.empty(), new long[] {1, 2, 3});

    IFill[] fills =
        CommonOperatorUtils.getPreviousFill(
            1, List.of(TSDataType.INT64), null, ZoneId.systemDefault());
    // a non-VARIANT input only pays for the typed fill, without the variant dispatch wrapper
    assertFalse(fills[0] instanceof VariantAwareFill);
    Column result = fills[0].fill(times, values);
    assertEquals(TSDataType.INT64, result.getDataType());
    assertEquals(10L, result.getLong(1));
  }

  @Test
  public void testRefinedVariantColumnLinearFillKeepsVariantColumn() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.writeInt(10).appendNull().writeInt(20);
    Column times = new LongColumn(3, Optional.empty(), new long[] {0, 10, 20});

    ILinearFill[] fills = CommonOperatorUtils.getLinearFill(1, List.of(TSDataType.VARIANT));
    assertTrue(fills[0] instanceof VariantAwareLinearFill);
    Column result = fills[0].fill(times, builder.build(), 0);

    // interpolated between two INT32 rows stays INT32 (no INT64 materialization)
    assertEquals(TSDataType.INT32, result.getTsPrimitiveType(1).getDataType());
    assertEquals(15, result.getInt(1));
  }

  @Test
  public void testVariantAwareFillRoutesRleWrappedVariantBlock() {
    // A VARIANT all-null block is a RunLengthEncodedColumn wrapping a VariantColumn, whose data
    // type is VARIANT even though it is not a VariantColumn instance.
    IFill[] fills =
        CommonOperatorUtils.getPreviousFill(
            1, List.of(TSDataType.VARIANT), null, ZoneId.systemDefault());

    VariantColumnBuilder first = new VariantColumnBuilder(null, 2);
    first.writeInt(10).appendNull();
    Column firstResult =
        fills[0].fill(new LongColumn(2, Optional.empty(), new long[] {1, 2}), first.build());
    assertEquals(TSDataType.INT32, firstResult.getTsPrimitiveType(1).getDataType());

    VariantColumnBuilder allNull = new VariantColumnBuilder(null, 3);
    allNull.appendNull().appendNull().appendNull();
    Column allNullBlock = allNull.build();
    assertTrue(allNullBlock instanceof RunLengthEncodedColumn);
    assertEquals(TSDataType.VARIANT, allNullBlock.getDataType());

    Column filled =
        fills[0].fill(new LongColumn(3, Optional.empty(), new long[] {3, 4, 5}), allNullBlock);
    // routed to the VARIANT fill: the previous INT32 value is carried over unchanged, not
    // materialized to the declared INT64 type
    assertEquals(TSDataType.INT32, filled.getTsPrimitiveType(0).getDataType());
    assertEquals(10, filled.getInt(0));
    assertEquals(TSDataType.INT32, filled.getTsPrimitiveType(2).getDataType());
    assertEquals(10, filled.getInt(2));
  }

  @Test
  public void testVariantAwareNextFillRoutesRleWrappedVariantBlock() {
    // The next block is an RLE-wrapped non-null VARIANT value: prepareForNext must reach the
    // VARIANT fill so the block is filled with the row-level INT32 type.
    ILinearFill[] fills =
        CommonOperatorUtils.getNextFill(
            1, List.of(TSDataType.VARIANT), null, ZoneId.systemDefault());

    VariantColumnBuilder nextBuilder = new VariantColumnBuilder(null, 1);
    nextBuilder.writeInt(5);
    Column nextBlock = new RunLengthEncodedColumn(nextBuilder.build(), 2);
    assertEquals(TSDataType.VARIANT, nextBlock.getDataType());
    Column nextTimes = new LongColumn(2, Optional.empty(), new long[] {10, 11});
    assertTrue(fills[0].prepareForNext(2, 1, nextTimes, nextBlock));

    VariantColumnBuilder allNull = new VariantColumnBuilder(null, 2);
    allNull.appendNull().appendNull();
    Column filled =
        fills[0].fill(new LongColumn(2, Optional.empty(), new long[] {0, 1}), allNull.build(), 0);
    assertEquals(TSDataType.INT32, filled.getTsPrimitiveType(0).getDataType());
    assertEquals(5, filled.getInt(0));
    assertEquals(TSDataType.INT32, filled.getTsPrimitiveType(1).getDataType());
    assertEquals(5, filled.getInt(1));
  }

  @Test
  public void testLinearFillAllNullBlockPreservesNullTimeRows() {
    ILinearFill fill = freshLinearFill();
    // previous bound: t=0 INT32 0
    VariantColumnBuilder first = new VariantColumnBuilder(null, 1);
    first.writeInt(0);
    fill.fill(new LongColumn(1, Optional.empty(), new long[] {0}), first.build(), 0);

    // next bound: t=3 INT32 30
    VariantColumnBuilder next = new VariantColumnBuilder(null, 1);
    next.writeInt(30);
    assertTrue(
        fill.prepareForNext(
            3, 2, new LongColumn(1, Optional.empty(), new long[] {3}), next.build()));

    // an all-null RLE block: row 0 has a null time so it cannot be interpolated, row 1 is t=2
    VariantColumnBuilder allNull = new VariantColumnBuilder(null, 2);
    allNull.appendNull().appendNull();
    Column times = new LongColumn(2, Optional.of(new boolean[] {true, false}), new long[] {0, 2});
    Column result = fill.fill(times, allNull.build(), 1);

    assertTrue(result.isNull(0));
    assertEquals(TSDataType.INT32, result.getTsPrimitiveType(1).getDataType());
    assertEquals(20, result.getInt(1));
  }

  @Test
  public void testTypedLinearFillAllNullBlockPreservesNullTimeRows() {
    ILinearFill fill =
        TypeServices.LINEAR_FILL_SERVICE.call(Type.fromTsDataType(TSDataType.INT32)).get();
    fill.fill(
        new LongColumn(1, Optional.empty(), new long[] {0}),
        new IntColumn(1, Optional.empty(), new int[] {0}),
        0);
    assertTrue(
        fill.prepareForNext(
            3,
            2,
            new LongColumn(1, Optional.empty(), new long[] {3}),
            new IntColumn(1, Optional.empty(), new int[] {30})));

    Column allNull = new RunLengthEncodedColumn(IntColumnBuilder.NULL_VALUE_BLOCK, 2);
    Column times = new LongColumn(2, Optional.of(new boolean[] {true, false}), new long[] {0, 2});
    Column result = fill.fill(times, allNull, 1);

    assertTrue(result.isNull(0));
    assertEquals(20, result.getInt(1));
  }

  private static ILinearFill freshLinearFill() {
    return TypeServices.LINEAR_FILL_SERVICE.call(VARIANT_TYPE).get();
  }
}
