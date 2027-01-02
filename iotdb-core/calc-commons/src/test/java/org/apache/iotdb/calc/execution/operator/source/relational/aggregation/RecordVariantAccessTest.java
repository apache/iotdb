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

import org.apache.iotdb.calc.execution.operator.process.function.partition.Slice;
import org.apache.iotdb.udf.api.relational.access.Record;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.read.common.type.IntType;
import org.apache.tsfile.read.common.type.VariantType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;

/** Record.getVariant on VARIANT columns: TsPrimitiveType carries the runtime type per row. */
public class RecordVariantAccessTest {

  @Test
  public void testVariantBinaryAndDateAccess() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 4);
    builder.writeBinary(TSDataType.BLOB, new Binary(new byte[] {1, 2, 3}));
    builder.writeBinary(TSDataType.OBJECT, new Binary(new byte[] {0, 0, 0, 0, 0, 0, 0, 42, 97}));
    builder.writeInt(TSDataType.DATE, 20261225);
    builder.appendNull();
    Column column = builder.build();
    assertBinaryAndDateAccess(new RecordIterator(List.of(column), List.of(VariantType.VARIANT), 4));
    assertBinaryAndDateAccess(
        new Slice(0, 4, new Column[] {column}, List.of(0), List.of(), List.of(Type.VARIANT))
            .getRequiredRecordIterator(true));
  }

  private static void assertBinaryAndDateAccess(Iterator<Record> rows) {
    Record blob = rows.next();
    Assert.assertEquals("0x010203", blob.getString(0));
    Assert.assertArrayEquals(new byte[] {1, 2, 3}, blob.getBinary(0).getValues());
    Record object = rows.next();
    Assert.assertEquals("(Object) 42 B", object.getString(0));
    Assert.assertThrows(UnsupportedOperationException.class, () -> object.getBinary(0));
    Assert.assertThrows(UnsupportedOperationException.class, () -> object.getObject(0));
    Assert.assertEquals(Optional.of(new File("variant-object")), object.getObjectFile(0));
    Assert.assertEquals(42L, object.objectLength(0));
    Assert.assertEquals("2026-12-25", rows.next().getString(0));
    Record nullRow = rows.next();
    Assert.assertTrue(nullRow.isNull(0));
    Assert.assertNull(nullRow.getVariant(0));
    Assert.assertNull(nullRow.getObject(0));
    Assert.assertNull(nullRow.getBinary(0));
    Assert.assertNull(nullRow.getString(0));
  }

  @Test
  public void testNullVariantCellInMixedColumn() {
    // buildVariantColumn's last row is a SQL NULL inside a mixed VariantColumn.
    Column column = buildVariantColumn();
    RecordIterator iterator =
        new RecordIterator(
            Collections.singletonList(column),
            Collections.singletonList(VariantType.VARIANT),
            column.getPositionCount());
    for (int i = 0; i < column.getPositionCount() - 1; i++) {
      iterator.next();
    }
    Record row = iterator.next();
    Assert.assertTrue(row.isNull(0));
    Assert.assertNull(row.getVariant(0));
    Assert.assertNull(row.getObject(0));
    Assert.assertNull(row.getBinary(0));
    Assert.assertNull(row.getString(0));

    Iterator<Record> sliceIterator =
        new Slice(
                0,
                column.getPositionCount(),
                new Column[] {column},
                List.of(0),
                List.of(),
                Collections.singletonList(Type.VARIANT))
            .getRequiredRecordIterator(true);
    for (int i = 0; i < column.getPositionCount() - 1; i++) {
      sliceIterator.next();
    }
    Record sliceRow = sliceIterator.next();
    Assert.assertTrue(sliceRow.isNull(0));
    Assert.assertNull(sliceRow.getVariant(0));
    Assert.assertNull(sliceRow.getObject(0));
    Assert.assertNull(sliceRow.getBinary(0));
    Assert.assertNull(sliceRow.getString(0));
  }

  @Test
  public void testNullVariantAllNullRleColumn() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2);
    builder.appendNull();
    builder.appendNull();
    Column column = builder.build();
    Assert.assertTrue(column instanceof RunLengthEncodedColumn);

    RecordIterator iterator =
        new RecordIterator(
            Collections.singletonList(column), Collections.singletonList(VariantType.VARIANT), 2);
    for (int i = 0; i < 2; i++) {
      Record row = iterator.next();
      Assert.assertTrue(row.isNull(0));
      Assert.assertNull(row.getVariant(0));
      Assert.assertNull(row.getObject(0));
      Assert.assertNull(row.getBinary(0));
      Assert.assertNull(row.getString(0));
    }

    Iterator<Record> sliceIterator =
        new Slice(0, 2, new Column[] {column}, List.of(0), List.of(), List.of(Type.VARIANT))
            .getRequiredRecordIterator(true);
    for (int i = 0; i < 2; i++) {
      Record row = sliceIterator.next();
      Assert.assertTrue(row.isNull(0));
      Assert.assertNull(row.getVariant(0));
      Assert.assertNull(row.getObject(0));
      Assert.assertNull(row.getBinary(0));
      Assert.assertNull(row.getString(0));
    }
  }

  @Test
  public void testVariantTimestampStringRepresentation() {
    // Documented UDF-specific representation: getString renders a TIMESTAMP value as its epoch
    // text, unlike the Java client which formats it with the session time zone and precision.
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 1);
    builder.writeLong(TSDataType.TIMESTAMP, 1700000000123L);
    Column column = builder.build();

    Record iteratorRow =
        new RecordIterator(
                Collections.singletonList(column),
                Collections.singletonList(VariantType.VARIANT),
                1)
            .next();
    Assert.assertEquals("1700000000123", iteratorRow.getString(0));

    Record sliceRow =
        new Slice(0, 1, new Column[] {column}, List.of(0), List.of(), List.of(Type.VARIANT))
            .getRequiredRecordIterator(true)
            .next();
    Assert.assertEquals("1700000000123", sliceRow.getString(0));
  }

  private static Column buildVariantColumn() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 6);
    builder.writeInt(42);
    builder.writeLong(3_000_000_000L);
    builder.writeDouble(1.5);
    builder.writeBinary(TSDataType.TEXT, new Binary("RUN", StandardCharsets.UTF_8));
    builder.writeInt(TSDataType.DATE, 20261130);
    builder.appendNull();
    return builder.build();
  }

  @Test
  public void testRecordIteratorGetVariant() {
    RecordIterator iterator =
        new RecordIterator(
            Collections.singletonList(buildVariantColumn()),
            Collections.singletonList(VariantType.VARIANT),
            5);

    Record row = iterator.next();
    Assert.assertEquals(Type.VARIANT, row.getDataType(0));
    TsPrimitiveType intValue = row.getVariant(0);
    Assert.assertEquals(TSDataType.INT32, intValue.getDataType());
    Assert.assertEquals(42, intValue.getInt());

    TsPrimitiveType longValue = iterator.next().getVariant(0);
    Assert.assertEquals(TSDataType.INT64, longValue.getDataType());
    Assert.assertEquals(3_000_000_000L, longValue.getLong());

    TsPrimitiveType doubleValue = iterator.next().getVariant(0);
    Assert.assertEquals(TSDataType.DOUBLE, doubleValue.getDataType());
    Assert.assertEquals(1.5d, doubleValue.getDouble(), 0.0d);

    TsPrimitiveType textValue = iterator.next().getVariant(0);
    Assert.assertEquals(TSDataType.TEXT, textValue.getDataType());
    Assert.assertEquals("RUN", textValue.getBinary().getStringValue(StandardCharsets.UTF_8));

    TsPrimitiveType dateValue = iterator.next().getVariant(0);
    Assert.assertEquals(TSDataType.DATE, dateValue.getDataType());
    Assert.assertEquals(20261130, dateValue.getInt());

    Record nullRow = iterator.next();
    Assert.assertTrue(nullRow.isNull(0));
    Assert.assertNull(nullRow.getVariant(0));
  }

  @Test
  public void testSliceRecordGetVariant() {
    Column column = buildVariantColumn();
    Slice slice =
        new Slice(
            0,
            column.getPositionCount(),
            new Column[] {column},
            List.of(0),
            List.of(),
            Collections.singletonList(Type.VARIANT));
    Iterator<Record> iterator = slice.getRequiredRecordIterator(true);

    TsPrimitiveType intValue = iterator.next().getVariant(0);
    Assert.assertEquals(TSDataType.INT32, intValue.getDataType());
    Assert.assertEquals(42, intValue.getInt());
    for (int i = 0; i < 4; i++) {
      iterator.next();
    }
    Assert.assertNull(iterator.next().getVariant(0));
  }

  @Test
  public void testExistingGettersFollowTsPrimitiveTypeMatrix() {
    RecordIterator iterator =
        new RecordIterator(
            Collections.singletonList(buildVariantColumn()),
            Collections.singletonList(VariantType.VARIANT),
            5);

    // INT32 row widens to the other numeric getters
    Record intRow = iterator.next();
    Assert.assertEquals(42, intRow.getInt(0));
    Assert.assertEquals(42L, intRow.getLong(0));
    Assert.assertEquals(42.0d, intRow.getDouble(0), 0.0d);
    Assert.assertEquals("42", intRow.getString(0));
    Assert.assertEquals(42, intRow.getObject(0));
    Assert.assertThrows(RuntimeException.class, () -> intRow.getBoolean(0));

    // INT64 row truncates for getInt and promotes for getDouble
    Record longRow = iterator.next();
    Assert.assertEquals((int) 3_000_000_000L, longRow.getInt(0));
    Assert.assertEquals(3_000_000_000L, longRow.getLong(0));
    Assert.assertEquals((double) 3_000_000_000L, longRow.getDouble(0), 0.0d);
    Assert.assertEquals("3000000000", longRow.getString(0));

    // DOUBLE and TEXT rows
    Record doubleRow = iterator.next();
    Assert.assertEquals((int) 1.5d, doubleRow.getInt(0));
    Assert.assertEquals(1.5d, doubleRow.getDouble(0), 0.0d);
    Record textRow = iterator.next();
    Assert.assertEquals("RUN", textRow.getString(0));
    Assert.assertEquals("RUN", textRow.getBinary(0).getStringValue(StandardCharsets.UTF_8));
    Assert.assertThrows(RuntimeException.class, () -> textRow.getInt(0));
  }

  @Test
  public void testRefinedDeclaredTypeReadsVariantColumn() {
    // A refined symbol declares the superType while the underlying column stays a VariantColumn.
    RecordIterator iterator =
        new RecordIterator(
            Collections.singletonList(buildVariantColumn()),
            Collections.singletonList(IntType.INT32),
            5);
    Record row = iterator.next();
    Assert.assertEquals(Type.INT32, row.getDataType(0));
    Assert.assertEquals(42, row.getInt(0));
    Assert.assertEquals("42", row.getString(0));
  }

  @Test
  public void testRefinedDeclaredTypeReadsNullVariantCell() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 1);
    builder.appendNull();
    Column column = builder.build();
    Record row =
        new RecordIterator(
                Collections.singletonList(column), Collections.singletonList(IntType.INT32), 1)
            .next();
    Assert.assertTrue(row.isNull(0));
    Assert.assertNull(row.getBinary(0));
    Assert.assertNull(row.getObject(0));
    Assert.assertNull(row.getString(0));
  }
}
