/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.pipe.receiver.transform.statement;

import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertTabletStatement;
import org.apache.iotdb.db.storageengine.load.converter.LoadConvertedInsertTabletStatement;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.DateUtils;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.utils.VariantArray;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.time.LocalDate;

public class PipeConvertedInsertTabletStatementTest {

  private boolean enablePartialInsert;

  @Before
  public void setUp() {
    enablePartialInsert = IoTDBDescriptor.getInstance().getConfig().isEnablePartialInsert();
    IoTDBDescriptor.getInstance().getConfig().setEnablePartialInsert(true);
  }

  @After
  public void tearDown() {
    IoTDBDescriptor.getInstance().getConfig().setEnablePartialInsert(enablePartialInsert);
  }

  @Test
  public void testTypeConversionSkipsMissingColumnWithoutException() throws Exception {
    final InsertTabletStatement source = createPartiallyFailedStatementWithMissingColumn();
    final PipeConvertedInsertTabletStatement converted =
        new PipeConvertedInsertTabletStatement(source);

    converted.selfCheckDataTypes(0);
    converted.selfCheckDataTypes(1);

    final Tablet tablet = converted.convertToTablet();
    Assert.assertEquals(1, tablet.getSchemas().size());
    Assert.assertEquals("s1", tablet.getSchemas().get(0).getMeasurementName());
    Assert.assertEquals(TSDataType.DOUBLE, tablet.getSchemas().get(0).getType());
    Assert.assertArrayEquals(new double[] {1.0, 2.0}, (double[]) tablet.getValues()[0], 0.0);
    Assert.assertNull(converted.getMeasurements()[1]);
    Assert.assertNull(converted.getDataTypes()[1]);
  }

  @Test
  public void testTypeConversionSkipsNullMeasurementWithoutException() throws Exception {
    final InsertTabletStatement source = new InsertTabletStatement();
    source.setDevicePath(new PartialPath("root.sg.d1"));
    source.setMeasurements(new String[] {"s1", "s2"});
    source.setDataTypes(new TSDataType[] {TSDataType.INT32, null});
    source.setMeasurementSchemas(
        new MeasurementSchema[] {
          new MeasurementSchema("s1", TSDataType.DOUBLE),
          new MeasurementSchema("s2", TSDataType.DOUBLE)
        });
    source.setTimes(new long[] {1L, 2L});
    source.setColumns(new Object[] {new int[] {1, 2}, null});
    source.setRowCount(2);
    source.selfCheckDataTypes(1);

    Assert.assertNull(source.getMeasurements()[1]);

    final PipeConvertedInsertTabletStatement converted =
        new PipeConvertedInsertTabletStatement(source);
    converted.selfCheckDataTypes(0);
    converted.selfCheckDataTypes(1);

    final Tablet tablet = converted.convertToTablet();

    Assert.assertEquals(1, tablet.getSchemas().size());
    Assert.assertEquals("s1", tablet.getSchemas().get(0).getMeasurementName());
    Assert.assertEquals(TSDataType.DOUBLE, tablet.getSchemas().get(0).getType());
    Assert.assertArrayEquals(new double[] {1.0, 2.0}, (double[]) tablet.getValues()[0], 0.0);
    Assert.assertNull(converted.getMeasurements()[1]);
    Assert.assertNull(converted.getDataTypes()[1]);
  }

  @Test
  public void testLoadTypeConversionSkipsMissingColumnWithoutException() throws Exception {
    final LoadConvertedInsertTabletStatement converted =
        new LoadConvertedInsertTabletStatement(
            createPartiallyFailedStatementWithMissingColumn(), true);

    converted.selfCheckDataTypes(0);
    converted.selfCheckDataTypes(1);

    final Tablet tablet = converted.convertToTablet();
    Assert.assertEquals(1, tablet.getSchemas().size());
    Assert.assertEquals(TSDataType.DOUBLE, tablet.getSchemas().get(0).getType());
    Assert.assertArrayEquals(new double[] {1.0, 2.0}, (double[]) tablet.getValues()[0], 0.0);
  }

  @Test
  public void testLoadCompatibleTypeUsesInsertTabletCasting() throws Exception {
    final InsertTabletStatement source = new InsertTabletStatement();
    source.setDevicePath(new PartialPath("root.sg.d1"));
    source.setMeasurements(new String[] {"s1"});
    source.setDataTypes(new TSDataType[] {TSDataType.INT32});
    source.setMeasurementSchemas(
        new MeasurementSchema[] {new MeasurementSchema("s1", TSDataType.INT64)});
    source.setTimes(new long[] {1L, 2L});
    source.setColumns(new Object[] {new int[] {Integer.MIN_VALUE, Integer.MAX_VALUE}});
    source.setRowCount(2);

    final InsertTabletStatement ordinaryInsert = new InsertTabletStatement();
    ordinaryInsert.setDevicePath(new PartialPath("root.sg.d1"));
    ordinaryInsert.setMeasurements(new String[] {"s1"});
    ordinaryInsert.setDataTypes(new TSDataType[] {TSDataType.INT32});
    ordinaryInsert.setMeasurementSchemas(
        new MeasurementSchema[] {new MeasurementSchema("s1", TSDataType.INT64)});
    ordinaryInsert.setTimes(new long[] {1L, 2L});
    ordinaryInsert.setColumns(new Object[] {new int[] {Integer.MIN_VALUE, Integer.MAX_VALUE}});
    ordinaryInsert.setRowCount(2);
    ordinaryInsert.selfCheckDataTypes(0);

    final LoadConvertedInsertTabletStatement loadInsert =
        new LoadConvertedInsertTabletStatement(source, true);
    loadInsert.selfCheckDataTypes(0);

    Assert.assertEquals(TSDataType.INT64, loadInsert.getDataTypes()[0]);
    Assert.assertArrayEquals(
        (long[]) ordinaryInsert.getColumns()[0], (long[]) loadInsert.getColumns()[0]);
  }

  @Test
  public void testPipeVariantValuesAreConvertedUsingEachValuesType() throws Exception {
    final PipeConvertedInsertTabletStatement converted =
        new PipeConvertedInsertTabletStatement(createVariantStatement());

    converted.selfCheckDataTypes(0);

    Assert.assertEquals(TSDataType.DOUBLE, converted.getDataTypes()[0]);
    Assert.assertArrayEquals(
        new double[] {7.0, 0.0, 2.5}, (double[]) converted.getColumns()[0], 0.0);
    Assert.assertTrue(converted.getBitMaps()[0].isMarked(1));
  }

  @Test
  public void testInterleavedVariantConversionPreservesRowsAndNulls() throws Exception {
    final int rowCount = 1024;
    final VariantArray values = new VariantArray(rowCount);
    final BitMap nulls = new BitMap(rowCount);
    final double[] expected = new double[rowCount];
    final Binary number = new Binary("2.5".getBytes(StandardCharsets.UTF_8));
    for (int row = 0; row < rowCount; row += 8) {
      values.setInt(row, row + 1);
      expected[row] = row + 1;
      values.setDouble(row + 1, row + 0.5);
      expected[row + 1] = row + 0.5;
      values.setBinary(row + 2, number, TSDataType.OBJECT);
      nulls.mark(row + 2);
      values.setBinary(row + 3, number, TSDataType.STRING);
      expected[row + 3] = 2.5;
      values.setLong(row + 4, 9_000_000_000L + row);
      expected[row + 4] = 9_000_000_000L + row;
      values.setBoolean(row + 5, true);
      expected[row + 5] = 1.0;
      values.setFloat(row + 6, row + 0.25f);
      expected[row + 6] = row + 0.25;
      values.clear(row + 7);
    }

    for (final boolean load : new boolean[] {false, true}) {
      final InsertTabletStatement source = createVariantStatement();
      source.setTimes(new long[rowCount]);
      source.setColumns(new Object[] {values});
      source.setBitMaps(new BitMap[] {nulls.clone()});
      source.setRowCount(rowCount);
      final InsertTabletStatement converted =
          load
              ? new LoadConvertedInsertTabletStatement(source, true)
              : new PipeConvertedInsertTabletStatement(source);
      converted.selfCheckDataTypes(0);
      Assert.assertArrayEquals(expected, (double[]) converted.getColumns()[0], 0.0);
      for (int row = 0; row < rowCount; row++) {
        Assert.assertEquals(row % 8 == 2 || row % 8 == 7, converted.getBitMaps()[0].isMarked(row));
      }
    }
  }

  @Test
  public void testPipeVariantDateConversionUsesStatementDateArrays() throws Exception {
    final PipeConvertedInsertTabletStatement converted =
        new PipeConvertedInsertTabletStatement(createVariantDateStatement());

    assertVariantDateConversion(converted);
  }

  @Test
  public void testPipeVariantObjectValuesAreRejectedBeforeConversion() throws Exception {
    for (final TSDataType targetDataType :
        new TSDataType[] {TSDataType.DOUBLE, TSDataType.STRING}) {
      final InsertTabletStatement source = createVariantObjectStatement(targetDataType);
      final VariantArray sourceValues = (VariantArray) source.getColumns()[0];
      final PipeConvertedInsertTabletStatement converted =
          new PipeConvertedInsertTabletStatement(source);

      assertVariantObjectValuesAreRejected(converted, targetDataType, sourceValues);
    }
  }

  @Test
  public void testLoadVariantValuesAreConvertedUsingEachValuesType() throws Exception {
    final LoadConvertedInsertTabletStatement converted =
        new LoadConvertedInsertTabletStatement(createVariantStatement(), true);

    converted.selfCheckDataTypes(0);

    Assert.assertEquals(TSDataType.DOUBLE, converted.getDataTypes()[0]);
    Assert.assertArrayEquals(
        new double[] {7.0, 0.0, 2.5}, (double[]) converted.getColumns()[0], 0.0);
    Assert.assertTrue(converted.getBitMaps()[0].isMarked(1));
  }

  @Test
  public void testLoadVariantDateConversionUsesStatementDateArrays() throws Exception {
    final LoadConvertedInsertTabletStatement converted =
        new LoadConvertedInsertTabletStatement(createVariantDateStatement(), true);

    assertVariantDateConversion(converted);
  }

  @Test
  public void testLoadVariantObjectValuesAreRejectedBeforeConversion() throws Exception {
    for (final TSDataType targetDataType :
        new TSDataType[] {TSDataType.DOUBLE, TSDataType.STRING}) {
      final InsertTabletStatement source = createVariantObjectStatement(targetDataType);
      final VariantArray sourceValues = (VariantArray) source.getColumns()[0];
      final LoadConvertedInsertTabletStatement converted =
          new LoadConvertedInsertTabletStatement(source, true);

      assertVariantObjectValuesAreRejected(converted, targetDataType, sourceValues);
    }
  }

  @Test
  public void testVariantObjectTargetsAreRejectedBeforeConversion() throws Exception {
    final VariantArray values = new VariantArray(1);
    values.setValue(0, new TsPrimitiveType.TsInt(7));
    for (final boolean load : new boolean[] {false, true}) {
      final InsertTabletStatement source = new InsertTabletStatement();
      source.setDevicePath(new PartialPath("root.sg.d1"));
      source.setMeasurements(new String[] {"s1"});
      source.setDataTypes(new TSDataType[] {TSDataType.VARIANT});
      source.setMeasurementSchemas(
          new MeasurementSchema[] {new MeasurementSchema("s1", TSDataType.OBJECT)});
      source.setTimes(new long[] {1L});
      source.setColumns(new Object[] {values});
      source.setRowCount(1);
      final PipeConvertedInsertTabletStatement converted =
          load
              ? new LoadConvertedInsertTabletStatement(source, true)
              : new PipeConvertedInsertTabletStatement(source);

      Assert.assertFalse(converted.checkAndCastDataType(0, TSDataType.OBJECT));
      Assert.assertEquals(TSDataType.VARIANT, converted.getDataTypes()[0]);
      Assert.assertSame(values, converted.getColumns()[0]);
    }
  }

  @Test
  public void testTypedObjectValuesAreRejectedWhenTargetIsVariant() throws Exception {
    final Binary[] values = {new Binary("object".getBytes(StandardCharsets.UTF_8))};
    for (final boolean load : new boolean[] {false, true}) {
      final InsertTabletStatement source = new InsertTabletStatement();
      source.setDevicePath(new PartialPath("root.sg.d1"));
      source.setMeasurements(new String[] {"s1"});
      source.setDataTypes(new TSDataType[] {TSDataType.OBJECT});
      source.setMeasurementSchemas(
          new MeasurementSchema[] {new MeasurementSchema("s1", TSDataType.VARIANT)});
      source.setTimes(new long[] {1L});
      source.setColumns(new Object[] {values});
      source.setRowCount(1);
      final PipeConvertedInsertTabletStatement converted =
          load
              ? new LoadConvertedInsertTabletStatement(source, true)
              : new PipeConvertedInsertTabletStatement(source);

      Assert.assertFalse(converted.checkAndCastDataType(0, TSDataType.VARIANT));
      Assert.assertEquals(TSDataType.OBJECT, converted.getDataTypes()[0]);
      Assert.assertSame(values, converted.getColumns()[0]);
    }
  }

  @Test
  public void testPipeValuesAreWrappedWithTheirTypeWhenTargetIsVariant() throws Exception {
    final PipeConvertedInsertTabletStatement converted =
        new PipeConvertedInsertTabletStatement(createTypedStatementWithVariantTarget());

    converted.selfCheckDataTypes(0);

    Assert.assertEquals(TSDataType.VARIANT, converted.getDataTypes()[0]);
    final VariantArray values = (VariantArray) converted.getColumns()[0];
    final Type variantType = Type.fromTsDataType(TSDataType.VARIANT);
    Assert.assertEquals(
        TSDataType.INT32, variantType.getValueAsTsPrimitiveType(values, 0).getDataType());
    Assert.assertEquals(7, variantType.getValueAsTsPrimitiveType(values, 0).getInt());
    Assert.assertEquals(
        TSDataType.INT32, variantType.getValueAsTsPrimitiveType(values, 1).getDataType());
    Assert.assertEquals(42, variantType.getValueAsTsPrimitiveType(values, 1).getInt());
  }

  @Test
  public void testPipeObjectValuesAreRejectedWhenTargetIsVariant() throws Exception {
    final InsertTabletStatement source = createObjectStatementWithVariantTarget();
    final Object sourceValues = source.getColumns()[0];
    final PipeConvertedInsertTabletStatement converted =
        new PipeConvertedInsertTabletStatement(source);

    Assert.assertFalse(converted.checkAndCastDataType(0, TSDataType.VARIANT));
    Assert.assertEquals(TSDataType.OBJECT, converted.getDataTypes()[0]);
    Assert.assertSame(sourceValues, converted.getColumns()[0]);
  }

  @Test
  public void testPipeDateValuesAreWrappedWithTheirTypeWhenTargetIsVariant() throws Exception {
    assertDateValuesAreWrappedWithTheirTypeWhenTargetIsVariant(
        new PipeConvertedInsertTabletStatement(createTypedDateStatementWithVariantTarget()));
  }

  @Test
  public void testLoadValuesAreWrappedWithTheirTypeWhenTargetIsVariant() throws Exception {
    final LoadConvertedInsertTabletStatement converted =
        new LoadConvertedInsertTabletStatement(createTypedStatementWithVariantTarget(), true);

    converted.selfCheckDataTypes(0);

    Assert.assertEquals(TSDataType.VARIANT, converted.getDataTypes()[0]);
    final VariantArray values = (VariantArray) converted.getColumns()[0];
    final Type variantType = Type.fromTsDataType(TSDataType.VARIANT);
    Assert.assertEquals(
        TSDataType.INT32, variantType.getValueAsTsPrimitiveType(values, 0).getDataType());
    Assert.assertEquals(7, variantType.getValueAsTsPrimitiveType(values, 0).getInt());
    Assert.assertEquals(
        TSDataType.INT32, variantType.getValueAsTsPrimitiveType(values, 1).getDataType());
    Assert.assertEquals(42, variantType.getValueAsTsPrimitiveType(values, 1).getInt());
  }

  @Test
  public void testLoadObjectValuesAreRejectedWhenTargetIsVariant() throws Exception {
    final InsertTabletStatement source = createObjectStatementWithVariantTarget();
    final Object sourceValues = source.getColumns()[0];
    final PipeConvertedInsertTabletStatement converted =
        new LoadConvertedInsertTabletStatement(source, true);

    Assert.assertFalse(converted.checkAndCastDataType(0, TSDataType.VARIANT));
    Assert.assertEquals(TSDataType.OBJECT, converted.getDataTypes()[0]);
    Assert.assertSame(sourceValues, converted.getColumns()[0]);
  }

  @Test
  public void testLoadDateValuesAreWrappedWithTheirTypeWhenTargetIsVariant() throws Exception {
    assertDateValuesAreWrappedWithTheirTypeWhenTargetIsVariant(
        new LoadConvertedInsertTabletStatement(createTypedDateStatementWithVariantTarget(), true));
  }

  private static InsertTabletStatement createVariantStatement() throws Exception {
    final VariantArray values = new VariantArray(3);
    values.setValue(0, new TsPrimitiveType.TsInt(7));
    values.clear(1);
    values.setValue(
        2,
        new TsPrimitiveType.TsBinary(
            new Binary("2.5".getBytes(StandardCharsets.UTF_8)), TSDataType.STRING));

    final InsertTabletStatement statement = new InsertTabletStatement();
    statement.setDevicePath(new PartialPath("root.sg.d1"));
    statement.setMeasurements(new String[] {"s1"});
    statement.setDataTypes(new TSDataType[] {TSDataType.VARIANT});
    statement.setMeasurementSchemas(
        new MeasurementSchema[] {new MeasurementSchema("s1", TSDataType.DOUBLE)});
    statement.setTimes(new long[] {1L, 2L, 3L});
    statement.setColumns(new Object[] {values});
    statement.setRowCount(3);
    return statement;
  }

  private static InsertTabletStatement createTypedStatementWithVariantTarget() throws Exception {
    final InsertTabletStatement statement = new InsertTabletStatement();
    statement.setDevicePath(new PartialPath("root.sg.d1"));
    statement.setMeasurements(new String[] {"s1"});
    statement.setDataTypes(new TSDataType[] {TSDataType.INT32});
    statement.setMeasurementSchemas(
        new MeasurementSchema[] {new MeasurementSchema("s1", TSDataType.VARIANT)});
    statement.setTimes(new long[] {1L, 2L});
    statement.setColumns(new Object[] {new int[] {7, 42}});
    statement.setRowCount(2);
    return statement;
  }

  private static InsertTabletStatement createTypedDateStatementWithVariantTarget()
      throws Exception {
    final LocalDate date = LocalDate.of(2024, 6, 28);
    final InsertTabletStatement statement = new InsertTabletStatement();
    statement.setDevicePath(new PartialPath("root.sg.d1"));
    statement.setMeasurements(new String[] {"s1"});
    statement.setDataTypes(new TSDataType[] {TSDataType.DATE});
    statement.setMeasurementSchemas(
        new MeasurementSchema[] {new MeasurementSchema("s1", TSDataType.VARIANT)});
    statement.setTimes(new long[] {1L});
    statement.setColumns(new Object[] {new int[] {DateUtils.parseDateExpressionToInt(date)}});
    statement.setRowCount(1);
    return statement;
  }

  private static InsertTabletStatement createObjectStatementWithVariantTarget() throws Exception {
    final InsertTabletStatement statement = new InsertTabletStatement();
    statement.setDevicePath(new PartialPath("root.sg.d1"));
    statement.setMeasurements(new String[] {"s1"});
    statement.setDataTypes(new TSDataType[] {TSDataType.OBJECT});
    statement.setMeasurementSchemas(
        new MeasurementSchema[] {new MeasurementSchema("s1", TSDataType.VARIANT)});
    statement.setTimes(new long[] {1L});
    statement.setColumns(
        new Object[] {new Binary[] {new Binary("object".getBytes(StandardCharsets.UTF_8))}});
    statement.setRowCount(1);
    return statement;
  }

  private static void assertDateValuesAreWrappedWithTheirTypeWhenTargetIsVariant(
      final InsertTabletStatement converted) throws Exception {
    final int dateValue = DateUtils.parseDateExpressionToInt(LocalDate.of(2024, 6, 28));
    converted.selfCheckDataTypes(0);

    Assert.assertEquals(TSDataType.VARIANT, converted.getDataTypes()[0]);
    final VariantArray values = (VariantArray) converted.getColumns()[0];
    final TsPrimitiveType value =
        Type.fromTsDataType(TSDataType.VARIANT).getValueAsTsPrimitiveType(values, 0);
    Assert.assertEquals(TSDataType.DATE, value.getDataType());
    Assert.assertEquals(dateValue, value.getInt());
  }

  private static InsertTabletStatement createVariantDateStatement() throws Exception {
    final LocalDate date = LocalDate.of(2024, 6, 28);
    final int dateValue = DateUtils.parseDateExpressionToInt(date);
    final VariantArray dateValues = new VariantArray(1);
    dateValues.setValue(0, new TsPrimitiveType.TsInt(dateValue, TSDataType.DATE));
    final VariantArray intValues = new VariantArray(1);
    intValues.setValue(0, new TsPrimitiveType.TsInt(dateValue, TSDataType.INT32));

    final InsertTabletStatement statement = new InsertTabletStatement();
    statement.setDevicePath(new PartialPath("root.sg.d1"));
    statement.setMeasurements(new String[] {"s_date_to_double", "s_int_to_date"});
    statement.setDataTypes(new TSDataType[] {TSDataType.VARIANT, TSDataType.VARIANT});
    statement.setMeasurementSchemas(
        new MeasurementSchema[] {
          new MeasurementSchema("s_date_to_double", TSDataType.DOUBLE),
          new MeasurementSchema("s_int_to_date", TSDataType.DATE)
        });
    statement.setTimes(new long[] {1L});
    statement.setColumns(new Object[] {dateValues, intValues});
    statement.setRowCount(1);
    return statement;
  }

  private static InsertTabletStatement createVariantObjectStatement(final TSDataType targetDataType)
      throws Exception {
    final VariantArray values = new VariantArray(1);
    values.setValue(
        0,
        new TsPrimitiveType.TsBinary(
            new Binary("object".getBytes(StandardCharsets.UTF_8)), TSDataType.OBJECT));

    final InsertTabletStatement statement = new InsertTabletStatement();
    statement.setDevicePath(new PartialPath("root.sg.d1"));
    statement.setMeasurements(new String[] {"s1"});
    statement.setDataTypes(new TSDataType[] {TSDataType.VARIANT});
    statement.setMeasurementSchemas(
        new MeasurementSchema[] {new MeasurementSchema("s1", targetDataType)});
    statement.setTimes(new long[] {1L});
    statement.setColumns(new Object[] {values});
    statement.setRowCount(1);
    return statement;
  }

  private static void assertVariantDateConversion(final InsertTabletStatement converted)
      throws Exception {
    final LocalDate date = LocalDate.of(2024, 6, 28);
    final int dateValue = DateUtils.parseDateExpressionToInt(date);
    converted.selfCheckDataTypes(0);
    converted.selfCheckDataTypes(1);

    Assert.assertEquals(TSDataType.DOUBLE, converted.getDataTypes()[0]);
    Assert.assertArrayEquals(new double[] {dateValue}, (double[]) converted.getColumns()[0], 0.0);
    Assert.assertEquals(TSDataType.DATE, converted.getDataTypes()[1]);
    Assert.assertArrayEquals(new int[] {dateValue}, (int[]) converted.getColumns()[1]);

    final Tablet tablet = converted.convertToTablet();
    Assert.assertArrayEquals(new double[] {dateValue}, (double[]) tablet.getValues()[0], 0.0);
    Assert.assertArrayEquals(new LocalDate[] {date}, (LocalDate[]) tablet.getValues()[1]);
  }

  private static void assertVariantObjectValuesAreRejected(
      final PipeConvertedInsertTabletStatement converted,
      final TSDataType targetDataType,
      final VariantArray sourceValues) {
    Assert.assertFalse(converted.checkAndCastDataType(0, targetDataType));
    Assert.assertEquals(TSDataType.VARIANT, converted.getDataTypes()[0]);
    Assert.assertSame(sourceValues, converted.getColumns()[0]);
  }

  private static InsertTabletStatement createPartiallyFailedStatementWithMissingColumn()
      throws Exception {
    final InsertTabletStatement source = new InsertTabletStatement();
    source.setDevicePath(new PartialPath("root.sg.d1"));
    source.setMeasurements(new String[] {"s1", "s2"});
    source.setDataTypes(new TSDataType[] {TSDataType.INT32, TSDataType.INT64});
    source.setMeasurementSchemas(
        new MeasurementSchema[] {
          new MeasurementSchema("s1", TSDataType.DOUBLE),
          new MeasurementSchema("s2", TSDataType.DOUBLE)
        });
    source.setTimes(new long[] {1L, 2L});
    source.setColumns(new Object[] {new int[] {1, 2}});
    source.setRowCount(2);
    source.selfCheckDataTypes(1);
    return source;
  }
}
