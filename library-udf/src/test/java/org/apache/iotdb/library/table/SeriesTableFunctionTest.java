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

package org.apache.iotdb.library.table;

import org.apache.iotdb.udf.api.access.RowIterator;
import org.apache.iotdb.udf.api.exception.UDFArgumentNotValidException;
import org.apache.iotdb.udf.api.exception.UDFException;
import org.apache.iotdb.udf.api.relational.table.TableFunctionAnalysis;
import org.apache.iotdb.udf.api.relational.table.argument.TableArgument;
import org.apache.iotdb.udf.api.type.Type;

import org.junit.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.iotdb.library.table.TableUdfTestSupport.analyze;
import static org.apache.iotdb.library.table.TableUdfTestSupport.record;
import static org.apache.iotdb.library.table.TableUdfTestSupport.run;
import static org.apache.iotdb.library.table.TableUdfTestSupport.series;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class SeriesTableFunctionTest {
  @Test
  public void snapshotsHaveValueSemantics() {
    SeriesPoint first = new SeriesPoint(12L, 3.5, Double.NaN);
    SeriesPoint same = new SeriesPoint(12L, 3.5, Double.NaN);
    assertEquals(first, same);
    assertEquals(first.hashCode(), same.hashCode());
    assertEquals("SeriesPoint[time=12, values=[3.5, NaN]]", first.toString());
    assertNotEquals(first, new SeriesPoint(13L, 3.5, Double.NaN));
    assertNotEquals(first, new SeriesPoint(12L, 3.5, 0.0));
    assertNotEquals(first, null);
    assertTrue(first.isNull(1));
    assertFalse(first.isNull(0));
    assertEquals(3, first.getInt(0));
    assertEquals(3L, first.getLong(0));
    assertEquals(3.5f, first.getFloat(0), 0.0f);
    assertTrue(first.getBoolean(0));
    assertEquals("3.5", first.getBinary(0).getStringValue());
  }

  @Test
  public void iteratorResetsToTheFirstSample() throws Exception {
    SeriesPoint first = new SeriesPoint(1, 3.0);
    RowIterator it = SeriesPoint.iterator(List.of(first));
    assertSame(first, it.next());
    assertFalse(it.hasNextRow());
    it.reset();
    assertTrue(it.hasNextRow());
    assertEquals(1L, it.next().getTime());
  }

  @Test
  public void analysisOrdersInputsAndLeavesPartitionColumnsToTheEngine() {
    TableArgument data =
        new TableArgument(
            List.of(Optional.of("v"), Optional.of("device"), Optional.of("time")),
            List.of(Type.FLOAT, Type.STRING, Type.TIMESTAMP),
            List.of("device"),
            List.of("time"),
            false);
    TableFunctionAnalysis result = analyze(new ProfileFunctions.ZScore(), data, Map.of());
    assertEquals(List.of(2, 0), result.getRequiredColumns().get("DATA"));
    assertFalse(result.isRequireRecordSnapshot());
    assertEquals(
        List.of("time", "value"),
        result.getProperColumnSchema().orElseThrow().getFields().stream()
            .map(f -> f.getName().orElseThrow())
            .toList());
    assertThrows(
        UDFArgumentNotValidException.class,
        () -> analyze(new SignalFunctions.Conv(), data, Map.of()));
    TableArgument noOrder =
        new TableArgument(
            data.getFieldNames(), data.getFieldTypes(), List.of("device"), List.of(), false);
    assertThrows(
        UDFArgumentNotValidException.class,
        () -> analyze(new ProfileFunctions.Acf(), noOrder, Map.of()));
  }

  @Test
  public void validateOrderingAndBoundAllocations() {
    ProfileFunctions.ZScore fn = new ProfileFunctions.ZScore();
    assertThrows(
        UDFArgumentNotValidException.class, () -> run(fn, new Object[][] {{1L, 1}, {1L, 2}}));
    assertThrows(
        UDFArgumentNotValidException.class, () -> run(fn, new Object[][] {{2L, 1}, {1L, 2}}));
    assertThrows(UDFArgumentNotValidException.class, () -> run(fn, new Object[][] {{null, 1}}));
    assertEquals(0, run(fn, series(Double.NaN, Double.POSITIVE_INFINITY))[0].getPositionCount());
    assertThrows(
        UDFArgumentNotValidException.class,
        () -> run(new ProfileFunctions.Acf(), series(new double[4097])));
  }

  @Test
  public void retainCauseWhenTimestampArithmeticOverflows() {
    Object[][] rows = {{Long.MIN_VALUE, 1L}, {Long.MAX_VALUE, 3L}};
    UDFException error =
        assertThrows(
            UDFException.class,
            () -> run(new SequenceFunctions.Resample(), rows, Map.of("EVERY", 1L)));
    assertTrue(error.getCause() instanceof ArithmeticException);
  }

  @Test
  public void quantityLimitsApplyToTheWholePartition() {
    assertThrows(UDFArgumentNotValidException.class, () -> Arguments.number(record("x"), 0));
    assertEquals(123.0, Arguments.number(record(123L), 0), 0.0);
    assertThrows(
        UDFArgumentNotValidException.class,
        () ->
            run(
                new RepairFunctions.Timestamps(),
                series(new double[46]),
                Map.of("INTERVAL_SIZE", 1L)));
  }
}
