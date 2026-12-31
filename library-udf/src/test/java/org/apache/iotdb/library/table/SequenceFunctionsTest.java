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

import org.apache.iotdb.udf.api.exception.UDFArgumentNotValidException;

import org.apache.tsfile.block.column.Column;
import org.junit.Test;

import java.util.Map;

import static org.apache.iotdb.library.table.TableUdfTestSupport.counts;
import static org.apache.iotdb.library.table.TableUdfTestSupport.keys;
import static org.apache.iotdb.library.table.TableUdfTestSupport.run;
import static org.apache.iotdb.library.table.TableUdfTestSupport.series;
import static org.apache.iotdb.library.table.TableUdfTestSupport.values;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class SequenceFunctionsTest {
  private static final String EVERY = "EVERY";
  private static final String INTERP = "INTERP";
  private static final String AGGR = "AGGR";
  private static final String WINDOW = "WINDOW_SIZE";

  @Test
  public void detectRunsAcrossGapsAndNulls() {
    Object[][] points = {
      {0L, 1, "a"},
      {2L, 2, "a"},
      {4L, 3, null},
      {6L, 4, "a"},
      {8L, 5, "b"},
      {10L, 6, "b"},
      {15L, 7, "b"}
    };
    Column[] runs = run(new SequenceFunctions.ConsecutiveSequences(), points);
    keys(runs[0], 0, 6);
    counts(runs[1], 2, 3);
    Column[] windows =
        run(new SequenceFunctions.ConsecutiveWindows(), points, Map.of("LENGTH", 4L, "GAP", 2L));
    keys(windows[0], 6);
    counts(windows[1], 3);
    assertEquals(
        0, run(new SequenceFunctions.ConsecutiveSequences(), series(1))[0].getPositionCount());
  }

  @Test
  public void continuousWindowsIncludeEndpointsAndDoNotAddPhantomRows() {
    SequenceFunctions.ConsecutiveWindows fn = new SequenceFunctions.ConsecutiveWindows();
    Object[][] points = series(1, 2, 3, 4);
    Column[] rows = run(fn, points, Map.of("LENGTH", 2000L));
    keys(rows[0], 1000, 2000);
    counts(rows[1], 3, 3);
    counts(run(fn, points, Map.of("LENGTH", 1500L))[1], 2, 2);
    assertEquals(0, run(fn, points, Map.of("LENGTH", 4000L))[0].getPositionCount());
  }

  @Test
  public void resampleHalfOpenIntervalsAndInterpolate() {
    SequenceFunctions.Resample fn = new SequenceFunctions.Resample();
    Object[][] points = {{0L, 0.0}, {1L, 2.0}, {3L, 6.0}, {4L, 8.0}};
    Column[] rows =
        run(fn, points, Map.of(EVERY, 1L, "START_TIME", 1L, "END_TIME", 4L, INTERP, "linear"));
    keys(rows[0], 1, 2, 3);
    values(rows[1], 2, 4, 6);
    values(run(fn, points, Map.of(EVERY, 1L, INTERP, "ffill"))[1], 0, 2, 2, 6, 8);
    values(run(fn, points, Map.of(EVERY, 1L, INTERP, "bfill"))[1], 0, 2, 6, 6, 8);
    values(run(fn, points, Map.of(EVERY, 1L))[1], 0, 2, Double.NaN, 6, 8);
    assertEquals(0, run(fn, points, Map.of(EVERY, 1L, "START_TIME", 8L))[0].getPositionCount());
  }

  @Test
  public void resampleAggregatesAndGridLimits() {
    SequenceFunctions.Resample fn = new SequenceFunctions.Resample();
    Object[][] rows = series(3, 1, 8, 10);
    values(run(fn, rows, Map.of(EVERY, 3000L))[1], 4, 10);
    values(run(fn, rows, Map.of(EVERY, 3000L, AGGR, "first"))[1], 3, 10);
    values(run(fn, rows, Map.of(EVERY, 3000L, AGGR, "last"))[1], 8, 10);
    values(run(fn, rows, Map.of(EVERY, 3000L, AGGR, "median"))[1], 3, 10);
    values(run(fn, rows, Map.of(EVERY, 3000L, AGGR, "min"))[1], 1, 10);
    values(run(fn, rows, Map.of(EVERY, 3000L, AGGR, "max"))[1], 8, 10);
    assertThrows(UDFArgumentNotValidException.class, () -> run(fn, rows, Map.of(EVERY, 0L)));
    assertThrows(
        UDFArgumentNotValidException.class,
        () -> run(fn, rows, Map.of(EVERY, 1L, "END_TIME", 1000000L)));
    assertThrows(
        UDFArgumentNotValidException.class,
        () -> run(fn, rows, Map.of(EVERY, 1L, AGGR, "invalid")));
  }

  @Test
  public void symmetricWindowsFilterByCost() {
    SequenceFunctions.PtnSym fn = new SequenceFunctions.PtnSym();
    Object[][] points = series(1, 2, 1, 5);
    Column[] matches = run(fn, points, Map.of(WINDOW, 3, "THRESHOLD", 0.0));
    keys(matches[0], 1000);
    values(matches[1], 0.0);
    assertEquals(0, run(fn, points)[0].getPositionCount());
  }

  @Test
  public void interpolationUsesActualObservationTimes() {
    Object[][] input = {{0L, 0.0}, {1000L, 1.0}, {2000L, 2.0}};
    SequenceFunctions.Resample fn = new SequenceFunctions.Resample();
    Column[] linear = run(fn, input, Map.of(EVERY, 400L, INTERP, "linear"));
    keys(linear[0], 0, 400, 800, 1200, 1600, 2000);
    values(linear[1], 0, 0.4, 0.8, 1.2, 1.6, 2);
    values(run(fn, input, Map.of(EVERY, 400L, INTERP, "ffill"))[1], 0, 0, 0, 1, 1, 2);
    values(run(fn, input, Map.of(EVERY, 400L, INTERP, "bfill"))[1], 0, 1, 1, 2, 2, 2);
    values(
        run(fn, input, Map.of(EVERY, 400L))[1],
        0,
        Double.NaN,
        Double.NaN,
        Double.NaN,
        Double.NaN,
        2);
  }

  @Test
  public void offGridSingletonsNeedInterpolationEvenInNonemptyBuckets() {
    Object[][] rows = {{0L, 10}, {1200L, 11}, {2000L, 12}, {2500L, 14}, {3400L, 15}};
    SequenceFunctions.Resample fn = new SequenceFunctions.Resample();
    Column[] output = run(fn, rows, Map.of(EVERY, 1000L));
    keys(output[0], 0, 1000, 2000, 3000);
    values(output[1], 10, Double.NaN, 13, Double.NaN);
    values(run(fn, rows, Map.of(EVERY, 1000L, INTERP, "bfill"))[1], 10, 11, 13, 15);
  }

  @Test
  public void continuousRunsSpanPrefixAndBufferedPartitionLimits() {
    Object[][] data = series(new double[140000]);
    Column[] runs = run(new SequenceFunctions.ConsecutiveSequences(), data);
    keys(runs[0], 1000);
    counts(runs[1], 140000);
    Column[] windows =
        run(new SequenceFunctions.ConsecutiveWindows(), data, Map.of("LENGTH", 2000L));
    assertEquals(139998, windows[0].getPositionCount());
    assertEquals(139998000L, windows[0].getLong(139997));
    assertEquals(3, windows[1].getInt(139997));
  }
}
