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

import java.util.List;
import java.util.Map;

import static org.apache.iotdb.library.table.TableUdfTestSupport.counts;
import static org.apache.iotdb.library.table.TableUdfTestSupport.keys;
import static org.apache.iotdb.library.table.TableUdfTestSupport.run;
import static org.apache.iotdb.library.table.TableUdfTestSupport.series;
import static org.apache.iotdb.library.table.TableUdfTestSupport.values;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class ProfileFunctionsTest {
  @Test
  public void histogramKeepsEmptyBinsAndClampsOutliers() {
    Column[] hist =
        run(
            new ProfileFunctions.Histogram(),
            series(-1, 0, 1, 3, 8, 9, Double.NaN),
            Map.of("COUNT", 4, "MIN", 0.0, "MAX", 8.0));
    keys(hist[0], 0, 1, 2, 3);
    counts(hist[1], 3, 1, 0, 2);
    counts(run(new ProfileFunctions.Histogram(), series(2, 2, 2), Map.of("COUNT", 3))[1], 3, 0, 0);
    assertThrows(
        UDFArgumentNotValidException.class,
        () -> run(new ProfileFunctions.Histogram(), series(2), Map.of("COUNT", 0)));
  }

  @Test
  public void standardizeWithPopulationAndProvidedParameters() {
    ProfileFunctions.ZScore z = new ProfileFunctions.ZScore();
    Column[] data = run(z, series(1, Double.NaN, 3));
    keys(data[0], 1000, 3000);
    values(data[1], -1, 1);
    assertTrue(run(z, series(2, 2))[1].isNull(0));
    values(run(z, series(1, 3), Map.of("AVG", 2.0, "SD", 0.5))[1], -2, 2);
    assertThrows(UDFArgumentNotValidException.class, () -> run(z, series(2), Map.of("SD", 1.0)));
  }

  @Test
  public void lagIndicesAndCorrelationConventions() {
    Object[][] signal = series(1, 2, 3, 10);
    Column[] acf = run(new ProfileFunctions.Acf(), signal);
    keys(acf[0], -3, -2, -1, 0, 1, 2, 3);
    values(acf[1], 10, 11.5, 38.0 / 3, 28.5, 38.0 / 3, 11.5, 10);
    Column[] pacf = run(new ProfileFunctions.Pacf(), signal, Map.of("LAG", 2));
    keys(pacf[0], 0, 1, 2);
    values(pacf[1], 1, 0.04, -227.0 / 1248);
    keys(run(new ProfileFunctions.Pacf(), series(1, 2, 3))[0], 0, 1, 2);
    Column[] qlb = run(new ProfileFunctions.Qlb(), signal);
    keys(qlb[0], 1, 2);
    values(qlb[1], 0.04, -0.18);
    values(qlb[2], 0.9099218741589818, 0.8180760303995094);
    values(run(new ProfileFunctions.Qlb(), series(0, 0, 0, 0), Map.of("LAG", 1))[2], 1);
  }

  @Test
  public void partialAutocorrelationsStayBoundedForADailyCycle() {
    double[] hourly = new double[72];
    for (int i = 0; i < hourly.length; i++) {
      hourly[i] = Math.round(10 * (20 + 5 * Math.sin(2 * Math.PI * i / 24))) / 10.0;
    }
    Column result = run(new ProfileFunctions.Pacf(), series(hourly))[1];
    assertEquals(19, result.getPositionCount());
    assertEquals(0.9659121530584748, result.getDouble(1), 1e-10);
    assertEquals(-0.9711789686804059, result.getDouble(2), 1e-10);
    for (int lag = 1; lag < result.getPositionCount(); lag++) {
      assertTrue("lag " + lag, Math.abs(result.getDouble(lag)) <= 1);
    }
  }

  @Test
  public void splineIncludesBothEndpoints() {
    ProfileFunctions.Spline spline = new ProfileFunctions.Spline();
    Column[] rows = run(spline, series(1, 2, 3, 4, 5), Map.of("POINTS", 3));
    keys(rows[0], 1000, 3000, 5000);
    values(rows[1], 1, 3, 5);
    assertEquals(0, run(spline, series(1, 2), Map.of("POINTS", 3))[0].getPositionCount());
  }

  @Test
  public void segmentsEmitStartOrEveryPoint() {
    Object[][] signal = series(1, 2, 3, 10);
    ProfileFunctions.Segments fn = new ProfileFunctions.Segments();
    Column[] start = run(fn, signal);
    keys(start[0], 1000, 3000);
    values(start[1], 1, 3);
    Column[] all = run(fn, signal, Map.of("METHOD", "swab", "WINDOW_SIZE", 2, "OUTPUT", "all"));
    keys(all[0], 1000, 2000, 3000, 4000);
    values(all[1], 1, 2, 3, 10);
  }

  @Test
  public void shiftAndScaleDoNotChangeLjungBox() {
    Object[][] input = series(30, 40, 50, 120);
    Column[] rows = run(new ProfileFunctions.Qlb(), input);
    values(rows[1], 0.04, -0.18);
    values(rows[2], 0.9099218741589818, 0.8180760303995094);
  }

  @Test
  public void preservePositionsOfMissingObservations() {
    Object[][] gap = {{0L, 1.0}, {1000L, null}, {2000L, 3.0}, {3000L, 10.0}};
    Object[][] filled = series(1, 1, 3, 10);
    for (SeriesTableFunction fn :
        List.of(new ProfileFunctions.Pacf(), new ProfileFunctions.Qlb())) {
      Column a = run(fn, gap)[1];
      Column b = run(fn, filled)[1];
      assertEquals(b.getPositionCount(), a.getPositionCount());
      for (int i = 0; i < b.getPositionCount(); i++) {
        assertEquals(b.getDouble(i), a.getDouble(i), 1e-10);
      }
    }
  }

  @Test
  public void keepOddTailSeparateWhenErrorIsTooLarge() {
    values(
        run(new ProfileFunctions.Segments(), series(0, 0, 0, 0, 0, 10, 0), Map.of("OUTPUT", "all"))[
            1],
        0,
        0,
        0,
        0,
        0,
        10,
        0);
    values(
        run(new ProfileFunctions.Segments(), series(0, 10, 0), Map.of("OUTPUT", "all"))[1],
        0,
        10,
        0);
  }

  @Test
  public void nanosecondSplineStaysInsideInputRange() {
    for (long span : new long[] {4800000000000001L, 10000000000000003L}) {
      Object[][] rows = {
        {0L, 1.0}, {span / 4, 2.0}, {span / 2, 3.0}, {span * 3 / 4, 4.0}, {span, 5.0}
      };
      Column[] result = run(new ProfileFunctions.Spline(), rows, Map.of("POINTS", 497));
      assertEquals(0L, result[0].getLong(0));
      assertEquals(span, result[0].getLong(496));
      assertEquals(5.0, result[1].getDouble(496), 1e-12);
    }
  }

  @Test
  public void histogramDistinguishesUnusableDataFromBadBounds() {
    ProfileFunctions.Histogram fn = new ProfileFunctions.Histogram();
    assertEquals(0, run(fn, series(1, 2), Map.of("MIN", 10.0))[0].getPositionCount());
    assertEquals(0, run(fn, series(1, 2), Map.of("MAX", -1.0))[0].getPositionCount());
    assertThrows(
        UDFArgumentNotValidException.class,
        () -> run(fn, series(1, 2), Map.of("MIN", 10.0, "MAX", 1.0)));
    assertEquals(
        86400, run(new ProfileFunctions.ZScore(), series(new double[86400]))[0].getPositionCount());
  }
}
