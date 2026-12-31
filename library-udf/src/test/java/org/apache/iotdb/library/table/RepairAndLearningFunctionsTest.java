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

import org.apache.iotdb.library.drepair.util.LsGreedy;
import org.apache.iotdb.udf.api.exception.UDFArgumentNotValidException;
import org.apache.iotdb.udf.api.exception.UDFException;

import org.apache.tsfile.block.column.Column;
import org.junit.Test;

import java.util.Arrays;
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

public class RepairAndLearningFunctionsTest {
  private static final String METHOD = "METHOD";
  private static final String OUTPUT = "OUTPUT";
  private static final String INTERVAL = "INTERVAL_SIZE";

  @Test
  public void timestampRepairFillsMissingTicksAndRejectsOversizeGrids() {
    RepairFunctions.Timestamps fn = new RepairFunctions.Timestamps();
    Object[][] data = {{0L, 1.0}, {1000L, 2.0}, {3000L, 4.0}, {4000L, 5.0}};
    Column[] result = run(fn, data, Map.of(INTERVAL, 1000L));
    keys(result[0], 0, 1000, 2000, 3000, 4000);
    assertTrue(result[1].isNull(2));
    assertEquals(5.0, result[1].getDouble(4), 0.0);
    keys(run(fn, data)[0], 0, 1000, 2000, 3000, 4000);
    keys(run(fn, data, Map.of(METHOD, "mode"))[0], 0, 1000, 2000, 3000, 4000);
    keys(run(fn, series(1, 2, 3, 4), Map.of(METHOD, "cluster"))[0], 1000, 2000, 3000, 4000);
    values(run(fn, series(4, 5))[1], 4, 5);
    Object[][] wide = {{1L, 1.0}, {2L, 2.0}, {300000L, 4.0}};
    assertThrows(UDFArgumentNotValidException.class, () -> run(fn, wide, Map.of(INTERVAL, 1L)));
  }

  @Test
  public void repairInterpolatesMissingRowsAndRetainsTimes() {
    RepairFunctions.Values fn = new RepairFunctions.Values();
    Object[][] gap = {{1000L, 1.0}, {2000L, null}, {3000L, 3.0}, {4000L, 4.0}};
    Column[] limited = run(fn, gap, Map.of("MIN_SPEED", 0.0, "MAX_SPEED", 0.002));
    keys(limited[0], 1000, 2000, 3000, 4000);
    values(limited[1], 1, 2, 3, 4);
    values(run(fn, gap, Map.of(METHOD, "lsgreedy", "SIGMA", 1.0))[1], 1, 2, 3, 4);
    values(
        run(
            fn,
            series(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 30),
            Map.of("MIN_SPEED", 0.0, "MAX_SPEED", 0.001))[1],
        1,
        2,
        3,
        4,
        5,
        6,
        7,
        8,
        9,
        10,
        11,
        12);
    assertThrows(
        UDFArgumentNotValidException.class,
        () -> run(fn, gap, Map.of("MIN_SPEED", 2.0, "MAX_SPEED", 1.0)));
  }

  @Test
  public void arCoefficientsMatchAnExplicitlyInterpolatedSequence() {
    LearningFunctions.Ar fn = new LearningFunctions.Ar();
    Object[][] sparse = {{1000L, 1.0}, {2000L, 2.0}, {4000L, 4.0}, {5000L, 5.0}};
    values(run(fn, sparse)[1], 0.4);
    Column[] two = run(fn, series(1, 2, 3, 10, 1, 2, 3, 10, 1, 2, 3, 10), Map.of("P", 2));
    keys(two[0], 1, 2);
    values(two[1], -13.0 / 48, -17.0 / 48);
    assertEquals(0, run(fn, series(1))[0].getPositionCount());
    assertEquals(0, run(fn, series(0, 0, 0))[0].getPositionCount());
    values(run(fn, series(19, 21, 19, 21, 19, 21))[1], -5.0 / 6);
    values(run(fn, series(-1, 1, -1, 1, -1, 1))[1], -5.0 / 6);
  }

  @Test
  public void clusteringKeepsWindowTimesAndSeparatesCentroidPositions() {
    Object[][] rows = series(1, 2, 3, 10, 1, 2, 3, 10, 1, 2, 3, 10);
    LearningFunctions.Cluster fn = new LearningFunctions.Cluster();
    Column[] result = run(fn, rows, Map.of("L", 3, "K", 2, "NORM", false));
    keys(result[0], 1000, 4000, 7000, 10000);
    counts(result[1], 0, 1, 0, 0);
    Column[] shape = run(fn, rows, Map.of("L", 3, "K", 2, METHOD, "kshape", OUTPUT, "centroid"));
    counts(shape[0], 0, 0, 0, 1, 1, 1);
    keys(shape[1], 0, 1, 2, 0, 1, 2);
    for (int i = 0; i < 6; i++) {
      assertTrue(Double.isFinite(shape[2].getDouble(i)));
    }
    Column[] medoids =
        run(fn, rows, Map.of("L", 3, "K", 2, METHOD, "medoidshape", "SAMPLE_RATE", 1.0));
    keys(medoids[0], 1000, 4000, 7000, 10000);
    for (int i = 0; i < 4; i++) {
      int label = medoids[1].getInt(i);
      assertTrue(label == 0 || label == 1);
    }
    assertEquals(0, run(fn, rows, Map.of("L", 8, "K", 2))[0].getPositionCount());
  }

  @Test
  public void greedyRepairHonorsUpdateBudget() throws Exception {
    List<SeriesPoint> points =
        List.of(new SeriesPoint(0, 0), new SeriesPoint(1, 20), new SeriesPoint(2, 0));
    LsGreedy greedy = new LsGreedy(SeriesPoint.iterator(points));
    greedy.setSigma(1.0);
    assertThrows(UDFException.class, () -> greedy.repair(1));
    greedy.repair();
    assertTrue(Math.abs(greedy.getRepaired()[1]) <= 1.5);
  }

  @Test
  public void timestampRepairBacktracksToRealGridTimes() {
    long t = 1700000000000L;
    Object[][] early = {
      {t - 100, 1.0}, {t + 1000, 2.0}, {t + 2000, 3.0}, {t + 3000, 4.0}, {t + 4000, 5.0}
    };
    Column[] fixed = run(new RepairFunctions.Timestamps(), early);
    keys(fixed[0], t - 1000, t, t + 1000, t + 2000, t + 3000, t + 4000);
    assertTrue(fixed[1].isNull(0));
    for (int i = 1; i <= 5; i++) {
      assertEquals(i, fixed[1].getDouble(i), 0);
    }
  }

  @Test
  public void timestampRepairKeepsAlignedValuesAndMarksRealGaps() {
    Object[][] input = new Object[100][];
    int pos = 0;
    for (int i = 0; i < 100; i++) {
      if (i != 60) {
        input[pos++] = new Object[] {1000L * i, (double) i};
      }
      if (i == 10) {
        input[pos++] = new Object[] {10500L, -1.0};
      }
    }
    Column[] fixed = run(new RepairFunctions.Timestamps(), input, Map.of(INTERVAL, 1000L));
    assertEquals(100, fixed[0].getPositionCount());
    for (int i = 0; i < 100; i++) {
      assertEquals(1000L * i, fixed[0].getLong(i));
      if (i == 60) {
        assertTrue(fixed[1].isNull(i));
      } else {
        assertEquals(i, fixed[1].getDouble(i), 0);
      }
    }
    Object[][] jitter = new Object[500][];
    for (int i = 0; i < 500; i++) {
      jitter[i] = new Object[] {i * 1_000_000_000L + (i % 3) * 500000, (double) i};
    }
    Column[] ns = run(new RepairFunctions.Timestamps(), jitter, Map.of(INTERVAL, 1_000_000_000L));
    for (int i = 0; i < 500; i++) {
      assertEquals(i * 1_000_000_000L, ns[0].getLong(i));
      assertEquals(i, ns[1].getDouble(i), 0);
    }
  }

  @Test
  public void clusterHandlesLargeTimeUnits() {
    long h = 3600000;
    Object[][] data = {
      {0L, 1.0}, {h, 2.0}, {2 * h, 3.0}, {122 * h, 4.0}, {123 * h, 5.0}, {124 * h, 6.0}
    };
    Column[] fixed = run(new RepairFunctions.Timestamps(), data, Map.of(METHOD, "cluster"));
    assertEquals(125, fixed[0].getPositionCount());
    assertEquals(4.0, fixed[1].getDouble(122), 0);
    assertTrue(fixed[1].isNull(121));
  }

  @Test
  public void zeroMadNeedsExplicitLimitsButShortPartitionsAreSkipped() {
    RepairFunctions.Values fn = new RepairFunctions.Values();
    double[] step = new double[100];
    Arrays.fill(step, 0, 70, 20);
    Arrays.fill(step, 70, 100, 25);
    Object[][] data = series(step);
    UDFArgumentNotValidException error =
        assertThrows(UDFArgumentNotValidException.class, () -> run(fn, data));
    assertTrue(error.getMessage().contains("MIN_SPEED"));
    values(run(fn, data, Map.of("MIN_SPEED", -0.01, "MAX_SPEED", 0.01))[1], step);
    double[] counter = new double[500];
    for (int i = 0; i < counter.length; i++) {
      counter[i] = i / 5;
    }
    assertThrows(UDFArgumentNotValidException.class, () -> run(fn, series(counter)));
    UDFArgumentNotValidException greedy =
        assertThrows(
            UDFArgumentNotValidException.class, () -> run(fn, data, Map.of(METHOD, "lsgreedy")));
    assertTrue(greedy.getMessage().contains("SIGMA"));
    values(run(fn, data, Map.of(METHOD, "lsgreedy", "SIGMA", 0.01))[1], step);
    values(run(fn, series(1, 1, 1))[1], 1, 1, 1);
    assertEquals(0, run(fn, series(1, 2))[0].getPositionCount());
    assertEquals(0, run(fn, series(1, Double.NaN, Double.NaN))[0].getPositionCount());
  }

  @Test
  public void clusteringIsReproducibleAndChecksWorkBeforeFitting() {
    LearningFunctions.Cluster fn = new LearningFunctions.Cluster();
    double[] x = new double[120];
    for (int i = 0; i < x.length; i++) {
      x[i] = Math.sin(i * 0.7) + Math.cos(i * 0.1);
    }
    Map<String, Object> options = Map.of("K", 3, "L", 6, METHOD, "medoidshape");
    Column one = run(fn, series(x), options)[1];
    Column two = run(fn, series(x), options)[1];
    for (int i = 0; i < 20; i++) {
      assertEquals(one.getInt(i), two.getInt(i));
    }
    for (String method : List.of("kshape", "medoidshape")) {
      Map<String, Object> huge = Map.of("K", 64, "L", 8, METHOD, method, "MAXITER", 1000);
      assertThrows(
          UDFArgumentNotValidException.class, () -> run(fn, series(new double[4096]), huge));
    }
  }

  @Test
  public void defaultRepairsPreserveDecimalRampsButRequireLimitsAtRealTransitions() {
    RepairFunctions.Values fn = new RepairFunctions.Values();
    for (boolean floats : new boolean[] {true, false}) {
      for (String method : List.of("screen", "lsgreedy")) {
        for (int length : new int[] {10, 100, 400}) {
          Object[][] ramp = new Object[length][2];
          Object[][] plateau = new Object[length][2];
          for (int i = 0; i < length; i++) {
            long time = 1000L * i;
            double x = (200 + i) / 10.0;
            double y = Math.min(i, length * 6 / 10) / 10.0;
            ramp[i] = new Object[] {time, floats ? (Object) (float) x : x};
            plateau[i] = new Object[] {time, floats ? (Object) (float) y : y};
          }
          Map<String, Object> options = Map.of(METHOD, method);
          Column[] result = run(fn, ramp, options);
          assertEquals(length, result[1].getPositionCount());
          for (int i = 0; i < length; i++) {
            assertEquals(((Number) ramp[i][1]).doubleValue(), result[1].getDouble(i), 0.0);
          }
          UDFArgumentNotValidException error =
              assertThrows(UDFArgumentNotValidException.class, () -> run(fn, plateau, options));
          assertTrue(error.getMessage().contains("screen".equals(method) ? "MAX_SPEED" : "SIGMA"));
        }
      }
    }
  }

  @Test
  public void oneSidedSpeedLimitsPreserveSteadyFloatRamps() {
    RepairFunctions.Values fn = new RepairFunctions.Values();
    for (int start : new int[] {1000, 100000}) {
      Object[][] ramp = new Object[1000][2];
      for (int i = 0; i < ramp.length; i++) {
        ramp[i] = new Object[] {1000L * i, (float) (start + i / 10.0)};
      }
      for (String bound : List.of("MIN_SPEED", "MAX_SPEED")) {
        Column result = run(fn, ramp, Map.of(bound, "MIN_SPEED".equals(bound) ? 0.0 : 0.001))[1];
        assertEquals(ramp.length, result.getPositionCount());
        for (int i = 0; i < ramp.length; i++) {
          assertEquals(bound + " at row " + i, (float) ramp[i][1], result.getDouble(i), 0.0);
        }
      }
    }
  }

  @Test
  public void oneSidedSpeedLimitsStillConstrainSteadyRamps() {
    RepairFunctions.Values fn = new RepairFunctions.Values();
    Object[][] ramp = series(0, 1, 2, 3, 4);
    values(run(fn, ramp, Map.of("MAX_SPEED", 0.0005))[1], 1, 1.5, 2, 2.5, 3);
    values(run(fn, ramp, Map.of("MIN_SPEED", 0.002))[1], -2, 0, 2, 4, 6);
  }

  @Test
  public void honorSuppliedParametersOnDecimalData() {
    RepairFunctions.Values fn = new RepairFunctions.Values();
    double[] plateau = {0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.6, 0.6, 0.6};
    values(run(fn, series(plateau), Map.of("MIN_SPEED", 0.0, "MAX_SPEED", 0.001))[1], plateau);
    values(run(fn, series(plateau), Map.of(METHOD, "lsgreedy", "SIGMA", 0.01))[1], plateau);
    values(
        run(fn, series(0.0, 0.1, 0.2, 0.3), Map.of("MIN_SPEED", 0.0, "MAX_SPEED", 0.00005))[1],
        0.10,
        0.15,
        0.20,
        0.25);
  }

  @Test
  public void periodicArMatchesTheYuleWalkerSolution() {
    LearningFunctions.Ar ar = new LearningFunctions.Ar();
    double[] alternating = new double[101];
    Arrays.setAll(alternating, i -> i % 2 == 0 ? 19.1 : 21.3);
    values(
        run(ar, series(alternating), Map.of("P", 2))[1],
        -0.9952199785386792,
        -0.005172178324065945);
    double[] four = {20.5, 21.1, 24.8, 22.3};
    double[] repeated = new double[40];
    Arrays.setAll(repeated, i -> four[i % 4]);
    values(
        run(ar, series(repeated), Map.of("P", 5))[1],
        -0.3647377736747384,
        -0.6718595695926515,
        -0.5878536378690703,
        0.27265417798593866,
        -0.23964842236200387);
  }
}
