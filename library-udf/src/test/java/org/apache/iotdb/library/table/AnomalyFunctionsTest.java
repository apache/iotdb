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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.apache.iotdb.library.table.TableUdfTestSupport.keys;
import static org.apache.iotdb.library.table.TableUdfTestSupport.run;
import static org.apache.iotdb.library.table.TableUdfTestSupport.series;
import static org.apache.iotdb.library.table.TableUdfTestSupport.values;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class AnomalyFunctionsTest {
  private static final String WINDOW = "WINDOW_SIZE";
  private static final String METHOD = "METHOD";

  @Test
  public void quartilesMayBeSuppliedOrInferred() {
    Object[][] rows = series(1, 2, 3, 10);
    AnomalyFunctions.Iqr fn = new AnomalyFunctions.Iqr();
    keys(run(fn, rows)[0], 4000);
    values(run(fn, rows, Map.of("Q1", 1.0, "Q3", 3.0))[1], 10);
    assertThrows(UDFArgumentNotValidException.class, () -> run(fn, rows, Map.of("Q1", 1.0)));
  }

  @Test
  public void sigmaScoresFirstWindowAndRollingTail() {
    AnomalyFunctions.KSigma fn = new AnomalyFunctions.KSigma();
    Column[] rows = run(fn, series(10, 1, 1, 1, 10), Map.of(WINDOW, 3, "K", 1.0));
    keys(rows[0], 1000, 5000);
    values(rows[1], 10, 10);
    assertEquals(0, run(fn, series(9))[0].getPositionCount());
  }

  @Test
  public void lofSupportsVectorsAndEmbedding() {
    AnomalyFunctions.Lof fn = new AnomalyFunctions.Lof();
    Object[][] points = {{1L, 1.0, 2}, {2L, 2.0, 4}, {3L, 3.0, 3}, {4L, 10.0, 1}};
    Column[] rows = run(fn, points, Map.of("K", 2));
    values(rows[1], 1, 1, 1, (Math.sqrt(53) + Math.sqrt(73)) / (2 * Math.sqrt(5)));
    Column[] embedded =
        run(fn, series(1, 2, 3, 4, 5), Map.of("K", 1, METHOD, "series", "EMBEDDING", 2, WINDOW, 4));
    keys(embedded[0], 1000, 2000, 3000);
    values(embedded[1], 1, 1, 1);
    assertThrows(
        UDFArgumentNotValidException.class, () -> run(fn, points, Map.of(METHOD, "series")));
  }

  @Test
  public void neighborCountsIncludeSelfAndDeduplicateOverlappingWindows() {
    AnomalyFunctions.Outlier fn = new AnomalyFunctions.Outlier();
    Column[] rows = run(fn, series(1, 1, 10, 1, 1, 1), Map.of("W", 3, "S", 1, "R", 0.0, "K", 2));
    keys(rows[0], 3000);
    values(rows[1], 10);
    assertEquals(0, run(fn, series(1, 2, 3), Map.of("W", 3))[0].getPositionCount());
  }

  @Test
  public void twoSidedFilterRespectsBothTimeAndPointDistances() {
    Column[] rows =
        run(new AnomalyFunctions.TwoSidedFilter(), series(1, 2, 3, 10), Map.of("LEN", 2));
    keys(rows[0], 2000, 3000);
    values(rows[1], 2, 3);
    Object[][] far = {{0L, 10.0}, {50000L, 10.0}};
    assertEquals(
        2, run(new AnomalyFunctions.TwoSidedFilter(), far, Map.of("LEN", 1))[0].getPositionCount());
  }

  @Test
  public void missDetectionFlushesShortAndLongRuns() {
    AnomalyFunctions.MissDetect fn = new AnomalyFunctions.MissDetect();
    Column[] shortRun = run(fn, series(1, 2, 3));
    assertEquals(3, shortRun[1].getPositionCount());
    assertFalse(shortRun[1].getBoolean(2));
    Column[] linear = run(fn, series(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 30));
    assertEquals(12, linear[1].getPositionCount());
    assertTrue(linear[1].getBoolean(0));
    assertFalse(linear[1].getBoolean(11));
  }

  @Test
  public void sigmaRecoversAfterFlatPeriodsAndSpikes() {
    AnomalyFunctions.KSigma fn = new AnomalyFunctions.KSigma();
    keys(run(fn, series(1, 2, 1, 1, 1, 1, 1, 1), Map.of(WINDOW, 3))[0]);
    // Compare against independent two-pass statistics for each window.
    Random random = new Random(29);
    double[] input = new double[120000];
    int w = 50;
    for (int i = 0; i < input.length; i++) {
      input[i] = i % 400 < 50 ? random.nextGaussian() + 20 : 20;
      if (i % 851 == 0) {
        input[i] = 1e9;
      }
    }
    List<Long> expected = new ArrayList<>();
    for (int end = w; end <= input.length; end++) {
      double mean = 0;
      for (int j = end - w; j < end; j++) {
        mean += input[j] / w;
      }
      double sum = 0;
      for (int j = end - w; j < end; j++) {
        sum += Math.pow(input[j] - mean, 2);
      }
      double threshold = 3 * Math.sqrt(sum / (w - 1));
      for (int j = end == w ? 0 : end - 1; j < end; j++) {
        if (Math.abs(input[j] - mean) > threshold) {
          expected.add((j + 1) * 1000L);
        }
      }
    }
    keys(
        run(fn, series(input), Map.of(WINDOW, w))[0],
        expected.stream().mapToLong(Long::longValue).toArray());
  }

  @Test
  public void isolatedPointScoresAboveItsNeighbors() {
    double[] x = new double[50];
    for (int i = 0; i < x.length; i++) {
      x[i] = 20 + Math.sin(i);
    }
    x[49] = 100;
    Column scores = run(new AnomalyFunctions.Lof(), series(x))[1];
    for (int i = 0; i < 49; i++) {
      assertTrue(scores.getDouble(49) > scores.getDouble(i));
    }
    values(run(new AnomalyFunctions.Lof(), series(2, 2, 2, 2))[1], 1, 1, 1, 1);
  }

  @Test
  public void twoSidedMeansUseActualNeighborsAndAbsoluteMagnitude() {
    AnomalyFunctions.TwoSidedFilter fn = new AnomalyFunctions.TwoSidedFilter();
    Object[][] slow = new Object[200][];
    for (int i = 0; i < slow.length; i++) {
      slow[i] = new Object[] {2000L * i, 100.0};
    }
    assertEquals(200, run(fn, slow)[0].getPositionCount());
    values(run(fn, series(-1, -1, -1, -1))[1], -1, -1, -1, -1);
    Column result = run(fn, series(-10, -10, -10, -500, -10, -10, -10), Map.of("LEN", 2))[0];
    keys(result, 1000, 2000, 3000, 5000, 6000, 7000);
  }

  @Test
  public void detectConsecutivePlateausAndNegativeEpochLines() {
    double[] input = new double[180];
    double[] levels = {0.11, 3.27, 2, 7, 5, 8};
    for (int i = 0; i < levels.length; i++) {
      Arrays.fill(input, i * 30, (i + 1) * 30, levels[i]);
    }
    AnomalyFunctions.MissDetect fn = new AnomalyFunctions.MissDetect();
    Column flags = run(fn, series(input))[1];
    assertEquals(input.length, flags.getPositionCount());
    for (int i = 0; i < input.length; i++) {
      assertTrue("row " + i, flags.getBoolean(i));
    }
    Object[][] line = new Object[50][];
    for (int i = 0; i < line.length; i++) {
      line[i] = new Object[] {i - 100L, (double) i};
    }
    Column slope = run(fn, line)[1];
    for (int i = 0; i < line.length; i++) {
      assertTrue(slope.getBoolean(i));
    }
  }
}
