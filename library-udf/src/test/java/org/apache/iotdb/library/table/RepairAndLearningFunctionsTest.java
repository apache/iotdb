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
        run(fn, series(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 30))[1],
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
    values(run(fn, sparse)[1], 10.0 / 11);
    Column[] two = run(fn, series(1, 2, 3, 10, 1, 2, 3, 10, 1, 2, 3, 10), Map.of("P", 2));
    keys(two[0], 1, 2);
    values(two[1], 0.3119528174, 0.2701700876);
    assertThrows(UDFArgumentNotValidException.class, () -> run(fn, series(1)));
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
    assertThrows(UDFArgumentNotValidException.class, () -> run(fn, rows, Map.of("L", 8, "K", 2)));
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
}
