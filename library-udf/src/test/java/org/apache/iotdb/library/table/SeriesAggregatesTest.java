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

import org.apache.iotdb.udf.api.State;
import org.apache.iotdb.udf.api.customizer.parameter.FunctionArguments;
import org.apache.iotdb.udf.api.exception.UDFArgumentNotValidException;
import org.apache.iotdb.udf.api.exception.UDFException;
import org.apache.iotdb.udf.api.type.Type;
import org.apache.iotdb.udf.api.utils.ResultValue;

import org.apache.tsfile.read.common.block.column.DoubleColumnBuilder;
import org.apache.tsfile.read.common.block.column.IntColumnBuilder;
import org.junit.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.apache.iotdb.library.table.TableUdfTestSupport.record;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class SeriesAggregatesTest {
  private static DoubleColumnBuilder result(SeriesAggregates function, State state) {
    DoubleColumnBuilder out = new DoubleColumnBuilder(null, 1);
    function.outputFinal(state, new ResultValue(out));
    return out;
  }

  @Test
  public void mergeInterleavedDtwAndReset() {
    SeriesAggregates fn = new SeriesAggregates.Dtw();
    State left = fn.createState();
    State right = fn.createState();
    fn.addInput(left, record(3L, 3.0, 3.0));
    fn.addInput(left, record(1L, 1.0, 2.0));
    fn.addInput(right, record(4L, 10.0, 1.0));
    fn.addInput(right, record(2L, 2.0, 4.0));
    fn.addInput(right, record(5L, null, 1.0));
    byte[] serialized = right.serialize();
    right.reset();
    right.deserialize(serialized);
    fn.combineState(left, right);
    right.reset();
    assertEquals(11.0, result(fn, left).build().getDouble(0), 0.0);
    left.reset();
    assertTrue(result(fn, left).build().isNull(0));
    assertThrows(
        UDFArgumentNotValidException.class,
        () -> left.deserialize(Arrays.copyOf(serialized, serialized.length - 1)));
  }

  @Test
  public void qualityAtNanosecondPrecision() {
    SeriesAggregates fn = new SeriesAggregates.Completeness();
    State a = fn.createState();
    State b = fn.createState();
    long origin = 1700000000000000000L;
    for (int i = 0; i < 12; i++) {
      fn.addInput(i % 2 == 0 ? a : b, record(origin + i, i == 5 ? null : 1.0, false));
    }
    assertTrue(result(fn, a).build().isNull(0));
    State copy = fn.createState();
    copy.deserialize(b.serialize());
    fn.combineState(a, copy);
    assertEquals(11.0 / 12.0, result(fn, a).build().getDouble(0), 1e-12);
    assertThrows(
        UDFArgumentNotValidException.class,
        () -> fn.addInput(copy, record(origin + 14, 1.0, true)));
    fn.combineState(a, b);
    assertThrows(UDFArgumentNotValidException.class, () -> result(fn, a));
  }

  @Test
  public void rejectOversizeMergedGroup() {
    SeriesAggregates fn = new SeriesAggregates.Period();
    State s = fn.createState();
    for (int i = 0; i < 2049; i++) {
      fn.addInput(s, record((long) i, 1.0));
    }
    State t = fn.createState();
    t.deserialize(s.serialize());
    assertThrows(UDFArgumentNotValidException.class, () -> fn.combineState(s, t));
  }

  @Test
  public void analyzeTimeAndValueTypes() {
    SeriesAggregates fn = new SeriesAggregates.Completeness();
    assertEquals(
        Type.DOUBLE,
        fn.analyze(
                new FunctionArguments(List.of(Type.TIMESTAMP, Type.INT32, Type.BOOLEAN), Map.of()))
            .getOutputDataType());
    assertThrows(
        UDFArgumentNotValidException.class,
        () -> fn.analyze(new FunctionArguments(List.of(Type.DOUBLE, Type.DOUBLE), Map.of())));
    assertThrows(
        UDFArgumentNotValidException.class,
        () -> fn.analyze(new FunctionArguments(List.of(Type.INT64, Type.TEXT), Map.of())));
    assertEquals(
        Type.INT32,
        new SeriesAggregates.Period()
            .analyze(new FunctionArguments(List.of(Type.INT64, Type.FLOAT), Map.of()))
            .getOutputDataType());
  }

  @Test
  public void qualityMetricsAndPeriod() {
    double[] x = {1, 2, 3, 10, 1, 2, 3, 10, 1, 2, 3, 10};
    assertEquals(1.0, score(new SeriesAggregates.Consistency(), x), 0.0);
    assertEquals(1.0, score(new SeriesAggregates.Timeliness(), x), 0.0);
    assertEquals(0.6875, score(new SeriesAggregates.Validity(), x), 0.0);
    SeriesAggregates.Period period = new SeriesAggregates.Period();
    State state = period.createState();
    for (int i = x.length - 1; i >= 0; i--) {
      period.addInput(state, record((long) i, (float) x[i]));
    }
    IntColumnBuilder out = new IntColumnBuilder(null, 1);
    period.outputFinal(state, new ResultValue(out));
    assertEquals(4, out.build().getInt(0));
  }

  private double score(SeriesAggregates fn, double[] x) {
    State state = fn.createState();
    for (int i = 0; i < x.length; i++) {
      fn.addInput(state, record((long) i, x[i]));
    }
    return result(fn, state).build().getDouble(0);
  }

  @Test
  public void preserveFlagsAndIgnoreMissingTimes() {
    SeriesAggregates fn = new SeriesAggregates.Completeness();
    State a = fn.createState();
    State b = fn.createState();
    fn.addInput(a, record(null, 1.0, false));
    fn.addInput(a, record(1L, 1.0, true));
    b.deserialize(a.serialize());
    assertThrows(UDFArgumentNotValidException.class, () -> fn.addInput(b, record(2L, 2.0, false)));
    b.reset();
    fn.addInput(b, record(2L, 2.0, false));
    assertThrows(UDFArgumentNotValidException.class, () -> fn.combineState(a, b));
    assertThrows(UDFArgumentNotValidException.class, () -> a.deserialize(new byte[] {3}));
  }

  @Test
  public void handleUndefinedQualityAndTimestampOverflow() {
    SeriesAggregates fn = new SeriesAggregates.Validity();
    State state = fn.createState();
    for (long i = 0; i < 11; i++) {
      fn.addInput(state, record(i, null));
    }
    assertTrue(result(fn, state).build().isNull(0));
    fn.addInput(state, record(Long.MIN_VALUE, 1.0));
    fn.addInput(state, record(Long.MAX_VALUE, 2.0));
    UDFException error = assertThrows(UDFException.class, () -> result(fn, state));
    assertTrue(error.getCause() instanceof ArithmeticException);
  }

  @Test
  public void estimationTracksRetainedBuffersAcrossMergeAndReset() {
    SeriesAggregates fn = new SeriesAggregates.Validity();
    State state = fn.createState();
    long empty = state.getEstimatedSize();
    for (int i = 0; i < 1000; i++) {
      fn.addInput(state, record((long) i, 1.0));
    }
    assertTrue(state.getEstimatedSize() >= empty + 16000);
    State partial = fn.createState();
    partial.deserialize(state.serialize());
    assertTrue(partial.getEstimatedSize() >= empty + 16000);
    fn.combineState(state, partial);
    assertTrue(state.getEstimatedSize() >= empty + 32000);
    state.reset();
    assertEquals(empty, state.getEstimatedSize());
  }

  @Test
  public void preserveLagPositionsAndRejectSpuriousPeaks() {
    SeriesAggregates.Period fn = new SeriesAggregates.Period();
    for (int mode = 0; mode < 4; mode++) {
      State state = fn.createState();
      for (int i = 287; i >= 0; i--) {
        double value =
            switch (mode) {
              case 0 -> 21.3;
              case 1 -> i;
              case 2 -> Math.sin(i * Math.PI / 12);
              default -> 1e7 + Math.sin(i * Math.PI / 12);
            };
        fn.addInput(state, record((long) i, mode >= 2 && i % 19 == 0 ? null : value));
      }
      IntColumnBuilder out = new IntColumnBuilder(null, 1);
      fn.outputFinal(state, new ResultValue(out));
      assertEquals(mode < 2 ? 0 : 24, out.build().getInt(0));
    }
  }

  @Test
  public void exactRampsAreValidAtDifferentScales() {
    for (double step : new double[] {0.1, 0.25, 0.3}) {
      double[] x = new double[100];
      for (int i = 0; i < x.length; i++) {
        x[i] = step * i;
      }
      assertEquals(1.0, score(new SeriesAggregates.Validity(), x), 0);
    }
  }

  @Test
  public void floatValiditySurvivesPartialAggregationAndReset() {
    SeriesAggregates fn = new SeriesAggregates.Validity();
    State left = fn.createState();
    State right = fn.createState();
    for (int i = 0; i < 20; i++) {
      fn.addInput(i % 2 == 0 ? left : right, record(1000L * i, i / 10.0f));
    }
    State merged = fn.createState();
    for (State part : List.of(left, right)) {
      State snapshot = fn.createState();
      snapshot.deserialize(part.serialize());
      fn.combineState(merged, snapshot);
    }
    assertEquals(1.0, result(fn, merged).build().getDouble(0), 0.0);
    merged.reset();
    for (int i = 0; i < 20; i++) {
      fn.addInput(merged, record(1000L * i, (double) (i / 10.0f)));
    }
    // A DOUBLE column containing already rounded data must not inherit the previous FLOAT
    // tolerance.
    assertTrue(result(fn, merged).build().getDouble(0) < 1.0);
  }

  @Test
  public void extremeReadingsDoNotHideOtherOutliers() {
    SeriesAggregates fn = new SeriesAggregates.Validity();
    double[] x = {20.1, 19.8, 20.3, 20.0, 60, 19.9, 20.2, 20.4, 3.4e38, 20.1, 20.2, 19.9};
    assertEquals(1.0 - 13.0 / 48.0, score(fn, x), 1e-12);
    x[8] = 19.7;
    assertEquals(1.0 - 8.0 / 48.0, score(fn, x), 1e-12);
    double[] steps = new double[200];
    Arrays.fill(steps, 20.0);
    for (int i = 10; i < steps.length; i += 20) {
      steps[i] = 60;
    }
    double initial = score(fn, steps);
    steps[100] = 3.4e38;
    assertTrue(score(fn, steps) < initial);
  }
}
