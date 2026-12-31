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
import org.apache.iotdb.library.drepair.util.Screen;
import org.apache.iotdb.library.drepair.util.TimestampInterval;
import org.apache.iotdb.library.drepair.util.TimestampRepair;
import org.apache.iotdb.library.drepair.util.ValueRepair;
import org.apache.iotdb.library.i18n.LibraryUdfMessages;
import org.apache.iotdb.udf.api.type.Type;

import java.util.Arrays;
import java.util.List;

import static org.apache.iotdb.library.table.Arguments.limit;
import static org.apache.iotdb.library.table.Arguments.require;

public final class RepairFunctions {
  private static final String INTERVAL_SIZE = "INTERVAL_SIZE";
  private static final String MEDIAN = "median";
  private static final String CLUSTER = "cluster";
  private static final String SCREEN = "screen";
  private static final String MIN_SPEED = "MIN_SPEED";
  private static final String MAX_SPEED = "MAX_SPEED";
  private static final String SIGMA = "SIGMA";

  private RepairFunctions() {
    throw new IllegalStateException(LibraryUdfMessages.UTILITY_CLASS);
  }

  public static final class Timestamps extends SeriesTableFunction.Buffered {
    public Timestamps() {
      super("timestamprepair", QUADRATIC_ROWS);
      parameter(INTERVAL_SIZE, Type.INT64, 0L);
      parameter(METHOD, Type.STRING, MEDIAN);
    }

    @Override
    void validate(Options o) {
      o.check(o.ticks(INTERVAL_SIZE) >= 0, INTERVAL_SIZE);
      o.choice(METHOD, MEDIAN, "mode", CLUSTER);
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) throws Exception {
      int n = points.size();
      if (n <= 2) {
        for (SeriesPoint p : points) {
          out.emit(p.time(), p.value());
        }
        return;
      }
      long[] times = points.stream().mapToLong(SeriesPoint::time).toArray();
      long span = Math.subtractExact(times[n - 1], times[0]);
      long interval = o.ticks(INTERVAL_SIZE);
      if (interval == 0) {
        interval = inferInterval(o, points, times);
      }
      o.check(
          interval > 0
              && times[0] >= Long.MIN_VALUE + interval
              && times[n - 1] <= Long.MAX_VALUE - interval,
          INTERVAL_SIZE);
      // The mode-aligned origin may precede the first sample by up to one interval.
      limit(span / interval, MAX_ROWS - 3, name, LibraryUdfMessages.EXCEPTION_OUTPUT_ROWS_1F73947F);
      limit(
          (span / interval + 4) * (n + 1),
          2_000_000,
          name,
          LibraryUdfMessages.EXCEPTION_CELLS_5C203840);
      TimestampRepair repair = new TimestampRepair(SeriesPoint.iterator(points), interval, 2);
      repair.dpRepair();
      long[] repaired = repair.getRepaired();
      double[] values = repair.getRepairedValue();
      for (int i = 0; i < repaired.length; i++) {
        out.emit(repaired[i], Double.isNaN(values[i]) ? null : values[i]);
      }
    }

    private long inferInterval(Options o, List<SeriesPoint> points, long[] times) {
      return switch (o.choice(METHOD, MEDIAN, "mode", CLUSTER)) {
        case "mode" -> SequenceFunctions.interval(points, times.length);
        case CLUSTER -> new TimestampInterval(times, new double[times.length]).getInterval(-3);
        default -> medianInterval(times);
      };
    }

    private long medianInterval(long[] t) {
      long[] intervals = new long[t.length - 1];
      for (int i = 0; i < intervals.length; i++) {
        intervals[i] = t[i + 1] - t[i];
      }
      Arrays.sort(intervals);
      long lo = intervals[(intervals.length - 1) / 2];
      long hi = intervals[intervals.length / 2];
      return lo + (hi - lo) / 2;
    }
  }

  public static final class Values extends SeriesTableFunction.Buffered {
    public Values() {
      super("valuerepair", QUADRATIC_ROWS);
      parameter(METHOD, Type.STRING, SCREEN);
      parameter(MIN_SPEED, Type.DOUBLE, Double.NaN);
      parameter(MAX_SPEED, Type.DOUBLE, Double.NaN);
      parameter("CENTER", Type.DOUBLE, 0.0);
      parameter(SIGMA, Type.DOUBLE, Double.NaN);
    }

    @Override
    void validate(Options o) {
      o.choice(METHOD, SCREEN, "lsgreedy");
      double minSpeed = o.number(MIN_SPEED);
      double maxSpeed = o.number(MAX_SPEED);
      o.check(!Double.isInfinite(minSpeed) && !Double.isInfinite(maxSpeed), "MIN_SPEED/MAX_SPEED");
      o.check(
          Double.isNaN(minSpeed) || Double.isNaN(maxSpeed) || minSpeed < maxSpeed,
          "MIN_SPEED/MAX_SPEED");
      o.check(
          Double.isNaN(o.number(SIGMA))
              || (o.number(SIGMA) > 0 && Double.isFinite(o.number(SIGMA))),
          SIGMA);
    }

    @Override
    boolean keepMissing() {
      return true;
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) throws Exception {
      if (points.size() < 3
          || points.stream().filter(p -> Double.isFinite(p.value())).limit(2).count() < 2) {
        return;
      }
      ValueRepair repair;
      if (SCREEN.equalsIgnoreCase(o.text(METHOD))) {
        Screen screen = new Screen(SeriesPoint.iterator(points));
        require(
            !screen.needsSpeedBounds()
                || (Double.isFinite(o.number(MIN_SPEED)) && Double.isFinite(o.number(MAX_SPEED))),
            LibraryUdfMessages
                .EXCEPTION_VALUEREPAIR_NEEDS_EXPLICIT_MIN_SPEED_AND_MAX_SPEED_WHEN_SPEEDS_VARY_BUT_THEIR_MAD_IS_WITHIN_ROUNDING_ERROR_EA8A0A3D);
        if (!Double.isNaN(o.number(MIN_SPEED))) {
          screen.setSmin(o.number(MIN_SPEED));
        }
        if (!Double.isNaN(o.number(MAX_SPEED))) {
          screen.setSmax(o.number(MAX_SPEED));
        }
        screen.repair();
        repair = screen;
      } else {
        LsGreedy greedy = new LsGreedy(SeriesPoint.iterator(points));
        if (!Double.isNaN(o.number(SIGMA))) {
          greedy.setSigma(o.number(SIGMA));
        }
        greedy.setCenter(o.number("CENTER"));
        require(
            !greedy.needsSigma(),
            LibraryUdfMessages
                .EXCEPTION_VALUEREPAIR_NEEDS_EXPLICIT_SIGMA_WHEN_THE_MAD_OF_SPEED_CHANGES_IS_WITHIN_ROUNDING_ERROR_EFA49B69);
        greedy.repair(100_000);
        repair = greedy;
      }
      for (int i = 0; i < points.size(); i++) {
        out.emit(points.get(i).time(), repair.getRepaired()[i]);
      }
    }
  }
}
