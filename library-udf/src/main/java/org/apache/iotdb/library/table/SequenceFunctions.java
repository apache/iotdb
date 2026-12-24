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

import org.apache.iotdb.library.i18n.LibraryUdfMessages;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.commons.math3.stat.descriptive.rank.Median;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.apache.iotdb.library.table.Arguments.limit;

public final class SequenceFunctions {
  private static final String LENGTH = "LENGTH";
  private static final String EVERY = "EVERY";
  private static final String INTERP = "INTERP";
  private static final String END_TIME = "END_TIME";

  private SequenceFunctions() {
    throw new IllegalStateException(LibraryUdfMessages.UTILITY_CLASS);
  }

  static long interval(List<SeriesPoint> p, int prefix) {
    Map<Long, Integer> counts = new HashMap<>();
    int best = 0;
    long result = 0;
    for (int i = 1; i < Math.min(p.size(), prefix); i++) {
      long diff = Math.subtractExact(p.get(i).time(), p.get(i - 1).time());
      int count = counts.merge(diff, 1, Integer::sum);
      if (count > best) {
        result = diff;
        best = count;
      }
    }
    return result;
  }

  private abstract static class Runs extends SeriesTableFunction {
    Runs() {
      super(1, 64, MAX_ROWS);
      parameter("GAP", Type.INT64, 0L);
    }

    @Override
    boolean presenceOnly() {
      return true;
    }

    @Override
    boolean keepMissing() {
      return true;
    }

    @Override
    List<Field> fields(Options o) {
      return List.of(TIME, new Field("point_count", Type.INT32));
    }

    @Override
    void validate(Options o) {
      o.check(o.ticks("GAP") >= 0, "GAP");
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      if (points.size() < 2) {
        return;
      }
      long gap = o.ticks("GAP");
      if (gap == 0) {
        gap = interval(points, 128);
      }
      int start = 0;
      for (int i = 0; i <= points.size(); i++) {
        boolean missing =
            i == points.size() || Arrays.stream(points.get(i).values()).anyMatch(Double::isNaN);
        if (missing
            || i > start
                && Math.subtractExact(points.get(i).time(), points.get(i - 1).time()) != gap) {
          if (i - start >= 2) {
            emitRun(points, start, i, gap, o, out);
          }
          start = missing ? i + 1 : i;
        }
      }
    }

    abstract void emitRun(
        List<SeriesPoint> points, int start, int end, long gap, Options o, Output out);
  }

  public static final class ConsecutiveSequences extends Runs {
    @Override
    void emitRun(List<SeriesPoint> points, int start, int end, long gap, Options o, Output out) {
      out.emit(points.get(start).time(), end - start);
    }
  }

  public static final class ConsecutiveWindows extends Runs {
    public ConsecutiveWindows() {
      parameter(LENGTH, Type.INT64, null);
    }

    @Override
    void validate(Options o) {
      super.validate(o);
      o.check(o.ticks(LENGTH) > 0, LENGTH);
    }

    @Override
    void emitRun(List<SeriesPoint> points, int start, int end, long gap, Options o, Output out) {
      long length = o.ticks(LENGTH);
      long hops = length / gap;
      if (hops >= end - start) {
        return;
      }
      int count = (int) hops + 1;
      int required = count + (length % gap == 0 ? 0 : 1);
      for (int i = start; i <= end - required; i++) {
        out.emit(points.get(i).time(), count);
      }
    }
  }

  public static final class Resample extends SeriesTableFunction {
    public Resample() {
      parameter(EVERY, Type.INT64, null);
      parameter("AGGR", Type.STRING, "mean");
      parameter(INTERP, Type.STRING, "nan");
      parameter(START_TIME, Type.INT64, Long.MIN_VALUE);
      parameter(END_TIME, Type.INT64, Long.MAX_VALUE);
    }

    @Override
    void validate(Options o) {
      o.check(o.ticks(EVERY) > 0, EVERY);
      o.check(o.ticks(START_TIME) < o.ticks(END_TIME), "START_TIME/END_TIME");
      o.choice("AGGR", "min", "max", "mean", "median", "first", "last");
      o.choice(INTERP, "nan", "ffill", "bfill", "linear");
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      long step = o.ticks(EVERY);
      long start = o.ticks(START_TIME);
      long end = o.ticks(END_TIME);
      if (start == Long.MIN_VALUE) {
        start = points.get(0).time();
      }
      long last = end == Long.MAX_VALUE ? points.get(points.size() - 1).time() : end - 1;
      if (last < start) {
        return;
      }
      long steps = Math.subtractExact(last, start) / step;
      limit(steps, MAX_ROWS - 1, name, LibraryUdfMessages.EXCEPTION_OUTPUT_ROWS_1F73947F);
      double[] buckets = new double[(int) steps + 1];
      fillBuckets(points, buckets, start, last, step, o.text("AGGR").toLowerCase(Locale.ROOT));
      interpolate(buckets, start, step, o.text(INTERP).toLowerCase(Locale.ROOT), out);
    }

    private void fillBuckets(
        List<SeriesPoint> points, double[] buckets, long start, long last, long step, String aggr) {
      Arrays.fill(buckets, Double.NaN);
      int cursor = 0;
      while (cursor < points.size() && points.get(cursor).time() < start) {
        cursor++;
      }
      for (int i = 0; i < buckets.length; i++) {
        int first = cursor;
        while (cursor < points.size()
            && points.get(cursor).time() <= last
            && (points.get(cursor).time() - start) / step == i) {
          cursor++;
        }
        if (first < cursor) {
          buckets[i] = aggregate(points.subList(first, cursor), aggr);
        }
      }
    }

    private void interpolate(double[] buckets, long start, long step, String interp, Output out) {
      int prev = -1;
      int next = 0;
      for (int i = 0; i < buckets.length; i++) {
        while (next < buckets.length && Double.isNaN(buckets[next])) {
          next++;
        }
        double v = buckets[i];
        if (!Double.isNaN(v)) {
          prev = i;
          next = i + 1;
        } else if ("ffill".equals(interp) && prev >= 0) {
          v = buckets[prev];
        } else if ("bfill".equals(interp) && next < buckets.length) {
          v = buckets[next];
        } else if ("linear".equals(interp) && prev >= 0 && next < buckets.length) {
          v = buckets[prev] + (buckets[next] - buckets[prev]) * (i - prev) / (next - prev);
        }
        out.emit(start + i * step, v);
      }
    }

    private double aggregate(List<SeriesPoint> points, String aggr) {
      return switch (aggr) {
        case "first" -> points.get(0).value();
        case "last" -> points.get(points.size() - 1).value();
        case "min" -> points.stream().mapToDouble(SeriesPoint::value).min().getAsDouble();
        case "max" -> points.stream().mapToDouble(SeriesPoint::value).max().getAsDouble();
        case "median" ->
            new Median().evaluate(points.stream().mapToDouble(SeriesPoint::value).toArray());
        default -> points.stream().mapToDouble(SeriesPoint::value).average().getAsDouble();
      };
    }
  }

  public static final class PtnSym extends SeriesTableFunction {
    public PtnSym() {
      parameter(WINDOW_SIZE, Type.INT32, 10);
      parameter(THRESHOLD, Type.DOUBLE, Double.MAX_VALUE);
    }

    @Override
    void validate(Options o) {
      o.positive(WINDOW_SIZE, 1024);
      o.check(o.number(THRESHOLD) >= 0, THRESHOLD);
    }

    @Override
    void evaluate(List<SeriesPoint> p, Options o, Output out) {
      int w = o.integer(WINDOW_SIZE);
      if (w > p.size()) {
        return;
      }
      limit(
          (long) w * w * (p.size() - w + 1),
          64_000_000,
          name,
          LibraryUdfMessages.EXCEPTION_CELLS_5C203840);
      double[] cost = new double[w];
      for (int start = 0; start <= p.size() - w; start++) {
        // Fill the upper triangle by decreasing left endpoint, keeping one row.
        Arrays.fill(cost, 0);
        for (int i = w - 2; i >= 0; i--) {
          double diagonal = 0;
          for (int j = i + 1; j < w; j++) {
            double below = cost[j];
            double delta = p.get(start + i).value() - p.get(start + j).value();
            cost[j] = delta * delta + Math.min(diagonal, Math.min(below, cost[j - 1]));
            diagonal = below;
          }
        }
        if (cost[w - 1] <= o.number(THRESHOLD)) {
          out.emit(p.get(start).time(), cost[w - 1]);
        }
      }
    }
  }
}
