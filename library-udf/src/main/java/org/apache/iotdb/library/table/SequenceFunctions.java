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
import org.apache.iotdb.udf.api.relational.access.Record;
import org.apache.iotdb.udf.api.relational.table.processor.TableFunctionDataProcessor;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.commons.math3.stat.descriptive.rank.Median;
import org.apache.tsfile.block.column.ColumnBuilder;

import java.util.ArrayList;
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
    Runs(String name) {
      super(name, 1, 64);
      parameter("GAP", Type.INT64, 0L);
    }

    @Override
    boolean presenceOnly() {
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
    TableFunctionDataProcessor newProcessor(Options o) {
      return new RunProcessor(
          o.ticks("GAP"), this instanceof ConsecutiveWindows ? o.ticks(LENGTH) : 0);
    }

    // With an explicit gap no samples need buffering. Otherwise replay only the inference prefix.
    private final class RunProcessor extends OrderedProcessor {
      private static final int PREFIX = 128;
      private final List<SeriesPoint> prefix = new ArrayList<>();
      private final long length;
      private long gap;
      private long start;
      private long previousTime;
      private int count;

      RunProcessor(long gap, long length) {
        this.gap = gap;
        this.length = length;
      }

      @Override
      void accept(long time, Record input, List<ColumnBuilder> builders) {
        boolean valid = true;
        for (int i = 1; i < input.size(); i++) {
          if (input.isNull(i)) {
            valid = false;
            break;
          }
        }
        if (gap > 0) {
          consume(time, valid, builders);
          return;
        }
        prefix.add(new SeriesPoint(time, valid ? 1 : 0));
        if (prefix.size() == PREFIX) {
          inferAndReplay(builders);
        }
      }

      private void inferAndReplay(List<ColumnBuilder> builders) {
        gap = interval(prefix, PREFIX);
        for (SeriesPoint point : prefix) {
          consume(point.time(), point.getBoolean(0), builders);
        }
        prefix.clear();
      }

      private void consume(long time, boolean valid, List<ColumnBuilder> builders) {
        if (!valid
            || (count > 0 && (previousTime > Long.MAX_VALUE - gap || time != previousTime + gap))) {
          endRun(builders);
        }
        if (!valid) {
          return;
        }
        if (count == 0) {
          start = time;
        }
        previousTime = time;
        count = Math.incrementExact(count);
        if (length > 0) {
          long hops = length / gap;
          long intervals = count - 1L;
          if (intervals > hops || (intervals == hops && length % gap == 0)) {
            write(builders, start, Math.toIntExact(hops + 1));
            start += gap;
          }
        }
      }

      private void endRun(List<ColumnBuilder> builders) {
        if (length == 0 && count >= 2) {
          write(builders, start, count);
        }
        count = 0;
      }

      private void write(List<ColumnBuilder> builders, long time, int size) {
        builders.get(0).writeLong(time);
        builders.get(1).writeInt(size);
      }

      @Override
      public void finish(List<ColumnBuilder> builders, ColumnBuilder ignored) {
        if (prefix.size() > 1) {
          inferAndReplay(builders);
        }
        endRun(builders);
      }
    }
  }

  public static final class ConsecutiveSequences extends Runs {
    public ConsecutiveSequences() {
      super("consecutivesequences");
    }
  }

  public static final class ConsecutiveWindows extends Runs {
    public ConsecutiveWindows() {
      super("consecutivewindows");
      parameter(LENGTH, Type.INT64, null);
    }

    @Override
    void validate(Options o) {
      super.validate(o);
      o.check(o.ticks(LENGTH) > 0, LENGTH);
    }
  }

  public static final class Resample extends SeriesTableFunction.Buffered {
    public Resample() {
      super("re_sample");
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
      List<SeriesPoint> anchors =
          anchors(points, start, last, step, o.text("AGGR").toLowerCase(Locale.ROOT));
      String mode = o.text(INTERP).toLowerCase(Locale.ROOT);
      int next = 0;
      for (int i = 0; i <= steps; i++) {
        long time = start + i * step;
        while (next < anchors.size() && anchors.get(next).time() < time) {
          next++;
        }
        SeriesPoint left = next == 0 ? null : anchors.get(next - 1);
        SeriesPoint right = next == anchors.size() ? null : anchors.get(next);
        out.emit(time, interpolate(time, left, right, mode));
      }
    }

    private List<SeriesPoint> anchors(
        List<SeriesPoint> points, long start, long last, long step, String aggr) {
      List<SeriesPoint> result = new ArrayList<>();
      int cursor = 0;
      while (cursor < points.size() && points.get(cursor).time() < start) {
        cursor++;
      }
      while (cursor < points.size() && points.get(cursor).time() <= last) {
        int first = cursor++;
        SeriesPoint point = points.get(first);
        long bucket = (point.time() - start) / step;
        while (cursor < points.size()
            && points.get(cursor).time() <= last
            && (points.get(cursor).time() - start) / step == bucket) {
          cursor++;
        }
        // A single observation retains its acquisition time. Only aggregates belong to the grid.
        result.add(
            cursor == first + 1
                ? point
                : new SeriesPoint(
                    start + bucket * step, aggregate(points.subList(first, cursor), aggr)));
      }
      return result;
    }

    private double interpolate(long time, SeriesPoint left, SeriesPoint right, String mode) {
      if (right != null && right.time() == time) {
        return right.value();
      }
      if ("ffill".equals(mode) && left != null) {
        return left.value();
      }
      if ("bfill".equals(mode) && right != null) {
        return right.value();
      }
      if ("linear".equals(mode) && left != null && right != null) {
        double ratio = (double) (time - left.time()) / (right.time() - left.time());
        return left.value() + (right.value() - left.value()) * ratio;
      }
      return Double.NaN;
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

  public static final class PtnSym extends SeriesTableFunction.Buffered {
    public PtnSym() {
      super("ptnsym");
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
