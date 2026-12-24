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

import org.apache.iotdb.commons.queryengine.utils.TimestampPrecisionUtils;
import org.apache.iotdb.library.anomaly.util.StreamMissDetector;
import org.apache.iotdb.library.i18n.LibraryUdfMessages;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.ratis.thirdparty.com.google.common.math.Quantiles;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.apache.iotdb.library.table.Arguments.limit;

public final class AnomalyFunctions {
  private static final String MINLEN = "MINLEN";
  private static final String EMBEDDING = "EMBEDDING";

  private AnomalyFunctions() {
    throw new IllegalStateException(LibraryUdfMessages.UTILITY_CLASS);
  }

  public static final class Iqr extends SeriesTableFunction {
    public Iqr() {
      parameter("Q1", Type.DOUBLE, Double.NaN);
      parameter("Q3", Type.DOUBLE, Double.NaN);
    }

    @Override
    void validate(Options o) {
      o.check(
          Double.isNaN(o.number("Q1")) && Double.isNaN(o.number("Q3"))
              || o.number("Q1") < o.number("Q3"),
          "Q1/Q3");
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      double a = o.number("Q1");
      double b = o.number("Q3");
      if (Double.isNaN(a)) {
        double[] x = points.stream().mapToDouble(SeriesPoint::value).toArray();
        a = Quantiles.quartiles().index(1).compute(x);
        b = Quantiles.quartiles().index(3).compute(x);
      }
      double margin = 1.5 * (b - a);
      for (SeriesPoint p : points) {
        if (p.value() < a - margin || p.value() > b + margin) {
          out.emit(p.time(), p.value());
        }
      }
    }
  }

  public static final class KSigma extends SeriesTableFunction {
    public KSigma() {
      parameter(WINDOW_SIZE, Type.INT32, 10000);
      parameter("K", Type.DOUBLE, 3.0);
    }

    @Override
    void validate(Options o) {
      o.check(o.positive(WINDOW_SIZE, MAX_ROWS) > 1, WINDOW_SIZE);
      o.check(o.number("K") > 0, "K");
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      int window = Math.min(points.size(), o.integer(WINDOW_SIZE));
      // Score the entire first window, then only the newest sample of each subsequent one.
      double mean = 0;
      double m2 = 0;
      for (int i = 0; i < points.size(); i++) {
        if (i >= window) {
          double old = points.get(i - window).value();
          double previous = mean;
          mean += (mean - old) / (window - 1);
          m2 -= (old - previous) * (old - mean);
        }
        double x = points.get(i).value();
        double delta = x - mean;
        mean += delta / Math.min(i + 1, window);
        m2 += delta * (x - mean);
        if (i + 1 < window || window < 2) {
          continue;
        }
        double threshold = o.number("K") * Math.sqrt(Math.max(0, m2) / (window - 1));
        for (int j = i + 1 == window ? 0 : i; j <= i; j++) {
          SeriesPoint p = points.get(j);
          if (Math.abs(p.value() - mean) > threshold) {
            out.emit(p.time(), p.value());
          }
        }
      }
    }
  }

  public static final class MissDetect extends SeriesTableFunction {
    public MissDetect() {
      parameter(MINLEN, Type.INT32, 10);
    }

    @Override
    List<Field> fields(Options o) {
      return List.of(TIME, new Field("is_missing", Type.BOOLEAN));
    }

    @Override
    void validate(Options o) {
      o.check(o.positive(MINLEN, MAX_ROWS) >= 10, MINLEN);
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      StreamMissDetector detector = new StreamMissDetector(o.integer(MINLEN));
      for (SeriesPoint point : points) {
        detector.insert(point.time(), point.value());
        drain(detector, out);
      }
      detector.flush();
      drain(detector, out);
    }

    private void drain(StreamMissDetector detector, Output out) {
      while (detector.hasNext()) {
        out.emit(detector.getOutTime(), detector.getOutValue());
        detector.next();
      }
    }
  }

  public static final class TwoSidedFilter extends SeriesTableFunction {
    public TwoSidedFilter() {
      parameter("LEN", Type.INT32, 5);
      parameter(THRESHOLD, Type.DOUBLE, 0.4);
    }

    @Override
    void validate(Options o) {
      o.positive("LEN", QUADRATIC_ROWS);
      o.check(o.number(THRESHOLD) >= 0, THRESHOLD);
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      int len = o.integer("LEN");
      long horizon = TimestampPrecisionUtils.currPrecision.convert(len, TimeUnit.SECONDS);
      double threshold = o.number(THRESHOLD);
      for (int i = 0; i < points.size(); i++) {
        SeriesPoint p = points.get(i);
        double left = 0;
        double right = 0;
        for (int j = Math.max(0, i - len); j <= Math.min(points.size() - 1, i + len); j++) {
          SeriesPoint q = points.get(j);
          if (Math.abs(Math.subtractExact(q.time(), p.time())) > horizon) {
            continue;
          }
          if (j < i) {
            left += q.value();
          }
          if (j > i) {
            right += q.value();
          }
        }
        if (deviation(left / len, p.value()) < threshold
            || deviation(right / len, p.value()) < threshold) {
          out.emit(p.time(), p.value());
        }
      }
    }

    private double deviation(double mean, double value) {
      return Math.abs(mean - value) / (Math.max(mean, value) + 1);
    }
  }

  public static final class Outlier extends SeriesTableFunction {
    public Outlier() {
      parameter("W", Type.INT32, 1000);
      parameter("S", Type.INT32, 500);
      parameter("R", Type.DOUBLE, 5.0);
      parameter("K", Type.INT32, 3);
    }

    @Override
    void validate(Options o) {
      o.positive("W", MAX_ROWS);
      o.positive("S", MAX_ROWS);
      o.positive("K", MAX_ROWS);
      o.check(o.number("R") >= 0, "R");
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      int window = o.integer("W");
      int step = o.integer("S");
      int k = o.integer("K");
      double radius = o.number("R");
      boolean[] found = new boolean[points.size()];
      // Like the tree UDF, an arriving point triggers inspection of the preceding window.
      if (points.size() > window) {
        limit(
            (long) window * ((points.size() - window - 1) / step + 1),
            4_000_000,
            name,
            LibraryUdfMessages.EXCEPTION_CELLS_5C203840);
      }
      for (int end = window; end < points.size(); end += step) {
        double[] sorted = new double[window];
        for (int j = 0; j < window; j++) {
          sorted[j] = points.get(end - window + j).value();
        }
        Arrays.sort(sorted);
        for (int j = end - window; j < end; j++) {
          double value = points.get(j).value();
          int matches = bound(sorted, value + radius, true) - bound(sorted, value - radius, false);
          if (matches < k) {
            found[j] = true;
          }
        }
      }
      for (int j = 0; j < found.length; j++) {
        if (found[j]) {
          out.emit(points.get(j).time(), points.get(j).value());
        }
      }
    }

    private int bound(double[] a, double target, boolean upper) {
      int lo = 0;
      int hi = a.length;
      while (lo < hi) {
        int mid = (lo + hi) >>> 1;
        if (a[mid] < target || upper && a[mid] == target) {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }
      return lo;
    }
  }

  public static final class Lof extends SeriesTableFunction {
    public Lof() {
      super(1, 64, QUADRATIC_ROWS);
      parameter("K", Type.INT32, 3);
      parameter(METHOD, Type.STRING, "default");
      parameter(WINDOW_SIZE, Type.INT32, 10000);
      parameter(EMBEDDING, Type.INT32, 5);
    }

    @Override
    void validate(Options o) {
      o.choice(METHOD, "default", "series");
      o.positive("K", QUADRATIC_ROWS);
      o.positive(WINDOW_SIZE, MAX_ROWS);
      o.positive(EMBEDDING, QUADRATIC_ROWS);
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      boolean series = "series".equalsIgnoreCase(o.text(METHOD));
      o.check(!series || points.get(0).size() == 1, "DATA");
      int k = o.integer("K");
      int width = o.integer(WINDOW_SIZE);
      int dims = series ? o.integer(EMBEDDING) : points.get(0).size();
      for (int start = 0; start < points.size(); start += width) {
        int n = Math.min(width, points.size() - start) - (series ? dims - 1 : 0);
        if (n <= k) {
          continue;
        }
        limit((long) n * n * dims, 64_000_000, name, LibraryUdfMessages.EXCEPTION_CELLS_5C203840);
        double[][] samples = samples(points, start, n, dims, series);
        double[] density = new double[n];
        double[] distances = new double[n];
        double total = 0;
        for (int i = 0; i < n; i++) {
          density[i] = localDensity(samples, samples[i], distances, k);
          total += density[i];
        }
        for (int i = 0; i < n; i++) {
          out.emit(points.get(start + i).time(), total / density[i] / k);
        }
      }
    }

    private double[][] samples(
        List<SeriesPoint> points, int start, int n, int dims, boolean series) {
      double[][] samples = new double[n][];
      for (int i = 0; i < n; i++) {
        if (series) {
          samples[i] = new double[dims];
          for (int j = 0; j < dims; j++) {
            samples[i][j] = points.get(start + i + j).value();
          }
        } else {
          samples[i] = points.get(start + i).values();
        }
      }
      return samples;
    }

    private double localDensity(double[][] samples, double[] sample, double[] distances, int k) {
      for (int i = 0; i < samples.length; i++) {
        double sum = 0;
        for (int j = 0; j < sample.length; j++) {
          double delta = sample[j] - samples[i][j];
          sum += delta * delta;
        }
        distances[i] = Math.sqrt(sum);
      }
      // The tree library includes the point itself at distance zero in each window.
      Arrays.sort(distances);
      double density = 0;
      for (double distance : distances) {
        density += Math.max(distance, distances[k]);
      }
      return density / k;
    }
  }
}
