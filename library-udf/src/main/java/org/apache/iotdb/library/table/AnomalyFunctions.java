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

  public static final class Iqr extends SeriesTableFunction.Buffered {
    public Iqr() {
      super("iqr");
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

  public static final class KSigma extends SeriesTableFunction.Buffered {
    public KSigma() {
      super("ksigma");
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
      if (window < 2) {
        return;
      }
      double k = o.number("K");
      // Every window is a suffix of the preceding block plus a prefix of this block.
      // Never subtract a departing spike from a running sum of squares.
      Moments[] suffix = new Moments[window];
      for (int start = 0; start < points.size(); start += window) {
        if (start > 0) {
          Moments tail = Moments.EMPTY;
          for (int j = window - 1; j > 0; j--) {
            tail = tail.add(points.get(start - window + j).value());
            suffix[j] = tail;
          }
        }
        Moments prefix = Moments.EMPTY;
        for (int i = start; i < points.size() && i - start < window; i++) {
          prefix = prefix.add(points.get(i).value());
          if (i + 1 < window) {
            continue;
          }
          Moments stats = prefix.count == window ? prefix : prefix.merge(suffix[prefix.count]);
          double threshold = k * Math.sqrt(stats.m2 / (window - 1));
          for (int j = i + 1 == window ? 0 : i; j <= i; j++) {
            SeriesPoint p = points.get(j);
            if (Math.abs(p.value() - stats.mean) > threshold) {
              out.emit(p.time(), p.value());
            }
          }
        }
      }
    }

    private record Moments(int count, double mean, double m2) {
      private static final Moments EMPTY = new Moments(0, 0, 0);

      Moments add(double value) {
        if (count == 0) {
          return new Moments(1, value, 0);
        }
        double delta = value - mean;
        double updated = mean + delta / (count + 1);
        return new Moments(count + 1, updated, m2 + delta * (value - updated));
      }

      Moments merge(Moments other) {
        int n = count + other.count;
        double delta = other.mean - mean;
        return new Moments(
            n,
            mean + delta * other.count / n,
            m2 + other.m2 + delta * delta * count * other.count / n);
      }
    }
  }

  public static final class MissDetect extends SeriesTableFunction.Buffered {
    public MissDetect() {
      super("missdetect");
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

  public static final class TwoSidedFilter extends SeriesTableFunction.Buffered {
    public TwoSidedFilter() {
      super("twosidedfilter");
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
        int leftCount = 0;
        int rightCount = 0;
        for (int j = Math.max(0, i - len); j <= Math.min(points.size() - 1, i + len); j++) {
          SeriesPoint q = points.get(j);
          if (Math.abs(Math.subtractExact(q.time(), p.time())) > horizon) {
            continue;
          }
          if (j < i) {
            left += q.value();
            leftCount++;
          }
          if (j > i) {
            right += q.value();
            rightCount++;
          }
        }
        if ((leftCount == 0 && rightCount == 0)
            || (leftCount > 0 && deviation(left / leftCount, p.value()) < threshold)
            || (rightCount > 0 && deviation(right / rightCount, p.value()) < threshold)) {
          out.emit(p.time(), p.value());
        }
      }
    }

    private double deviation(double mean, double value) {
      return Math.abs(mean - value) / (Math.max(Math.abs(mean), Math.abs(value)) + 1);
    }
  }

  public static final class Outlier extends SeriesTableFunction.Buffered {
    public Outlier() {
      super("outlier");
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

  public static final class Lof extends SeriesTableFunction.Buffered {
    public Lof() {
      super("lof", 1, 64, QUADRATIC_ROWS);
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
        double[] scores = localOutlierFactors(samples, k);
        for (int i = 0; i < n; i++) {
          out.emit(points.get(start + i).time(), scores[i]);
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

    // Recompute distances in each pass to retain O(n) working memory. Include all ties
    // at the k-distance and exclude the point itself from its neighborhood.
    private double[] localOutlierFactors(double[][] samples, int k) {
      int n = samples.length;
      double[] radius = new double[n];
      double[] distances = new double[n - 1];
      for (int i = 0; i < n; i++) {
        int index = 0;
        for (int j = 0; j < n; j++) {
          if (i != j) {
            distances[index++] = distance(samples[i], samples[j]);
          }
        }
        Arrays.sort(distances);
        radius[i] = distances[k - 1];
      }
      double[] reach = new double[n];
      double[] scores = new double[n];
      for (int i = 0; i < n; i++) {
        reach[i] = neighborMean(samples, radius, i, null);
      }
      for (int i = 0; i < n; i++) {
        scores[i] = neighborMean(samples, radius, i, reach);
      }
      return scores;
    }

    private double neighborMean(double[][] samples, double[] radius, int i, double[] reach) {
      int count = 0;
      double sum = 0;
      for (int j = 0; j < samples.length; j++) {
        if (i == j) {
          continue;
        }
        double d = distance(samples[i], samples[j]);
        if (d > radius[i]) {
          continue;
        }
        count++;
        if (reach == null) {
          sum += Math.max(d, radius[j]);
        } else {
          // Local reachability density is the reciprocal of mean reachability distance.
          sum += reach[i] == reach[j] ? 1 : reach[i] / reach[j];
        }
      }
      return sum / count;
    }

    private double distance(double[] a, double[] b) {
      double sum = 0;
      for (int d = 0; d < a.length; d++) {
        double delta = a[d] - b[d];
        sum += delta * delta;
      }
      return Math.sqrt(sum);
    }
  }
}
