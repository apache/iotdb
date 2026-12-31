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

import org.apache.iotdb.library.dprofile.util.Segment;
import org.apache.iotdb.library.dprofile.util.YuleWalker;
import org.apache.iotdb.library.i18n.LibraryUdfMessages;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.commons.math3.analysis.interpolation.AkimaSplineInterpolator;
import org.apache.commons.math3.analysis.polynomials.PolynomialSplineFunction;
import org.apache.commons.math3.distribution.ChiSquaredDistribution;
import org.apache.commons.math3.stat.StatUtils;

import java.util.Arrays;
import java.util.List;

public final class ProfileFunctions {
  private static final String COUNT = "COUNT";
  private static final String POINTS = "POINTS";
  private static final String ERROR = "ERROR";

  private ProfileFunctions() {
    throw new IllegalStateException(LibraryUdfMessages.UTILITY_CLASS);
  }

  public static final class Histogram extends SeriesTableFunction.Buffered {
    public Histogram() {
      super("histogram");
      parameter(COUNT, Type.INT32, 1);
      parameter("MIN", Type.DOUBLE, Double.NaN);
      parameter("MAX", Type.DOUBLE, Double.NaN);
    }

    @Override
    List<Field> fields(Options options) {
      return List.of(new Field("bucket", Type.INT64), new Field("frequency", Type.INT32));
    }

    @Override
    void validate(Options o) {
      o.positive(COUNT, MAX_ROWS);
      double min = o.number("MIN");
      double max = o.number("MAX");
      o.check(
          !Double.isInfinite(min)
              && !Double.isInfinite(max)
              && (Double.isNaN(min)
                  || Double.isNaN(max)
                  || (min <= max && Double.isFinite(max - min))),
          "MIN/MAX");
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      final int[] counts = new int[o.integer(COUNT)];
      double lo = o.number("MIN");
      double hi = o.number("MAX");
      if (Double.isNaN(lo)) {
        lo = points.stream().mapToDouble(SeriesPoint::value).min().getAsDouble();
      }
      if (Double.isNaN(hi)) {
        hi = points.stream().mapToDouble(SeriesPoint::value).max().getAsDouble();
      }
      if (lo > hi || !Double.isFinite(hi - lo)) {
        return;
      }
      double width = (hi - lo) / counts.length;
      for (SeriesPoint point : points) {
        int bucket = width == 0 ? 0 : (int) Math.floor((point.value() - lo) / width);
        counts[Math.max(0, Math.min(bucket, counts.length - 1))]++;
      }
      for (int i = 0; i < counts.length; i++) {
        out.emit((long) i, counts[i]);
      }
    }
  }

  public static final class ZScore extends SeriesTableFunction.Buffered {
    public ZScore() {
      super("zscore");
      parameter("AVG", Type.DOUBLE, Double.NaN);
      parameter("SD", Type.DOUBLE, Double.NaN);
    }

    @Override
    void validate(Options o) {
      o.check(
          Double.isNaN(o.number("SD")) && Double.isNaN(o.number("AVG"))
              || o.number("SD") > 0
                  && Double.isFinite(o.number("SD"))
                  && Double.isFinite(o.number("AVG")),
          "AVG/SD");
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      double avg = o.number("AVG");
      double sd = o.number("SD");
      if (Double.isNaN(sd)) {
        double[] values = points.stream().mapToDouble(SeriesPoint::value).toArray();
        avg = StatUtils.mean(values);
        sd = Math.sqrt(StatUtils.populationVariance(values, avg));
      }
      for (SeriesPoint point : points) {
        out.emit(point.time(), sd == 0 ? null : (point.value() - avg) / sd);
      }
    }
  }

  private static final SeriesTableFunction.Field LAG =
      new SeriesTableFunction.Field("lag_index", Type.INT64);

  public static final class Acf extends SeriesTableFunction.Buffered {
    public Acf() {
      super("acf", QUADRATIC_ROWS);
    }

    @Override
    boolean keepMissing() {
      return true;
    }

    @Override
    List<Field> fields(Options options) {
      return List.of(LAG, VALUE);
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      int n = points.size();
      double[] correlations = new double[n];
      for (int lag = 0; lag < n; lag++) {
        double sum = 0;
        for (int i = lag; i < n; i++) {
          double left = points.get(i - lag).value();
          double right = points.get(i).value();
          if (Double.isFinite(left) && Double.isFinite(right)) {
            sum += left * right;
          }
        }
        correlations[lag] = sum / (n - lag);
      }
      for (long lag = 1L - n; lag < n; lag++) {
        out.emit(lag, correlations[(int) Math.abs(lag)]);
      }
    }
  }

  public static final class Pacf extends SeriesTableFunction.Buffered {
    @Override
    boolean keepMissing() {
      return true;
    }

    public Pacf() {
      super("pacf", QUADRATIC_ROWS);
      parameter("LAG", Type.INT32, -1);
    }

    @Override
    void validate(Options o) {
      o.check(o.integer("LAG") >= -1 && o.integer("LAG") <= 128, "LAG");
    }

    @Override
    List<Field> fields(Options options) {
      return List.of(LAG, VALUE);
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      double[] x = SeriesPoint.forwardFill(points);
      double mean = StatUtils.mean(x);
      for (int i = 0; i < x.length; i++) {
        x[i] -= mean;
      }
      int lag = o.integer("LAG");
      if (lag < 0 || lag >= x.length) {
        lag = Math.min((int) (10 * Math.log10(x.length)), x.length - 1);
      }
      out.emit(0L, 1.0);
      YuleWalker solver = new YuleWalker();
      // Divide every lag product sum by n to keep the covariance matrix positive semidefinite.
      for (int i = 1; i <= lag; i++) {
        out.emit((long) i, solver.yuleWalker(x, i, "mle", x.length));
      }
    }
  }

  public static final class Qlb extends SeriesTableFunction.Buffered {
    @Override
    boolean keepMissing() {
      return true;
    }

    public Qlb() {
      super("qlb", QUADRATIC_ROWS);
      parameter("LAG", Type.INT32, 0);
    }

    @Override
    void validate(Options o) {
      o.check(o.integer("LAG") >= 0, "LAG");
    }

    @Override
    List<Field> fields(Options options) {
      return List.of(LAG, new Field("correlation", Type.DOUBLE), new Field("p_value", Type.DOUBLE));
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      int n = points.size();
      int lag = o.integer("LAG");
      if (lag == 0 || lag >= n) {
        lag = n - 2;
      }
      double q = 0;
      double[] x = SeriesPoint.forwardFill(points);
      double mean = StatUtils.mean(x);
      double sumSquares = 0;
      for (int i = 0; i < n; i++) {
        x[i] -= mean;
        sumSquares += x[i] * x[i];
      }
      for (int k = 1; k <= lag; k++) {
        double corr = 0;
        for (int j = k; j < n; j++) {
          corr += x[j] * x[j - k];
        }
        corr = sumSquares == 0 ? 0 : corr / sumSquares;
        q += corr * corr / (n - k) * n * (n + 2);
        out.emit((long) k, corr, 1.0 - new ChiSquaredDistribution(k).cumulativeProbability(q));
      }
    }
  }

  public static final class Spline extends SeriesTableFunction.Buffered {
    public Spline() {
      super("spline");
      parameter(POINTS, Type.INT32, null);
    }

    @Override
    void validate(Options o) {
      o.check(o.positive(POINTS, MAX_ROWS) >= 2, POINTS);
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      if (points.size() < 5) {
        return;
      }
      int n = o.integer(POINTS);
      long first = points.get(0).time();
      long span = Math.subtractExact(points.get(points.size() - 1).time(), first);
      if (n - 1 > span) {
        return;
      }
      double[] times = points.stream().mapToDouble(p -> p.time() - first).toArray();
      double[] values = points.stream().mapToDouble(SeriesPoint::value).toArray();
      PolynomialSplineFunction curve = new AkimaSplineInterpolator().interpolate(times, values);
      // Round the fractional remainder only. Multiplying the full span loses nanosecond
      // precision and can move the last target outside the interpolator's domain.
      long intervals = n - 1L;
      long step = span / intervals;
      long remainder = span % intervals;
      for (int i = 0; i < n; i++) {
        long offset = step * i + (remainder * i + intervals / 2) / intervals;
        out.emit(first + offset, curve.value((double) offset));
      }
    }
  }

  public static final class Segments extends SeriesTableFunction.Buffered {
    public Segments() {
      super("segment", QUADRATIC_ROWS);
      parameter(METHOD, Type.STRING, "bottom-up");
      parameter(ERROR, Type.DOUBLE, 0.1);
      parameter(WINDOW_SIZE, Type.INT32, 10);
      parameter(OUTPUT, Type.STRING, "first");
    }

    @Override
    void validate(Options o) {
      o.choice(METHOD, "bottom-up", "swab");
      o.choice(OUTPUT, "first", "all");
      o.check(o.number(ERROR) >= 0, ERROR);
      o.check(o.positive(WINDOW_SIZE, QUADRATIC_ROWS) >= 2, WINDOW_SIZE);
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) throws Exception {
      double[] x = points.stream().mapToDouble(SeriesPoint::value).toArray();
      boolean swab = "swab".equalsIgnoreCase(o.text(METHOD));
      boolean all = "all".equalsIgnoreCase(o.text(OUTPUT));
      int start = 0;
      while (start < x.length) {
        int end = swab ? Math.min(start + o.integer(WINDOW_SIZE), x.length) : x.length;
        List<double[]> segments =
            Segment.bottomUp(Arrays.copyOfRange(x, start, end), o.number(ERROR));
        for (double[] segment : segments) {
          double[] fit = Segment.approximatedSegment(segment);
          for (int j = 0; j < (all ? fit.length : 1); j++) {
            out.emit(points.get(start + j).time(), fit[j]);
          }
          start += fit.length;
          if (end < x.length) {
            break;
          }
        }
      }
    }
  }
}
