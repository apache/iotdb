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

import org.apache.iotdb.library.dprofile.util.CrossCorrelation;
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

import static org.apache.iotdb.library.table.Arguments.require;

public final class ProfileFunctions {
  private static final String COUNT = "COUNT";
  private static final String POINTS = "POINTS";
  private static final String ERROR = "ERROR";

  private ProfileFunctions() {
    throw new IllegalStateException(LibraryUdfMessages.UTILITY_CLASS);
  }

  public static final class Histogram extends SeriesTableFunction {
    public Histogram() {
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
      o.check(lo <= hi && Double.isFinite(hi - lo), "MIN/MAX");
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

  public static final class ZScore extends SeriesTableFunction {
    public ZScore() {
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

  public static final class Acf extends SeriesTableFunction {
    public Acf() {
      super(QUADRATIC_ROWS);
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
      List<Double> data = points.stream().map(SeriesPoint::value).toList();
      long lag = 1L - data.size();
      for (double value : CrossCorrelation.calculateCrossCorrelation(data, data)) {
        out.emit(lag++, value);
      }
    }
  }

  public static final class Pacf extends SeriesTableFunction {
    public Pacf() {
      super(QUADRATIC_ROWS);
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
      double[] x = points.stream().mapToDouble(SeriesPoint::value).toArray();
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
      for (int i = 1; i <= lag; i++) {
        out.emit((long) i, solver.yuleWalker(x, i, "adjusted", x.length));
      }
    }
  }

  public static final class Qlb extends SeriesTableFunction {
    public Qlb() {
      super(QUADRATIC_ROWS);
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
      // Preserve the library's raw (not centered) lag products and Q statistic.
      for (int k = 1; k <= lag; k++) {
        double corr = 0;
        for (int j = k; j < n; j++) {
          corr += points.get(j).value() * points.get(j - k).value();
        }
        corr /= n;
        q += corr * corr / (n - k) * n * (n + 2);
        out.emit((long) k, corr, 1.0 - new ChiSquaredDistribution(k).cumulativeProbability(q));
      }
    }
  }

  public static final class Spline extends SeriesTableFunction {
    public Spline() {
      parameter(POINTS, Type.INT32, null);
    }

    @Override
    void validate(Options o) {
      o.check(o.positive(POINTS, MAX_ROWS) >= 2, POINTS);
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      require(
          points.size() >= 5,
          LibraryUdfMessages.EXCEPTION_ARG_REQUIRES_A_PARTITION_OF_AT_LEAST_ARG_SAMPLES_573976D3,
          name,
          5);
      int n = o.integer(POINTS);
      long first = points.get(0).time();
      long span = Math.subtractExact(points.get(points.size() - 1).time(), first);
      o.check(n - 1 <= span, POINTS);
      double[] times = points.stream().mapToDouble(p -> p.time() - first).toArray();
      double[] values = points.stream().mapToDouble(SeriesPoint::value).toArray();
      PolynomialSplineFunction curve = new AkimaSplineInterpolator().interpolate(times, values);
      for (int i = 0; i < n; i++) {
        long offset = Math.round((double) span * i / (n - 1));
        out.emit(first + offset, curve.value((double) offset));
      }
    }
  }

  public static final class Segments extends SeriesTableFunction {
    public Segments() {
      super(QUADRATIC_ROWS);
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
