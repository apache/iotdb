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

import org.apache.iotdb.library.dlearn.util.cluster.KMeans;
import org.apache.iotdb.library.dlearn.util.cluster.KShape;
import org.apache.iotdb.library.dlearn.util.cluster.MedoidShape;
import org.apache.iotdb.library.i18n.LibraryUdfMessages;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.commons.math3.stat.StatUtils;

import java.util.Arrays;
import java.util.List;
import java.util.Random;

import static org.apache.iotdb.library.table.Arguments.limit;

public final class LearningFunctions {
  private static final String MAXITER = "MAXITER";
  private static final String SAMPLE_RATE = "SAMPLE_RATE";
  private static final String KMEANS = "kmeans";
  private static final String LABEL = "label";
  private static final String KSHAPE = "kshape";
  private static final String MEDOIDSHAPE = "medoidshape";

  private LearningFunctions() {
    throw new IllegalStateException(LibraryUdfMessages.UTILITY_CLASS);
  }

  public static final class Ar extends SeriesTableFunction.Buffered {
    public Ar() {
      super("ar");
      parameter("P", Type.INT32, 1);
    }

    @Override
    List<Field> fields(Options o) {
      return List.of(new Field("lag_index", Type.INT64), new Field("coefficient", Type.DOUBLE));
    }

    @Override
    void validate(Options o) {
      o.positive("P", 1024);
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      int order = o.integer("P");
      if (points.size() <= order) {
        return;
      }
      long interval = SequenceFunctions.interval(points, points.size());
      double[] x = new double[points.size()];
      x[0] = points.get(0).value();
      int n = 1;
      for (int i = 1; i < points.size(); i++) {
        SeriesPoint prev = points.get(i - 1);
        SeriesPoint cur = points.get(i);
        long steps = Math.max(1, Math.subtractExact(cur.time(), prev.time()) / interval);
        limit(steps, MAX_ROWS - n, name, LibraryUdfMessages.EXCEPTION_SAMPLES_6EF9161B);
        if (n + steps > x.length) {
          x = Arrays.copyOf(x, Math.min(MAX_ROWS, Math.max(2 * x.length, n + (int) steps)));
        }
        for (int j = 1; j < steps; j++) {
          x[n++] = prev.value() + (cur.value() - prev.value()) * j / steps;
        }
        x[n++] = cur.value();
      }
      double mean = StatUtils.mean(x, 0, n);
      for (int i = 0; i < n; i++) {
        x[i] -= mean;
      }
      double[] r = new double[order + 1];
      for (int k = 0; k <= order; k++) {
        for (int j = k; j < n; j++) {
          r[k] += x[j] * x[j - k];
        }
        // The same denominator for every lag keeps the Toeplitz covariance matrix
        // positive semidefinite even for a short, exactly periodic series.
        r[k] /= n;
      }
      // Durbin-Levinson recursion using centered lag products.
      double[] a = new double[order + 1];
      double variance = r[0];
      for (int k = 1; k <= order; k++) {
        double residual = r[k];
        for (int j = 1; j < k; j++) {
          residual -= a[j] * r[k - j];
        }
        if (variance <= 0 || !Double.isFinite(variance)) {
          return;
        }
        double[] next = a.clone();
        next[k] = residual / variance;
        for (int j = 1; j < k; j++) {
          next[j] -= next[k] * a[k - j];
        }
        variance *= 1 - next[k] * next[k];
        a = next;
      }
      for (int i = 1; i <= order; i++) {
        out.emit((long) i, a[i]);
      }
    }
  }

  public static final class Cluster extends SeriesTableFunction.Buffered {
    public Cluster() {
      super("cluster", QUADRATIC_ROWS);
      parameter("L", Type.INT32, null);
      parameter("K", Type.INT32, null);
      parameter(METHOD, Type.STRING, KMEANS);
      parameter("NORM", Type.BOOLEAN, true);
      parameter(MAXITER, Type.INT32, 200);
      parameter(SAMPLE_RATE, Type.DOUBLE, 0.3);
      parameter(OUTPUT, Type.STRING, LABEL);
    }

    @Override
    List<Field> fields(Options o) {
      return LABEL.equalsIgnoreCase(o.text(OUTPUT))
          ? List.of(TIME, new Field(LABEL, Type.INT32))
          : List.of(new Field("centroid_id", Type.INT32), INDEX, VALUE);
    }

    @Override
    void validate(Options o) {
      o.positive("L", QUADRATIC_ROWS);
      o.check(o.positive("K", 64) >= 2, "K");
      o.positive(MAXITER, 1000);
      o.check(o.number(SAMPLE_RATE) > 0 && o.number(SAMPLE_RATE) <= 1, SAMPLE_RATE);
      String method = o.choice(METHOD, KMEANS, KSHAPE, MEDOIDSHAPE);
      if (KSHAPE.equals(method)) {
        o.check(o.integer("L") <= 256, "L");
      }
      o.choice(OUTPUT, LABEL, "centroid");
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      int l = o.integer("L");
      int k = o.integer("K");
      int iterations = o.integer(MAXITER);
      int count = points.size() / l;
      if (count < k) {
        return;
      }
      String method = o.choice(METHOD, KMEANS, KSHAPE, MEDOIDSHAPE);
      // Bound iterative assignments and the extra NCC work of greedy candidate selection.
      long work = (long) count * k * l * iterations;
      if (MEDOIDSHAPE.equals(method)) {
        limit(count, 512, name, LibraryUdfMessages.EXCEPTION_SAMPLES_6EF9161B);
        long candidates = Math.max(1, (int) (count * o.number(SAMPLE_RATE)));
        work += candidates * l * Math.min(2 * k, count) * k * (k + 1) / 2;
      }
      limit(work, 64_000_000, name, LibraryUdfMessages.EXCEPTION_CELLS_5C203840);
      boolean norm = o.flag("NORM");
      double[][] windows = new double[count][l];
      for (int i = 0; i < count; i++) {
        for (int j = 0; j < l; j++) {
          windows[i][j] = points.get(i * l + j).value();
        }
      }
      double[][] centers;
      int[] labels;
      switch (method) {
        case KSHAPE:
          KShape ks = new KShape();
          ks.fit(windows, k, norm, iterations);
          centers = ks.getCentroids();
          labels = ks.getLabels();
          break;
        case MEDOIDSHAPE:
          MedoidShape ms = new MedoidShape();
          ms.setRandom(new Random(0L));
          ms.setSampleRate(o.number(SAMPLE_RATE));
          ms.fit(windows, k, norm, iterations);
          centers = ms.getCentroids();
          labels = ms.getLabels();
          break;
        default:
          KMeans km = new KMeans();
          km.fit(windows, k, norm, iterations);
          centers = km.getCentroids();
          labels = km.getLabels();
      }
      if (LABEL.equalsIgnoreCase(o.text(OUTPUT))) {
        for (int i = 0; i < count; i++) {
          out.emit(points.get(i * l).time(), labels[i]);
        }
      } else {
        for (int c = 0; c < centers.length; c++) {
          for (int i = 0; i < l; i++) {
            out.emit(c, (long) i, centers[c][i]);
          }
        }
      }
    }
  }
}
