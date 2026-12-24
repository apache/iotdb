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

import java.util.Arrays;
import java.util.List;

import static org.apache.iotdb.library.table.Arguments.limit;
import static org.apache.iotdb.library.table.Arguments.require;

public final class LearningFunctions {
  private LearningFunctions() {}

  public static final class Ar extends SeriesTableFunction {
    public Ar() {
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
      require(
          points.size() > order,
          LibraryUdfMessages.EXCEPTION_ARG_REQUIRES_A_PARTITION_OF_AT_LEAST_ARG_SAMPLES_573976D3,
          name,
          order + 1);
      long interval = SequenceFunctions.interval(points, points.size());
      double[] x = new double[points.size()];
      x[0] = points.get(0).value();
      int n = 1;
      for (int i = 1; i < points.size(); i++) {
        SeriesPoint prev = points.get(i - 1), cur = points.get(i);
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
      double[] r = new double[order + 1];
      for (int k = 0; k <= order; k++) {
        for (int j = k; j < n; j++) {
          r[k] += x[j] * x[j - k];
        }
        r[k] /= (n - k);
      }
      // Durbin-Levinson recursion using the library's uncentered lag products.
      double[] a = new double[order + 1];
      double variance = r[0];
      for (int k = 1; k <= order; k++) {
        double residual = r[k];
        for (int j = 1; j < k; j++) {
          residual -= a[j] * r[k - j];
        }
        o.check(variance != 0, "DATA");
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

  public static final class Cluster extends SeriesTableFunction {
    public Cluster() {
      super(QUADRATIC_ROWS);
      parameter("L", Type.INT32, null);
      parameter("K", Type.INT32, null);
      parameter("METHOD", Type.STRING, "kmeans");
      parameter("NORM", Type.BOOLEAN, true);
      parameter("MAXITER", Type.INT32, 200);
      parameter("SAMPLE_RATE", Type.DOUBLE, 0.3);
      parameter("OUTPUT", Type.STRING, "label");
    }

    @Override
    List<Field> fields(Options o) {
      return "label".equalsIgnoreCase(o.text("OUTPUT"))
          ? List.of(TIME, new Field("label", Type.INT32))
          : List.of(new Field("cluster_id", Type.INT32), INDEX, VALUE);
    }

    @Override
    void validate(Options o) {
      o.positive("L", QUADRATIC_ROWS);
      o.check(o.positive("K", 64) >= 2, "K");
      o.positive("MAXITER", 1000);
      o.check(o.number("SAMPLE_RATE") > 0 && o.number("SAMPLE_RATE") <= 1, "SAMPLE_RATE");
      o.choice("METHOD", "kmeans", "kshape", "medoidshape");
      o.choice("OUTPUT", "label", "centroid");
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      int l = o.integer("L"), k = o.integer("K"), iterations = o.integer("MAXITER");
      int count = points.size() / l;
      require(
          count >= k,
          LibraryUdfMessages.EXCEPTION_ARG_REQUIRES_A_PARTITION_OF_AT_LEAST_ARG_SAMPLES_573976D3,
          name,
          k * l);
      boolean norm = o.flag("NORM");
      double[][] windows = new double[count][l];
      for (int i = 0; i < count; i++) {
        for (int j = 0; j < l; j++) {
          windows[i][j] = points.get(i * l + j).value();
        }
      }
      double[][] centers;
      int[] labels;
      switch (o.choice("METHOD", "kmeans", "kshape", "medoidshape")) {
        case "kshape":
          o.check(l <= 256, "L");
          KShape ks = new KShape();
          ks.fit(windows, k, norm, iterations);
          centers = ks.getCentroids();
          labels = ks.getLabels();
          break;
        case "medoidshape":
          limit(count, 512, name, LibraryUdfMessages.EXCEPTION_SAMPLES_6EF9161B);
          MedoidShape ms = new MedoidShape();
          ms.setSampleRate(o.number("SAMPLE_RATE"));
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
      if ("label".equalsIgnoreCase(o.text("OUTPUT"))) {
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
