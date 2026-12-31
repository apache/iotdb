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
import org.apache.iotdb.library.frequency.UDFEnvelopeAnalysis;
import org.apache.iotdb.library.frequency.util.DWTUtil;
import org.apache.iotdb.library.i18n.LibraryUdfMessages;
import org.apache.iotdb.udf.api.type.Type;

import org.jtransforms.fft.DoubleFFT_1D;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

public final class SignalFunctions {
  private static final String RESULT = "RESULT";
  private static final String LAYER = "LAYER";
  private static final String FREQUENCY = "FREQUENCY";
  private static final String AMPLIFICATION = "AMPLIFICATION";

  private SignalFunctions() {
    throw new IllegalStateException(LibraryUdfMessages.UTILITY_CLASS);
  }

  private abstract static class Polynomial extends SeriesTableFunction.Buffered {
    Polynomial(String name) {
      super(name, 2, 2, QUADRATIC_ROWS);
    }

    @Override
    boolean keepMissing() {
      return true;
    }

    @Override
    List<Field> fields(Options o) {
      return List.of(INDEX, VALUE);
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      // The two inputs can have different lengths. Compact each independently.
      double[] a =
          points.stream().mapToDouble(SeriesPoint::value).filter(Double::isFinite).toArray();
      double[] b =
          points.stream().mapToDouble(p -> p.values()[1]).filter(Double::isFinite).toArray();
      if (a.length == 0 || b.length == 0) {
        return;
      }
      double[] result = calculate(a, b, o);
      for (int i = 0; i < result.length; i++) {
        out.emit((long) i, result[i]);
      }
    }

    abstract double[] calculate(double[] a, double[] b, Options o);
  }

  public static final class Conv extends Polynomial {
    public Conv() {
      super("conv");
    }

    @Override
    double[] calculate(double[] a, double[] b, Options o) {
      double[] result = new double[a.length + b.length - 1];
      for (int i = 0; i < a.length; i++) {
        for (int j = 0; j < b.length; j++) {
          result[i + j] += a[i] * b[j];
        }
      }
      return result;
    }
  }

  public static final class Deconv extends Polynomial {
    public Deconv() {
      super("deconv");
      parameter(RESULT, Type.STRING, "quotient");
    }

    @Override
    void validate(Options o) {
      o.choice(RESULT, "quotient", "quotinent", "remainder");
    }

    @Override
    double[] calculate(double[] a, double[] b, Options o) {
      boolean remainder = "remainder".equalsIgnoreCase(o.text(RESULT));
      int degree = b.length - 1;
      if (b[degree] == 0) {
        return new double[0];
      }
      if (b.length > a.length) {
        return remainder ? a : new double[] {0};
      }
      double[] q = new double[a.length - degree];
      for (int i = q.length - 1; i >= 0; i--) {
        q[i] = a[i + degree] / b[degree];
        a[i + degree] = 0;
        for (int j = 0; j < degree; j++) {
          a[i + j] -= q[i] * b[j];
        }
      }
      return remainder ? a : q;
    }
  }

  private abstract static class Wavelet extends SeriesTableFunction.Buffered {
    private final boolean inverse;

    Wavelet(boolean inverse) {
      super(inverse ? "idwt" : "dwt");
      this.inverse = inverse;
      parameter(METHOD, Type.STRING, "haar");
      parameter(LAYER, Type.INT32, 1);
      parameter("COEF", Type.STRING, "");
    }

    @Override
    void validate(Options o) {
      o.positive(LAYER, 16);
      o.choice(METHOD, "haar", "db2", "db4", "db6", "db8");
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      int n = points.size();
      int layers = o.integer(LAYER);
      String coefficients = o.text("COEF");
      String method = o.choice(METHOD, "haar", "db2", "db4", "db6", "db8");
      int taps = "haar".equals(method) ? 2 : Integer.parseInt(method.substring(2));
      if (!coefficients.isEmpty()) {
        method = "";
        String[] parts = coefficients.split(",", -1);
        taps = parts.length;
        o.check(taps >= 2 && taps <= 64 && taps % 2 == 0, "COEF");
        for (String part : parts) {
          o.check(Double.isFinite(Double.parseDouble(part)), "COEF");
        }
      }
      // The usable length can vary by device, even when the transform parameters are valid.
      if (!DWTUtil.isPower2(n) || (n >> (layers - 1)) < taps) {
        return;
      }
      List<Double> x = new ArrayList<>(points.stream().map(SeriesPoint::value).toList());
      // Apply a single level to the approximation prefix. Inverse levels grow in reverse order.
      for (int i = 0; i < layers; i++) {
        int length = n >> (inverse ? layers - 1 - i : i);
        DWTUtil transform = new DWTUtil(method, coefficients, 1, x.subList(0, length));
        if (inverse) {
          transform.inverse();
        } else {
          transform.waveletTransform();
        }
        double[] data = transform.getData();
        for (int j = 0; j < length; j++) {
          x.set(j, data[j]);
        }
      }
      for (int i = 0; i < n; i++) {
        out.emit(points.get(i).time(), x.get(i));
      }
    }
  }

  public static final class Dwt extends Wavelet {
    public Dwt() {
      super(false);
    }
  }

  public static final class Idwt extends Wavelet {
    public Idwt() {
      super(true);
    }
  }

  public static final class Ifft extends SeriesTableFunction.Buffered {
    public Ifft() {
      super("ifft", 2, 2, MAX_ROWS);
      parameter("N", Type.INT32, 0);
      parameter(START_TIME, Type.INT64, 0L);
      parameter(
          "STEP", Type.INT64, TimestampPrecisionUtils.currPrecision.convert(1, TimeUnit.SECONDS));
    }

    @Override
    void validate(Options o) {
      o.check(o.integer("N") >= 0 && o.integer("N") <= MAX_ROWS, "N");
      o.check(o.ticks("STEP") > 0, "STEP");
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      long last = points.get(points.size() - 1).time();
      o.check(points.get(0).time() >= 0 && last < MAX_ROWS, "DATA");
      int n = o.integer("N") == 0 ? (int) last + 1 : o.integer("N");
      o.check(last < n, "N");
      double[] spectrum = new double[n * 2];
      for (SeriesPoint p : points) {
        int k = (int) p.time();
        if (k > 0) {
          spectrum[2 * (n - k)] = p.value();
          spectrum[2 * (n - k) + 1] = -p.values()[1];
        }
      }
      // Explicit bins take precedence over conjugate padding.
      for (SeriesPoint p : points) {
        int k = (int) p.time();
        spectrum[2 * k] = p.value();
        spectrum[2 * k + 1] = p.values()[1];
      }
      new DoubleFFT_1D(n).complexInverse(spectrum, true);
      for (int i = 0; i < n; i++) {
        out.emit(
            Math.addExact(o.ticks(START_TIME), Math.multiplyExact(i, o.ticks("STEP"))),
            spectrum[2 * i]);
      }
    }
  }

  public static final class Envelope extends SeriesTableFunction.Buffered {
    public Envelope() {
      super("envelope");
      parameter(FREQUENCY, Type.DOUBLE, 0.0);
      parameter(AMPLIFICATION, Type.INT32, 1);
    }

    @Override
    void validate(Options o) {
      o.check(o.number(FREQUENCY) >= 0, FREQUENCY);
      o.check(o.integer(AMPLIFICATION) > 0, AMPLIFICATION);
    }

    @Override
    List<Field> fields(Options o) {
      return List.of(new Field("frequency", Type.DOUBLE), VALUE);
    }

    @Override
    void evaluate(List<SeriesPoint> points, Options o, Output out) {
      if (points.size() < 2) {
        return;
      }
      double frequency = o.number(FREQUENCY);
      if (frequency == 0) {
        frequency =
            TimestampPrecisionUtils.currPrecision.convert(1, TimeUnit.SECONDS)
                / (double) SequenceFunctions.interval(points, 10);
      }
      double[] values =
          new UDFEnvelopeAnalysis()
              .envelopeAnalyze(points.stream().mapToDouble(SeriesPoint::value).toArray());
      double step = frequency * o.integer(AMPLIFICATION) / points.size();
      for (int i = 0; i < values.length; i++) {
        out.emit(i * step, values[i]);
      }
    }
  }
}
