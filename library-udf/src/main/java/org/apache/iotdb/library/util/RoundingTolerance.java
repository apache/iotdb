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

package org.apache.iotdb.library.util;

import org.apache.commons.math3.stat.descriptive.rank.Median;

/** Propagate the precision of the original observations through adjacent differences. */
public final class RoundingTolerance {
  // Allow for rounding in both input conversion and subsequent arithmetic.
  private static final int ULP_MARGIN = 8;
  private final double[] errors;
  private final double median;

  private RoundingTolerance(double[] errors) {
    this.errors = errors;
    median = new Median().evaluate(errors);
  }

  public static RoundingTolerance readings(double[] values, boolean floatInput) {
    double[] errors = new double[values.length];
    for (int i = 0; i < values.length; i++) {
      double value = values[i];
      // A FLOAT gap extrapolated in double precision can lie outside the FLOAT range.
      double ulp =
          floatInput && Math.abs(value) <= Float.MAX_VALUE
              ? Math.ulp((float) value)
              : Math.ulp(value);
      errors[i] = ULP_MARGIN * ulp;
    }
    return new RoundingTolerance(errors);
  }

  public RoundingTolerance differences() {
    double[] result = new double[errors.length - 1];
    for (int i = 0; i < result.length; i++) {
      result[i] = errors[i] + errors[i + 1];
    }
    return new RoundingTolerance(result);
  }

  public RoundingTolerance perInterval(double[] intervals) {
    double[] result = new double[errors.length];
    for (int i = 0; i < errors.length; i++) {
      result[i] = errors[i] / intervals[i];
    }
    return new RoundingTolerance(result);
  }

  public double median() {
    return median;
  }

  /** Include uncertainty in the median without propagating the worst error across the series. */
  public double at(int index) {
    return errors[index] + median;
  }

  public boolean allWithin(double[] values, double center) {
    for (int i = 0; i < values.length; i++) {
      if (Math.abs(values[i] - center) > at(i)) {
        return false;
      }
    }
    return true;
  }
}
