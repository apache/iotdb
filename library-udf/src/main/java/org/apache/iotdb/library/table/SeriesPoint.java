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

import org.apache.iotdb.udf.api.access.Row;
import org.apache.iotdb.udf.api.access.RowIterator;
import org.apache.iotdb.udf.api.type.Binary;
import org.apache.iotdb.udf.api.type.Type;

import java.util.Arrays;
import java.util.List;

/**
 * Numeric snapshot. A processor may receive a reusable Record, so never retain the Record itself.
 */
record SeriesPoint(long time, boolean floatInput, double... values) implements Row {
  SeriesPoint(long time, double... values) {
    this(time, false, values);
  }

  @Override
  public boolean equals(Object other) {
    return other instanceof SeriesPoint point
        && time == point.time
        && floatInput == point.floatInput
        && Arrays.equals(values, point.values);
  }

  @Override
  public int hashCode() {
    return 31 * (31 * Long.hashCode(time) + Boolean.hashCode(floatInput)) + Arrays.hashCode(values);
  }

  @Override
  public String toString() {
    return "SeriesPoint[time="
        + time
        + (floatInput ? ", type=FLOAT" : "")
        + ", values="
        + Arrays.toString(values)
        + "]";
  }

  @Override
  public long getTime() {
    return time;
  }

  @Override
  public int size() {
    return values.length;
  }

  @Override
  public Type getDataType(int i) {
    return floatInput ? Type.FLOAT : Type.DOUBLE;
  }

  @Override
  public boolean isNull(int i) {
    return !Double.isFinite(values[i]);
  }

  @Override
  public double getDouble(int i) {
    return values[i];
  }

  @Override
  public float getFloat(int i) {
    return (float) values[i];
  }

  @Override
  public int getInt(int i) {
    return (int) values[i];
  }

  @Override
  public long getLong(int i) {
    return (long) values[i];
  }

  @Override
  public boolean getBoolean(int i) {
    return values[i] != 0;
  }

  @Override
  public String getString(int i) {
    return Double.toString(values[i]);
  }

  @Override
  public Binary getBinary(int i) {
    return new Binary(getString(i));
  }

  double value() {
    return values[0];
  }

  /**
   * Preserve sample positions for lag statistics. Extend the first observation over leading gaps.
   */
  static double[] forwardFill(List<SeriesPoint> points) {
    double previous =
        points.stream()
            .mapToDouble(SeriesPoint::value)
            .filter(Double::isFinite)
            .findFirst()
            .orElse(0);
    double[] result = new double[points.size()];
    for (int i = 0; i < points.size(); i++) {
      double current = points.get(i).value();
      if (Double.isFinite(current)) {
        previous = current;
      }
      result[i] = previous;
    }
    return result;
  }

  static RowIterator iterator(List<SeriesPoint> points) {
    return new RowIterator() {
      private int pos;

      @Override
      public boolean hasNextRow() {
        return pos < points.size();
      }

      @Override
      public Row next() {
        return points.get(pos++);
      }

      @Override
      public void reset() {
        pos = 0;
      }
    };
  }
}
