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

import org.apache.iotdb.library.dprofile.UDAFPeriod;
import org.apache.iotdb.library.dquality.util.TimeSeriesQuality;
import org.apache.iotdb.library.i18n.LibraryUdfMessages;
import org.apache.iotdb.udf.api.State;
import org.apache.iotdb.udf.api.customizer.analysis.AggregateFunctionAnalysis;
import org.apache.iotdb.udf.api.customizer.parameter.FunctionArguments;
import org.apache.iotdb.udf.api.exception.UDFException;
import org.apache.iotdb.udf.api.relational.AggregateFunction;
import org.apache.iotdb.udf.api.relational.access.Record;
import org.apache.iotdb.udf.api.type.Type;
import org.apache.iotdb.udf.api.utils.ResultValue;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

import static org.apache.iotdb.library.table.Arguments.limit;
import static org.apache.iotdb.library.table.Arguments.require;

/** These statistics depend on sample order. Merge the observations, not partition-local scores. */
public abstract class SeriesAggregates implements AggregateFunction {
  private final int dimensions;
  private final int maxRows;
  private final String name = getClass().getSimpleName();

  private SeriesAggregates(int dimensions, int maxRows) {
    this.dimensions = dimensions;
    this.maxRows = maxRows;
  }

  @Override
  public AggregateFunctionAnalysis analyze(FunctionArguments arguments) {
    List<Type> types = arguments.getArgumentTypes();
    boolean flag =
        this instanceof Completeness && types.size() == 3 && types.get(2) == Type.BOOLEAN;
    require(
        (flag || types.size() == dimensions + 1)
            && Arguments.timeType(types.get(0))
            && Type.numericTypes().containsAll(types.subList(1, dimensions + 1)),
        LibraryUdfMessages
            .EXCEPTION_ARG_EXPECTS_NUMERIC_VALUES_AND_AN_EXPLICIT_TIMESTAMP_OR_INT64_TIME_ARGUMENT_F2735D07,
        name);
    return new AggregateFunctionAnalysis.Builder()
        .outputDataType(this instanceof Period ? Type.INT32 : Type.DOUBLE)
        .build();
  }

  @Override
  public State createState() {
    return new Samples(dimensions, maxRows, name);
  }

  @Override
  public void addInput(State state, Record input) {
    if (input.isNull(0)) {
      return;
    }
    Samples s = (Samples) state;
    double[] values = new double[dimensions];
    for (int i = 0; i < dimensions; i++) {
      values[i] = Arguments.number(input, i + 1);
      if (!(this instanceof Quality) && !Double.isFinite(values[i])) {
        return;
      }
    }
    if (input.size() > dimensions + 1) {
      require(
          !input.isNull(2),
          LibraryUdfMessages.EXCEPTION_INVALID_ARG_VALUE_FOR_ARG_458DA099,
          "downtime",
          name);
      s.setDowntime(input.getBoolean(2));
    }
    limit(s.points.size() + 1L, maxRows, name, LibraryUdfMessages.EXCEPTION_ROWS_DF347A37);
    s.points.add(new SeriesPoint(input.getLong(0), values));
  }

  @Override
  public void combineState(State state, State rhs) {
    Samples target = (Samples) state;
    Samples other = (Samples) rhs;
    limit(
        (long) target.points.size() + other.points.size(),
        maxRows,
        name,
        LibraryUdfMessages.EXCEPTION_ROWS_DF347A37);
    if (other.downtime != null) {
      target.setDowntime(other.downtime);
    }
    target.points.addAll(other.points);
  }

  @Override
  public void outputFinal(State state, ResultValue result) {
    Samples s = (Samples) state;
    if (s.points.isEmpty()
        || this instanceof Quality && s.points.size() <= TimeSeriesQuality.WINDOW_SIZE) {
      result.setNull();
      return;
    }
    s.points.sort(Comparator.comparingLong(SeriesPoint::time));
    for (int i = 1; i < s.points.size(); i++) {
      long time = s.points.get(i).time();
      require(
          time != s.points.get(i - 1).time(),
          LibraryUdfMessages
              .EXCEPTION_DUPLICATE_TIMESTAMP_ARG_IN_ARG_GROUP_BY_ALL_DEVICE_KEYS_DBFCDF24,
          time,
          name);
    }
    try {
      compute(s.points, s.downtime == null || s.downtime, result);
    } catch (UDFException e) {
      throw e;
    } catch (Exception e) {
      throw new UDFException(
          String.format(
              LibraryUdfMessages.EXCEPTION_CANNOT_EVALUATE_ARG_FOR_ARG_INPUT_ROWS_7CE48D1C,
              name,
              s.points.size()),
          e);
    }
  }

  abstract void compute(List<SeriesPoint> points, boolean downtime, ResultValue result)
      throws Exception;

  static final class Samples implements State {
    private final List<SeriesPoint> points = new ArrayList<>();
    private final int dimensions;
    private final int maxRows;
    private final String name;
    private Boolean downtime;

    Samples(int dimensions, int maxRows, String name) {
      this.dimensions = dimensions;
      this.maxRows = maxRows;
      this.name = name;
    }

    private void setDowntime(boolean flag) {
      require(
          downtime == null || downtime == flag,
          LibraryUdfMessages.EXCEPTION_ARG_REQUIRES_A_CONSTANT_FLAG_WITHIN_A_GROUP_F211881C,
          name);
      downtime = flag;
    }

    @Override
    public void reset() {
      points.clear();
      downtime = null;
    }

    private int stride() {
      return Long.BYTES + dimensions * Double.BYTES;
    }

    @Override
    public byte[] serialize() {
      ByteBuffer out = ByteBuffer.allocate(1 + stride() * points.size());
      byte flag = 0;
      if (downtime != null) {
        flag = (byte) (downtime ? 1 : 2);
      }
      out.put(flag);
      for (SeriesPoint point : points) {
        out.putLong(point.time());
        for (double v : point.values()) {
          out.putDouble(v);
        }
      }
      return out.array();
    }

    @Override
    public void deserialize(byte[] bytes) {
      reset();
      require(
          bytes.length >= 1 && (bytes.length - 1) % stride() == 0 && bytes[0] >= 0 && bytes[0] <= 2,
          LibraryUdfMessages.EXCEPTION_INVALID_SERIALIZED_STATE_FOR_ARG_ARG_BYTES_9F0EBF65,
          name,
          bytes.length);
      limit(
          (bytes.length - 1) / stride(), maxRows, name, LibraryUdfMessages.EXCEPTION_ROWS_DF347A37);
      ByteBuffer in = ByteBuffer.wrap(bytes);
      byte flag = in.get();
      if (flag != 0) {
        setDowntime(flag == 1);
      }
      while (in.hasRemaining()) {
        long time = in.getLong();
        double[] values = new double[dimensions];
        for (int i = 0; i < dimensions; i++) {
          values[i] = in.getDouble();
        }
        points.add(new SeriesPoint(time, values));
      }
    }
  }

  private abstract static class Quality extends SeriesAggregates {
    Quality() {
      super(1, 32768);
    }

    @Override
    void compute(List<SeriesPoint> points, boolean downtime, ResultValue result) throws Exception {
      if (points.stream().filter(p -> Double.isFinite(p.value())).limit(2).count() < 2) {
        result.setNull();
        return;
      }
      // The shared detector stores time as double. Subtract the epoch before conversion
      // so adjacent nanosecond readings at modern dates remain distinguishable.
      long origin = points.get(0).time();
      List<SeriesPoint> relative =
          points.stream()
              .map(
                  point ->
                      new SeriesPoint(Math.subtractExact(point.time(), origin), point.values()))
              .toList();
      TimeSeriesQuality quality = new TimeSeriesQuality(SeriesPoint.iterator(relative));
      quality.setDowntime(downtime);
      if (this instanceof Validity) {
        quality.valueDetect();
      } else {
        quality.timeDetect();
      }
      result.setDouble(score(quality));
    }

    abstract double score(TimeSeriesQuality quality);
  }

  public static final class Completeness extends Quality {
    @Override
    double score(TimeSeriesQuality quality) {
      return quality.getCompleteness();
    }
  }

  public static final class Consistency extends Quality {
    @Override
    double score(TimeSeriesQuality quality) {
      return quality.getConsistency();
    }
  }

  public static final class Timeliness extends Quality {
    @Override
    double score(TimeSeriesQuality quality) {
      return quality.getTimeliness();
    }
  }

  public static final class Validity extends Quality {
    @Override
    double score(TimeSeriesQuality quality) {
      return quality.getValidity();
    }
  }

  public static final class Period extends SeriesAggregates {
    public Period() {
      super(1, 4096);
    }

    @Override
    void compute(List<SeriesPoint> points, boolean downtime, ResultValue result) {
      result.setInt(
          new UDAFPeriod()
              .estimatePeriod(points.stream().mapToDouble(SeriesPoint::value).toArray()));
    }
  }

  public static final class Dtw extends SeriesAggregates {
    public Dtw() {
      super(2, 4096);
    }

    @Override
    void compute(List<SeriesPoint> points, boolean downtime, ResultValue result) {
      // The left, upper and diagonal costs suffice, even for a full DTW alignment.
      double[] cost = new double[points.size() + 1];
      Arrays.fill(cost, 1, cost.length, Double.POSITIVE_INFINITY);
      for (SeriesPoint x : points) {
        double diagonal = cost[0];
        cost[0] = Double.POSITIVE_INFINITY;
        for (int j = 1; j < cost.length; j++) {
          double above = cost[j];
          cost[j] =
              Math.abs(x.value() - points.get(j - 1).values()[1])
                  + Math.min(diagonal, Math.min(above, cost[j - 1]));
          diagonal = above;
        }
      }
      result.setDouble(cost[points.size()]);
    }
  }
}
