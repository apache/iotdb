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

import org.apache.tsfile.utils.RamUsageEstimator;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;

import static org.apache.iotdb.library.table.Arguments.limit;
import static org.apache.iotdb.library.table.Arguments.require;

/** These statistics depend on sample order. Merge the observations, not partition-local scores. */
public abstract class SeriesAggregates implements AggregateFunction {
  private final int dimensions;
  private final int maxRows;
  private final String name = getClass().getSimpleName().toLowerCase(Locale.ROOT);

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
    double first = Arguments.number(input, 1);
    double second = dimensions == 2 ? Arguments.number(input, 2) : 0;
    if (this instanceof Dtw && (!Double.isFinite(first) || !Double.isFinite(second))) {
      return;
    }
    if (input.size() > dimensions + 1) {
      require(
          !input.isNull(2),
          LibraryUdfMessages.EXCEPTION_INVALID_ARG_VALUE_FOR_ARG_458DA099,
          "downtime",
          name);
      s.setDowntime(input.getBoolean(2));
    }
    if (this instanceof Validity && input.getDataType(1) == Type.FLOAT) {
      s.floatInput = true;
    }
    s.add(input.getLong(0), first, second);
  }

  @Override
  public void combineState(State state, State rhs) {
    Samples target = (Samples) state;
    Samples other = (Samples) rhs;
    target.append(other);
  }

  @Override
  public void outputFinal(State state, ResultValue result) {
    Samples s = (Samples) state;
    if (s.size == 0 || this instanceof Quality && s.size <= TimeSeriesQuality.WINDOW_SIZE) {
      result.setNull();
      return;
    }
    List<SeriesPoint> points = s.materialize();
    points.sort(Comparator.comparingLong(SeriesPoint::time));
    for (int i = 1; i < s.size; i++) {
      long time = points.get(i).time();
      require(
          time != points.get(i - 1).time(),
          LibraryUdfMessages
              .EXCEPTION_DUPLICATE_TIMESTAMP_ARG_IN_ARG_GROUP_BY_ALL_DEVICE_KEYS_DBFCDF24,
          time,
          name);
    }
    try {
      compute(points, s.downtime == null || s.downtime, result);
    } catch (UDFException e) {
      throw e;
    } catch (Exception e) {
      throw new UDFException(
          String.format(
              LibraryUdfMessages.EXCEPTION_CANNOT_EVALUATE_ARG_FOR_ARG_INPUT_ROWS_7CE48D1C,
              name,
              s.size),
          e);
    }
  }

  abstract void compute(List<SeriesPoint> points, boolean downtime, ResultValue result)
      throws Exception;

  static final class Samples implements State {
    private static final long INSTANCE_SIZE =
        RamUsageEstimator.shallowSizeOfInstance(Samples.class);
    private static final long[] EMPTY_TIMES = new long[0];
    private static final double[] EMPTY_VALUES = new double[0];
    private long[] times = EMPTY_TIMES;
    private double[] values = EMPTY_VALUES;
    private int size;
    private final int dimensions;
    private final int maxRows;
    private final String name;
    // The low two bits keep the existing optional downtime flag. Carry the precision
    // of FLOAT observations through partial aggregation without adding bytes per row.
    private static final int FLOAT_FLAG = 4;
    private boolean floatInput;
    private Boolean downtime;

    Samples(int dimensions, int maxRows, String name) {
      this.dimensions = dimensions;
      this.maxRows = maxRows;
      this.name = name;
    }

    // Store primitive samples while groups coexist. Only the group being finalized needs rows.
    private void ensureCapacity(long required) {
      limit(required, maxRows, name, LibraryUdfMessages.EXCEPTION_ROWS_DF347A37);
      if (required > times.length) {
        int capacity =
            Math.min(
                maxRows, Math.max((int) required, Math.max(4, times.length + times.length / 2)));
        times = Arrays.copyOf(times, capacity);
        values = Arrays.copyOf(values, capacity * dimensions);
      }
    }

    private void add(long time, double first, double second) {
      ensureCapacity(size + 1L);
      times[size] = time;
      values[size * dimensions] = first;
      if (dimensions == 2) {
        values[size * dimensions + 1] = second;
      }
      size++;
    }

    private void append(Samples other) {
      ensureCapacity((long) size + other.size);
      if (other.downtime != null) {
        setDowntime(other.downtime);
      }
      floatInput |= other.floatInput;
      System.arraycopy(other.times, 0, times, size, other.size);
      System.arraycopy(other.values, 0, values, size * dimensions, other.size * dimensions);
      size += other.size;
    }

    private List<SeriesPoint> materialize() {
      List<SeriesPoint> points = new ArrayList<>(size);
      for (int i = 0; i < size; i++) {
        points.add(
            new SeriesPoint(
                times[i],
                floatInput,
                Arrays.copyOfRange(values, i * dimensions, (i + 1) * dimensions)));
      }
      return points;
    }

    @Override
    public long getEstimatedSize() {
      return INSTANCE_SIZE
          + (times.length == 0
              ? 0
              : RamUsageEstimator.sizeOf(times) + RamUsageEstimator.sizeOf(values));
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
      size = 0;
      times = EMPTY_TIMES;
      values = EMPTY_VALUES;
      downtime = null;
      floatInput = false;
    }

    private int stride() {
      return Long.BYTES + dimensions * Double.BYTES;
    }

    @Override
    public byte[] serialize() {
      ByteBuffer out = ByteBuffer.allocate(1 + stride() * size);
      byte flag = 0;
      if (downtime != null) {
        flag = (byte) (downtime ? 1 : 2);
      }
      if (floatInput) {
        flag |= FLOAT_FLAG;
      }
      out.put(flag);
      for (int i = 0; i < size; i++) {
        out.putLong(times[i]);
        for (int d = 0; d < dimensions; d++) {
          out.putDouble(values[i * dimensions + d]);
        }
      }
      return out.array();
    }

    @Override
    public void deserialize(byte[] bytes) {
      reset();
      require(
          bytes.length >= 1
              && (bytes.length - 1) % stride() == 0
              && ((bytes[0] & ~FLOAT_FLAG) >= 0 && (bytes[0] & ~FLOAT_FLAG) <= 2),
          LibraryUdfMessages.EXCEPTION_INVALID_SERIALIZED_STATE_FOR_ARG_ARG_BYTES_9F0EBF65,
          name,
          bytes.length);
      ensureCapacity((bytes.length - 1) / stride());
      ByteBuffer in = ByteBuffer.wrap(bytes);
      byte header = in.get();
      floatInput = (header & FLOAT_FLAG) != 0;
      int flag = header & ~FLOAT_FLAG;
      if (flag != 0) {
        setDowntime(flag == 1);
      }
      while (in.hasRemaining()) {
        times[size] = in.getLong();
        for (int d = 0; d < dimensions; d++) {
          values[size * dimensions + d] = in.getDouble();
        }
        size++;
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
                      new SeriesPoint(
                          Math.subtractExact(point.time(), origin),
                          point.floatInput(),
                          point.values()))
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
      result.setInt(new UDAFPeriod().estimatePeriod(SeriesPoint.forwardFill(points)));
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
