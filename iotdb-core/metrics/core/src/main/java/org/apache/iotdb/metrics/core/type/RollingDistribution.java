/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.metrics.core.type;

import org.apache.iotdb.metrics.core.i18n.MetricsCoreMessages;
import org.apache.iotdb.metrics.type.HistogramSnapshot;

import org.HdrHistogram.DoubleHistogram;
import org.HdrHistogram.DoubleRecorder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.DoubleSupplier;
import java.util.function.LongSupplier;

/** Rolling percentiles and maximum shared by timers and histograms. */
final class RollingDistribution {
  private static final Logger LOGGER = LoggerFactory.getLogger(RollingDistribution.class);
  private static final int PRECISION = 1;
  private static final long STEP_MILLIS = 30_000;
  private final LongSupplier clockMillis;
  private final LongAdder count = new LongAdder();
  private final DoubleRecorder[] recorders = {
    new DoubleRecorder(PRECISION), new DoubleRecorder(PRECISION)
  };
  private final DoubleHistogram interval = new DoubleHistogram(PRECISION);
  private final DoubleHistogram window = new DoubleHistogram(PRECISION);
  private final AtomicLong[] maxima = {new AtomicLong(), new AtomicLong()};
  private final long startMillis;
  private volatile long step;
  private volatile boolean dirty;

  RollingDistribution(LongSupplier clockMillis) {
    this.clockMillis = clockMillis;
    startMillis = clockMillis.getAsLong();
  }

  long count() {
    return count.sum();
  }

  void record(long value) {
    long currentStep = (clockMillis.getAsLong() - startMillis) / STEP_MILLIS;
    if (currentStep > step) {
      rotate(currentStep);
    }
    // Each sample belongs to both overlapping windows. Only rotation requires the snapshot lock.
    try {
      for (DoubleRecorder recorder : recorders) {
        recorder.recordValue(value);
      }
    } catch (IndexOutOfBoundsException ignored) {
      // A value outside HDR's dynamic range still contributes to cumulative statistics and max.
    }
    dirty = true;
    for (AtomicLong max : maxima) {
      if (value > max.get()) {
        max.accumulateAndGet(value, Math::max);
      }
    }
    count.increment();
  }

  private synchronized void rotate(long next) {
    if (next <= step) {
      return;
    }
    // Expire at most two buckets, even after a long idle period.
    for (long i = step; i < Math.min(next, step + 2); i++) {
      recorders[(int) (i % 2)].reset();
    }
    // Maxima rotate every minute, twice the percentile step.
    for (long i = step / 2; i < Math.min(next / 2, step / 2 + 2); i++) {
      maxima[(int) (i % 2)].set(0);
    }
    window.reset();
    dirty = true;
    step = next;
  }

  synchronized HistogramSnapshot snapshot(DoubleSupplier total, double scale) {
    rotate((clockMillis.getAsLong() - startMillis) / STEP_MILLIS);
    if (dirty) {
      dirty = false;
      recorders[(int) (step % 2)].getIntervalHistogramInto(interval);
      try {
        window.add(interval);
      } catch (ArrayIndexOutOfBoundsException e) {
        // Individual intervals can fit HDR even when their combined range does not.
        LOGGER.warn(
            MetricsCoreMessages
                .LOG_DETECTED_ERROR_TAKING_SNAPSHOT_MAY_CAUSE_MISS_DURING_RECORDING_2BAE49C4,
            e);
      }
    }
    long samples = count();
    return new IoTDBHistogramSnapshot(
        total,
        samples == 0 ? 0 : total.getAsDouble() / samples,
        maxima[(int) (step / 2 % 2)].get() / scale,
        window.getValueAtPercentile(50) / scale,
        window.getValueAtPercentile(99) / scale,
        window.getTotalCount() > 0);
  }
}
