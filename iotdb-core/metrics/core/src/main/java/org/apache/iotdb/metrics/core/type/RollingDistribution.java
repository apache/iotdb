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

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.DoubleSupplier;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

/** Rolling percentiles and maximum shared by timers and histograms. */
final class RollingDistribution {
  private static final Logger LOGGER = LoggerFactory.getLogger(RollingDistribution.class);
  private static final int PRECISION = 1;
  private static final long STEP_MILLIS = 30_000;
  private static final AtomicBoolean MERGE_WARNING_LOGGED = new AtomicBoolean();
  private final LongSupplier clockMillis;
  private final LongConsumer addToTotal;
  private final LongAdder count = new LongAdder();
  private final long startMillis;
  private final AtomicReference<Buckets> active =
      new AtomicReference<>(
          new Buckets(
              0,
              new DoubleRecorder(PRECISION),
              new DoubleRecorder(PRECISION),
              new AtomicLong(),
              new AtomicLong()));

  // Only snapshots drain recorders and merge intervals. Writers never take the snapshot lock.
  private final DoubleHistogram interval = new DoubleHistogram(PRECISION);
  private final DoubleHistogram window = new DoubleHistogram(PRECISION);
  private long snapshotStep;
  private volatile boolean dirty;

  RollingDistribution(LongSupplier clockMillis, LongConsumer addToTotal) {
    this.clockMillis = clockMillis;
    this.addToTotal = addToTotal;
    startMillis = clockMillis.getAsLong();
  }

  long count() {
    return count.sum();
  }

  void record(long value) {
    Buckets buckets = currentBuckets();
    recordValue(buckets.current, value);
    recordValue(buckets.next, value);
    dirty = true;
    updateMax(buckets.max, value);
    updateMax(buckets.nextMax, value);
    // Don't publish a partial total while the writer is rotating or recording into HDR.
    addToTotal.accept(value);
    count.increment();
  }

  private static void recordValue(DoubleRecorder recorder, long value) {
    try {
      recorder.recordValue(value);
    } catch (IndexOutOfBoundsException ignored) {
      // A value outside one bucket's range may still fit the other bucket.
    }
  }

  private static void updateMax(AtomicLong max, long value) {
    if (value > max.get()) {
      max.accumulateAndGet(value, Math::max);
    }
  }

  private Buckets currentBuckets() {
    long step = (clockMillis.getAsLong() - startMillis) / STEP_MILLIS;
    Buckets buckets = active.get();
    while (step > buckets.step) {
      Buckets rotated = buckets.advance(step);
      if (active.compareAndSet(buckets, rotated)) {
        return rotated;
      }
      buckets = active.get();
    }
    return buckets;
  }

  // Publish both overlapping buckets together. Never reset a recorder that a writer or scrape
  // may still be using. A late write to the shared bucket survives the rotation.
  private record Buckets(
      long step, DoubleRecorder current, DoubleRecorder next, AtomicLong max, AtomicLong nextMax) {
    Buckets advance(long newStep) {
      long minutes = newStep / 2 - step / 2;
      return new Buckets(
          newStep,
          newStep == step + 1 ? next : new DoubleRecorder(PRECISION),
          new DoubleRecorder(PRECISION),
          minutes == 0 ? max : minutes == 1 ? nextMax : new AtomicLong(),
          minutes == 0 ? nextMax : new AtomicLong());
    }
  }

  HistogramSnapshot snapshot(DoubleSupplier total, double scale) {
    ArrayIndexOutOfBoundsException failure = null;
    HistogramSnapshot result;
    synchronized (this) {
      Buckets buckets = currentBuckets();
      if (snapshotStep != buckets.step) {
        window.reset();
        snapshotStep = buckets.step;
        dirty = true;
      }
      if (dirty) {
        dirty = false;
        buckets.current.getIntervalHistogramInto(interval);
        try {
          window.add(interval);
        } catch (ArrayIndexOutOfBoundsException e) {
          // Individual intervals can fit HDR even when their combined range does not.
          failure = e;
        }
      }
      long samples = count();
      result =
          new IoTDBHistogramSnapshot(
              total,
              samples == 0 ? 0 : total.getAsDouble() / samples,
              buckets.max.get() / scale,
              window.getValueAtPercentile(50) / scale,
              window.getValueAtPercentile(99) / scale,
              window.getTotalCount() > 0);
    }
    if (failure != null) {
      String message =
          MetricsCoreMessages
              .LOG_DETECTED_ERROR_TAKING_SNAPSHOT_MAY_CAUSE_MISS_DURING_RECORDING_2BAE49C4;
      if (MERGE_WARNING_LOGGED.compareAndSet(false, true)) {
        LOGGER.warn(message, failure);
      } else {
        LOGGER.debug(message, failure);
      }
    }
    return result;
  }
}
