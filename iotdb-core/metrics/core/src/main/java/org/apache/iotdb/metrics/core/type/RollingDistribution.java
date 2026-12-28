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

import org.HdrHistogram.ConcurrentDoubleHistogram;
import org.HdrHistogram.DoubleHistogram;
import org.HdrHistogram.WriterReaderPhaser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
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
  // One phase covers both writes. Readers publish the replacement buckets before waiting
  // for writers that could still hold the retired buckets, just as DoubleRecorder does.
  private final WriterReaderPhaser phaser = new WriterReaderPhaser();
  private volatile Buckets active =
      new Buckets(
          0,
          new ConcurrentDoubleHistogram(PRECISION),
          new ConcurrentDoubleHistogram(PRECISION),
          new AtomicLong(),
          new AtomicLong());
  private ConcurrentDoubleHistogram rotationSpare;
  private ConcurrentDoubleHistogram idleSpare;

  // A scrape owns its detached interval while merging, so even a boundary writer can
  // rotate without waiting for the merge or percentile scans.
  private ConcurrentDoubleHistogram interval;
  private long snapshotStep;
  private final DoubleHistogram window = new DoubleHistogram(PRECISION);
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
    long step = step();
    if (step > active.step) {
      phaser.readerLock();
      try {
        rotate(step);
      } finally {
        phaser.readerUnlock();
      }
    }
    long phase = phaser.writerCriticalSectionEnter();
    try {
      Buckets buckets = active;
      recordValue(buckets.current, value);
      recordValue(buckets.next, value);
      updateMax(buckets.max, value);
      updateMax(buckets.nextMax, value);
      count.increment();
      addToTotal.accept(value);
      dirty = true;
    } finally {
      phaser.writerCriticalSectionExit(phase);
    }
  }

  private static void recordValue(ConcurrentDoubleHistogram recorder, long value) {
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

  private long step() {
    return (clockMillis.getAsLong() - startMillis) / STEP_MILLIS;
  }

  // Called under the reader lock. A long idle gap expires both buckets in a single flip.
  private void rotate(long step) {
    Buckets old = active;
    if (step <= old.step) {
      return;
    }
    boolean adjacent = step == old.step + 1;
    if (rotationSpare == null) {
      rotationSpare = new ConcurrentDoubleHistogram(old.next);
    }
    if (!adjacent && idleSpare == null) {
      idleSpare = new ConcurrentDoubleHistogram(old.current);
    }
    long minutes = step / 2 - old.step / 2;
    active =
        new Buckets(
            step,
            adjacent ? old.next : idleSpare,
            rotationSpare,
            minutes == 0 ? old.max : minutes == 1 ? old.nextMax : new AtomicLong(),
            minutes == 0 ? old.nextMax : new AtomicLong());
    phaser.flipPhase();
    rotationSpare = old.current;
    rotationSpare.reset();
    if (!adjacent) {
      idleSpare = old.next;
      idleSpare.reset();
    }
    dirty = true;
  }

  private record Buckets(
      long step,
      ConcurrentDoubleHistogram current,
      ConcurrentDoubleHistogram next,
      AtomicLong max,
      AtomicLong nextMax) {}

  HistogramSnapshot snapshot(DoubleSupplier total, double scale) {
    ArrayIndexOutOfBoundsException failure = null;
    HistogramSnapshot result;
    long step = step();
    synchronized (this) {
      Buckets buckets;
      boolean drain;
      phaser.readerLock();
      try {
        rotate(step);
        buckets = active;
        drain = dirty;
        if (drain) {
          dirty = false;
          if (interval == null) {
            // Like DoubleRecorder, copy the range settings but not the samples.
            interval = new ConcurrentDoubleHistogram(buckets.current);
          }
          active = new Buckets(buckets.step, interval, buckets.next, buckets.max, buckets.nextMax);
          phaser.flipPhase();
          interval = buckets.current;
        }
      } finally {
        phaser.readerUnlock();
      }
      if (snapshotStep != buckets.step) {
        window.reset();
        snapshotStep = buckets.step;
      }
      if (drain) {
        try {
          window.add(interval);
        } catch (ArrayIndexOutOfBoundsException e) {
          failure = e;
        } finally {
          interval.reset();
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
