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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.DoubleAdder;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;
import java.util.function.LongSupplier;

/** Rolling percentiles and maximum shared by timers and histograms. */
final class RollingDistribution {
  private static final Logger LOGGER = LoggerFactory.getLogger(RollingDistribution.class);
  // Never use the HDR copy constructor on a live bucket. A concurrent resize can
  // leave the copy's advertised range inconsistent with its backing array.
  private static final int PRECISION = 1;
  private static final long MIN_INITIAL_RATIO = 2;
  private static final long MAX_INITIAL_RATIO = 1L << 16;
  // Avoid busy waiting if a writer is descheduled during a scrape.
  private static final long PHASE_YIELD_NANOS = 100_000;
  private static final long STEP_MILLIS = 30_000;
  private static final AtomicBoolean MERGE_WARNING_LOGGED = new AtomicBoolean();
  private final LongSupplier clockMillis;
  private final long startMillis;
  private final double scale;
  private final Object rotationLock = new Object();

  // Only a scrape switches counters. Each half keeps its lifetime totals, so live getters
  // never race a reset. A rotation alone must not split the cumulative statistics.
  private final Totals first;
  private final Totals second;
  private volatile Buckets active;
  private DoubleHistogram rotationSpare;
  private DoubleHistogram idleSpare;
  private DoubleHistogram retired;
  private DoubleHistogram retiredNext;

  private DoubleHistogram interval;
  private long snapshotStep;

  private DoubleHistogram window = new DoubleHistogram(PRECISION);
  private volatile boolean dirty;

  RollingDistribution(LongSupplier clockMillis, long scale) {
    this(clockMillis, scale, new Writers());
  }

  RollingDistribution(LongSupplier clockMillis, long scale, Writers writers) {
    this.clockMillis = clockMillis;
    this.scale = scale;
    first = new Totals(scale, writers);
    second = new Totals(scale, new Writers());
    active =
        new Buckets(
            0,
            new DoubleHistogram(PRECISION),
            new DoubleHistogram(PRECISION),
            new AtomicLong(),
            new AtomicLong(),
            first);
    startMillis = clockMillis.getAsLong();
  }

  // A writer registers before validating the published bucket identity. Once a replacement
  // is visible, no new writer can successfully claim the old buckets.
  static class Writers {
    private final AtomicInteger active = new AtomicInteger();

    void enter() {
      active.incrementAndGet();
    }

    void exit() {
      active.decrementAndGet();
    }

    boolean idle() {
      return active.get() == 0;
    }

    void awaitIdle() {
      for (int spins = 0; !idle(); spins++) {
        if (spins < 64) {
          Thread.onSpinWait();
        } else {
          LockSupport.parkNanos(PHASE_YIELD_NANOS);
        }
      }
    }
  }

  private static final class Totals {
    private final Writers writers;
    private final LongAdder count = new LongAdder();
    private final DoubleAdder amount;
    private final LongAdder nanos;

    // Only the snapshot thread reads or updates these, after the writers have drained.
    private long frozenCount;
    private double frozenAmount;
    private long frozenNanos;

    Totals(long scale, Writers writers) {
      this.writers = writers;
      amount = scale == 1 ? new DoubleAdder() : null;
      nanos = scale == 1 ? null : new LongAdder();
    }

    void freeze() {
      frozenCount = count.sum();
      if (amount != null) {
        frozenAmount = amount.sum();
      } else {
        frozenNanos = nanos.sum();
      }
    }

    void record(long value) {
      count.increment();
      if (amount != null) {
        amount.add(value);
      } else {
        nanos.add(value);
      }
    }
  }

  long count() {
    return first.count.sum() + second.count.sum();
  }

  double sum() {
    return scale == 1
        ? first.amount.sum() + second.amount.sum()
        : (first.nanos.sum() + second.nanos.sum()) / scale;
  }

  private double snapshotMean() {
    long samples = first.frozenCount + second.frozenCount;
    double sum =
        scale == 1
            ? first.frozenAmount + second.frozenAmount
            : (first.frozenNanos + second.frozenNanos) / scale;
    return samples == 0 ? 0 : sum / samples;
  }

  void record(long value) {
    long step = step();
    if (step > active.step) {
      synchronized (rotationLock) {
        rotate(step);
      }
    }
    Buckets buckets;
    while (true) {
      buckets = active;
      buckets.totals.writers.enter();
      if (buckets == active) {
        break;
      }
      buckets.totals.writers.exit();
    }
    try {
      recordValue(buckets.current, value);
      recordValue(buckets.next, value);
      updateMax(buckets.max, value);
      updateMax(buckets.nextMax, value);
      buckets.totals.record(value);
      dirty = true;
    } finally {
      buckets.totals.writers.exit();
    }
  }

  private static void recordValue(DoubleHistogram recorder, long value) {
    try {
      // Range adjustment and recording must be atomic with respect to other writers.
      // Lock only this bucket, never the scrape or the overlapping bucket.
      synchronized (recorder) {
        recorder.recordValue(value);
      }
    } catch (IndexOutOfBoundsException ignored) {
      // A value outside one bucket's range may still fit the other bucket.
    }
  }

  // HDR reset retains the expanded range. Reusing an oversized histogram can prevent
  // subsequent small samples from being represented, even in an otherwise empty interval.
  private static DoubleHistogram recycle(DoubleHistogram histogram, long desiredRatio) {
    long target = Math.min(desiredRatio, MAX_INITIAL_RATIO);
    long ratio = histogram.getHighestToLowestValueRatio();
    if (ratio > MAX_INITIAL_RATIO || ratio < target) {
      DoubleHistogram replacement = new DoubleHistogram(target, PRECISION);
      replacement.setAutoResize(true);
      return replacement;
    }
    histogram.reset();
    return histogram;
  }

  private static void updateMax(AtomicLong max, long value) {
    if (value > max.get()) {
      max.accumulateAndGet(value, Math::max);
    }
  }

  private long step() {
    return (clockMillis.getAsLong() - startMillis) / STEP_MILLIS;
  }

  // A scrape normally recycles retired histograms. Between scrapes, reuse them only if
  // both sets of writers have drained since retirement. Never wait on a recording thread.
  private void rotate(long step) {
    Buckets old = active;
    if (step <= old.step) {
      return;
    }
    if (retired != null && first.writers.idle() && second.writers.idle()) {
      rotationSpare = recycle(retired, MIN_INITIAL_RATIO);
      retired = null;
      if (retiredNext != null) {
        idleSpare = recycle(retiredNext, MIN_INITIAL_RATIO);
        retiredNext = null;
      }
    }
    boolean adjacent = step == old.step + 1;
    long minutes = step / 2 - old.step / 2;
    DoubleHistogram current = old.next;
    if (!adjacent) {
      current = idleSpare == null ? new DoubleHistogram(PRECISION) : idleSpare;
      idleSpare = null;
      retiredNext = old.next;
    }
    active =
        new Buckets(
            step,
            current,
            rotationSpare == null ? new DoubleHistogram(PRECISION) : rotationSpare,
            minutes == 0 ? old.max : minutes == 1 ? old.nextMax : new AtomicLong(),
            minutes == 0 ? old.nextMax : new AtomicLong(),
            old.totals);
    rotationSpare = null;
    retired = old.current;
    dirty = true;
  }

  private record Buckets(
      long step,
      DoubleHistogram current,
      DoubleHistogram next,
      AtomicLong max,
      AtomicLong nextMax,
      Totals totals) {}

  /**
   * Percentiles and cumulative mean use the detached interval. Max is sampled later from the shared
   * minute window, and the cumulative sum is read when exported.
   */
  HistogramSnapshot snapshot() {
    ArrayIndexOutOfBoundsException failure = null;
    HistogramSnapshot result;
    long step = step();
    synchronized (this) {
      Buckets buckets;
      boolean drain;
      DoubleHistogram expired;
      DoubleHistogram expiredNext;
      synchronized (rotationLock) {
        rotate(step);
        buckets = active;
        drain = dirty;
        expired = retired;
        expiredNext = retiredNext;
        retired = retiredNext = null;
        if (drain) {
          dirty = false;
          Totals other = buckets.totals == first ? second : first;
          if (interval == null) {
            interval = new DoubleHistogram(PRECISION);
          }
          active =
              new Buckets(
                  buckets.step, interval, buckets.next, buckets.max, buckets.nextMax, other);
        }
      }
      if (drain) {
        buckets.totals.writers.awaitIdle();
        interval = buckets.current;
        buckets.totals.freeze();
        if (expired != null) {
          expired = recycle(expired, MIN_INITIAL_RATIO);
          if (expiredNext != null) {
            expiredNext = recycle(expiredNext, MIN_INITIAL_RATIO);
          }
          synchronized (rotationLock) {
            rotationSpare = expired;
            if (expiredNext != null) {
              idleSpare = expiredNext;
            }
          }
        }
      }
      if (snapshotStep != buckets.step) {
        window = recycle(window, MIN_INITIAL_RATIO);
        snapshotStep = buckets.step;
      }
      if (drain) {
        try {
          window.add(interval);
        } catch (ArrayIndexOutOfBoundsException e) {
          failure = e;
        } finally {
          // A narrow interval otherwise repeats HDR range adjustments on every scrape.
          // Size the spare from the stable window only, bounding speculative allocation.
          interval = recycle(interval, window.getHighestToLowestValueRatio());
        }
      }

      result =
          new IoTDBHistogramSnapshot(
              this::sum,
              snapshotMean(),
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
