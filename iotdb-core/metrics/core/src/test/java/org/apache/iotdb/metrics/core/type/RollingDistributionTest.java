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

import org.apache.iotdb.metrics.type.HistogramSnapshot;

import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Phaser;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.DoubleSupplier;
import java.util.function.LongSupplier;
import java.util.stream.IntStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class RollingDistributionTest {
  @Test
  public void testOverlappingWindows() {
    AtomicLong clock = new AtomicLong();
    IoTDBHistogram histogram = new IoTDBHistogram(clock::get);
    histogram.update(-1);
    histogram.update(10);
    clock.set(30_000);
    histogram.update(2);
    HistogramSnapshot both = histogram.takeSnapshot();
    assertEquals(2, both.getValue(0.5), 0);
    // With one significant digit, HDR reports the upper bound of the bucket containing 10.
    assertEquals(10.375, both.getValue(0.99), 0);
    assertEquals(10.375, histogram.takeSnapshot().getValue(0.99), 0);
    clock.set(60_000);
    assertEquals(2, histogram.takeSnapshot().getValue(0.99), 0);
    assertEquals(10, histogram.getMax(), 0);
    clock.set(90_000);
    assertFalse(histogram.takeSnapshot().hasSamples());
    assertEquals(10, histogram.getMax(), 0);
    clock.set(120_000);
    assertEquals(0, histogram.getMax(), 0);
    assertEquals(2, histogram.getCount());
    assertEquals(12, histogram.takeSnapshot().getSum(), 0);
    assertEquals(6, histogram.getMean(), 0);
  }

  @Test
  public void testTimerAfterIdlePeriod() {
    AtomicLong clock = new AtomicLong();
    IoTDBTimer timer = new IoTDBTimer(clock::get);
    timer.update(-1, TimeUnit.SECONDS);
    timer.update(1500, TimeUnit.MILLISECONDS);
    clock.set(TimeUnit.HOURS.toMillis(1));
    timer.update(500_000, TimeUnit.MICROSECONDS);
    HistogramSnapshot snapshot = timer.takeSnapshot();
    assertTrue(snapshot.hasSamples());
    assertEquals(2, timer.getCount());
    assertEquals(2, snapshot.getSum(), 0);
    assertEquals(1, snapshot.getMean(), 0);
    assertEquals(0.5, snapshot.getMax(), 0);
    assertEquals(0.5, snapshot.getValue(0.99), 0.02);
  }

  @Test
  public void testLargeRangeAcrossSnapshots() {
    IoTDBHistogram histogram = new IoTDBHistogram(() -> 0);
    histogram.update(1);
    assertTrue(histogram.takeSnapshot().hasSamples());
    for (int i = 0; i < 8; i++) {
      histogram.update(Long.MAX_VALUE);
      HistogramSnapshot snapshot = histogram.takeSnapshot();
      assertEquals(i + 2, histogram.getCount());
      assertEquals((double) Long.MAX_VALUE, snapshot.getMax(), 0);
      assertEquals(1, snapshot.getValue(0.99), 0);
      assertTrue(snapshot.hasSamples());
    }
  }

  @Test
  public void testExtremeRangeAfterRotationMatchesMicrometer() {
    AtomicLong clock = new AtomicLong();
    IoTDBHistogram histogram = new IoTDBHistogram(clock::get);
    IoTDBTimer timer = new IoTDBTimer(clock::get);
    long hour = TimeUnit.HOURS.toNanos(1);
    // Scrape every 15 seconds. The earlier intervals expand the histograms later reused
    // for the 150s and 180s samples.
    long[][] batches = {
      {}, {}, {}, {}, {}, {}, {100, hour}, {hour}, {}, {}, {1L << 48, 24 * hour, 4}, {}, {2}
    };
    for (long[] batch : batches) {
      for (long nanos : batch) {
        histogram.update(nanos);
        timer.update(nanos, TimeUnit.NANOSECONDS);
      }
      histogram.takeSnapshot();
      timer.takeSnapshot();
      clock.addAndGet(15_000);
    }
    // The active window contains 2, 4, 24 hours and 2^48 ns. Micrometer reports the
    // upper bound of the bucket containing 4 at one significant digit.
    assertEquals(7, histogram.getCount());
    assertEquals(7, timer.getCount());
    assertEquals(4.125, histogram.get50thPercentile(), 0);
    assertEquals(4.125e-9, timer.get50thPercentile(), 0);
  }

  @Test
  public void testWideRangeAcrossScrapesMatchesMicrometer() {
    IoTDBHistogram histogram = new IoTDBHistogram(() -> 0);
    long large = 1L << 58;
    histogram.update(large);
    histogram.update(1);
    histogram.update(large);
    histogram.takeSnapshot();
    histogram.update(1);
    histogram.takeSnapshot();
    histogram.update(large);
    histogram.update(1);
    assertEquals(6, histogram.getCount());
    assertEquals(1, histogram.get50thPercentile(), 0);
  }

  @Test
  public void testMicrometerRangeLimitWithinOneInterval() {
    IoTDBHistogram histogram = new IoTDBHistogram(() -> 0);
    long large = 1L << 60;
    histogram.update(1);
    histogram.update(large);
    histogram.update(large);
    HistogramSnapshot snapshot = histogram.takeSnapshot();
    assertEquals(3, histogram.getCount());
    assertEquals(2.0 * large, snapshot.getSum(), 0);
    assertEquals(large, snapshot.getMax(), 0);
    // Known Micrometer 1.17.3 limitation: HDR cannot retain both 1 and 2^60 here.
    // The reported median is 1 even though the mathematical median is 2^60.
    assertEquals(1, snapshot.getValue(0.5), 0);
  }

  @Test
  public void testConcurrentUpdatesAndSnapshots() {
    IoTDBHistogram histogram = new IoTDBHistogram(() -> 0);
    IntStream.range(0, 10_000)
        .parallel()
        .forEach(
            i -> {
              histogram.update(3);
              if (i % 100 == 0) {
                histogram.takeSnapshot();
              }
            });
    assertEquals(10_000, histogram.getCount());
    assertEquals(30_000, histogram.takeSnapshot().getSum(), 0);
    assertEquals(3, histogram.get99thPercentile(), 0);
  }

  @Test
  public void testPendingWritesDoNotInflateMean() throws Exception {
    PausingClock histogramClock = new PausingClock();
    IoTDBHistogram histogram = new IoTDBHistogram(histogramClock);
    checkPendingWrite(histogramClock, () -> histogram.update(10), histogram::getMean);
    PausingClock timerClock = new PausingClock();
    IoTDBTimer timer = new IoTDBTimer(timerClock);
    checkPendingWrite(timerClock, () -> timer.update(10, TimeUnit.SECONDS), timer::getMean);
  }

  private void checkPendingWrite(PausingClock clock, Runnable write, DoubleSupplier mean)
      throws Exception {
    write.run();
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      clock.pauseNext.set(true);
      Future<?> pending = pool.submit(write);
      assertTrue(clock.paused.await(10, TimeUnit.SECONDS));
      assertEquals(10, mean.getAsDouble(), 0);
      clock.resume.countDown();
      pending.get(10, TimeUnit.SECONDS);
      assertEquals(10, mean.getAsDouble(), 0);
    } finally {
      clock.resume.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  public void testRotationWhileScrapeIsPaused() throws Exception {
    PausingClock clock = new PausingClock();
    IoTDBHistogram histogram = new IoTDBHistogram(clock);
    histogram.update(10);
    ExecutorService pool = Executors.newFixedThreadPool(9);
    try {
      clock.pauseNext.set(true);
      Future<HistogramSnapshot> scrape = pool.submit(histogram::takeSnapshot);
      assertTrue(clock.paused.await(10, TimeUnit.SECONDS));
      clock.now.set(30_000);
      CountDownLatch start = new CountDownLatch(1);
      Future<?>[] writers = new Future<?>[8];
      for (int i = 0; i < writers.length; i++) {
        writers[i] =
            pool.submit(
                () -> {
                  start.await();
                  histogram.update(10);
                  return null;
                });
      }
      start.countDown();
      for (Future<?> writer : writers) {
        writer.get(10, TimeUnit.SECONDS);
      }
      clock.resume.countDown();
      assertEquals(10, scrape.get(10, TimeUnit.SECONDS).getMean(), 0);
      assertEquals(9, histogram.getCount());
      assertEquals(90, histogram.takeSnapshot().getSum(), 0);
      clock.now.set(60_000);
      // The original sample expired. All eight writes must still occupy the lower half of the
      // distribution.
      for (int i = 0; i < 8; i++) {
        histogram.update(16);
      }
      assertEquals(10, histogram.get50thPercentile(), 0);
      clock.now.set(90_000);
      assertEquals(16, histogram.get50thPercentile(), 0);
    } finally {
      clock.resume.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  public void testRepeatedReuseAfterIdle() {
    AtomicLong clock = new AtomicLong();
    IoTDBHistogram histogram = new IoTDBHistogram(clock::get);
    for (int i = 1; i <= 12; i++) {
      histogram.update(2);
      assertEquals(2, histogram.get99thPercentile(), 0);
      clock.addAndGet(30_000);
      assertEquals(2, histogram.get50thPercentile(), 0);
      histogram.update(10);
      assertEquals(10.375, histogram.get99thPercentile(), 0);
      clock.addAndGet(120_000);
      assertFalse(histogram.takeSnapshot().hasSamples());
      assertEquals(0, histogram.getMax(), 0);
    }
    assertEquals(24, histogram.getCount());
  }

  @Test
  public void testIntervalCanGrowAfterRepeatedScrapes() {
    IoTDBHistogram histogram = new IoTDBHistogram(() -> 0);
    histogram.update(1);
    histogram.update(1L << 20);
    histogram.takeSnapshot();
    histogram.update(1);
    histogram.takeSnapshot();
    histogram.update(1);
    histogram.takeSnapshot();
    // Force another expansion after recycling the earlier intervals.
    long large = 1L << 32;
    histogram.update(1);
    histogram.update(large);
    assertEquals(large, histogram.takeSnapshot().getValue(0.99), large * 0.1);
  }

  @Test
  public void testConcurrentExpansionAfterFirstScrape() throws Exception {
    long large = 1L << 20;
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      for (int i = 0; i < 1000; i++) {
        IoTDBHistogram histogram = new IoTDBHistogram(() -> 0);
        histogram.update(1);
        histogram.update(large);
        histogram.takeSnapshot();
        histogram.update(1);
        Phaser start = new Phaser(2);
        Future<?> writer =
            pool.submit(
                () -> {
                  start.awaitAdvanceInterruptibly(start.arrive(), 10, TimeUnit.SECONDS);
                  histogram.update(large);
                  return null;
                });
        start.awaitAdvanceInterruptibly(start.arrive(), 10, TimeUnit.SECONDS);
        histogram.update(4);
        histogram.update(4);
        writer.get(10, TimeUnit.SECONDS);
        HistogramSnapshot snapshot = histogram.takeSnapshot();
        assertEquals(6, histogram.getCount());
        assertEquals(2 * large + 10, snapshot.getSum(), 0);
        assertEquals(4.1875, snapshot.getValue(0.5), 0);
      }
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  public void testSmallSamplesAfterRecyclingExpandedIntervals() {
    AtomicLong clock = new AtomicLong();
    IoTDBHistogram histogram = new IoTDBHistogram(clock::get);
    IoTDBTimer timer = new IoTDBTimer(clock::get);
    long[][] samples = {
      {1_500_000_000L}, {1}, {}, {1, 10_000_000_000L}, {10_000_000_000L, 3_000_000_000L, 1, 1, 1}
    };
    for (long[] batch : samples) {
      histogram.takeSnapshot();
      timer.takeSnapshot();
      for (long nanos : batch) {
        histogram.update(nanos);
        timer.update(nanos, TimeUnit.NANOSECONDS);
      }
      clock.addAndGet(15_000);
    }
    // At 75s four of seven samples are 1 ns. At 90s three of five are 1 ns.
    for (int i = 0; i < 2; i++) {
      assertEquals(1, histogram.takeSnapshot().getValue(0.5), 0);
      assertEquals(1e-9, timer.takeSnapshot().getValue(0.5), 0);
      clock.addAndGet(15_000);
    }
  }

  @Test
  public void testFirstSnapshotDuringRangeExpansion() throws Exception {
    final long large = 1L << 20;
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      for (int i = 0; i < 1000; i++) {
        IoTDBHistogram histogram = new IoTDBHistogram(() -> 0);
        histogram.update(1);
        CountDownLatch ready = new CountDownLatch(1);
        AtomicBoolean start = new AtomicBoolean();
        Future<?> writer =
            pool.submit(
                () -> {
                  ready.countDown();
                  while (!start.get()) {
                    if (Thread.currentThread().isInterrupted()) {
                      return;
                    }
                    Thread.onSpinWait();
                  }
                  histogram.update(large);
                });
        assertTrue(ready.await(10, TimeUnit.SECONDS));
        start.set(true);
        // Vary the interleaving of the first drain and the writer's HDR resize.
        for (int delay = 0; delay < i % 100; delay++) {
          Thread.onSpinWait();
        }
        histogram.takeSnapshot();
        writer.get(10, TimeUnit.SECONDS);
        for (int j = 0; j < 3; j++) {
          histogram.update(large);
        }
        HistogramSnapshot result = histogram.takeSnapshot();
        assertEquals(5, histogram.getCount());
        assertEquals(4 * large + 1, result.getSum(), 0);
        assertEquals(large, result.getValue(0.5), large * 0.1);
      }
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  public void testRotationDuringSnapshotExport() throws Exception {
    AtomicLong clock = new AtomicLong();
    PausingClock export = new PausingClock();
    RollingDistribution.Writers writers =
        new RollingDistribution.Writers() {
          @Override
          public void awaitIdle() {
            export.getAsLong();
            super.awaitIdle();
          }
        };
    RollingDistribution distribution = new RollingDistribution(clock::get, 1, writers);
    distribution.record(10);
    export.pauseNext.set(true);
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<HistogramSnapshot> scrape = pool.submit(distribution::snapshot);
      assertTrue(export.paused.await(10, TimeUnit.SECONDS));
      clock.set(30_000);
      pool.submit(() -> distribution.record(16)).get(10, TimeUnit.SECONDS);
      export.resume.countDown();
      HistogramSnapshot first = scrape.get(10, TimeUnit.SECONDS);
      assertEquals(10, first.getValue(0.99), 0);
      assertEquals(10, first.getMean(), 0);
      assertEquals(16, first.getMax(), 0);
      assertEquals(26, first.getSum(), 0);
      clock.set(60_000);
      HistogramSnapshot result = distribution.snapshot();
      assertEquals(16, result.getValue(0.99), 0);
      assertEquals(26, result.getSum(), 0);
      assertEquals(13, result.getMean(), 0);
    } finally {
      export.resume.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  public void testRotationDoesNotWaitForOldWriter() throws Exception {
    AtomicLong clock = new AtomicLong();
    PausingClock writer = new PausingClock();
    RollingDistribution.Writers writers =
        new RollingDistribution.Writers() {
          @Override
          public void exit() {
            try {
              writer.getAsLong();
            } finally {
              super.exit();
            }
          }
        };
    RollingDistribution distribution = new RollingDistribution(clock::get, 1, writers);
    writer.pauseNext.set(true);
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<?> old = pool.submit(() -> distribution.record(10));
      assertTrue(writer.paused.await(10, TimeUnit.SECONDS));
      for (int i = 1; i <= 4; i++) {
        clock.set(i * 30_000L);
        pool.submit(() -> distribution.record(2)).get(10, TimeUnit.SECONDS);
      }
      writer.resume.countDown();
      old.get(10, TimeUnit.SECONDS);
      HistogramSnapshot snapshot = distribution.snapshot();
      assertEquals(2, snapshot.getValue(0.99), 0);
      assertEquals(2, snapshot.getMax(), 0);
      assertEquals(5, distribution.count());
      assertEquals(18, snapshot.getSum(), 0);
      assertEquals(3.6, snapshot.getMean(), 0);
    } finally {
      writer.resume.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  public void testWriterRechecksBucketsAfterReuseWithoutScrapes() throws Exception {
    AtomicLong clock = new AtomicLong();
    PausingClock beforeRegistration = new PausingClock();
    RollingDistribution.Writers writers =
        new RollingDistribution.Writers() {
          @Override
          void enter() {
            beforeRegistration.getAsLong();
            super.enter();
          }
        };
    RollingDistribution distribution = new RollingDistribution(clock::get, 1, writers);
    distribution.record(16);
    beforeRegistration.pauseNext.set(true);
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      Future<?> delayed = pool.submit(() -> distribution.record(8));
      assertTrue(beforeRegistration.paused.await(10, TimeUnit.SECONDS));
      // Rotate twice without a scrape. The original current histogram is now the next one.
      clock.set(30_000);
      distribution.record(2);
      clock.set(60_000);
      distribution.record(2);
      beforeRegistration.resume.countDown();
      delayed.get(10, TimeUnit.SECONDS);
      HistogramSnapshot snapshot = distribution.snapshot();
      assertEquals(8.375, snapshot.getValue(0.99), 0);
      assertEquals(4, distribution.count());
      assertEquals(7, snapshot.getMean(), 0);
      clock.set(90_000);
      assertEquals(8.375, distribution.snapshot().getValue(0.99), 0);
      clock.set(120_000);
      assertFalse(distribution.snapshot().hasSamples());
    } finally {
      beforeRegistration.resume.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  public void testConcurrentConstantMean() {
    IoTDBHistogram histogram = new IoTDBHistogram(() -> 0);
    IoTDBTimer timer = new IoTDBTimer(() -> 0);
    IntStream.range(0, 20000)
        .parallel()
        .forEach(
            i -> {
              histogram.update(10);
              timer.update(10, TimeUnit.SECONDS);
              if (i % 20 == 0) {
                assertEquals(10, histogram.getMean(), 0);
                assertEquals(10, timer.getMean(), 0);
              }
            });
    assertEquals(200000, histogram.takeSnapshot().getSum(), 0);
    assertEquals(200000, timer.getSum(), 0);
  }

  private static final class PausingClock implements LongSupplier {
    private final AtomicLong now = new AtomicLong();
    private final AtomicBoolean pauseNext = new AtomicBoolean();
    private final CountDownLatch paused = new CountDownLatch(1);
    private final CountDownLatch resume = new CountDownLatch(1);

    @Override
    public long getAsLong() {
      long time = now.get();
      if (pauseNext.compareAndSet(true, false)) {
        paused.countDown();
        try {
          assertTrue(resume.await(30, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new AssertionError(e);
        }
      }
      return time;
    }
  }
}
