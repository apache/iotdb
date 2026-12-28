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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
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
    histogram.update(Long.MAX_VALUE);
    HistogramSnapshot snapshot = histogram.takeSnapshot();
    assertEquals(2, histogram.getCount());
    assertEquals((double) Long.MAX_VALUE, snapshot.getMax(), 0);
    assertTrue(snapshot.hasSamples());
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
}
