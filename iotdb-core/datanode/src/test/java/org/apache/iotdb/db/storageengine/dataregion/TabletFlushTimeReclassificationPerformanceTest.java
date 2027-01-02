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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.db.storageengine.dataregion;

import org.apache.iotdb.db.storageengine.dataregion.DataRegion.TabletPartitionRanges;

import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.Pair;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Supplier;

public class TabletFlushTimeReclassificationPerformanceTest {

  private static final String ENABLED_PROPERTY = "iotdb.tablet.flush.reclassify.perf.enabled";
  private static final int WARMUP = 3000;
  private static final int ITERATIONS = 5000;
  private static final int ROUNDS = 7;
  private static volatile TabletPartitionRanges blackhole;

  // Move each device watermark from half to three quarters of its rows. Compare a full linear
  // tablet rescan with the selected reclassification path across small and large row counts.
  @Test
  public void compareTabletReclassification() {
    Assume.assumeTrue(
        "Enable with -D" + ENABLED_PROPERTY + "=true", Boolean.getBoolean(ENABLED_PROPERTY));
    for (int rowsPerDevice : new int[] {8, 32, 64, 128, 256, 512, 2048}) {
      compare(32, rowsPerDevice);
    }
    compare(1, 65536);
  }

  private static void compare(int deviceCount, int rowsPerDevice) {
    final long[] times = new long[deviceCount * rowsPerDevice];
    final List<Pair<IDeviceID, Integer>> devices = new ArrayList<>();
    final ILastFlushTimeMap flushTimes = new HashLastFlushTimeMap();
    final TabletPartitionRanges original = new TabletPartitionRanges(0, 0);
    for (int device = 0; device < deviceCount; device++) {
      final IDeviceID id = IDeviceID.Factory.DEFAULT_FACTORY.create("root.tablet.d" + device);
      final int start = device * rowsPerDevice;
      final int end = start + rowsPerDevice;
      for (int row = start; row < end; row++) {
        times[row] = row - start;
      }
      devices.add(new Pair<>(id, end));
      original.addDeviceRange(times, start, end, rowsPerDevice / 2 - 1L);
      flushTimes.updateMultiDeviceFlushedTime(0, Map.of(id, rowsPerDevice * 3L / 4 - 1));
    }

    final Supplier<TabletPartitionRanges> linear = () -> scan(times, devices, flushTimes);
    final TabletPartitionRanges expected = linear.get();
    final TabletPartitionRanges actual =
        original.reclassify(times, 0, devices, flushTimes, 1, true);
    Assert.assertEquals(expected.sequence.size(), actual.sequence.size());
    Assert.assertEquals(expected.unsequence.size(), actual.unsequence.size());
    for (int i = 0; i < expected.sequence.size(); i++) {
      Assert.assertArrayEquals(expected.sequence.get(i), actual.sequence.get(i));
      Assert.assertArrayEquals(expected.unsequence.get(i), actual.unsequence.get(i));
    }

    measure(linear, WARMUP);
    measureReclassification(original, times, devices, flushTimes, WARMUP);
    final double[] linearResults = new double[ROUNDS];
    final double[] reclassificationResults = new double[ROUNDS];
    for (int i = 0; i < ROUNDS; i++) {
      if ((i & 1) == 0) {
        linearResults[i] = measure(linear, ITERATIONS);
        reclassificationResults[i] =
            measureReclassification(original, times, devices, flushTimes, ITERATIONS);
      } else {
        reclassificationResults[i] =
            measureReclassification(original, times, devices, flushTimes, ITERATIONS);
        linearResults[i] = measure(linear, ITERATIONS);
      }
    }
    Arrays.sort(linearResults);
    Arrays.sort(reclassificationResults);
    final double linearMedian = linearResults[ROUNDS / 2];
    final double reclassificationMedian = reclassificationResults[ROUNDS / 2];
    System.out.printf(
        Locale.ROOT,
        "Tablet reclassification: devices=%d rows/device=%d linear=%.1f ns/op reclassification=%.1f ns/op ratio=%.2fx%n",
        deviceCount,
        rowsPerDevice,
        linearMedian,
        reclassificationMedian,
        reclassificationMedian / linearMedian);
  }

  // Rescan every device from its tablet start, as the direct baseline does, and merge adjacent
  // ranges across devices.
  private static TabletPartitionRanges scan(
      long[] times, List<Pair<IDeviceID, Integer>> devices, ILastFlushTimeMap flushTimes) {
    final TabletPartitionRanges updated = new TabletPartitionRanges(0, 1);
    for (int i = 0; i < devices.size(); i++) {
      final Pair<IDeviceID, Integer> device = devices.get(i);
      final long watermark = flushTimes.getFlushedTime(0, device.getLeft());
      final int deviceStart = i == 0 ? 0 : devices.get(i - 1).getRight();
      final int end = device.getRight();
      int boundary = deviceStart;
      while (boundary < end && times[boundary] <= watermark) {
        boundary++;
      }
      appendRange(updated.unsequence, deviceStart, boundary);
      appendRange(updated.sequence, boundary, end);
    }
    return updated;
  }

  private static double measureReclassification(
      final TabletPartitionRanges original,
      final long[] times,
      final List<Pair<IDeviceID, Integer>> devices,
      final ILastFlushTimeMap flushTimes,
      final int iterations) {
    long elapsed = 0;
    for (int iteration = 0; iteration < iterations; iteration++) {
      final long start = System.nanoTime();
      blackhole = original.reclassify(times, 0, devices, flushTimes, 1, true);
      elapsed += System.nanoTime() - start;
    }
    return elapsed / (double) iterations;
  }

  private static void appendRange(List<int[]> ranges, int start, int end) {
    if (start == end) {
      return;
    }
    if (!ranges.isEmpty() && ranges.get(ranges.size() - 1)[1] == start) {
      ranges.get(ranges.size() - 1)[1] = end;
    } else {
      ranges.add(new int[] {start, end});
    }
  }

  private static double measure(Supplier<TabletPartitionRanges> operation, int iterations) {
    final long start = System.nanoTime();
    for (int i = 0; i < iterations; i++) {
      blackhole = operation.get();
    }
    return (System.nanoTime() - start) / (double) iterations;
  }
}
