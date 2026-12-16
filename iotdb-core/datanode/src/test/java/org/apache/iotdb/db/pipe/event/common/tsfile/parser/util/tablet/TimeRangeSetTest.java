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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet;

import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.ModsOperationUtil;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.TreeDeletionEntry;

import org.apache.tsfile.read.common.TimeRange;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;

public class TimeRangeSetTest {

  @Test
  public void testEmptyAndInvalidRanges() {
    Assert.assertTrue(TimeRangeSet.of(null, null).isEmpty());
    Assert.assertTrue(
        TimeRangeSet.of(
                Collections.emptyList(), new ModsOperationUtil.ModsInfo(Collections.emptyList(), 0))
            .isEmpty());

    final List<TimeRange> invalid = Collections.singletonList(null);
    final TimeRangeSet set = TimeRangeSet.of(invalid, null);
    Assert.assertTrue(set.isEmpty());
    Assert.assertFalse(set.covers(0, 10));

    final RowRuns runs = new RowRuns();
    set.collectDeletedRuns(times(10), 0, 10, runs);
    Assert.assertTrue(runs.isEmpty());
  }

  @Test
  public void testSortMergeOverlappingAdjacentAndExtremeBounds() {
    // [1, 3] and [4, 5] are adjacent integers and must coalesce into [1, 5].
    // Long.MAX_VALUE must not overflow during adjacency checks.
    final List<TimeRange> intervals =
        Arrays.asList(
            new TimeRange(4, 5),
            new TimeRange(Long.MAX_VALUE - 2, Long.MAX_VALUE),
            new TimeRange(1, 3),
            new TimeRange(Long.MIN_VALUE, Long.MIN_VALUE + 1),
            new TimeRange(2, 4),
            new TimeRange(Long.MAX_VALUE, Long.MAX_VALUE));

    final TimeRangeSet set = TimeRangeSet.of(intervals, null);
    Assert.assertFalse(set.isEmpty());
    Assert.assertTrue(set.covers(1, 5));
    Assert.assertTrue(set.covers(2, 4));
    Assert.assertFalse(set.covers(0, 5));
    Assert.assertFalse(set.covers(1, 6));
    Assert.assertTrue(set.covers(Long.MIN_VALUE, Long.MIN_VALUE + 1));
    Assert.assertTrue(set.covers(Long.MAX_VALUE - 2, Long.MAX_VALUE));
    Assert.assertFalse(set.covers(5, 1));
  }

  @Test
  public void testCombinesDeleteIntervalsAndModsIntoDisjointSet() {
    final List<TimeRange> intervals = Arrays.asList(new TimeRange(10, 15), new TimeRange(30, 35));
    final List<ModEntry> mods =
        Arrays.asList(
            new TreeDeletionEntry(null, new TimeRange(16, 20)),
            new TreeDeletionEntry(null, new TimeRange(32, 40)));
    final TimeRangeSet set = TimeRangeSet.of(intervals, new ModsOperationUtil.ModsInfo(mods, 0));

    Assert.assertTrue(set.covers(10, 20));
    Assert.assertTrue(set.covers(30, 40));
    Assert.assertFalse(set.covers(10, 40));
    Assert.assertFalse(set.covers(21, 29));
  }

  @Test
  public void testCollectDeletedRunsOnFullAndClippedPage() {
    final long[] times = times(10);
    final TimeRangeSet set =
        TimeRangeSet.of(Arrays.asList(new TimeRange(2, 4), new TimeRange(7, 7)), null);

    final RowRuns full = new RowRuns();
    set.collectDeletedRuns(times, 0, times.length, full);
    Assert.assertEquals(2, full.size());
    Assert.assertEquals(2, full.start(0));
    Assert.assertEquals(5, full.end(0));
    Assert.assertEquals(7, full.start(1));
    Assert.assertEquals(8, full.end(1));
    Assert.assertEquals(4, full.totalLength());
    Assert.assertFalse(full.contains(1));
    Assert.assertTrue(full.contains(2));
    Assert.assertTrue(full.contains(4));
    Assert.assertFalse(full.contains(5));
    Assert.assertTrue(full.contains(7));
    Assert.assertFalse(full.contains(8));

    // Clip to [3, 8): [2, 4] shrinks to [3, 5), [7, 7] stays [7, 8).
    final RowRuns clipped = new RowRuns();
    set.collectDeletedRuns(times, 3, 8, clipped);
    Assert.assertEquals(2, clipped.size());
    Assert.assertEquals(3, clipped.start(0));
    Assert.assertEquals(5, clipped.end(0));
    Assert.assertEquals(7, clipped.start(1));
    Assert.assertEquals(8, clipped.end(1));
    Assert.assertEquals(3, clipped.totalLength());
    Assert.assertEquals(2, clipped.overlapLength(3, 7));

    // Reusing the same RowRuns clears prior results cleanly.
    final TimeRangeSet outOfBounds =
        TimeRangeSet.of(Arrays.asList(new TimeRange(-10, -1), new TimeRange(20, 30)), null);
    outOfBounds.collectDeletedRuns(times, 0, times.length, clipped);
    Assert.assertTrue(clipped.isEmpty());
  }

  @Test
  public void testCollectDeletedRunsWithDuplicateTimestamps() {
    final long[] times = {1, 2, 2, 2, 5, 5, 8, 9};
    final TimeRangeSet set =
        TimeRangeSet.of(Arrays.asList(new TimeRange(2, 2), new TimeRange(5, 7)), null);

    final RowRuns runs = new RowRuns();
    set.collectDeletedRuns(times, 0, times.length, runs);
    // [1, 4) and [4, 6) touch, so they coalesce into one run.
    Assert.assertEquals(1, runs.size());
    Assert.assertEquals(1, runs.start(0));
    Assert.assertEquals(6, runs.end(0));
    Assert.assertEquals(5, runs.totalLength());
  }

  @Test
  public void testSortedRangesAcrossTimestampGapsAndClippedDuplicates() {
    final long[] times = {0, 1, 1, 50, 60, 60, 60, Long.MAX_VALUE};
    final TimeRangeSet set =
        TimeRangeSet.of(
            Arrays.asList(
                new TimeRange(Long.MIN_VALUE, 1),
                new TimeRange(3, 5),
                new TimeRange(8, 12),
                new TimeRange(60, Long.MAX_VALUE)),
            null);
    final RowRuns runs = new RowRuns();
    set.collectDeletedRuns(times, 2, 6, runs);
    Assert.assertEquals(2, runs.size());
    Assert.assertEquals(2, runs.start(0));
    Assert.assertEquals(3, runs.end(0));
    Assert.assertEquals(4, runs.start(1));
    Assert.assertEquals(6, runs.end(1));
  }

  @Test
  public void testLargeUnsortedRangeSetMatchesBruteForceOracle() {
    final Random random = new Random(42L);
    final int domain = 2000;
    final boolean[] deletedOracle = new boolean[domain];
    final List<TimeRange> intervals = new ArrayList<>(500);

    // Generate 500 unsorted ranges (exceeds the 32-element quickSort threshold).
    for (int i = 0; i < 500; ++i) {
      final int a = random.nextInt(domain);
      final int b = Math.min(domain - 1, a + random.nextInt(15));
      intervals.add(new TimeRange(a, b));
      for (int t = a; t <= b; ++t) {
        deletedOracle[t] = true;
      }
    }

    final TimeRangeSet set = TimeRangeSet.of(intervals, null);
    final long[] pageTimes = times(domain);
    final RowRuns runs = new RowRuns();
    set.collectDeletedRuns(pageTimes, 0, domain, runs);

    int expectedDeleted = 0;
    for (int t = 0; t < domain; ++t) {
      if (deletedOracle[t]) {
        ++expectedDeleted;
      }
      Assert.assertEquals("Mismatch at timestamp " + t, deletedOracle[t], runs.contains(t));
    }
    Assert.assertEquals(expectedDeleted, runs.totalLength());

    // Verify covers() against oracle on random windows.
    for (int q = 0; q < 200; ++q) {
      final int start = random.nextInt(domain);
      final int end = start + random.nextInt(Math.min(30, domain - start));
      boolean allDeleted = true;
      for (int t = start; t <= end; ++t) {
        if (!deletedOracle[t]) {
          allDeleted = false;
          break;
        }
      }
      Assert.assertEquals(allDeleted, set.covers(start, end));
    }
  }

  @Test
  public void testRowRunsLargeNormalizeAndBufferSwap() {
    final RowRuns runs = new RowRuns();
    for (int i = 100; i >= 0; --i) {
      runs.add(i * 4, i * 4 + 2);
    }
    runs.normalize();
    Assert.assertEquals(101, runs.size());
    Assert.assertEquals(202, runs.totalLength());
    Assert.assertTrue(runs.contains(0));
    Assert.assertFalse(runs.contains(2));
    Assert.assertTrue(runs.contains(400));

    final RowRuns mask = new RowRuns();
    mask.add(10, 50);
    runs.intersect(mask);
    Assert.assertEquals(10, runs.size());
    Assert.assertEquals(20, runs.totalLength());
  }

  private static long[] times(final int count) {
    final long[] times = new long[count];
    for (int i = 0; i < count; ++i) {
      times[i] = i;
    }
    return times;
  }
}
