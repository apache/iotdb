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

import org.apache.tsfile.read.common.TimeRange;

import java.util.ArrayList;
import java.util.List;

/**
 * The delete intervals of one column of a chunk group.
 *
 * <p>The intervals are sorted and disjoint. The pages of a chunk are read in ascending time order,
 * so the cursor only moves forward and every query starts from it, which makes the lookup of a row
 * and the check whether a whole page is deleted O(1) amortized.
 */
final class DeleteIntervals {

  private final List<TimeRange> intervals;
  private int cursor;

  DeleteIntervals(final List<TimeRange> intervals) {
    this.intervals = sortedAndMerged(intervals);
  }

  /**
   * The cursor relies on the intervals being ordered by their start time, and {@link
   * #coversPage(long, long)} finds a page deleted only when one interval covers it, so adjacent
   * ranges are merged as well. The ranges of the chunk are shared with the metadata, so they are
   * never merged in place.
   */
  private static List<TimeRange> sortedAndMerged(final List<TimeRange> intervals) {
    if (intervals == null || intervals.isEmpty()) {
      return intervals;
    }
    final List<TimeRange> sorted = new ArrayList<>(intervals);
    sorted.sort(null);
    final List<TimeRange> merged = new ArrayList<>(sorted.size());
    long currentMin = sorted.get(0).getMin();
    long currentMax = sorted.get(0).getMax();
    for (int i = 1; i < sorted.size(); ++i) {
      final TimeRange next = sorted.get(i);
      // [1, 3] and [4, 5] delete a contiguous range together
      if (next.getMin() <= currentMax
          || (currentMax != Long.MAX_VALUE && currentMax + 1 == next.getMin())) {
        currentMax = Math.max(currentMax, next.getMax());
      } else {
        merged.add(new TimeRange(currentMin, currentMax));
        currentMin = next.getMin();
        currentMax = next.getMax();
      }
    }
    merged.add(new TimeRange(currentMin, currentMax));
    return merged;
  }

  boolean isEmpty() {
    return intervals == null || intervals.isEmpty();
  }

  /**
   * Rewinds the forward cursor, so that another pass over the rows of a page (the retention pass
   * before the decode, for instance) can start from its first row again.
   */
  void reset() {
    cursor = 0;
  }

  /** Whether a single interval covers the whole page. */
  boolean coversPage(final long startTime, final long endTime) {
    if (isEmpty()) {
      return false;
    }
    skipBefore(startTime);
    return cursor < intervals.size()
        && intervals.get(cursor).getMin() <= startTime
        && intervals.get(cursor).getMax() >= endTime;
  }

  /** Whether the given time, which is not smaller than the previous one, is deleted. */
  boolean contains(final long time) {
    if (isEmpty()) {
      return false;
    }
    skipBefore(time);
    return cursor < intervals.size() && intervals.get(cursor).contains(time);
  }

  private void skipBefore(final long time) {
    while (cursor < intervals.size() && intervals.get(cursor).getMax() < time) {
      ++cursor;
    }
  }
}
