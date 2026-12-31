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

import org.apache.tsfile.read.common.TimeRange;

import java.util.Arrays;
import java.util.List;

/**
 * Immutable sorted, disjoint closed ranges combining the delete intervals and modifications of one
 * column. Built once per reader; a page only needs two binary searches to get its deleted runs.
 */
final class TimeRangeSet {

  static final TimeRangeSet EMPTY = new TimeRangeSet(new long[0], new long[0], 0);

  private final long[] mins;
  private final long[] maxs;
  private final int size;

  private TimeRangeSet(final long[] mins, final long[] maxs, final int size) {
    this.mins = mins;
    this.maxs = maxs;
    this.size = size;
  }

  static TimeRangeSet of(
      final List<TimeRange> deleteIntervals, final ModsOperationUtil.ModsInfo modsInfo) {
    final List<ModEntry> mods = modsInfo == null ? null : modsInfo.getMods();
    final int intervalCount = deleteIntervals == null ? 0 : deleteIntervals.size();
    final int modCount = mods == null ? 0 : mods.size();
    final int total = intervalCount + modCount;
    if (total == 0) {
      return EMPTY;
    }

    final long[] rawMins = new long[total];
    final long[] rawMaxs = new long[total];
    int count = 0;
    if (deleteIntervals != null) {
      for (int i = 0; i < intervalCount; ++i) {
        final TimeRange range = deleteIntervals.get(i);
        if (range != null && range.getMin() <= range.getMax()) {
          rawMins[count] = range.getMin();
          rawMaxs[count] = range.getMax();
          ++count;
        }
      }
    }
    if (mods != null) {
      for (int i = 0; i < modCount; ++i) {
        final ModEntry mod = mods.get(i);
        if (mod != null) {
          final TimeRange range = mod.getTimeRange();
          if (range != null && range.getMin() <= range.getMax()) {
            rawMins[count] = range.getMin();
            rawMaxs[count] = range.getMax();
            ++count;
          }
        }
      }
    }
    if (count == 0) {
      return EMPTY;
    }

    // Mods are normally sorted and merged already, but chunk intervals may precede them in
    // arbitrary order. Check the combined input, including the boundary between both sources.
    for (int i = 1; i < count; ++i) {
      if (rawMins[i] < rawMins[i - 1]) {
        sortByMin(rawMins, rawMaxs, count);
        break;
      }
    }
    int write = 0;
    for (int i = 0; i < count; ++i) {
      final long min = rawMins[i];
      final long max = rawMaxs[i];
      if (write > 0
          && (min <= rawMaxs[write - 1]
              || (rawMaxs[write - 1] != Long.MAX_VALUE && rawMaxs[write - 1] + 1 == min))) {
        rawMaxs[write - 1] = Math.max(rawMaxs[write - 1], max);
      } else {
        rawMins[write] = min;
        rawMaxs[write] = max;
        ++write;
      }
    }
    return new TimeRangeSet(
        write == count ? rawMins : Arrays.copyOf(rawMins, write),
        write == count ? rawMaxs : Arrays.copyOf(rawMaxs, write),
        write);
  }

  boolean isEmpty() {
    return size == 0;
  }

  /** Returns true if one merged range covers the whole {@code [startTime, endTime]}. */
  boolean covers(final long startTime, final long endTime) {
    if (size == 0 || startTime > endTime) {
      return false;
    }
    final int index = firstRangeEndingAtOrAfter(startTime);
    return index < size && mins[index] <= startTime && maxs[index] >= endTime;
  }

  /**
   * Collects the row runs of {@code [from, to)} that this set deletes.
   *
   * @param times the decoded, sorted times of the page
   */
  void collectDeletedRuns(final long[] times, final int from, final int to, final RowRuns target) {
    target.clear();
    if (size == 0 || from >= to) {
      return;
    }
    final long pageMin = times[from];
    final long pageMax = times[to - 1];
    if (maxs[size - 1] < pageMin || mins[0] > pageMax) {
      return;
    }

    int rangeIndex = firstRangeEndingAtOrAfter(pageMin);
    int rowCursor = from;
    while (rangeIndex < size && rowCursor < to && mins[rangeIndex] <= pageMax) {
      if (times[rowCursor] < mins[rangeIndex]) {
        rowCursor = lowerBound(times, rowCursor + 1, to, mins[rangeIndex]);
      }
      // The loop guard ensures that the last timestamp is at least the range minimum.
      if (times[rowCursor] <= maxs[rangeIndex]) {
        final int runEnd =
            maxs[rangeIndex] >= pageMax
                ? to
                : upperBound(times, rowCursor + 1, to, maxs[rangeIndex]);
        target.addCoalesced(rowCursor, runEnd);
        rowCursor = runEnd;
      }
      ++rangeIndex;
    }
  }

  private int firstRangeEndingAtOrAfter(final long time) {
    int low = 0;
    int high = size;
    while (low < high) {
      final int mid = (low + high) >>> 1;
      if (maxs[mid] < time) {
        low = mid + 1;
      } else {
        high = mid;
      }
    }
    return low;
  }

  static int lowerBound(final long[] times, int low, int high, final long target) {
    while (low < high) {
      final int mid = (low + high) >>> 1;
      if (times[mid] < target) {
        low = mid + 1;
      } else {
        high = mid;
      }
    }
    return low;
  }

  static int upperBound(final long[] times, int low, int high, final long target) {
    while (low < high) {
      final int mid = (low + high) >>> 1;
      if (times[mid] <= target) {
        low = mid + 1;
      } else {
        high = mid;
      }
    }
    return low;
  }

  private static void sortByMin(final long[] mins, final long[] maxs, final int length) {
    if (length <= 32) {
      insertionSort(mins, maxs, 0, length - 1);
    } else {
      quickSort(mins, maxs, 0, length - 1, 0);
    }
  }

  private static void insertionSort(
      final long[] mins, final long[] maxs, final int left, final int right) {
    for (int i = left + 1; i <= right; ++i) {
      final long min = mins[i];
      final long max = maxs[i];
      int j = i;
      while (j > left && mins[j - 1] > min) {
        mins[j] = mins[j - 1];
        maxs[j] = maxs[j - 1];
        --j;
      }
      mins[j] = min;
      maxs[j] = max;
    }
  }

  private static void quickSort(
      final long[] mins, final long[] maxs, final int left, final int right, final int depth) {
    if (right - left <= 16 || depth >= 64) {
      insertionSort(mins, maxs, left, right);
      return;
    }
    final long pivot = mins[(left + right) >>> 1];
    int i = left;
    int j = right;
    while (i <= j) {
      while (mins[i] < pivot) {
        ++i;
      }
      while (mins[j] > pivot) {
        --j;
      }
      if (i <= j) {
        final long tmpMin = mins[i];
        mins[i] = mins[j];
        mins[j] = tmpMin;
        final long tmpMax = maxs[i];
        maxs[i] = maxs[j];
        maxs[j] = tmpMax;
        ++i;
        --j;
      }
    }
    if (left < j) {
      quickSort(mins, maxs, left, j, depth + 1);
    }
    if (i < right) {
      quickSort(mins, maxs, i, right, depth + 1);
    }
  }
}
