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

import java.util.Arrays;

/** Sorted, disjoint half-open row intervals {@code [start, end)} within one page. */
final class RowRuns {

  /**
   * Most pages have a few delete or modification runs, so a small fixed initial capacity covers the
   * common case without growing; larger pages still grow geometrically.
   */
  private static final int INITIAL_CAPACITY = 4;

  private int[] start = new int[INITIAL_CAPACITY];
  private int[] end = new int[INITIAL_CAPACITY];
  private int count;

  private int[] scratchStart = new int[INITIAL_CAPACITY];
  private int[] scratchEnd = new int[INITIAL_CAPACITY];

  void clear() {
    count = 0;
  }

  boolean isEmpty() {
    return count == 0;
  }

  int size() {
    return count;
  }

  int start(final int index) {
    return start[index];
  }

  int end(final int index) {
    return end[index];
  }

  void add(final int from, final int to) {
    if (from >= to) {
      return;
    }
    ensureCapacity(count + 1);
    start[count] = from;
    end[count] = to;
    ++count;
  }

  /** Appends a run known to start at or after the previous runs, coalescing when it touches. */
  void addCoalesced(final int from, final int to) {
    if (from >= to) {
      return;
    }
    if (count > 0 && from <= end[count - 1]) {
      end[count - 1] = Math.max(end[count - 1], to);
      return;
    }
    add(from, to);
  }

  /** Appends all runs of {@code source} clipped to {@code [clipFrom, clipTo)}. */
  void addClipped(final RowRuns source, final int clipFrom, final int clipTo) {
    for (int i = 0; i < source.count; ++i) {
      if (source.end[i] <= clipFrom) {
        continue;
      }
      if (source.start[i] >= clipTo) {
        break;
      }
      add(Math.max(source.start[i], clipFrom), Math.min(source.end[i], clipTo));
    }
  }

  void copyFrom(final RowRuns other) {
    if (other.count == 0) {
      count = 0;
      return;
    }
    ensureCapacity(other.count);
    System.arraycopy(other.start, 0, start, 0, other.count);
    System.arraycopy(other.end, 0, end, 0, other.count);
    count = other.count;
  }

  /** Total number of rows covered by the normalized runs. */
  int totalLength() {
    int total = 0;
    for (int i = 0; i < count; ++i) {
      total += end[i] - start[i];
    }
    return total;
  }

  /** Rows of {@code [clipFrom, clipTo)} covered by the normalized runs. */
  int overlapLength(final int clipFrom, final int clipTo) {
    int length = 0;
    for (int i = 0; i < count; ++i) {
      if (end[i] <= clipFrom) {
        continue;
      }
      if (start[i] >= clipTo) {
        break;
      }
      length += Math.min(end[i], clipTo) - Math.max(start[i], clipFrom);
    }
    return length;
  }

  /** Returns whether {@code row} falls in a normalized run (binary search, no bitmap). */
  boolean contains(final int row) {
    int low = 0;
    int high = count;
    while (low < high) {
      final int mid = (low + high) >>> 1;
      if (end[mid] <= row) {
        low = mid + 1;
      } else {
        high = mid;
      }
    }
    return low < count && start[low] <= row;
  }

  /** Sorts the runs by start and merges the ones that overlap or touch. */
  void normalize() {
    if (count <= 1) {
      return;
    }
    sortByStart(0, count - 1, 0);
    int write = 0;
    for (int i = 0; i < count; ++i) {
      if (write > 0 && start[i] <= end[write - 1]) {
        end[write - 1] = Math.max(end[write - 1], end[i]);
      } else {
        start[write] = start[i];
        end[write] = end[i];
        ++write;
      }
    }
    count = write;
  }

  /** Replaces the runs with their intersection with {@code other}. Both sides are normalized. */
  void intersect(final RowRuns other) {
    if (count == 0 || other.count == 0) {
      count = 0;
      return;
    }
    ensureScratch(count + other.count);
    int i = 0;
    int j = 0;
    int write = 0;
    while (i < count && j < other.count) {
      final int runStart = Math.max(start[i], other.start[j]);
      final int runEnd = Math.min(end[i], other.end[j]);
      if (runStart < runEnd) {
        scratchStart[write] = runStart;
        scratchEnd[write] = runEnd;
        ++write;
      }
      if (end[i] < other.end[j]) {
        ++i;
      } else {
        ++j;
      }
    }
    swapScratch(write);
  }

  /** Replaces the runs with their union with {@code other}. Both sides are normalized. */
  void union(final RowRuns other) {
    if (other.count == 0) {
      return;
    }
    if (count == 0) {
      copyFrom(other);
      return;
    }
    ensureScratch(count + other.count);
    int i = 0;
    int j = 0;
    int write = 0;
    while (i < count || j < other.count) {
      final boolean takeThis = j >= other.count || (i < count && start[i] <= other.start[j]);
      final int runStart = takeThis ? start[i] : other.start[j];
      final int runEnd = takeThis ? end[i] : other.end[j];
      if (takeThis) {
        ++i;
      } else {
        ++j;
      }
      if (write > 0 && runStart <= scratchEnd[write - 1]) {
        scratchEnd[write - 1] = Math.max(scratchEnd[write - 1], runEnd);
      } else {
        scratchStart[write] = runStart;
        scratchEnd[write] = runEnd;
        ++write;
      }
    }
    swapScratch(write);
  }

  private void ensureCapacity(final int needed) {
    if (start.length >= needed) {
      return;
    }
    final int grown = Math.max(needed, Math.max(4, start.length << 1));
    start = Arrays.copyOf(start, grown);
    end = Arrays.copyOf(end, grown);
  }

  private void ensureScratch(final int needed) {
    if (scratchStart.length >= needed) {
      return;
    }
    final int grown = Math.max(needed, Math.max(4, scratchStart.length << 1));
    scratchStart = new int[grown];
    scratchEnd = new int[grown];
  }

  /** Swaps the primary and scratch arrays instead of copying, then adopts the written count. */
  private void swapScratch(final int write) {
    final int[] previousStart = start;
    final int[] previousEnd = end;
    start = scratchStart;
    end = scratchEnd;
    scratchStart = previousStart;
    scratchEnd = previousEnd;
    count = write;
  }

  private void sortByStart(final int left, final int right, final int depth) {
    if (right - left <= 16 || depth >= 64) {
      for (int i = left + 1; i <= right; ++i) {
        final int runStart = start[i];
        final int runEnd = end[i];
        int j = i;
        while (j > left && start[j - 1] > runStart) {
          start[j] = start[j - 1];
          end[j] = end[j - 1];
          --j;
        }
        start[j] = runStart;
        end[j] = runEnd;
      }
      return;
    }
    final int pivot = start[(left + right) >>> 1];
    int i = left;
    int j = right;
    while (i <= j) {
      while (start[i] < pivot) {
        ++i;
      }
      while (start[j] > pivot) {
        --j;
      }
      if (i <= j) {
        final int tmpStart = start[i];
        start[i] = start[j];
        start[j] = tmpStart;
        final int tmpEnd = end[i];
        end[i] = end[j];
        end[j] = tmpEnd;
        ++i;
        --j;
      }
    }
    if (left < j) {
      sortByStart(left, j, depth + 1);
    }
    if (i < right) {
      sortByStart(i, right, depth + 1);
    }
  }
}
