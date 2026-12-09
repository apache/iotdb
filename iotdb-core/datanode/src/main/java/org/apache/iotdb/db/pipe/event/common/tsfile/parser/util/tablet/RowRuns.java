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

/**
 * Sorted, disjoint half-open row ranges {@code [start, end)} of one page.
 *
 * <p>The times of a page are sorted, so a deletion, a null run or a value-count cutoff is a
 * contiguous span of rows. Filling and counting walk these spans instead of testing every row.
 */
final class RowRuns {

  private int[] start = new int[4];
  private int[] end = new int[4];
  private int count;

  private int[] scratchStart = new int[4];
  private int[] scratchEnd = new int[4];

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
    if (count == start.length) {
      final int grown = count << 1;
      start = Arrays.copyOf(start, grown);
      end = Arrays.copyOf(end, grown);
    }
    start[count] = from;
    end[count] = to;
    ++count;
  }

  /** Adds the part of each deletion run that lies inside {@code [clipFrom, clipTo)}. */
  void addClipped(final DeletionMarks marks, final int clipFrom, final int clipTo) {
    for (int i = 0, ranges = marks.rangeCount(); i < ranges; ++i) {
      add(Math.max(marks.rangeStart(i), clipFrom), Math.min(marks.rangeEnd(i), clipTo));
    }
  }

  void copyFrom(final RowRuns other) {
    clear();
    for (int i = 0; i < other.count; ++i) {
      add(other.start[i], other.end[i]);
    }
  }

  /** Sorts the runs and merges the ones that overlap or touch. */
  void normalize() {
    if (count <= 1) {
      return;
    }
    for (int i = 1; i < count; ++i) {
      final int runStart = start[i];
      final int runEnd = end[i];
      int j = i;
      while (j > 0 && start[j - 1] > runStart) {
        start[j] = start[j - 1];
        end[j] = end[j - 1];
        --j;
      }
      start[j] = runStart;
      end[j] = runEnd;
    }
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

  /** Replaces these runs with their intersection with {@code other}. Both sides are normalized. */
  void intersect(final RowRuns other) {
    // One run of a side can be cut into several runs by the other side, so the intersection can
    // hold more runs than either side alone.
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
    adoptScratch(write);
  }

  /** Replaces these runs with their union with {@code other}. Both sides are normalized. */
  void union(final RowRuns other) {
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
    adoptScratch(write);
  }

  private void ensureScratch(final int needed) {
    if (scratchStart.length >= needed) {
      return;
    }
    final int grown = Math.max(needed, scratchStart.length << 1);
    scratchStart = new int[grown];
    scratchEnd = new int[grown];
  }

  private void adoptScratch(final int write) {
    if (start.length < write) {
      start = new int[write];
      end = new int[write];
    }
    System.arraycopy(scratchStart, 0, start, 0, write);
    System.arraycopy(scratchEnd, 0, end, 0, write);
    count = write;
  }
}
