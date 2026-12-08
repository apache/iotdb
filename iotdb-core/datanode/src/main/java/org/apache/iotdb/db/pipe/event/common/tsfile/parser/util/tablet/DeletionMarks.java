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
import org.apache.tsfile.utils.BitMap;

import java.util.Arrays;
import java.util.List;

/**
 * The rows of one page that a column's modifications or delete intervals remove.
 *
 * <p>The times of a page are sorted, so each deletion range becomes one contiguous run of rows. The
 * run is marked with {@link BitMap#markRange(int, int)} once, and later passes test a row with one
 * bit instead of walking the modifications again. The same runs are applied to a tablet with {@code
 * markRange} as well, so a deleted span is not visited row by row.
 */
final class DeletionMarks {

  private BitMap bits;
  private int rowCount;
  private boolean bitsReady;

  private int[] rangeFrom = new int[4];
  private int[] rangeTo = new int[4];
  private int rangeCount;

  /** Drops the runs of the previous page. The bitmap is kept and cleared on the next mark. */
  void begin(final int rowCount) {
    this.rowCount = rowCount;
    rangeCount = 0;
    bitsReady = false;
  }

  boolean hasAny() {
    return rangeCount > 0;
  }

  boolean isMarked(final int row) {
    return rangeCount > 0 && bits.isMarked(row);
  }

  int rangeCount() {
    return rangeCount;
  }

  int rangeStart(final int index) {
    return rangeFrom[index];
  }

  int rangeEnd(final int index) {
    return rangeTo[index];
  }

  /** Sorts the runs and merges the ones that overlap or touch. */
  void normalize() {
    if (rangeCount <= 1) {
      return;
    }
    for (int i = 1; i < rangeCount; ++i) {
      final int runStart = rangeFrom[i];
      final int runEnd = rangeTo[i];
      int j = i;
      while (j > 0 && rangeFrom[j - 1] > runStart) {
        rangeFrom[j] = rangeFrom[j - 1];
        rangeTo[j] = rangeTo[j - 1];
        --j;
      }
      rangeFrom[j] = runStart;
      rangeTo[j] = runEnd;
    }
    int write = 0;
    for (int i = 0; i < rangeCount; ++i) {
      if (write > 0 && rangeFrom[i] <= rangeTo[write - 1]) {
        rangeTo[write - 1] = Math.max(rangeTo[write - 1], rangeTo[i]);
      } else {
        rangeFrom[write] = rangeFrom[i];
        rangeTo[write] = rangeTo[i];
        ++write;
      }
    }
    rangeCount = write;
  }

  /** How many rows of {@code [clipFrom, clipTo)} these runs cover. The runs are normalized. */
  int overlapLength(final int clipFrom, final int clipTo) {
    int length = 0;
    for (int i = 0; i < rangeCount; ++i) {
      if (rangeTo[i] <= clipFrom) {
        continue;
      }
      if (rangeFrom[i] >= clipTo) {
        break;
      }
      length += Math.min(rangeTo[i], clipTo) - Math.max(rangeFrom[i], clipFrom);
    }
    return length;
  }

  void markMods(final long[] times, final ModsOperationUtil.ModsInfo modsInfo) {
    if (modsInfo == null) {
      return;
    }
    final List<ModEntry> mods = modsInfo.getMods();
    if (mods == null || mods.isEmpty()) {
      return;
    }
    for (final ModEntry mod : mods) {
      final TimeRange range = mod.getTimeRange();
      markTimeRange(times, range.getMin(), range.getMax());
    }
  }

  /**
   * Marks the rows whose time is inside {@code [min, max]}. Both ends are inclusive, matching a
   * modification range and a delete interval.
   */
  void markTimeRange(final long[] times, final long min, final long max) {
    if (rowCount <= 0 || min > max || times[0] > max || times[rowCount - 1] < min) {
      return;
    }
    final int from = firstRowAtOrAfter(times, rowCount, min);
    final int to = firstRowAfter(times, rowCount, max);
    if (from >= to) {
      return;
    }
    ensureBits();
    bits.markRange(from, to - from);
    appendRange(from, to);
  }

  private void ensureBits() {
    if (bits == null || bits.getSize() < rowCount) {
      bits = new BitMap(rowCount);
    } else if (!bitsReady) {
      bits.reset();
    }
    bitsReady = true;
  }

  /**
   * Merges a run that overlaps or touches the previous one. A run that only overlaps an earlier one
   * is stored on its own; applying both is still correct.
   */
  private void appendRange(final int from, final int to) {
    if (rangeCount > 0 && from <= rangeTo[rangeCount - 1] && to >= rangeFrom[rangeCount - 1]) {
      rangeFrom[rangeCount - 1] = Math.min(rangeFrom[rangeCount - 1], from);
      rangeTo[rangeCount - 1] = Math.max(rangeTo[rangeCount - 1], to);
      return;
    }
    if (rangeCount == rangeFrom.length) {
      rangeFrom = Arrays.copyOf(rangeFrom, rangeCount << 1);
      rangeTo = Arrays.copyOf(rangeTo, rangeCount << 1);
    }
    rangeFrom[rangeCount] = from;
    rangeTo[rangeCount] = to;
    ++rangeCount;
  }

  private static int firstRowAtOrAfter(final long[] times, final int rowCount, final long time) {
    int low = 0;
    int high = rowCount;
    while (low < high) {
      final int middle = (low + high) >>> 1;
      if (times[middle] < time) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    return low;
  }

  private static int firstRowAfter(final long[] times, final int rowCount, final long time) {
    int low = 0;
    int high = rowCount;
    while (low < high) {
      final int middle = (low + high) >>> 1;
      if (times[middle] <= time) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    return low;
  }
}
