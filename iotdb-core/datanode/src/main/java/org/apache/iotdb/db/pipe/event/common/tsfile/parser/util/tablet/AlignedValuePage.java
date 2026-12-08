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

import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.nio.ByteBuffer;
import java.util.Arrays;

/**
 * The decoded state of the value page of one column: the page buffer, its decoder, the null bitmap
 * that the page writer stores in front of the values, and the position of the next value to read.
 */
final class AlignedValuePage {

  // The fields are read and advanced by the column kinds of the same package, which decode the
  // values of the page straight into the arrays of a tablet

  /**
   * The null bitmap of a value page is written from the most significant bit, 1 meaning present.
   */
  private static final int PRESENT_BIT_MASK = 0x80;

  /** The null bitmap of the page, 1 meaning that the value is present. */
  byte[] nullBitmap = new byte[0];

  ByteBuffer buffer;
  Decoder decoder;

  /** The number of values the page holds, which may be shorter than the time page. */
  int valueCount;

  int valueBytes;
  boolean empty;
  boolean hasNulls;
  int position;

  void setEmpty() {
    empty = true;
    hasNulls = false;
    buffer = null;
    decoder = null;
    valueCount = 0;
    valueBytes = 0;
    position = 0;
  }

  /**
   * Sets the state of a value page of a non-aligned chunk, whose body is the raw encoded values
   * only: it has neither the value count nor the null bitmap of an aligned value page, because a
   * non-aligned series stores no null at all.
   */
  void initSeries(final ByteBuffer pageData, final Decoder decoder, final int valueCount) {
    if (pageData == null || valueCount <= 0) {
      setEmpty();
      return;
    }
    // The page has no bitmap of its own, but the skip loops of the column kinds look a value up
    // through the bitmap: a bitmap with every bit present keeps them correct without a branch.
    final int bitmapBytes = (valueCount + 7) >>> 3;
    if (nullBitmap.length < bitmapBytes) {
      nullBitmap = new byte[bitmapBytes];
    }
    Arrays.fill(nullBitmap, 0, bitmapBytes, (byte) 0xFF);
    if ((valueCount & 7) != 0) {
      nullBitmap[bitmapBytes - 1] = (byte) ((0xFF << (8 - (valueCount & 7))) & 0xFF);
    }
    this.buffer = pageData;
    this.decoder = decoder;
    this.valueCount = valueCount;
    this.valueBytes = pageData.remaining();
    this.position = 0;
    this.empty = false;
    this.hasNulls = false;
  }

  /**
   * Splits a decompressed value page into the null bitmap and the encoded values, which is the
   * layout the page writer uses.
   */
  void init(final ByteBuffer pageData, final Decoder decoder) {
    if (!pageData.hasRemaining()) {
      setEmpty();
      return;
    }

    final int size = ReadWriteIOUtils.readInt(pageData);
    if (size <= 0) {
      setEmpty();
      return;
    }

    final int bitmapBytes = (size + 7) >>> 3;
    if (nullBitmap.length < bitmapBytes) {
      nullBitmap = new byte[bitmapBytes];
    }
    pageData.get(nullBitmap, 0, bitmapBytes);

    empty = false;
    valueCount = size;
    buffer = pageData;
    this.decoder = decoder;
    position = 0;
    valueBytes = pageData.remaining();
    hasNulls = containsNull();
  }

  /** The number of values the page still holds from its current position. */
  int valuesLeft() {
    return Math.max(0, valueCount - position);
  }

  /** Whether the page holds a null value, which is rare enough to be detected only once. */
  private boolean containsNull() {
    final int wholeBytes = valueCount >>> 3;
    for (int i = 0; i < wholeBytes; ++i) {
      if (nullBitmap[i] != (byte) 0xFF) {
        return true;
      }
    }
    if ((valueCount & 7) != 0) {
      final int mask = (0xFF << (8 - (valueCount & 7))) & 0xFF;
      return (nullBitmap[wholeBytes] & mask) != mask;
    }
    return false;
  }

  /** Whether the value at the given position of the page is present. */
  static boolean isValuePresent(final byte[] nullBitmap, final int position) {
    return (nullBitmap[position >>> 3] & (PRESENT_BIT_MASK >>> (position & 7))) != 0;
  }

  /** The number of present values in {@code [from, to)}. */
  int countPresent(final int from, final int to) {
    int count = 0;
    int row = from;
    while (row < to && (row & 7) != 0) {
      if (isValuePresent(nullBitmap, row)) {
        ++count;
      }
      ++row;
    }
    while (row + 8 <= to) {
      count += Integer.bitCount(nullBitmap[row >>> 3] & 0xFF);
      row += 8;
    }
    while (row < to) {
      if (isValuePresent(nullBitmap, row)) {
        ++count;
      }
      ++row;
    }
    return count;
  }

  /**
   * Appends the runs of absent values in {@code [from, to)}. A whole byte that is present or absent
   * is skipped at once.
   */
  void collectAbsentRuns(final int from, final int to, final RowRuns runs) {
    int row = from;
    while (row < to) {
      if ((row & 7) == 0 && row + 8 <= to) {
        final int bits = nullBitmap[row >>> 3] & 0xFF;
        if (bits == 0xFF) {
          row += 8;
          continue;
        }
        if (bits == 0) {
          final int runStart = row;
          row += 8;
          while (row + 8 <= to && (nullBitmap[row >>> 3] & 0xFF) == 0) {
            row += 8;
          }
          while (row < to && !isValuePresent(nullBitmap, row)) {
            ++row;
          }
          runs.add(runStart, row);
          continue;
        }
      }
      if (isValuePresent(nullBitmap, row)) {
        ++row;
        continue;
      }
      final int runStart = row++;
      while (row < to && !isValuePresent(nullBitmap, row)) {
        ++row;
      }
      runs.add(runStart, row);
    }
  }
}
