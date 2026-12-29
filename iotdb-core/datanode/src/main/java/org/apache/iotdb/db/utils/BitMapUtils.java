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

package org.apache.iotdb.db.utils;

import org.apache.tsfile.utils.BitMap;

import java.util.Objects;

public final class BitMapUtils {

  private BitMapUtils() {}

  /**
   * Counts the marked bits in {@code [start, start + length)} without touching each row. The range
   * is clamped to the bitmap size. Counting by byte popcount is noticeably cheaper than a per-row
   * {@code isMarked} loop in the tablet write accounting paths, where the same bitmap is scanned
   * once per column and per metric.
   */
  public static int countMarked(final BitMap bitMap, final int start, final int length) {
    if (bitMap == null || length <= 0 || start < 0) {
      return 0;
    }
    int clampedLength = Math.min(length, bitMap.getSize() - start);
    if (clampedLength <= 0) {
      return 0;
    }
    return countMarked(bitMap.getByteArray(), start, clampedLength);
  }

  /** Counts the marked bits in {@code [start, start + length)} of a little-endian bitmap array. */
  public static int countMarked(final byte[] bits, final int start, final int length) {
    if (bits == null || length <= 0 || start < 0) {
      return 0;
    }
    int end = start + length;
    int firstByte = start >>> 3;
    int lastByte = (end - 1) >>> 3;
    int lastByteIndex = bits.length - 1;
    if (firstByte > lastByteIndex) {
      return 0;
    }
    if (lastByte > lastByteIndex) {
      lastByte = lastByteIndex;
      end = Math.min(end, (lastByte + 1) << 3);
    }
    int count = 0;
    for (int byteIndex = firstByte; byteIndex <= lastByte; byteIndex++) {
      int value = bits[byteIndex] & 0xFF;
      if (byteIndex == firstByte) {
        value &= 0xFF << (start & 7);
      }
      if (byteIndex == lastByte && (end & 7) != 0) {
        value &= (1 << (end & 7)) - 1;
      }
      count += Integer.bitCount(value);
    }
    return count;
  }

  public static BitMap[] compactBitMaps(final BitMap[] bitMaps, final int rowCount) {
    if (Objects.isNull(bitMaps)) {
      return null;
    }

    boolean hasMarkedBitMap = false;
    for (int i = 0; i < bitMaps.length; ++i) {
      if (Objects.nonNull(bitMaps[i])
          && bitMaps[i].isAllUnmarked(Math.min(rowCount, bitMaps[i].getSize()))) {
        bitMaps[i] = null;
      }
      if (Objects.nonNull(bitMaps[i])) {
        hasMarkedBitMap = true;
      }
    }
    return hasMarkedBitMap ? bitMaps : null;
  }
}
