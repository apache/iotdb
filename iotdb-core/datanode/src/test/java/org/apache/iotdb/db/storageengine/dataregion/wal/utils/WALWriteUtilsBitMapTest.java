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

package org.apache.iotdb.db.storageengine.dataregion.wal.utils;

import org.apache.tsfile.utils.BitMap;
import org.junit.Assert;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;

public class WALWriteUtilsBitMapTest {

  private static final long SEED = 0x5EEDL;

  @Test
  public void testWriteBitMapRangesMatchesCopyOfRange() {
    Random random = new Random(SEED);
    int[] sizes = {1, 2, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 100, 129, 257, 1024};
    for (int size : sizes) {
      for (int pattern = 0; pattern < 3; pattern++) {
        BitMap bitMap = new BitMap(size);
        switch (pattern) {
          case 0:
            break;
          case 1:
            bitMap.markAll();
            break;
          default:
            for (int i = 0; i < size; i++) {
              if (random.nextBoolean()) {
                bitMap.mark(i);
              }
            }
            break;
        }
        List<List<int[]>> rangeLists = new ArrayList<>();
        rangeLists.add(Collections.singletonList(new int[] {0, size}));
        rangeLists.add(Arrays.asList(new int[] {0, size / 2}, new int[] {size / 2, size}));
        rangeLists.add(Collections.singletonList(new int[] {size / 3, size - 1}));
        rangeLists.add(
            Arrays.asList(new int[] {0, 0}, new int[] {0, size}, new int[] {size, size}));
        for (int i = 0; i < 10; i++) {
          rangeLists.add(randomRanges(size, random));
        }
        for (List<int[]> ranges : rangeLists) {
          int total = 0;
          for (int[] range : ranges) {
            total += range[1] - range[0];
          }
          byte[] expected = copyOfRanges(bitMap, ranges, total);
          ByteBuffer output = ByteBuffer.allocate(expected.length);
          WALWriteUtils.writeBitMapRanges(bitMap, ranges, total, new WALByteBufferForTest(output));
          Assert.assertArrayEquals(
              "size=" + size + ", pattern=" + pattern + ", ranges=" + ranges,
              expected,
              output.array());
        }
      }
    }
  }

  @Test
  public void testWriteBitMapRangesEmpty() {
    BitMap bitMap = new BitMap(10);
    bitMap.markAll();
    List<int[]> ranges = Arrays.asList(new int[] {0, 0}, new int[] {5, 5});
    byte[] expected = copyOfRanges(bitMap, ranges, 0);
    ByteBuffer output = ByteBuffer.allocate(expected.length);
    WALWriteUtils.writeBitMapRanges(bitMap, ranges, 0, new WALByteBufferForTest(output));
    Assert.assertArrayEquals(expected, output.array());
  }

  @Test(expected = IndexOutOfBoundsException.class)
  public void testWriteBitMapRangesRejectsOutOfRange() {
    BitMap bitMap = new BitMap(10);
    WALWriteUtils.writeBitMapRanges(
        bitMap,
        Collections.singletonList(new int[] {5, 11}),
        6,
        new WALByteBufferForTest(ByteBuffer.allocate(16)));
  }

  private static List<int[]> randomRanges(int size, Random random) {
    int[] points = new int[4];
    for (int i = 0; i < points.length; i++) {
      points[i] = random.nextInt(size + 1);
    }
    Arrays.sort(points);
    List<int[]> ranges = new ArrayList<>();
    for (int i = 0; i < points.length; i += 2) {
      if (points[i] <= points[i + 1]) {
        ranges.add(new int[] {points[i], points[i + 1]});
      }
    }
    if (ranges.isEmpty()) {
      ranges.add(new int[] {0, 0});
    }
    return ranges;
  }

  private static byte[] copyOfRanges(BitMap bitMap, List<int[]> ranges, int total) {
    BitMap copy = new BitMap(total);
    int copied = 0;
    for (int[] range : ranges) {
      int length = range[1] - range[0];
      BitMap.copyOfRange(bitMap, range[0], copy, copied, length);
      copied += length;
    }
    return copy.getByteArray();
  }
}
