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
import org.junit.Assert;
import org.junit.Test;

/** Tests the byte-granularity bitmap counting used by the tablet write accounting paths. */
public class BitMapUtilsTest {

  @Test
  public void testCountMarkedMatchesPerRowCountForEveryRangeAndPattern() {
    int[] sizes = {1, 7, 8, 9, 63, 64, 65, 127, 128, 129, 8192};
    for (int size : sizes) {
      for (int pattern = 0; pattern < 4; pattern++) {
        BitMap bitMap = new BitMap(size);
        for (int i = 0; i < size; i++) {
          boolean marked;
          switch (pattern) {
            case 0:
              marked = false;
              break;
            case 1:
              marked = true;
              break;
            case 2:
              marked = (i % 3) == 0;
              break;
            default:
              marked = (i % 7) == 1 || (i % 11) == 3;
              break;
          }
          if (marked) {
            bitMap.mark(i);
          }
        }
        int[] starts = {0, 1, 5, 7, 8, size / 3, size - 1};
        for (int start : starts) {
          if (start < 0 || start > size) {
            continue;
          }
          for (int length : new int[] {0, 1, 2, 7, 8, 33, size - start}) {
            if (length < 0) {
              continue;
            }
            int expected = 0;
            for (int i = start; i < Math.min(start + length, size); i++) {
              if (bitMap.isMarked(i)) {
                expected++;
              }
            }
            Assert.assertEquals(
                "size=" + size + " pattern=" + pattern + " start=" + start + " length=" + length,
                expected,
                BitMapUtils.countMarked(bitMap, start, length));
          }
        }
      }
    }
  }

  @Test
  public void testCountMarkedClampsToBitmapSizeAndHandlesNull() {
    BitMap bitMap = new BitMap(10);
    bitMap.mark(0);
    bitMap.mark(9);
    Assert.assertEquals(2, BitMapUtils.countMarked(bitMap, 0, 100));
    Assert.assertEquals(0, BitMapUtils.countMarked(bitMap, 10, 5));
    Assert.assertEquals(0, BitMapUtils.countMarked(bitMap, -1, 5));
    Assert.assertEquals(0, BitMapUtils.countMarked(bitMap, 0, 0));
    Assert.assertEquals(0, BitMapUtils.countMarked((BitMap) null, 0, 5));
    Assert.assertEquals(0, BitMapUtils.countMarked((byte[]) null, 0, 5));
  }
}
