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

import org.junit.Assert;
import org.junit.Test;

public class RowRunsTest {

  @Test
  public void testNormalizeMergesOverlapAndKeepsAGap() {
    final RowRuns runs = new RowRuns();
    runs.add(10, 20);
    runs.add(4, 8);
    runs.add(18, 25);
    runs.normalize();

    Assert.assertEquals(2, runs.size());
    Assert.assertEquals(4, runs.start(0));
    Assert.assertEquals(8, runs.end(0));
    Assert.assertEquals(10, runs.start(1));
    Assert.assertEquals(25, runs.end(1));
  }

  @Test
  public void testIntersectAndUnion() {
    final RowRuns left = runs(0, 10, 20, 30);
    final RowRuns right = runs(5, 12, 25, 40);

    final RowRuns intersection = new RowRuns();
    intersection.copyFrom(left);
    intersection.intersect(right);
    Assert.assertEquals(2, intersection.size());
    Assert.assertEquals(5, intersection.start(0));
    Assert.assertEquals(10, intersection.end(0));
    Assert.assertEquals(25, intersection.start(1));
    Assert.assertEquals(30, intersection.end(1));

    final RowRuns union = new RowRuns();
    union.copyFrom(left);
    union.union(right);
    Assert.assertEquals(2, union.size());
    Assert.assertEquals(0, union.start(0));
    Assert.assertEquals(12, union.end(0));
    Assert.assertEquals(20, union.start(1));
    Assert.assertEquals(40, union.end(1));
  }

  @Test
  public void testIntersectCanGrowBeyondTheSmallerSide() {
    final RowRuns left = runs(0, 100);
    final RowRuns right = runs(0, 10, 20, 30, 40, 50, 60, 70, 80, 90);

    final RowRuns intersection = new RowRuns();
    intersection.copyFrom(left);
    intersection.intersect(right);
    Assert.assertEquals(5, intersection.size());
    for (int i = 0; i < 5; ++i) {
      Assert.assertEquals(i * 20, intersection.start(i));
      Assert.assertEquals(i * 20 + 10, intersection.end(i));
    }
  }

  @Test
  public void testAbsentBitmapRuns() {
    final AlignedValuePage page = new AlignedValuePage();
    // Bit 7 of a byte is row 0. 0x7F leaves row 0 absent and rows 1-7 present.
    page.nullBitmap = new byte[] {(byte) 0x7F, (byte) 0x00};
    page.hasNulls = true;
    page.valueCount = 16;
    page.empty = false;

    final RowRuns runs = new RowRuns();
    page.collectAbsentRuns(0, 16, runs);
    Assert.assertEquals(2, runs.size());
    Assert.assertEquals(0, runs.start(0));
    Assert.assertEquals(1, runs.end(0));
    Assert.assertEquals(8, runs.start(1));
    Assert.assertEquals(16, runs.end(1));
    Assert.assertEquals(7, page.countPresent(0, 16));
  }

  private static RowRuns runs(final int... bounds) {
    final RowRuns runs = new RowRuns();
    for (int i = 0; i < bounds.length; i += 2) {
      runs.add(bounds[i], bounds[i + 1]);
    }
    runs.normalize();
    return runs;
  }
}
