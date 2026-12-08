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

public class DeletionMarksTest {

  @Test
  public void testInclusiveRangesBecomeContiguousRuns() {
    final long[] times = times(10);
    final DeletionMarks marks = new DeletionMarks();
    marks.begin(times.length);
    marks.markTimeRange(times, 2, 4);
    marks.markTimeRange(times, 7, 7);

    Assert.assertEquals(2, marks.rangeCount());
    Assert.assertEquals(2, marks.rangeStart(0));
    Assert.assertEquals(5, marks.rangeEnd(0));
    Assert.assertEquals(7, marks.rangeStart(1));
    Assert.assertEquals(8, marks.rangeEnd(1));
    Assert.assertFalse(marks.isMarked(1));
    Assert.assertTrue(marks.isMarked(2));
    Assert.assertTrue(marks.isMarked(4));
    Assert.assertFalse(marks.isMarked(5));
    Assert.assertTrue(marks.isMarked(7));
    Assert.assertFalse(marks.isMarked(8));
  }

  @Test
  public void testOverlappingRangesMergeAndANewPageClearsThem() {
    final long[] times = times(10);
    final DeletionMarks marks = new DeletionMarks();
    marks.begin(times.length);
    marks.markTimeRange(times, 1, 4);
    marks.markTimeRange(times, 4, 6);

    Assert.assertEquals(1, marks.rangeCount());
    Assert.assertEquals(1, marks.rangeStart(0));
    Assert.assertEquals(7, marks.rangeEnd(0));
    Assert.assertTrue(marks.isMarked(6));

    marks.begin(times.length);
    Assert.assertFalse(marks.hasAny());
    Assert.assertFalse(marks.isMarked(6));
    marks.markTimeRange(times, 0, 0);
    Assert.assertTrue(marks.isMarked(0));
    Assert.assertFalse(marks.isMarked(1));
  }

  @Test
  public void testRangeOutsideThePageMarksNothing() {
    final long[] times = times(10);
    final DeletionMarks marks = new DeletionMarks();
    marks.begin(times.length);
    marks.markTimeRange(times, 20, 30);
    marks.markTimeRange(times, -5, -1);

    Assert.assertFalse(marks.hasAny());
  }

  private static long[] times(final int count) {
    final long[] times = new long[count];
    for (int i = 0; i < count; ++i) {
      times[i] = i;
    }
    return times;
  }
}
