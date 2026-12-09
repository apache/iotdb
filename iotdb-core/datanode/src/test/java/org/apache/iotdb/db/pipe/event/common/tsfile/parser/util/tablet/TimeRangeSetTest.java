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

import org.apache.tsfile.read.common.TimeRange;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;

public class TimeRangeSetTest {

  @Test
  public void testEmptySet() {
    final TimeRangeSet set = TimeRangeSet.of(null, null);
    Assert.assertTrue(set.isEmpty());
    Assert.assertFalse(set.covers(0, 10));

    final RowRuns runs = new RowRuns();
    set.collectDeletedRuns(new long[] {0, 1, 2}, 0, 3, runs);
    Assert.assertTrue(runs.isEmpty());
  }

  @Test
  public void testAdjacentAndOverlappingRangesAreMerged() {
    final TimeRangeSet set =
        TimeRangeSet.of(
            Arrays.asList(new TimeRange(4, 5), new TimeRange(1, 3), new TimeRange(2, 4)), null);

    Assert.assertTrue(set.covers(1, 5));
    Assert.assertFalse(set.covers(1, 6));

    final long[] times = {0, 1, 2, 3, 4, 5, 6};
    final RowRuns runs = new RowRuns();
    set.collectDeletedRuns(times, 0, times.length, runs);
    Assert.assertEquals(1, runs.size());
    Assert.assertEquals(1, runs.start(0));
    Assert.assertEquals(6, runs.end(0));
  }

  @Test
  public void testLongBoundaries() {
    final TimeRangeSet set =
        TimeRangeSet.of(
            Collections.singletonList(new TimeRange(Long.MIN_VALUE, Long.MAX_VALUE)), null);
    Assert.assertTrue(set.isEmpty() == false);
    Assert.assertTrue(set.covers(Long.MIN_VALUE, Long.MAX_VALUE));

    final long[] times = {Long.MIN_VALUE, -1, 0, Long.MAX_VALUE};
    final RowRuns runs = new RowRuns();
    set.collectDeletedRuns(times, 0, times.length, runs);
    Assert.assertEquals(1, runs.size());
    Assert.assertEquals(0, runs.start(0));
    Assert.assertEquals(4, runs.end(0));
  }

  @Test
  public void testCollectDeletedRunsIsClippedToTheRequestedRows() {
    final TimeRangeSet set =
        TimeRangeSet.of(Arrays.asList(new TimeRange(2, 3), new TimeRange(5, 5)), null);
    final long[] times = {0, 1, 2, 3, 4, 5, 6, 7};

    final RowRuns runs = new RowRuns();
    set.collectDeletedRuns(times, 0, times.length, runs);
    Assert.assertEquals(2, runs.size());
    Assert.assertEquals(2, runs.start(0));
    Assert.assertEquals(4, runs.end(0));
    Assert.assertEquals(5, runs.start(1));
    Assert.assertEquals(6, runs.end(1));

    // Range [2, 3] still overlaps the requested rows through the row of time 3.
    set.collectDeletedRuns(times, 3, 6, runs);
    Assert.assertEquals(2, runs.size());
    Assert.assertEquals(3, runs.start(0));
    Assert.assertEquals(4, runs.end(0));
    Assert.assertEquals(5, runs.start(1));
    Assert.assertEquals(6, runs.end(1));
  }
}
