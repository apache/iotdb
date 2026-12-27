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

package org.apache.iotdb.db.queryengine.execution.operator.source;

import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Guards the statistics decision that backs tree {@code COUNT_TIME}: the physical time-column count
 * may only be trusted when some measurement is non-null at every timestamp, otherwise an aligned
 * file whose time column retains value-less timestamps would over-count. The check is evaluated
 * identically at file, chunk and page granularity, so this is the file-level branch referenced in
 * the PR review.
 */
public class AbstractSeriesAggregationScanOperatorTest {

  private static Statistics statistics(int count) {
    Statistics statistics = mock(Statistics.class);
    when(statistics.getCount()).thenReturn(count);
    return statistics;
  }

  @Test
  public void rejectsTimeCountWhenNoMeasurementCoversEveryTimestamp() {
    Statistics timeStatistics = statistics(9);
    // 9 physical timestamps but every measurement is null at some of them (e.g. deleted values):
    // no measurement count reaches 9, so the file-level time count must not be used.
    assertFalse(
        AbstractSeriesAggregationScanOperator.canUseTimeStatistics(
            true, timeStatistics, new Statistics[] {statistics(1), statistics(2), statistics(1)}));
    assertFalse(
        AbstractSeriesAggregationScanOperator.canUseTimeStatistics(
            true, timeStatistics, new Statistics[] {null, statistics(4), statistics(5)}));
    assertFalse(
        AbstractSeriesAggregationScanOperator.canUseTimeStatistics(
            true, timeStatistics, new Statistics[0]));
  }

  @Test
  public void acceptsTimeCountWhenOneMeasurementCoversEveryTimestamp() {
    assertTrue(
        AbstractSeriesAggregationScanOperator.canUseTimeStatistics(
            true, statistics(9), new Statistics[] {statistics(9), statistics(1)}));
    // An empty file: time count 0 with a zero-count measurement is exact.
    assertTrue(
        AbstractSeriesAggregationScanOperator.canUseTimeStatistics(
            true, statistics(0), new Statistics[] {statistics(0)}));
  }

  @Test
  public void nonTimeAggregationDoesNotDependOnTimeCount() {
    assertTrue(
        AbstractSeriesAggregationScanOperator.canUseTimeStatistics(
            false, statistics(9), new Statistics[] {statistics(1), statistics(2)}));
  }
}
