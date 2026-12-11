/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.storageengine.load.util;

import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.TimeUnit;

public class LoadProgressLogTest {

  @Test
  public void testProgressBucket() {
    Assert.assertEquals(0, LoadProgressLog.progressBucket(100L, 0L));
    Assert.assertEquals(0, LoadProgressLog.progressBucket(100L, 9L));
    Assert.assertEquals(1, LoadProgressLog.progressBucket(100L, 10L));
    Assert.assertEquals(5, LoadProgressLog.progressBucket(100L, 50L));
    Assert.assertEquals(9, LoadProgressLog.progressBucket(100L, 99L));
    Assert.assertEquals(10, LoadProgressLog.progressBucket(100L, 100L));
    Assert.assertEquals(10, LoadProgressLog.progressBucket(100L, 150L));

    Assert.assertEquals(0, LoadProgressLog.progressBucket(0L, 0L));
    Assert.assertEquals(0, LoadProgressLog.progressBucket(-1L, 5L));
    Assert.assertEquals(0, LoadProgressLog.progressBucket(100L, -1L));

    Assert.assertEquals(10, LoadProgressLog.progressBucket(100L, 50L, 20));
    Assert.assertEquals(0, LoadProgressLog.progressBucket(100L, 50L, 0));
  }

  @Test
  public void testShouldLogProgress() {
    final long intervalNanos = LoadProgressLog.DEFAULT_LOG_INTERVAL_NANOS;
    final long oneSecond = TimeUnit.SECONDS.toNanos(1L);

    Assert.assertTrue(LoadProgressLog.shouldLogProgress(100L, 0L, -1, 0L, 0L));
    Assert.assertTrue(LoadProgressLog.shouldLogProgress(100L, 50L, 4, 0L, oneSecond));
    Assert.assertFalse(LoadProgressLog.shouldLogProgress(100L, 5L, 0, oneSecond, oneSecond + 1L));
    Assert.assertTrue(LoadProgressLog.shouldLogProgress(100L, 5L, 0, 0L, intervalNanos));
    Assert.assertTrue(LoadProgressLog.shouldLogProgress(100L, 5L, 0, 0L, intervalNanos + 1L));
  }

  @Test
  public void testShouldLogHeartbeat() {
    final long intervalNanos = LoadProgressLog.DEFAULT_LOG_INTERVAL_NANOS;

    Assert.assertFalse(LoadProgressLog.shouldLogHeartbeat(0L, 0L));
    Assert.assertFalse(LoadProgressLog.shouldLogHeartbeat(0L, intervalNanos - 1L));
    Assert.assertTrue(LoadProgressLog.shouldLogHeartbeat(0L, intervalNanos));
    Assert.assertTrue(LoadProgressLog.shouldLogHeartbeat(0L, intervalNanos + 1L));
    Assert.assertTrue(LoadProgressLog.shouldLogHeartbeat(0L, 1L, 1L));
  }

  @Test
  public void testFormatPercent() {
    Assert.assertEquals("33.33", LoadProgressLog.formatPercent(3L, 1L));
    Assert.assertEquals("50.00", LoadProgressLog.formatPercent(2L, 1L));
    Assert.assertEquals("100.00", LoadProgressLog.formatPercent(100L, 100L));
    Assert.assertEquals("100.00", LoadProgressLog.formatPercent(0L, 0L));
  }

  @Test
  public void testFormatMegaBytesPerSecond() {
    final long oneMebiByte = 1024L * 1024L;
    final long oneSecond = TimeUnit.SECONDS.toNanos(1L);

    Assert.assertEquals("1.00", LoadProgressLog.formatMegaBytesPerSecond(oneMebiByte, oneSecond));
    Assert.assertEquals(
        "1.50", LoadProgressLog.formatMegaBytesPerSecond(3L * oneMebiByte, 2L * oneSecond));
    Assert.assertEquals("0.00", LoadProgressLog.formatMegaBytesPerSecond(0L, oneSecond));
    Assert.assertEquals("0.00", LoadProgressLog.formatMegaBytesPerSecond(oneMebiByte, 0L));
  }

  @Test
  public void testEstimateRemainingSeconds() {
    final long oneSecond = TimeUnit.SECONDS.toNanos(1L);

    Assert.assertEquals(1L, LoadProgressLog.estimateRemainingSeconds(100L, 50L, oneSecond));
    Assert.assertEquals(3L, LoadProgressLog.estimateRemainingSeconds(100L, 25L, oneSecond));
    Assert.assertEquals(99L, LoadProgressLog.estimateRemainingSeconds(100L, 1L, oneSecond));
    Assert.assertEquals(0L, LoadProgressLog.estimateRemainingSeconds(100L, 100L, oneSecond));
    Assert.assertEquals(0L, LoadProgressLog.estimateRemainingSeconds(100L, 0L, oneSecond));
    Assert.assertEquals(0L, LoadProgressLog.estimateRemainingSeconds(100L, 50L, 0L));
  }
}
