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

package org.apache.iotdb.db.queryengine.plan.scheduler.load;

import org.junit.Assert;
import org.junit.Test;

public class TwoPhaseConsensusLoadStrategyProgressLogTest {

  @Test
  public void firstDispatchProgressIsLogged() {
    Assert.assertTrue(
        TwoPhaseConsensusLoadStrategy.shouldLogDispatchProgress(1_000L, 1L, -1, 0L, 1L));
  }

  @Test
  public void progressInsideTheSameBucketAndIntervalIsNotLogged() {
    final int bucket = TwoPhaseConsensusLoadStrategy.progressBucket(1_000L, 50L);
    Assert.assertFalse(
        TwoPhaseConsensusLoadStrategy.shouldLogDispatchProgress(
            1_000L, 50L, bucket, 1_000L, 1_000L + 1L));
  }

  @Test
  public void progressIsLoggedWhenTheNextTenthIsReached() {
    Assert.assertEquals(0, TwoPhaseConsensusLoadStrategy.progressBucket(1_000L, 99L));
    Assert.assertEquals(1, TwoPhaseConsensusLoadStrategy.progressBucket(1_000L, 100L));
    Assert.assertTrue(
        TwoPhaseConsensusLoadStrategy.shouldLogDispatchProgress(
            1_000L, 100L, 0, 1_000L, 1_000L + 1L));
  }

  @Test
  public void progressIsLoggedAgainAfterTheInterval() {
    final long lastLogNanos = 1_000L;
    Assert.assertTrue(
        TwoPhaseConsensusLoadStrategy.shouldLogDispatchProgress(
            1_000L,
            50L,
            TwoPhaseConsensusLoadStrategy.progressBucket(1_000L, 50L),
            lastLogNanos,
            lastLogNanos
                + TwoPhaseConsensusLoadStrategy.LOAD_DISPATCH_PROGRESS_LOG_INTERVAL_NANOS));
  }

  @Test
  public void progressBucketCapsAtTheFileSize() {
    Assert.assertEquals(
        TwoPhaseConsensusLoadStrategy.LOAD_DISPATCH_PROGRESS_BUCKETS,
        TwoPhaseConsensusLoadStrategy.progressBucket(1_000L, 1_500L));
    Assert.assertEquals(0, TwoPhaseConsensusLoadStrategy.progressBucket(0L, 10L));
  }
}
