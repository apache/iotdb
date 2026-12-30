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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.commons.pipe.sink.limiter;

import org.junit.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class PipeProcessorOutputRateLimiterTest {

  @Test
  public void testLargeRequestYieldsWithoutBlockingAndSharesRateAcrossRegions() {
    final String pipeName = "processorOutputRateLimiterTest";
    final long creationTime = System.nanoTime();
    final Object firstRegion = new Object();
    final Object secondRegion = new Object();

    try {
      final long startTimeInNanos = System.nanoTime();
      assertFalse(
          PipeProcessorOutputRateLimiter.tryAcquire(
              pipeName, creationTime, 10, 100, firstRegion, () -> true));
      assertTrue(System.nanoTime() - startTimeInNanos < 100_000_000L);
      assertFalse(
          PipeProcessorOutputRateLimiter.tryAcquire(
              pipeName, creationTime, 10, 5, secondRegion, () -> true));

      PipeProcessorOutputRateLimiter.cancelPendingRequest(pipeName, creationTime, firstRegion);
      assertTrue(
          PipeProcessorOutputRateLimiter.tryAcquire(
              pipeName, creationTime, 10, 5, secondRegion, () -> true));
    } finally {
      PipeProcessorOutputRateLimiter.cancelPendingRequest(pipeName, creationTime, firstRegion);
      PipeProcessorOutputRateLimiter.cancelPendingRequest(pipeName, creationTime, secondRegion);
      PipeProcessorOutputRateLimiter.clear(pipeName, creationTime);
    }
  }

  @Test
  public void testPendingRequestWaitTimeTracksQuotaDeficit() {
    final String pipeName = "processorOutputRateLimiterWaitTimeTest";
    final long creationTime = System.nanoTime();
    final Object firstRegion = new Object();
    final Object secondRegion = new Object();
    final long throughputBytesPerSecond = 1L << 20;

    try {
      assertTrue(
          PipeProcessorOutputRateLimiter.tryAcquire(
              pipeName,
              creationTime,
              throughputBytesPerSecond,
              throughputBytesPerSecond,
              firstRegion,
              () -> true));
      assertFalse(
          PipeProcessorOutputRateLimiter.tryAcquire(
              pipeName,
              creationTime,
              throughputBytesPerSecond,
              throughputBytesPerSecond / 2,
              secondRegion,
              () -> true));

      final long waitTimeInNanos =
          PipeProcessorOutputRateLimiter.getPendingRequestWaitTimeInNanos(
              pipeName, creationTime, secondRegion);
      assertTrue(waitTimeInNanos > 0);
      assertTrue(waitTimeInNanos < TimeUnit.MILLISECONDS.toNanos(500));
    } finally {
      PipeProcessorOutputRateLimiter.cancelPendingRequest(pipeName, creationTime, firstRegion);
      PipeProcessorOutputRateLimiter.cancelPendingRequest(pipeName, creationTime, secondRegion);
      PipeProcessorOutputRateLimiter.clear(pipeName, creationTime);
    }
  }
}
