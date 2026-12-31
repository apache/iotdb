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

package org.apache.iotdb.commons.pipe.sink.limiter;

import org.apache.iotdb.commons.pipe.config.PipeConfig;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.AtomicDouble;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.RateLimiter;

import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

public abstract class GlobalRateLimiter {

  // Fractional-byte permits allow low rate limits to be split into smaller polling chunks.
  private static final int RATE_LIMITER_PERMITS_PER_BYTE = 1000;
  private static final long MAX_BYTES_PER_SEGMENT =
      Integer.MAX_VALUE / RATE_LIMITER_PERMITS_PER_BYTE;

  private final AtomicDouble throughputBytesPerSecond =
      new AtomicDouble(getThroughputBytesPerSecond());

  private final RateLimiter rateLimiter;

  public GlobalRateLimiter() {
    rateLimiter = createRateLimiter(throughputBytesPerSecond.get());
  }

  protected GlobalRateLimiter(final double initialThroughputBytesPerSecond) {
    throughputBytesPerSecond.set(initialThroughputBytesPerSecond);
    rateLimiter = createRateLimiter(initialThroughputBytesPerSecond);
  }

  private static RateLimiter createRateLimiter(final double throughputBytesPerSecondLimit) {
    // if throughput <= 0, disable rate limiting
    return throughputBytesPerSecondLimit <= 0
        ? RateLimiter.create(Double.MAX_VALUE)
        : RateLimiter.create(throughputBytesPerSecondLimit * RATE_LIMITER_PERMITS_PER_BYTE);
  }

  public void acquire(final long bytes) {
    acquire(bytes, () -> true);
  }

  public boolean acquire(final long bytes, final BooleanSupplier canContinue) {
    if (!canContinue.getAsBoolean()) {
      return false;
    }

    if (reloadParams()) {
      return canContinue.getAsBoolean();
    }

    long remainingBytes = bytes;
    while (remainingBytes > 0) {
      final long bytesInSegment = Math.min(remainingBytes, MAX_BYTES_PER_SEGMENT);
      long remainingPermits = bytesInSegment * RATE_LIMITER_PERMITS_PER_BYTE;
      while (remainingPermits > 0) {
        if (!canContinue.getAsBoolean()) {
          return false;
        }
        if (reloadParams()) {
          return canContinue.getAsBoolean();
        }

        final int permitsToAcquire = (int) Math.min(remainingPermits, getMaxPermitsPerAcquire());
        if (!tryAcquireWithRateCheck(permitsToAcquire, canContinue)) {
          return false;
        }
        remainingPermits -= permitsToAcquire;
      }
      remainingBytes -= bytesInSegment;
    }

    return canContinue.getAsBoolean();
  }

  private int getMaxPermitsPerAcquire() {
    final long checkIntervalMs =
        Math.max(1, PipeConfig.getInstance().getRateLimiterHotReloadCheckIntervalMs());
    // Reserve at most half the interval to leave room for earlier reservations.
    final double maxPermitsPerInterval =
        throughputBytesPerSecond.get()
            * RATE_LIMITER_PERMITS_PER_BYTE
            * checkIntervalMs
            / TimeUnit.SECONDS.toMillis(1)
            / 2;
    // RateLimiter may wait for both earlier reservations and this chunk's permits.
    return maxPermitsPerInterval >= Integer.MAX_VALUE
        ? Integer.MAX_VALUE
        : (int) Math.max(1, Math.floor(maxPermitsPerInterval));
  }

  private boolean tryAcquireWithRateCheck(final int permits, final BooleanSupplier canContinue) {
    while (true) {
      // Stop polling before reserving more permits when this Pipe generation has been dropped.
      if (!canContinue.getAsBoolean()) {
        return false;
      }

      if (rateLimiter.tryAcquire(
          permits,
          PipeConfig.getInstance().getRateLimiterHotReloadCheckIntervalMs(),
          TimeUnit.MILLISECONDS)) {
        return true;
      }

      if (reloadParams()) {
        return canContinue.getAsBoolean();
      }
    }
  }

  private boolean reloadParams() {
    final double throughputBytesPerSecondLimit = getThroughputBytesPerSecond();

    if (throughputBytesPerSecond.get() != throughputBytesPerSecondLimit) {
      throughputBytesPerSecond.set(throughputBytesPerSecondLimit);
      rateLimiter.setRate(
          // if throughput <= 0, disable rate limiting
          throughputBytesPerSecondLimit <= 0
              ? Double.MAX_VALUE
              : throughputBytesPerSecondLimit * RATE_LIMITER_PERMITS_PER_BYTE);
    }

    // For performance, we don't need to acquire rate limiter if throughput <= 0
    return throughputBytesPerSecondLimit <= 0;
  }

  protected abstract double getThroughputBytesPerSecond();
}
