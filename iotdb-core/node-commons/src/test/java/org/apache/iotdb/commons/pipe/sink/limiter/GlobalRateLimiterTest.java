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

import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;

import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class GlobalRateLimiterTest {

  @Test
  public void testAcquireStopsWhenPipeIsDroppedWhileWaiting() throws Exception {
    final CommonConfig config = CommonDescriptor.getInstance().getConfig();
    final int originalCheckInterval = config.getRateLimiterHotReloadCheckIntervalMs();
    config.setRateLimiterHotReloadCheckIntervalMs(10);

    final GlobalRateLimiter rateLimiter =
        new GlobalRateLimiter() {
          @Override
          protected double getThroughputBytesPerSecond() {
            return 1.0;
          }
        };
    final AtomicBoolean pipeAlive = new AtomicBoolean(true);
    final CountDownLatch acquireStarted = new CountDownLatch(1);
    final ExecutorService executor =
        Executors.newSingleThreadExecutor(
            runnable -> {
              final Thread thread = new Thread(runnable, "global-rate-limiter-test");
              thread.setDaemon(true);
              return thread;
            });

    try {
      assertTrue(rateLimiter.acquire(1, () -> true));

      final Future<Boolean> acquireFuture =
          executor.submit(
              () ->
                  rateLimiter.acquire(
                      1000,
                      () -> {
                        acquireStarted.countDown();
                        return pipeAlive.get();
                      }));

      assertTrue(acquireStarted.await(1, TimeUnit.SECONDS));
      Thread.sleep(100);
      pipeAlive.set(false);
      assertFalse(acquireFuture.get(1, TimeUnit.SECONDS));
    } finally {
      pipeAlive.set(false);
      executor.shutdownNow();
      executor.awaitTermination(1, TimeUnit.SECONDS);
      config.setRateLimiterHotReloadCheckIntervalMs(originalCheckInterval);
    }
  }

  @Test
  public void testAlreadyDroppedPipeDoesNotReservePermits() throws Exception {
    final GlobalRateLimiter rateLimiter =
        new GlobalRateLimiter() {
          @Override
          protected double getThroughputBytesPerSecond() {
            return 1.0;
          }
        };
    final ExecutorService executor =
        Executors.newSingleThreadExecutor(
            runnable -> {
              final Thread thread = new Thread(runnable, "dropped-rate-limiter-test");
              thread.setDaemon(true);
              return thread;
            });

    try {
      final Future<Boolean> acquireFuture =
          executor.submit(() -> rateLimiter.acquire(1000, () -> false));
      assertFalse(acquireFuture.get(1, TimeUnit.SECONDS));

      final Future<Boolean> liveAcquireFuture =
          executor.submit(() -> rateLimiter.acquire(1, () -> true));
      assertTrue(liveAcquireFuture.get(1, TimeUnit.SECONDS));
    } finally {
      executor.shutdownNow();
      executor.awaitTermination(1, TimeUnit.SECONDS);
    }
  }
}
