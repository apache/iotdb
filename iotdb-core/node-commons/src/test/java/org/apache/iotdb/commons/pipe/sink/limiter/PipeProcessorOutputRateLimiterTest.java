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

public class PipeProcessorOutputRateLimiterTest {

  @Test
  public void testRegionSubtasksShareRateAndStopCancelsWait() throws Exception {
    final CommonConfig config = CommonDescriptor.getInstance().getConfig();
    final int originalCheckInterval = config.getRateLimiterHotReloadCheckIntervalMs();
    final String pipeName = "processorOutputRateLimiterTest";
    final long creationTime = System.nanoTime();
    config.setRateLimiterHotReloadCheckIntervalMs(10);

    final AtomicBoolean canContinue = new AtomicBoolean(true);
    final CountDownLatch acquireStarted = new CountDownLatch(1);
    final ExecutorService executor =
        Executors.newSingleThreadExecutor(
            runnable -> {
              final Thread thread = new Thread(runnable, "processor-output-rate-limiter-test");
              thread.setDaemon(true);
              return thread;
            });

    try {
      assertTrue(
          PipeProcessorOutputRateLimiter.acquire(pipeName, creationTime, 10, 10, canContinue::get));

      final Future<Boolean> secondRegionAcquire =
          executor.submit(
              () ->
                  PipeProcessorOutputRateLimiter.acquire(
                      pipeName,
                      creationTime,
                      10,
                      10,
                      () -> {
                        acquireStarted.countDown();
                        return canContinue.get();
                      }));

      assertTrue(acquireStarted.await(1, TimeUnit.SECONDS));
      Thread.sleep(100);
      assertFalse(secondRegionAcquire.isDone());
      canContinue.set(false);
      assertFalse(secondRegionAcquire.get(1, TimeUnit.SECONDS));
    } finally {
      canContinue.set(false);
      executor.shutdownNow();
      executor.awaitTermination(1, TimeUnit.SECONDS);
      PipeProcessorOutputRateLimiter.clear(pipeName, creationTime);
      config.setRateLimiterHotReloadCheckIntervalMs(originalCheckInterval);
    }
  }
}
