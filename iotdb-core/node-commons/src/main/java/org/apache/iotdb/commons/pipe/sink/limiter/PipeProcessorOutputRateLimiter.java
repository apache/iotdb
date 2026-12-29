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

import org.apache.tsfile.utils.Pair;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.BooleanSupplier;

/**
 * Limits processor output per Pipe on one DataNode. Region processor subtasks of the same Pipe
 * share one limiter so each Region does not receive a separate full rate allowance.
 */
public class PipeProcessorOutputRateLimiter extends GlobalRateLimiter {

  private static final ConcurrentMap<Pair<String, Long>, PipeProcessorOutputRateLimiter>
      PIPE_RATE_LIMITER_MAP = new ConcurrentHashMap<>();

  private volatile double throughputBytesPerSecond;

  private PipeProcessorOutputRateLimiter(final double throughputBytesPerSecond) {
    super(throughputBytesPerSecond);
    this.throughputBytesPerSecond = throughputBytesPerSecond;
  }

  public static boolean acquire(
      final String pipeName,
      final long creationTime,
      final double throughputBytesPerSecond,
      final long bytes,
      final BooleanSupplier canContinue) {
    if (pipeName == null) {
      return canContinue.getAsBoolean();
    }

    if (throughputBytesPerSecond <= 0) {
      final PipeProcessorOutputRateLimiter existingLimiter =
          PIPE_RATE_LIMITER_MAP.get(new Pair<>(pipeName, creationTime));
      if (existingLimiter != null) {
        existingLimiter.throughputBytesPerSecond = throughputBytesPerSecond;
      }
      return canContinue.getAsBoolean();
    }

    final Pair<String, Long> pipeKey = new Pair<>(pipeName, creationTime);
    final PipeProcessorOutputRateLimiter rateLimiter =
        PIPE_RATE_LIMITER_MAP.computeIfAbsent(
            pipeKey, key -> new PipeProcessorOutputRateLimiter(throughputBytesPerSecond));
    rateLimiter.throughputBytesPerSecond = throughputBytesPerSecond;
    return rateLimiter.acquire(bytes, canContinue);
  }

  public static void clear(final String pipeName, final long creationTime) {
    PIPE_RATE_LIMITER_MAP.remove(new Pair<>(pipeName, creationTime));
  }

  @Override
  protected double getThroughputBytesPerSecond() {
    return throughputBytesPerSecond;
  }
}
