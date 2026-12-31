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

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Limits processor output per Pipe on one DataNode. Region processor subtasks of the same Pipe
 * share one limiter so each Region does not receive a separate full rate allowance.
 */
public class PipeProcessorOutputRateLimiter {

  private static final ConcurrentMap<Pair<String, Long>, PipeProcessorOutputRateLimiter>
      PIPE_RATE_LIMITER_MAP = new ConcurrentHashMap<>();

  private final Map<Object, PendingRequest> pendingRequestMap = new IdentityHashMap<>();
  private final Deque<PendingRequest> pendingRequestQueue = new ArrayDeque<>();

  private double throughputBytesPerSecond;
  private double availableBytes;
  private long lastRefillTimeInNanos;

  private PipeProcessorOutputRateLimiter(final double throughputBytesPerSecond) {
    this.throughputBytesPerSecond = throughputBytesPerSecond;
    availableBytes = throughputBytesPerSecond;
    lastRefillTimeInNanos = System.nanoTime();
  }

  public static boolean tryAcquire(
      final String pipeName,
      final long creationTime,
      final double throughputBytesPerSecond,
      final long bytes,
      final Object requester,
      final BooleanSupplier canContinue) {
    if (pipeName == null || requester == null) {
      return canContinue.getAsBoolean();
    }

    if (throughputBytesPerSecond <= 0) {
      final PipeProcessorOutputRateLimiter existingLimiter =
          PIPE_RATE_LIMITER_MAP.get(new Pair<>(pipeName, creationTime));
      if (existingLimiter != null) {
        return existingLimiter.tryAcquire(requester, throughputBytesPerSecond, bytes, canContinue);
      }
      return canContinue.getAsBoolean();
    }

    final Pair<String, Long> pipeKey = new Pair<>(pipeName, creationTime);
    final PipeProcessorOutputRateLimiter rateLimiter =
        PIPE_RATE_LIMITER_MAP.computeIfAbsent(
            pipeKey, key -> new PipeProcessorOutputRateLimiter(throughputBytesPerSecond));
    return rateLimiter.tryAcquire(requester, throughputBytesPerSecond, bytes, canContinue);
  }

  public static void cancelPendingRequest(
      final String pipeName, final long creationTime, final Object requester) {
    if (pipeName == null || requester == null) {
      return;
    }

    final PipeProcessorOutputRateLimiter rateLimiter =
        PIPE_RATE_LIMITER_MAP.get(new Pair<>(pipeName, creationTime));
    if (rateLimiter != null) {
      rateLimiter.cancelPendingRequest(requester);
    }
  }

  public static long getPendingRequestWaitTimeInNanos(
      final String pipeName, final long creationTime, final Object requester) {
    if (pipeName == null || requester == null) {
      return 0;
    }

    final PipeProcessorOutputRateLimiter rateLimiter =
        PIPE_RATE_LIMITER_MAP.get(new Pair<>(pipeName, creationTime));
    return rateLimiter == null ? 0 : rateLimiter.getPendingRequestWaitTimeInNanos(requester);
  }

  public static void clear(final String pipeName, final long creationTime) {
    PIPE_RATE_LIMITER_MAP.remove(new Pair<>(pipeName, creationTime));
  }

  private synchronized boolean tryAcquire(
      final Object requester,
      final double newThroughputBytesPerSecond,
      final long bytes,
      final BooleanSupplier canContinue) {
    final long nowInNanos = System.nanoTime();
    refillAvailableBytes(nowInNanos);
    if (throughputBytesPerSecond != newThroughputBytesPerSecond) {
      throughputBytesPerSecond = newThroughputBytesPerSecond;
      availableBytes = Math.min(availableBytes, Math.max(0, throughputBytesPerSecond));
    }

    if (!canContinue.getAsBoolean()) {
      cancelPendingRequest(requester);
      return false;
    }

    if (throughputBytesPerSecond <= 0 || bytes <= 0) {
      cancelPendingRequest(requester);
      return true;
    }

    PendingRequest request = pendingRequestMap.get(requester);
    if (request == null) {
      request = new PendingRequest(requester, bytes);
      pendingRequestMap.put(requester, request);
      pendingRequestQueue.addLast(request);
    } else if (request.requestedBytes != bytes) {
      final double acquiredBytes = request.requestedBytes - request.remainingBytes;
      request.requestedBytes = bytes;
      request.remainingBytes = Math.max(0, bytes - acquiredBytes);
    }

    if (pendingRequestQueue.peekFirst() != request) {
      return false;
    }

    if (availableBytes >= request.remainingBytes) {
      availableBytes -= request.remainingBytes;
      removePendingRequest(request);
      return true;
    }

    request.remainingBytes -= availableBytes;
    availableBytes = 0;
    return false;
  }

  private synchronized long getPendingRequestWaitTimeInNanos(final Object requester) {
    if (throughputBytesPerSecond <= 0) {
      return 0;
    }

    refillAvailableBytes(System.nanoTime());
    double bytesToAcquire = -availableBytes;
    boolean foundRequester = false;
    for (final PendingRequest request : pendingRequestQueue) {
      bytesToAcquire += request.remainingBytes;
      if (request.requester == requester) {
        foundRequester = true;
        break;
      }
    }
    if (!foundRequester || bytesToAcquire <= 0) {
      return 0;
    }

    final double waitTimeInNanos =
        bytesToAcquire / throughputBytesPerSecond * TimeUnit.SECONDS.toNanos(1);
    if (!Double.isFinite(waitTimeInNanos) || waitTimeInNanos >= Long.MAX_VALUE) {
      return Long.MAX_VALUE;
    }
    return Math.max(1, (long) Math.ceil(waitTimeInNanos));
  }

  private synchronized void cancelPendingRequest(final Object requester) {
    final PendingRequest request = pendingRequestMap.get(requester);
    if (request == null) {
      return;
    }

    final double acquiredBytes = request.requestedBytes - request.remainingBytes;
    pendingRequestQueue.remove(request);
    pendingRequestMap.remove(requester);
    availableBytes =
        Math.min(Math.max(0, throughputBytesPerSecond), availableBytes + acquiredBytes);
  }

  private void removePendingRequest(final PendingRequest request) {
    pendingRequestQueue.removeFirst();
    pendingRequestMap.remove(request.requester);
  }

  private void refillAvailableBytes(final long nowInNanos) {
    if (throughputBytesPerSecond > 0 && nowInNanos > lastRefillTimeInNanos) {
      final double elapsedSeconds =
          (nowInNanos - lastRefillTimeInNanos) / (double) TimeUnit.SECONDS.toNanos(1);
      availableBytes =
          Math.min(
              throughputBytesPerSecond, availableBytes + throughputBytesPerSecond * elapsedSeconds);
    }
    lastRefillTimeInNanos = nowInNanos;
  }

  private static final class PendingRequest {
    private final Object requester;
    private long requestedBytes;
    private double remainingBytes;

    private PendingRequest(final Object requester, final long requestedBytes) {
      this.requester = requester;
      this.requestedBytes = requestedBytes;
      remainingBytes = requestedBytes;
    }
  }
}
