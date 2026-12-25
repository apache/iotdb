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
 * distributed under the License is distributed on an "AS IS"
 * BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
 * express or implied.  See the License for the specific
 * language governing permissions and limitations under the
 * License.
 */

package org.apache.iotdb.commons.client.async;

import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeRequestType;

import java.util.Arrays;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/** Tracks asynchronous Pipe RPCs currently executing in a shared client pool. */
public class PipeTransferRequestTypeCounter {

  private static final int MAX_REQUEST_TYPE =
      Arrays.stream(PipeRequestType.values()).mapToInt(PipeRequestType::getType).max().orElse(-1)
          + 1;

  private volatile AtomicInteger[] inFlightRequestCount;
  private volatile ConcurrentMap<Short, AtomicInteger> outOfRangeRequestCount;

  public void requestStarted(final short requestType) {
    if (isInRange(requestType)) {
      getOrCreateInFlightRequestCount()[requestType].incrementAndGet();
      return;
    }
    getOrCreateOutOfRangeRequestCount()
        .computeIfAbsent(requestType, ignored -> new AtomicInteger())
        .incrementAndGet();
  }

  public void requestFinished(final short requestType) {
    if (isInRange(requestType)) {
      final AtomicInteger[] requestCount = inFlightRequestCount;
      if (requestCount != null) {
        decrementIfPositive(requestCount[requestType]);
      }
      return;
    }

    final ConcurrentMap<Short, AtomicInteger> requestCount = outOfRangeRequestCount;
    if (requestCount != null) {
      final AtomicInteger count = requestCount.get(requestType);
      if (count != null) {
        decrementIfPositive(count);
      }
    }
  }

  public String getInFlightRequestCountsByType() {
    final Map<Short, Integer> requestCounts = new TreeMap<>();

    final AtomicInteger[] inFlightCount = inFlightRequestCount;
    if (inFlightCount != null) {
      for (int requestType = 0; requestType < inFlightCount.length; requestType++) {
        final int count = inFlightCount[requestType].get();
        if (count > 0) {
          requestCounts.put((short) requestType, count);
        }
      }
    }

    final ConcurrentMap<Short, AtomicInteger> outOfRangeCount = outOfRangeRequestCount;
    if (outOfRangeCount != null) {
      outOfRangeCount.forEach(
          (requestType, count) -> {
            final int value = count.get();
            if (value > 0) {
              requestCounts.put(requestType, value);
            }
          });
    }

    if (requestCounts.isEmpty()) {
      return "-";
    }

    return requestCounts.entrySet().stream()
        .map(
            entry -> {
              final PipeRequestType requestType = PipeRequestType.valueOf(entry.getKey());
              final String requestTypeName =
                  requestType == null ? entry.getKey().toString() : requestType.name();
              return requestTypeName + "=" + entry.getValue();
            })
        .collect(Collectors.joining(", "));
  }

  private static boolean isInRange(final short requestType) {
    return requestType >= 0 && requestType < MAX_REQUEST_TYPE;
  }

  private AtomicInteger[] getOrCreateInFlightRequestCount() {
    AtomicInteger[] requestCount = inFlightRequestCount;
    if (requestCount == null) {
      synchronized (this) {
        requestCount = inFlightRequestCount;
        if (requestCount == null) {
          requestCount = new AtomicInteger[MAX_REQUEST_TYPE];
          for (int i = 0; i < requestCount.length; i++) {
            requestCount[i] = new AtomicInteger();
          }
          inFlightRequestCount = requestCount;
        }
      }
    }
    return requestCount;
  }

  private ConcurrentMap<Short, AtomicInteger> getOrCreateOutOfRangeRequestCount() {
    ConcurrentMap<Short, AtomicInteger> requestCount = outOfRangeRequestCount;
    if (requestCount == null) {
      synchronized (this) {
        requestCount = outOfRangeRequestCount;
        if (requestCount == null) {
          requestCount = new ConcurrentHashMap<>();
          outOfRangeRequestCount = requestCount;
        }
      }
    }
    return requestCount;
  }

  private static void decrementIfPositive(final AtomicInteger count) {
    count.getAndUpdate(value -> value > 0 ? value - 1 : 0);
  }
}
