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

import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

/** Tracks asynchronous Pipe RPCs currently executing in a shared client pool. */
public class PipeTransferRequestTypeCounter {

  private final Map<Short, Integer> inFlightRequestCount = new TreeMap<>();

  public synchronized void requestStarted(final short requestType) {
    inFlightRequestCount.merge(requestType, 1, Integer::sum);
  }

  public synchronized void requestFinished(final short requestType) {
    final Integer count = inFlightRequestCount.get(requestType);
    if (count == null) {
      return;
    }
    if (count == 1) {
      inFlightRequestCount.remove(requestType);
    } else {
      inFlightRequestCount.put(requestType, count - 1);
    }
  }

  public synchronized String getInFlightRequestCountsByType() {
    if (inFlightRequestCount.isEmpty()) {
      return "-";
    }
    return inFlightRequestCount.entrySet().stream()
        .map(
            entry -> {
              final PipeRequestType requestType = PipeRequestType.valueOf(entry.getKey());
              final String requestTypeName =
                  requestType == null ? entry.getKey().toString() : requestType.name();
              return requestTypeName + "=" + entry.getValue();
            })
        .collect(Collectors.joining(", "));
  }
}
