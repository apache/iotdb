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

package org.apache.iotdb.commons.queryengine.plan.udf;

import org.apache.iotdb.commons.i18n.QueryMessages;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.function.Supplier;

public final class LatestTimeWindow<T> {
  private static final Logger LOGGER = LoggerFactory.getLogger(LatestTimeWindow.class);
  private static final Comparator<Sample<?>> TIME_ORDER =
      Comparator.<Sample<?>>comparingLong(Sample::getTime)
          .thenComparingLong(sample -> sample.arrivalOrder);

  private final int capacity;
  private final String functionName;
  private final PriorityQueue<Sample<T>> samples = new PriorityQueue<>(TIME_ORDER);
  private long arrivalOrder;
  private boolean warned;

  public LatestTimeWindow(int capacity, String functionName) {
    if (capacity <= 0) {
      throw new IllegalArgumentException(
          String.format(
              QueryMessages.EXCEPTION_INPUT_WINDOW_CAPACITY_MUST_BE_POSITIVE_GOT_ARG_F2B64977,
              capacity));
    }
    this.capacity = capacity;
    this.functionName = functionName;
  }

  public void add(long time, Supplier<T> value) {
    if (samples.size() == capacity) {
      if (!warned) {
        LOGGER.warn(
            QueryMessages
                .LOG_ARG_INPUT_EXCEEDS_DN_AINODE_MAX_INPUT_LENGTH_ARG_RETAINING_THE_LATEST_ROWS_BY_TIME_517B0F70,
            functionName,
            capacity);
        warned = true;
      }
      if (time < samples.element().getTime()) {
        return;
      }
      Sample<T> sample = new Sample<>(time, arrivalOrder++, value.get());
      samples.remove();
      samples.add(sample);
    } else {
      samples.add(new Sample<>(time, arrivalOrder++, value.get()));
    }
  }

  public List<Sample<T>> drainInTimeOrder() {
    List<Sample<T>> ordered = new ArrayList<>(samples);
    samples.clear();
    ordered.sort(TIME_ORDER);
    return ordered;
  }

  public static final class Sample<T> {
    private final long time;
    private final long arrivalOrder;
    private final T value;

    private Sample(long time, long arrivalOrder, T value) {
      this.time = time;
      this.arrivalOrder = arrivalOrder;
      this.value = value;
    }

    public long getTime() {
      return time;
    }

    public T getValue() {
      return value;
    }
  }
}
