/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.metrics.type;

import java.util.Map;

/** Used by timer and histogram. */
public interface HistogramSnapshot extends IMetric {

  /** Get value by quantile. */
  double getValue(double quantile);

  /** Get sum. */
  double getSum();

  /** Get the size of values in snapshot. */
  int size();

  /** Whether the percentile window contains any recorded values. */
  default boolean hasSamples() {
    // Preserve the existing behavior for external implementations that do not expose window state.
    return true;
  }

  /** Get mean value in values. */
  double getMean();

  /** Get max value in values. */
  double getMax();

  @Override
  default void constructValueMap(Map<String, Object> result) {
    result.put("max", getMax());
    result.put("sum", getSum());

    result.put("p50", getValue(0.5));
    result.put("p99", getValue(0.99));
  }
}
