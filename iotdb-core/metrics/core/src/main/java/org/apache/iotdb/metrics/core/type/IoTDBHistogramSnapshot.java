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

package org.apache.iotdb.metrics.core.type;

import org.apache.iotdb.metrics.type.HistogramSnapshot;

import javax.management.ObjectName;

import java.util.function.DoubleSupplier;

record IoTDBHistogramSnapshot(
    DoubleSupplier total, double mean, double max, double p50, double p99, boolean hasSamples)
    implements HistogramSnapshot {
  @Override
  public double getValue(double quantile) {
    return quantile >= 0.99 ? p99 : p50;
  }

  @Override
  public double getSum() {
    // As before, the cumulative sum is read at export time.
    return total.getAsDouble();
  }

  @Override
  public int size() {
    return 2;
  }

  @Override
  public double getMax() {
    return max;
  }

  @Override
  public double getMean() {
    return mean;
  }

  @Override
  public void setObjectName(ObjectName objectName) {
    // empty body
  }
}
