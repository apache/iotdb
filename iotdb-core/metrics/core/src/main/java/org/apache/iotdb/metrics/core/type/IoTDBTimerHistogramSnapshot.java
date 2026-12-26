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

package org.apache.iotdb.metrics.core.type;

import org.apache.iotdb.metrics.type.HistogramSnapshot;

import javax.management.ObjectName;

import java.util.concurrent.TimeUnit;

/** This implementation is just for a timer as it needs the TimeUnit to convert from nanoseconds. */
public class IoTDBTimerHistogramSnapshot implements HistogramSnapshot {

  io.micrometer.core.instrument.Timer timer;
  io.micrometer.core.instrument.distribution.HistogramSnapshot histogramSnapshot;
  private final TimeUnit baseTimeUnit;

  public IoTDBTimerHistogramSnapshot(io.micrometer.core.instrument.Timer timer) {
    this.timer = timer;
    this.histogramSnapshot = timer.takeSnapshot();
    this.baseTimeUnit = timer.baseTimeUnit();
  }

  @Override
  public double getValue(double quantile) {
    int prevIndex = 0;
    for (int i = 0; i < this.histogramSnapshot.percentileValues().length; i++) {
      if (this.histogramSnapshot.percentileValues()[i].percentile() <= quantile) {
        prevIndex = i;
      }
      if (this.histogramSnapshot.percentileValues()[i].percentile() >= quantile) {
        // Find the value of the first matching or most suitable insertion position
        break;
      }
    }

    return this.histogramSnapshot.percentileValues()[prevIndex].value(baseTimeUnit);
  }

  @Override
  public double getSum() {
    return this.timer.totalTime(baseTimeUnit);
  }

  @Override
  public int size() {
    return this.histogramSnapshot.percentileValues().length;
  }

  @Override
  public boolean hasSamples() {
    io.micrometer.core.instrument.distribution.CountAtBucket[] histogramCounts =
        histogramSnapshot.histogramCounts();
    return histogramCounts.length > 0 && histogramCounts[histogramCounts.length - 1].count() > 0;
  }

  @Override
  public double getMax() {
    return this.histogramSnapshot.max(baseTimeUnit);
  }

  @Override
  public double getMean() {
    return this.histogramSnapshot.mean(baseTimeUnit);
  }

  @Override
  public void setObjectName(ObjectName objectName) {
    // empty body
  }
}
