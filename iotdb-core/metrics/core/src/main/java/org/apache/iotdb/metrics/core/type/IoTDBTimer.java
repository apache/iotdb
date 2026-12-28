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

import org.apache.iotdb.metrics.core.i18n.MetricsCoreMessages;
import org.apache.iotdb.metrics.type.HistogramSnapshot;
import org.apache.iotdb.metrics.type.Timer;
import org.apache.iotdb.metrics.utils.AbstractMetricMBean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;

public class IoTDBTimer extends AbstractMetricMBean implements Timer, IoTDBTimerMBean {

  private static final Logger LOGGER = LoggerFactory.getLogger(IoTDBTimer.class);
  private final RollingDistribution distribution;
  private final LongAdder totalNanos = new LongAdder();

  public IoTDBTimer() {
    this(System::currentTimeMillis);
  }

  public IoTDBTimer(LongSupplier clockMillis) {
    distribution = new RollingDistribution(clockMillis);
  }

  @Override
  public void update(long duration, TimeUnit unit) {
    if (duration >= 0) {
      long nanos = unit.toNanos(duration);
      totalNanos.add(nanos);
      distribution.record(nanos);
    }
  }

  @Override
  public HistogramSnapshot takeSnapshot() {
    try {
      return distribution.snapshot(this::getSum, TimeUnit.SECONDS.toNanos(1));
    } catch (ArrayIndexOutOfBoundsException e) {
      LOGGER.warn(
          MetricsCoreMessages
              .LOG_DETECTED_ERROR_TAKING_SNAPSHOT_MAY_CAUSE_MISS_DURING_RECORDING_2BAE49C4,
          e);
      return null;
    }
  }

  @Override
  public double getSum() {
    return (double) totalNanos.sum() / TimeUnit.SECONDS.toNanos(1);
  }

  @Override
  public double getMax() {
    return Optional.ofNullable(takeSnapshot()).map(HistogramSnapshot::getMax).orElse(0.0);
  }

  @Override
  public double getMean() {
    return Optional.ofNullable(takeSnapshot()).map(HistogramSnapshot::getMean).orElse(0.0);
  }

  @Override
  public int getSize() {
    return Optional.ofNullable(takeSnapshot()).map(HistogramSnapshot::size).orElse(0);
  }

  @Override
  public double get50thPercentile() {
    return Optional.ofNullable(takeSnapshot())
        .map(histogramSnapshot -> histogramSnapshot.getValue(0.5))
        .orElse(0.0);
  }

  @Override
  public double get99thPercentile() {
    return Optional.ofNullable(takeSnapshot())
        .map(histogramSnapshot -> histogramSnapshot.getValue(0.99))
        .orElse(0.0);
  }

  @Override
  public long getCount() {
    return distribution.count();
  }
}
