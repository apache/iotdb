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

package org.apache.iotdb.metrics.core;

import org.apache.iotdb.metrics.core.type.IoTDBTimer;
import org.apache.iotdb.metrics.impl.DoNothingMetricManager;
import org.apache.iotdb.metrics.reporter.prometheus.PrometheusReporter;
import org.apache.iotdb.metrics.type.IMetric;
import org.apache.iotdb.metrics.type.Timer;
import org.apache.iotdb.metrics.utils.MetricInfo;
import org.apache.iotdb.metrics.utils.MetricType;

import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.cumulative.CumulativeTimer;
import io.micrometer.core.instrument.distribution.DistributionStatisticConfig;
import io.micrometer.core.instrument.distribution.pause.NoPauseDetector;
import org.junit.Test;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class PrometheusEmptyTimerQuantileTest {
  @Test
  public void testQuantilesOmittedWhenPercentileWindowIsEmpty() throws Exception {
    MockClock clock = new MockClock();
    DistributionStatisticConfig distributionStatisticConfig =
        DistributionStatisticConfig.builder()
            .percentiles(0.5, 0.99)
            .serviceLevelObjectives(Double.POSITIVE_INFINITY)
            .bufferLength(2)
            .build()
            .merge(DistributionStatisticConfig.DEFAULT)
            .merge(DistributionStatisticConfig.builder().expiry(Duration.ofMinutes(1)).build());
    io.micrometer.core.instrument.Timer micrometerTimer =
        new CumulativeTimer(
            null,
            clock,
            distributionStatisticConfig,
            NoPauseDetector.INSTANCE,
            TimeUnit.SECONDS,
            false);
    Timer timer = new IoTDBTimer(micrometerTimer);
    String metricName = "empty_window_timer_probe";
    MetricInfo metricInfo =
        new MetricInfo(
            MetricType.TIMER, metricName, "interface", "executeQueryStatement", "type", "SHOW");
    PrometheusReporter reporter =
        new PrometheusReporter(
            new DoNothingMetricManager() {
              @Override
              public Map<MetricInfo, IMetric> getAllMetrics() {
                return Collections.singletonMap(metricInfo, timer);
              }
            });

    String emptyWindowMetrics = collectMetrics(reporter);
    assertTrue(findMetricSample(emptyWindowMetrics, metricName + "_seconds_count").endsWith(" 0"));
    assertFalse(hasQuantileSample(emptyWindowMetrics, metricName + "_seconds", "0.5"));
    assertFalse(hasQuantileSample(emptyWindowMetrics, metricName + "_seconds", "0.99"));

    timer.update(0, TimeUnit.NANOSECONDS);
    String zeroDurationMetrics = collectMetrics(reporter);
    assertTrue(hasQuantileSample(zeroDurationMetrics, metricName + "_seconds", "0.5"));
    assertTrue(hasQuantileSample(zeroDurationMetrics, metricName + "_seconds", "0.99"));
    assertTrue(
        sampleValue(findQuantileSample(zeroDurationMetrics, metricName + "_seconds", "0.99"))
            == 0.0);

    timer.update(100, TimeUnit.MILLISECONDS);
    String populatedWindowMetrics = collectMetrics(reporter);
    assertTrue(hasQuantileSample(populatedWindowMetrics, metricName + "_seconds", "0.5"));
    assertTrue(hasQuantileSample(populatedWindowMetrics, metricName + "_seconds", "0.99"));

    clock.add(Duration.ofMinutes(3));
    String expiredWindowMetrics = collectMetrics(reporter);
    assertFalse(hasQuantileSample(expiredWindowMetrics, metricName + "_seconds", "0.5"));
    assertFalse(hasQuantileSample(expiredWindowMetrics, metricName + "_seconds", "0.99"));
    assertTrue(
        findMetricSample(expiredWindowMetrics, metricName + "_seconds_count").endsWith(" 2"));
    assertTrue(
        sampleValue(findMetricSample(expiredWindowMetrics, metricName + "_seconds_sum")) > 0);
  }

  private static String collectMetrics(PrometheusReporter reporter) throws Exception {
    Method method = PrometheusReporter.class.getDeclaredMethod("collectMetrics");
    method.setAccessible(true);
    return (String) method.invoke(reporter);
  }

  private static boolean hasQuantileSample(String metrics, String name, String quantile) {
    return metrics
        .lines()
        .anyMatch(
            line -> line.startsWith(name + "{") && line.contains("quantile=\"" + quantile + "\""));
  }

  private static String findQuantileSample(String metrics, String name, String quantile) {
    return metrics
        .lines()
        .filter(
            line -> line.startsWith(name + "{") && line.contains("quantile=\"" + quantile + "\""))
        .findFirst()
        .orElseThrow(
            () -> new AssertionError("No quantile=" + quantile + " sample in:\n" + metrics));
  }

  private static double sampleValue(String sample) {
    return Double.parseDouble(sample.substring(sample.lastIndexOf(' ') + 1));
  }

  private static String findMetricSample(String metrics, String name) {
    return metrics
        .lines()
        .filter(line -> line.startsWith(name + "{"))
        .findFirst()
        .orElseThrow(() -> new AssertionError("No sample for " + name + " in:\n" + metrics));
  }
}
