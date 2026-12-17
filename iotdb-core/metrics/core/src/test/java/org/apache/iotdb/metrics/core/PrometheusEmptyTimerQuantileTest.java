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

import org.apache.iotdb.metrics.core.type.IoTDBHistogram;
import org.apache.iotdb.metrics.core.type.IoTDBTimer;
import org.apache.iotdb.metrics.impl.DoNothingHistogramSnapshot;
import org.apache.iotdb.metrics.impl.DoNothingMetricManager;
import org.apache.iotdb.metrics.reporter.prometheus.PrometheusReporter;
import org.apache.iotdb.metrics.type.Histogram;
import org.apache.iotdb.metrics.type.HistogramSnapshot;
import org.apache.iotdb.metrics.type.IMetric;
import org.apache.iotdb.metrics.type.Timer;
import org.apache.iotdb.metrics.utils.MetricInfo;
import org.apache.iotdb.metrics.utils.MetricType;

import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.cumulative.CumulativeDistributionSummary;
import io.micrometer.core.instrument.cumulative.CumulativeTimer;
import io.micrometer.core.instrument.distribution.DistributionStatisticConfig;
import io.micrometer.core.instrument.distribution.pause.NoPauseDetector;
import org.junit.Test;

import javax.management.ObjectName;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.HashMap;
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
    String timerMetricName = "empty_window_timer_probe";
    MetricInfo timerMetricInfo =
        new MetricInfo(
            MetricType.TIMER,
            timerMetricName,
            "interface",
            "executeQueryStatement",
            "type",
            "SHOW");

    io.micrometer.core.instrument.DistributionSummary micrometerHistogram =
        new CumulativeDistributionSummary(null, clock, distributionStatisticConfig, 1.0, false);
    Histogram histogram = new IoTDBHistogram(micrometerHistogram);
    String histogramMetricName = "empty_window_histogram_probe";
    MetricInfo histogramMetricInfo = new MetricInfo(MetricType.HISTOGRAM, histogramMetricName);

    Map<MetricInfo, IMetric> registeredMetrics = new HashMap<>();
    registeredMetrics.put(timerMetricInfo, timer);
    registeredMetrics.put(histogramMetricInfo, histogram);
    PrometheusReporter reporter =
        new PrometheusReporter(
            new DoNothingMetricManager() {
              @Override
              public Map<MetricInfo, IMetric> getAllMetrics() {
                return registeredMetrics;
              }
            });

    String emptyWindowMetrics = collectMetrics(reporter);
    assertTrue(
        findMetricSample(emptyWindowMetrics, timerMetricName + "_seconds_count").endsWith(" 0"));
    assertTrue(findMetricSample(emptyWindowMetrics, histogramMetricName + "_count").endsWith(" 0"));
    assertFalse(hasQuantileSample(emptyWindowMetrics, timerMetricName + "_seconds", "0.5"));
    assertFalse(hasQuantileSample(emptyWindowMetrics, timerMetricName + "_seconds", "0.99"));
    assertFalse(hasQuantileSample(emptyWindowMetrics, histogramMetricName, "0.5"));
    assertFalse(hasQuantileSample(emptyWindowMetrics, histogramMetricName, "0.99"));

    timer.update(0, TimeUnit.NANOSECONDS);
    histogram.update(0);
    String zeroDurationMetrics = collectMetrics(reporter);
    assertTrue(hasQuantileSample(zeroDurationMetrics, timerMetricName + "_seconds", "0.5"));
    assertTrue(hasQuantileSample(zeroDurationMetrics, timerMetricName + "_seconds", "0.99"));
    assertTrue(hasQuantileSample(zeroDurationMetrics, histogramMetricName, "0.5"));
    assertTrue(hasQuantileSample(zeroDurationMetrics, histogramMetricName, "0.99"));
    assertTrue(
        sampleValue(findQuantileSample(zeroDurationMetrics, timerMetricName + "_seconds", "0.99"))
            == 0.0);
    assertTrue(
        sampleValue(findQuantileSample(zeroDurationMetrics, histogramMetricName, "0.99")) == 0.0);

    timer.update(100, TimeUnit.MILLISECONDS);
    histogram.update(100);
    String populatedWindowMetrics = collectMetrics(reporter);
    assertTrue(hasQuantileSample(populatedWindowMetrics, timerMetricName + "_seconds", "0.5"));
    assertTrue(hasQuantileSample(populatedWindowMetrics, timerMetricName + "_seconds", "0.99"));
    assertTrue(hasQuantileSample(populatedWindowMetrics, histogramMetricName, "0.5"));
    assertTrue(hasQuantileSample(populatedWindowMetrics, histogramMetricName, "0.99"));

    clock.add(Duration.ofMinutes(3));
    String expiredWindowMetrics = collectMetrics(reporter);
    assertFalse(hasQuantileSample(expiredWindowMetrics, timerMetricName + "_seconds", "0.5"));
    assertFalse(hasQuantileSample(expiredWindowMetrics, timerMetricName + "_seconds", "0.99"));
    assertFalse(hasQuantileSample(expiredWindowMetrics, histogramMetricName, "0.5"));
    assertFalse(hasQuantileSample(expiredWindowMetrics, histogramMetricName, "0.99"));
    assertTrue(
        findMetricSample(expiredWindowMetrics, timerMetricName + "_seconds_count").endsWith(" 2"));
    assertTrue(
        findMetricSample(expiredWindowMetrics, histogramMetricName + "_count").endsWith(" 2"));
    assertTrue(
        sampleValue(findMetricSample(expiredWindowMetrics, timerMetricName + "_seconds_sum")) > 0);
    assertTrue(
        sampleValue(findMetricSample(expiredWindowMetrics, histogramMetricName + "_sum")) > 0);
  }

  @Test
  public void testDefaultAndNoopSnapshotsReportSamplePresence() {
    HistogramSnapshot legacySnapshot =
        new HistogramSnapshot() {
          @Override
          public double getValue(double quantile) {
            return 0;
          }

          @Override
          public double getSum() {
            return 0;
          }

          @Override
          public int size() {
            return 0;
          }

          @Override
          public double getMean() {
            return 0;
          }

          @Override
          public double getMax() {
            return 0;
          }

          @Override
          public void setObjectName(ObjectName objectName) {
            // No object name is needed for the fallback implementation test.
          }
        };

    assertTrue(legacySnapshot.hasSamples());
    assertFalse(new DoNothingHistogramSnapshot().hasSamples());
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
