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

package org.apache.iotdb.library;

import org.apache.iotdb.library.anomaly.UDTFIQR;
import org.apache.iotdb.library.anomaly.UDTFKSigma;
import org.apache.iotdb.library.anomaly.UDTFLOF;
import org.apache.iotdb.library.anomaly.UDTFMissDetect;
import org.apache.iotdb.library.anomaly.UDTFOutlier;
import org.apache.iotdb.library.anomaly.UDTFRange;
import org.apache.iotdb.library.anomaly.UDTFTwoSidedFilter;
import org.apache.iotdb.library.anomaly.util.StreamMissDetector;
import org.apache.iotdb.library.dlearn.UDTFAR;
import org.apache.iotdb.library.dlearn.UDTFCluster;
import org.apache.iotdb.library.dmatch.UDAFCov;
import org.apache.iotdb.library.dmatch.UDAFDtw;
import org.apache.iotdb.library.dmatch.UDAFPearson;
import org.apache.iotdb.library.dmatch.UDTFPtnSym;
import org.apache.iotdb.library.dprofile.UDAFIntegral;
import org.apache.iotdb.library.dprofile.UDAFIntegralAvg;
import org.apache.iotdb.library.dprofile.UDAFMad;
import org.apache.iotdb.library.dprofile.UDAFMedian;
import org.apache.iotdb.library.dprofile.UDAFPercentile;
import org.apache.iotdb.library.dprofile.UDAFPeriod;
import org.apache.iotdb.library.dprofile.UDAFQuantile;
import org.apache.iotdb.library.dprofile.UDAFSkew;
import org.apache.iotdb.library.dprofile.UDAFSpread;
import org.apache.iotdb.library.dprofile.UDTFDistinct;
import org.apache.iotdb.library.dprofile.UDTFHistogram;
import org.apache.iotdb.library.dprofile.UDTFMinMax;
import org.apache.iotdb.library.dprofile.UDTFMvAvg;
import org.apache.iotdb.library.dprofile.UDTFPACF;
import org.apache.iotdb.library.dprofile.UDTFQLB;
import org.apache.iotdb.library.dprofile.UDTFResample;
import org.apache.iotdb.library.dprofile.UDTFSample;
import org.apache.iotdb.library.dprofile.UDTFSegment;
import org.apache.iotdb.library.dprofile.UDTFSpline;
import org.apache.iotdb.library.dprofile.UDTFZScore;
import org.apache.iotdb.library.dprofile.util.Resampler;
import org.apache.iotdb.library.dquality.UDTFCompleteness;
import org.apache.iotdb.library.dquality.UDTFConsistency;
import org.apache.iotdb.library.dquality.UDTFTimeliness;
import org.apache.iotdb.library.dquality.UDTFValidity;
import org.apache.iotdb.library.drepair.UDTFTimestampRepair;
import org.apache.iotdb.library.drepair.UDTFValueFill;
import org.apache.iotdb.library.drepair.UDTFValueRepair;
import org.apache.iotdb.library.frequency.UDFEnvelopeAnalysis;
import org.apache.iotdb.library.frequency.UDTFConv;
import org.apache.iotdb.library.frequency.UDTFDWT;
import org.apache.iotdb.library.frequency.UDTFDeconv;
import org.apache.iotdb.library.frequency.UDTFFFT;
import org.apache.iotdb.library.frequency.UDTFHighPass;
import org.apache.iotdb.library.frequency.UDTFIDWT;
import org.apache.iotdb.library.frequency.UDTFIFFT;
import org.apache.iotdb.library.frequency.UDTFLowPass;
import org.apache.iotdb.library.frequency.util.DWTUtil;
import org.apache.iotdb.library.series.UDTFConsecutiveSequences;
import org.apache.iotdb.library.series.UDTFConsecutiveWindows;
import org.apache.iotdb.library.string.UDTFRegexMatch;
import org.apache.iotdb.library.string.UDTFRegexReplace;
import org.apache.iotdb.library.string.UDTFRegexSplit;
import org.apache.iotdb.library.string.UDTFStrReplace;
import org.apache.iotdb.library.util.BooleanCircularQueue;
import org.apache.iotdb.library.util.CircularQueue;
import org.apache.iotdb.library.util.DoubleCircularQueue;
import org.apache.iotdb.library.util.LongCircularQueue;
import org.apache.iotdb.library.util.Util;
import org.apache.iotdb.udf.api.UDTF;
import org.apache.iotdb.udf.api.access.Row;
import org.apache.iotdb.udf.api.access.RowIterator;
import org.apache.iotdb.udf.api.access.RowWindow;
import org.apache.iotdb.udf.api.collector.PointCollector;
import org.apache.iotdb.udf.api.customizer.config.UDTFConfigurations;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameterValidator;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameters;
import org.apache.iotdb.udf.api.customizer.strategy.SlidingSizeWindowAccessStrategy;
import org.apache.iotdb.udf.api.exception.UDFAttributeNotProvidedException;
import org.apache.iotdb.udf.api.exception.UDFException;
import org.apache.iotdb.udf.api.exception.UDFInputSeriesDataTypeNotValidException;
import org.apache.iotdb.udf.api.exception.UDFParameterNotValidException;
import org.apache.iotdb.udf.api.type.Binary;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.read.common.block.column.BinaryColumnBuilder;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class UDFWindowAndQueueTest {

  @Test
  public void testKSigmaDefaultWindowIsConsistent() throws Exception {
    UDTFKSigma kSigma = new UDTFKSigma();
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());

    kSigma.validate(new UDFParameterValidator(parameters));
    kSigma.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));

    Assert.assertEquals(10000, getWindowSize(kSigma));
  }

  @Test
  public void testKSigmaExplicitWindowOverridesDefault() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("window", "3");

    UDTFKSigma kSigma = new UDTFKSigma();
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);

    kSigma.validate(new UDFParameterValidator(parameters));
    kSigma.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));

    Assert.assertEquals(3, getWindowSize(kSigma));
  }

  @Test
  public void testKSigmaDefaultWindowMatchesAnomalyITExpectation() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("k", "1.0");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    UDTFKSigma kSigma = new UDTFKSigma();
    RecordingPointCollector collector = new RecordingPointCollector();

    kSigma.validate(new UDFParameterValidator(parameters));
    kSigma.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    double[] values = {0, 50, 100, 150, 200, 200, 200, 200, 200, 200, 150, 100, 50, 0};
    for (int i = 0; i < values.length; i++) {
      kSigma.transform(new DoubleRow((i + 1) * 100L, values[i]), collector);
    }
    kSigma.terminate(collector);

    Assert.assertEquals(Arrays.asList(100L, 200L, 1300L, 1400L), collector.timestamps);
    Assert.assertEquals(Arrays.asList(0.0, 50.0, 50.0, 0.0), collector.values);
  }

  @Test
  public void testKSigmaHandlesLargeCommonOffsets() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Map.of("k", "1", "window", "3"));
    UDTFKSigma kSigma = new UDTFKSigma();
    RecordingPointCollector collector = new RecordingPointCollector();

    kSigma.validate(new UDFParameterValidator(parameters));
    kSigma.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    kSigma.transform(new DoubleRow(1, 1e12), collector);
    kSigma.transform(new DoubleRow(2, 1e12 + 1), collector);
    kSigma.transform(new DoubleRow(3, 1e12 + 10), collector);

    Assert.assertEquals(Collections.singletonList(3L), collector.timestamps);
    Assert.assertEquals(Collections.singletonList(1e12 + 10), collector.values);
  }

  @Test
  public void testKSigmaHandlesExtremeFiniteWindow() throws Exception {
    UDFParameters parameters =
        createSingleDoubleSeriesParameters(Map.of("k", "0.5", "window", "3"));
    UDTFKSigma kSigma = new UDTFKSigma();
    RecordingPointCollector collector = new RecordingPointCollector();

    kSigma.validate(new UDFParameterValidator(parameters));
    kSigma.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    kSigma.transform(new DoubleRow(1, Double.MAX_VALUE), collector);
    kSigma.transform(new DoubleRow(2, -Double.MAX_VALUE), collector);
    kSigma.transform(new DoubleRow(3, Double.MAX_VALUE), collector);

    Assert.assertEquals(Arrays.asList(1L, 2L, 3L), collector.timestamps);
    Assert.assertEquals(
        Arrays.asList(Double.MAX_VALUE, -Double.MAX_VALUE, Double.MAX_VALUE), collector.values);
  }

  @Test
  public void testKSigmaUpdatesScaledStatisticsForSlidingExtremeValues() throws Exception {
    UDFParameters parameters =
        createSingleDoubleSeriesParameters(Map.of("k", "0.5", "window", "3"));
    UDTFKSigma kSigma = new UDTFKSigma();
    RecordingPointCollector collector = new RecordingPointCollector();

    kSigma.validate(new UDFParameterValidator(parameters));
    kSigma.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    kSigma.transform(new DoubleRow(1, Double.MAX_VALUE), collector);
    kSigma.transform(new DoubleRow(2, -Double.MAX_VALUE), collector);
    kSigma.transform(new DoubleRow(3, Double.MAX_VALUE), collector);
    List<Long> expectedTimestamps = new ArrayList<>();
    List<Double> expectedValues = new ArrayList<>();
    expectedTimestamps.add(1L);
    expectedTimestamps.add(2L);
    expectedTimestamps.add(3L);
    expectedValues.add(Double.MAX_VALUE);
    expectedValues.add(-Double.MAX_VALUE);
    expectedValues.add(Double.MAX_VALUE);
    for (int i = 0; i < 500; i++) {
      double value = i % 2 == 0 ? -Double.MAX_VALUE : Double.MAX_VALUE;
      kSigma.transform(new DoubleRow(i + 4L, value), collector);
      expectedTimestamps.add(i + 4L);
      expectedValues.add(value);
    }

    for (int i = 0; i < 3; i++) {
      kSigma.transform(new DoubleRow(i + 504L, 0.0), collector);
    }
    expectedTimestamps.add(505L);
    expectedValues.add(0.0);
    kSigma.transform(new DoubleRow(507, 0.0), collector);
    kSigma.transform(new DoubleRow(508, 0.0), collector);
    kSigma.transform(new DoubleRow(509, 100.0), collector);
    expectedTimestamps.add(509L);
    expectedValues.add(100.0);

    Assert.assertEquals(expectedTimestamps, collector.timestamps);
    Assert.assertEquals(expectedValues, collector.values);
  }

  @Test
  public void testMvAvgUsesRunningWindowSum() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("window", "3");

    UDTFMvAvg mvAvg = new UDTFMvAvg();
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    RecordingPointCollector collector = new RecordingPointCollector();

    mvAvg.validate(new UDFParameterValidator(parameters));
    mvAvg.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    mvAvg.transform(new DoubleRow(1, 1.0), collector);
    mvAvg.transform(new DoubleRow(2, 2.0), collector);
    mvAvg.transform(new DoubleRow(3, 3.0), collector);
    mvAvg.transform(new DoubleRow(4, 4.0), collector);

    Assert.assertEquals(Arrays.asList(3L, 4L), collector.timestamps);
    Assert.assertEquals(2.0, collector.values.get(0), 0.0);
    Assert.assertEquals(3.0, collector.values.get(1), 0.0);
  }

  @Test
  public void testMvAvgInvalidRowsDoNotShrinkWindow() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("window", "3");

    UDTFMvAvg mvAvg = new UDTFMvAvg();
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    RecordingPointCollector collector = new RecordingPointCollector();

    mvAvg.validate(new UDFParameterValidator(parameters));
    mvAvg.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    mvAvg.transform(new DoubleRow(1, 1.0), collector);
    mvAvg.transform(new DoubleRow(2, 2.0), collector);
    mvAvg.transform(new DoubleRow(3, Double.NaN), collector);
    mvAvg.transform(nullDoubleRow(4), collector);
    mvAvg.transform(new DoubleRow(5, 3.0), collector);

    Assert.assertEquals(Collections.singletonList(5L), collector.timestamps);
    Assert.assertEquals(2.0, collector.values.get(0), 0.0);
  }

  @Test
  public void testMvAvgRecoversAfterOverflowLeavesWindow() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Map.of("window", "2"));
    UDTFMvAvg mvAvg = new UDTFMvAvg();
    RecordingPointCollector collector = new RecordingPointCollector();

    mvAvg.validate(new UDFParameterValidator(parameters));
    mvAvg.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    mvAvg.transform(new DoubleRow(1, Double.MAX_VALUE), collector);
    mvAvg.transform(new DoubleRow(2, Double.MAX_VALUE), collector);
    mvAvg.transform(new DoubleRow(3, 0.0), collector);
    mvAvg.transform(new DoubleRow(4, 2.0), collector);
    mvAvg.transform(new DoubleRow(5, 4.0), collector);

    Assert.assertEquals(Arrays.asList(2L, 3L, 4L, 5L), collector.timestamps);
    Assert.assertEquals(
        Arrays.asList(Double.MAX_VALUE, Double.MAX_VALUE / 2, 1.0, 3.0), collector.values);
  }

  @Test
  public void testMvAvgPreservesSmallValuesAfterLargeValuesLeaveWindow() throws Exception {
    for (double large : new double[] {1e16, Double.MAX_VALUE, -Double.MAX_VALUE}) {
      UDFParameters parameters = createSingleDoubleSeriesParameters(Map.of("window", "2"));
      UDTFMvAvg mvAvg = new UDTFMvAvg();
      RecordingPointCollector collector = new RecordingPointCollector();
      mvAvg.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
      mvAvg.transform(new DoubleRow(1, large), collector);
      mvAvg.transform(new DoubleRow(2, large), collector);
      mvAvg.transform(new DoubleRow(3, 1), collector);
      mvAvg.transform(new DoubleRow(4, 1), collector);
      mvAvg.transform(new DoubleRow(5, 3), collector);

      Assert.assertEquals(
          Long.valueOf(4), collector.timestamps.get(collector.timestamps.size() - 2));
      Assert.assertEquals(1.0, collector.values.get(collector.values.size() - 2), 0);
      Assert.assertEquals(2.0, collector.values.get(collector.values.size() - 1), 0);
    }
  }

  @Test
  public void testMvAvgRecoversAfterCompensationLosesSmallValues() throws Exception {
    for (double sign : new double[] {1, -1}) {
      UDFParameters parameters = createSingleDoubleSeriesParameters(Map.of("window", "3"));
      UDTFMvAvg mvAvg = new UDTFMvAvg();
      RecordingPointCollector collector = new RecordingPointCollector();
      mvAvg.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
      double[] values = {sign * 1e300, sign * 1e150, 1, 1, 1, 3};
      for (int i = 0; i < values.length; i++) {
        mvAvg.transform(new DoubleRow(i + 1, values[i]), collector);
      }

      Assert.assertEquals(Arrays.asList(3L, 4L, 5L, 6L), collector.timestamps);
      Assert.assertEquals(1.0, collector.values.get(2), 0);
      Assert.assertEquals(5.0 / 3, collector.values.get(3), 0);

      collector.timestamps.clear();
      collector.values.clear();
      mvAvg.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
      for (int i = 1; i <= 3; i++) {
        mvAvg.transform(new DoubleRow(i, i), collector);
      }
      Assert.assertEquals(Collections.singletonList(3L), collector.timestamps);
      Assert.assertEquals(Collections.singletonList(2.0), collector.values);
    }
  }

  @Test
  public void testLOFSkipsNullRowsWithoutReadingCompressedIndex() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("k", "1");

    UDTFLOF lof = new UDTFLOF();
    UDFParameters parameters =
        new UDFParameters(
            Arrays.asList("s1", "s2"), Arrays.asList(Type.DOUBLE, Type.DOUBLE), attributes);
    RecordingPointCollector collector = new RecordingPointCollector();

    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    lof.transform(
        new SimpleRowWindow(
            new DoubleRow(1, new double[] {0.0, 0.0}, new boolean[] {false, false}),
            new DoubleRow(2, new double[] {0.0, 0.0}, new boolean[] {true, true}),
            new DoubleRow(3, new double[] {10.0, 10.0}, new boolean[] {false, false}),
            new DoubleRow(4, new double[] {20.0, 20.0}, new boolean[] {false, false})),
        collector);

    Assert.assertEquals(Arrays.asList(1L, 3L, 4L), collector.timestamps);
    Assert.assertEquals(3, collector.values.size());
  }

  @Test
  public void testLOFSkipsInvalidRows() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("k", "1");
    UDTFLOF lof = new UDTFLOF();
    UDFParameters parameters =
        new UDFParameters(
            Arrays.asList("s1", "s2"), Arrays.asList(Type.DOUBLE, Type.DOUBLE), attributes);
    RecordingPointCollector collector = new RecordingPointCollector();

    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    lof.transform(
        new SimpleRowWindow(
            new DoubleRow(1, new double[] {0.0, 0.0}, new boolean[] {false, false}),
            new DoubleRow(2, new double[] {Double.NaN, 0.0}, new boolean[] {false, false}),
            new DoubleRow(3, new double[] {10.0, 10.0}, new boolean[] {false, false}),
            new DoubleRow(4, new double[] {20.0, 20.0}, new boolean[] {false, false}),
            new DoubleRow(
                5, new double[] {Double.POSITIVE_INFINITY, 1.0}, new boolean[] {false, false})),
        collector);

    Assert.assertEquals(Arrays.asList(1L, 3L, 4L), collector.timestamps);
    Assert.assertEquals(3, collector.values.size());
    for (double value : collector.values) {
      Assert.assertTrue(Double.isFinite(value));
    }
  }

  @Test
  public void testLOFUsesKNearestNeighborsForDensityAndRatio() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Map.of("k", "1", "window", "4"));
    UDTFLOF lof = new UDTFLOF();
    RecordingPointCollector collector = new RecordingPointCollector();

    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    lof.transform(
        new SimpleRowWindow(
            new DoubleRow(1, 0), new DoubleRow(2, 1), new DoubleRow(3, 2), new DoubleRow(4, 3)),
        collector);

    Assert.assertEquals(Arrays.asList(1L, 2L, 3L, 4L), collector.timestamps);
    for (double value : collector.values) {
      Assert.assertEquals(1.0, value, 1e-12);
    }
  }

  @Test
  public void testLOFSeriesUsesOlderNearestVectorsAcrossAccessWindows() throws Exception {
    UDFParameters parameters =
        createSingleDoubleSeriesParameters(Map.of("method", "series", "window", "1", "k", "2"));
    UDTFLOF lof = new UDTFLOF();
    RecordingPointCollector collector = new RecordingPointCollector();

    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    lof.transform(
        new SimpleRowWindow(
            new DoubleRow(1, 0.0),
            new DoubleRow(2, 0.1),
            new DoubleRow(3, 100.0),
            new DoubleRow(4, 100.0)),
        collector);
    lof.transform(new SimpleRowWindow(new DoubleRow(5, 0.2)), collector);

    Assert.assertEquals(Arrays.asList(3L, 4L, 5L), collector.timestamps);
    Assert.assertEquals(Long.valueOf(5), collector.timestamps.get(2));
    Assert.assertEquals(0.875, collector.values.get(2), 1e-12);
  }

  @Test
  public void testLOFSeriesFirstScoreUsesOnlyPastVectorsAndCurrentVector() throws Exception {
    UDFParameters parameters =
        createSingleDoubleSeriesParameters(Map.of("method", "series", "window", "1", "k", "2"));
    UDTFLOF lof = new UDTFLOF();
    RecordingPointCollector collector = new RecordingPointCollector();

    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    lof.transform(
        new SimpleRowWindow(new DoubleRow(1, 0), new DoubleRow(2, 0.1), new DoubleRow(3, 100)),
        collector);

    Assert.assertEquals(Collections.singletonList(3L), collector.timestamps);
    Assert.assertEquals(0.99975, collector.values.get(0), 1e-12);
  }

  @Test
  public void testLOFRejectsNeighborGraphOverMemoryLimit() throws Exception {
    UDFParameters parameters =
        createSingleDoubleSeriesParameters(Map.of("k", "9999", "window", "10000"));
    UDTFLOF lof = new UDTFLOF();
    RecordingPointCollector collector = new RecordingPointCollector();
    Row[] rows = new Row[10000];
    for (int i = 0; i < rows.length; i++) {
      rows[i] = new DoubleRow(i, i);
    }

    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    Assert.assertThrows(
        UDFException.class, () -> lof.transform(new SimpleRowWindow(rows), collector));
  }

  @Test
  public void testLOFDefaultWindowHandlesTenThousandVectors() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Map.of("k", "1"));
    UDTFLOF lof = new UDTFLOF();
    RecordingPointCollector collector = new RecordingPointCollector();
    Row[] rows = new Row[10000];
    for (int i = 0; i < rows.length; i++) {
      rows[i] = new DoubleRow(i, i);
    }

    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    lof.transform(new SimpleRowWindow(rows), collector);

    Assert.assertEquals(rows.length, collector.values.size());
    assertAllValuesFinite(collector);
  }

  @Test
  public void testLOFDefaultsHandleFullWindow() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDTFLOF lof = new UDTFLOF();
    UDTFConfigurations configurations = new UDTFConfigurations(ZoneId.systemDefault());
    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, configurations);
    SlidingSizeWindowAccessStrategy strategy =
        (SlidingSizeWindowAccessStrategy) configurations.getAccessStrategy();
    Assert.assertEquals(10000, strategy.getWindowSize());

    Row[] rows = new Row[strategy.getWindowSize()];
    for (int i = 0; i < rows.length; i++) {
      // Isolate the first four points so each has the other three as its nearest neighbors.
      rows[i] = new DoubleRow(i, i < 4 ? i : i + 10);
    }
    RecordingPointCollector collector = new RecordingPointCollector();
    lof.transform(new SimpleRowWindow(rows), collector);

    Assert.assertEquals(rows.length, collector.values.size());
    assertAllValuesFinite(collector);
    Assert.assertEquals(11.0 / 12, collector.values.get(0), 1e-12);
  }

  @Test
  public void testLOFSupportsFourNeighborsAtDefaultWindow() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Map.of("k", "4"));
    UDTFLOF lof = new UDTFLOF();
    UDTFConfigurations configurations = new UDTFConfigurations(ZoneId.systemDefault());
    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, configurations);
    Assert.assertEquals(
        10000,
        ((SlidingSizeWindowAccessStrategy) configurations.getAccessStrategy()).getWindowSize());

    Row[] rows = new Row[10000];
    for (int i = 0; i < rows.length; i++) {
      rows[i] = new DoubleRow(i, i);
    }
    RecordingPointCollector collector = new RecordingPointCollector();
    lof.transform(new SimpleRowWindow(rows), collector);

    Assert.assertEquals(rows.length, collector.values.size());
    assertAllValuesFinite(collector);
  }

  @Test
  public void testLOFSupportsTwoSeriesAtDefaultWindow() throws Exception {
    UDFParameters parameters =
        new UDFParameters(
            Arrays.asList("s1", "s2"),
            Arrays.asList(Type.DOUBLE, Type.DOUBLE),
            Collections.emptyMap());
    UDTFLOF lof = new UDTFLOF();
    UDTFConfigurations configurations = new UDTFConfigurations(ZoneId.systemDefault());
    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, configurations);
    Assert.assertEquals(
        10000,
        ((SlidingSizeWindowAccessStrategy) configurations.getAccessStrategy()).getWindowSize());

    Row[] rows = new Row[10000];
    for (int i = 0; i < rows.length; i++) {
      rows[i] =
          new DoubleRow(i, new double[] {(double) i, (double) i}, new boolean[] {false, false});
    }
    RecordingPointCollector collector = new RecordingPointCollector();
    lof.transform(new SimpleRowWindow(rows), collector);

    Assert.assertEquals(rows.length, collector.values.size());
    assertAllValuesFinite(collector);
  }

  @Test
  public void testLOFDefaultRejectsExcessiveDistanceWorkBeforeAllocatingVectors() throws Exception {
    int dimensions = 700;
    List<String> seriesNames = new ArrayList<>();
    List<Type> dataTypes = new ArrayList<>();
    for (int column = 0; column < dimensions; column++) {
      seriesNames.add("s" + column);
      dataTypes.add(Type.DOUBLE);
    }
    UDFParameters parameters =
        new UDFParameters(seriesNames, dataTypes, Map.of("k", "3", "window", "10000"));
    UDTFLOF lof = new UDTFLOF();
    RecordingPointCollector collector = new RecordingPointCollector();
    double[] values = new double[dimensions];
    boolean[] nulls = new boolean[dimensions];
    Row[] rows = new Row[10000];
    for (int row = 0; row < rows.length; row++) {
      rows[row] = new DoubleRow(row, values, nulls);
    }

    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    Assert.assertThrows(
        UDFException.class, () -> lof.transform(new SimpleRowWindow(rows), collector));
    Assert.assertTrue(collector.timestamps.isEmpty());
  }

  @Test
  public void testLOFDefaultRejectsExcessiveNeighborHeapWork() throws Exception {
    UDFParameters parameters =
        createSingleDoubleSeriesParameters(Map.of("k", "500", "window", "10000"));
    UDTFLOF lof = new UDTFLOF();
    RecordingPointCollector collector = new RecordingPointCollector();
    Row[] rows = new Row[10000];
    for (int i = 0; i < rows.length; i++) {
      rows[i] = new DoubleRow(i, i);
    }

    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    Assert.assertThrows(
        UDFException.class, () -> lof.transform(new SimpleRowWindow(rows), collector));
    Assert.assertTrue(collector.timestamps.isEmpty());
  }

  @Test
  public void testLOFSeriesTailRequiresMoreVectorsThanK() throws Exception {
    UDTFLOF lof = new UDTFLOF();
    UDFParameters parameters =
        createSingleDoubleSeriesParameters(Map.of("method", "series", "window", "3", "k", "2"));
    UDTFConfigurations configurations = new UDTFConfigurations(ZoneId.systemDefault());
    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, configurations);
    SlidingSizeWindowAccessStrategy strategy =
        (SlidingSizeWindowAccessStrategy) configurations.getAccessStrategy();
    Assert.assertEquals(10000, strategy.getWindowSize());
    Assert.assertEquals(strategy.getWindowSize(), strategy.getSlidingStep());

    for (Row[] rows :
        new Row[][] {
          {new DoubleRow(10000, 1), new DoubleRow(10001, 2)},
          {
            new DoubleRow(10000, 1),
            new DoubleRow(10001, 2),
            new DoubleRow(10002, 3),
            new DoubleRow(10003, 4)
          },
          {
            new DoubleRow(10000, 1),
            nullDoubleRow(10001),
            new DoubleRow(10002, 2),
            new DoubleRow(10003, 3),
            new DoubleRow(10004, 4)
          }
        }) {
      RecordingPointCollector collector = new RecordingPointCollector();
      lof.beforeStart(parameters, configurations);
      lof.transform(new SimpleRowWindow(rows), collector);
      Assert.assertTrue(collector.timestamps.isEmpty());
    }

    RecordingPointCollector collector = new RecordingPointCollector();
    lof.beforeStart(parameters, configurations);
    lof.transform(
        new SimpleRowWindow(
            new DoubleRow(10000, 1),
            new DoubleRow(10001, 2),
            new DoubleRow(10002, 3),
            new DoubleRow(10003, 4),
            new DoubleRow(10004, 5)),
        collector);
    Assert.assertEquals(Collections.singletonList(10002L), collector.timestamps);
    assertAllValuesFinite(collector);
  }

  @Test
  public void testLOFSeriesWindowKeepsBatchSizeAndSkipsInvalidRows() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("k", "1");
    attributes.put("method", "series");
    attributes.put("window", "5");
    UDTFLOF lof = new UDTFLOF();
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    RecordingPointCollector collector = new RecordingPointCollector();
    UDTFConfigurations configurations = new UDTFConfigurations(ZoneId.systemDefault());

    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, configurations);
    Assert.assertEquals(
        10000,
        ((SlidingSizeWindowAccessStrategy) configurations.getAccessStrategy()).getWindowSize());
    lof.transform(
        new SimpleRowWindow(
            new DoubleRow(1, 1.0),
            new DoubleRow(2, Double.NaN),
            new DoubleRow(3, 2.0),
            new DoubleRow(4, 3.0),
            new DoubleRow(5, Double.POSITIVE_INFINITY),
            new DoubleRow(6, 4.0),
            new DoubleRow(7, 5.0),
            new DoubleRow(8, 6.0),
            new DoubleRow(9, 7.0)),
        collector);

    Assert.assertEquals(Arrays.asList(3L, 4L), collector.timestamps);
    Assert.assertEquals(2, collector.values.size());
    for (double value : collector.values) {
      Assert.assertTrue(Double.isFinite(value));
    }
  }

  @Test
  public void testLOFSeriesLargeEmbeddingWindowStillHasEnoughNeighbors() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("k", "3");
    attributes.put("method", "series");
    attributes.put("window", "9998");
    UDTFLOF lof = new UDTFLOF();
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    RecordingPointCollector collector = new RecordingPointCollector();
    UDTFConfigurations configurations = new UDTFConfigurations(ZoneId.systemDefault());

    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, configurations);
    Assert.assertEquals(
        10001,
        ((SlidingSizeWindowAccessStrategy) configurations.getAccessStrategy()).getWindowSize());

    Row[] rows = new Row[10001];
    for (int i = 0; i < rows.length; i++) {
      rows[i] = new DoubleRow(i, (double) i);
    }
    lof.transform(new SimpleRowWindow(rows), collector);

    Assert.assertEquals(Collections.singletonList(3L), collector.timestamps);
    Assert.assertEquals(1, collector.values.size());
    for (double value : collector.values) {
      Assert.assertTrue(Double.isFinite(value));
    }

    lof.transform(new SimpleRowWindow(new DoubleRow(10001, 10001.0)), collector);
    Assert.assertEquals(Arrays.asList(3L, 4L), collector.timestamps);
    assertAllValuesFinite(collector);
  }

  @Test
  public void testLOFSeriesRejectsExcessiveBatchWorkBeforeEmitting() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("k", "3");
    attributes.put("method", "series");
    attributes.put("window", "10000");
    UDTFLOF lof = new UDTFLOF();
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    RecordingPointCollector collector = new RecordingPointCollector();

    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    Row[] firstBatch = new Row[10003];
    Row[] secondBatch = new Row[10003];
    for (int i = 0; i < firstBatch.length; i++) {
      firstBatch[i] = new DoubleRow(i, i);
      secondBatch[i] = new DoubleRow(i + firstBatch.length, i + firstBatch.length);
    }

    lof.transform(new SimpleRowWindow(firstBatch), collector);
    Assert.assertEquals(Collections.singletonList(3L), collector.timestamps);
    Assert.assertThrows(
        UDFException.class, () -> lof.transform(new SimpleRowWindow(secondBatch), collector));
    Assert.assertEquals(Collections.singletonList(3L), collector.timestamps);
  }

  @Test
  public void testLOFSeriesRejectsLargeBatchBeforeReadingRows() throws Exception {
    UDFParameters parameters =
        createSingleDoubleSeriesParameters(
            Map.of("method", "series", "window", "2000000", "k", "3"));
    UDTFLOF lof = new UDTFLOF();
    RecordingPointCollector collector = new RecordingPointCollector();

    lof.validate(new UDFParameterValidator(parameters));
    lof.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    RowWindow rowWindow =
        (RowWindow)
            Proxy.newProxyInstance(
                RowWindow.class.getClassLoader(),
                new Class<?>[] {RowWindow.class},
                (proxy, method, arguments) -> {
                  if ("windowSize".equals(method.getName())) {
                    return 2_000_003;
                  }
                  throw new AssertionError("Rows must not be read before the memory preflight");
                });

    Assert.assertThrows(UDFException.class, () -> lof.transform(rowWindow, collector));
    Assert.assertTrue(collector.timestamps.isEmpty());
  }

  @Test
  public void testLOFValidatesAllInputSeriesTypes() {
    UDFParameters parameters =
        new UDFParameters(
            Arrays.asList("s1", "s2"),
            Arrays.asList(Type.DOUBLE, Type.TEXT),
            Collections.emptyMap());

    Assert.assertThrows(
        UDFInputSeriesDataTypeNotValidException.class,
        () -> new UDTFLOF().validate(new UDFParameterValidator(parameters)));
  }

  @Test
  public void testDeconvAcceptsQuotientResult() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("result", "quotient");

    UDTFDeconv deconv = new UDTFDeconv();
    UDFParameters parameters = createTwoDoubleSeriesParameters(attributes);

    deconv.validate(new UDFParameterValidator(parameters));
    deconv.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
  }

  @Test
  public void testConvIgnoresEmptyEffectiveInput() throws Exception {
    UDTFConv conv = new UDTFConv();
    UDFParameters parameters = createTwoDoubleSeriesParameters(Collections.emptyMap());
    RecordingPointCollector collector = new RecordingPointCollector();

    conv.validate(new UDFParameterValidator(parameters));
    conv.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    conv.transform(
        new DoubleRow(1, new double[] {0.0, 0.0}, new boolean[] {true, true}), collector);
    conv.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  @Test
  public void testDeconvHandlesEmptyInputAndZeroDivisor() throws Exception {
    UDTFDeconv deconv = new UDTFDeconv();
    UDFParameters parameters = createTwoDoubleSeriesParameters(Collections.emptyMap());
    RecordingPointCollector collector = new RecordingPointCollector();

    deconv.validate(new UDFParameterValidator(parameters));
    deconv.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    deconv.transform(
        new DoubleRow(1, new double[] {0.0, 0.0}, new boolean[] {true, true}), collector);
    deconv.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());

    deconv.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    deconv.transform(
        new DoubleRow(1, new double[] {1.0, 0.0}, new boolean[] {false, false}), collector);
    Assert.assertThrows(ArithmeticException.class, () -> deconv.terminate(collector));

    deconv.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    deconv.transform(
        new DoubleRow(1, new double[] {4.0, 2.0}, new boolean[] {false, false}), collector);
    deconv.transform(
        new DoubleRow(2, new double[] {6.0, 0.0}, new boolean[] {false, false}), collector);
    deconv.terminate(collector);

    Assert.assertEquals(Arrays.asList(0L, 1L), collector.timestamps);
    Assert.assertEquals(2.0, collector.values.get(0), 0.0);
    Assert.assertEquals(3.0, collector.values.get(1), 0.0);
  }

  @Test
  public void testConsecutiveSequencesIgnoresShortAutoGapWindow() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    RecordingPointCollector collector = new RecordingPointCollector();

    UDTFConsecutiveSequences sequences = new UDTFConsecutiveSequences();
    sequences.validate(new UDFParameterValidator(parameters));
    sequences.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    sequences.transform(new DoubleRow(1, 1.0), collector);
    sequences.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  @Test
  public void testRangeRequiresBoundsAndValidatesOrder() {
    UDTFRange range = new UDTFRange();

    Assert.assertThrows(
        UDFAttributeNotProvidedException.class,
        () ->
            range.validate(
                new UDFParameterValidator(
                    createSingleDoubleSeriesParameters(Collections.emptyMap()))));

    Map<String, String> attributes = new HashMap<>();
    attributes.put("lower_bound", "2");
    attributes.put("upper_bound", "1");
    Assert.assertThrows(
        UDFParameterNotValidException.class,
        () ->
            range.validate(
                new UDFParameterValidator(createSingleDoubleSeriesParameters(attributes))));
  }

  @Test
  public void testStreamModeRequiresExplicitParameters() {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("compute", "stream");

    Assert.assertThrows(
        UDFAttributeNotProvidedException.class,
        () ->
            new UDTFMinMax()
                .validate(
                    new UDFParameterValidator(createSingleDoubleSeriesParameters(attributes))));
    Assert.assertThrows(
        UDFAttributeNotProvidedException.class,
        () ->
            new UDTFZScore()
                .validate(
                    new UDFParameterValidator(createSingleDoubleSeriesParameters(attributes))));
    Assert.assertThrows(
        UDFAttributeNotProvidedException.class,
        () ->
            new UDTFIQR()
                .validate(
                    new UDFParameterValidator(createSingleDoubleSeriesParameters(attributes))));
  }

  @Test
  public void testNonFiniteNumericParametersAreRejected() {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("lower_bound", "-Infinity");
    attributes.put("upper_bound", "Infinity");
    assertInvalidSingleDoubleParameters(new UDTFRange(), attributes);

    attributes = new HashMap<>();
    attributes.put("min", "-Infinity");
    attributes.put("max", "Infinity");
    assertInvalidSingleDoubleParameters(new UDTFHistogram(), attributes);

    attributes = new HashMap<>();
    attributes.put("compute", "stream");
    attributes.put("q1", "-Infinity");
    attributes.put("q3", "Infinity");
    assertInvalidSingleDoubleParameters(new UDTFIQR(), attributes);

    attributes = new HashMap<>();
    attributes.put("compute", "stream");
    attributes.put("min", "-Infinity");
    attributes.put("max", "Infinity");
    assertInvalidSingleDoubleParameters(new UDTFMinMax(), attributes);

    attributes = new HashMap<>();
    attributes.put("compute", "stream");
    attributes.put("avg", "Infinity");
    attributes.put("sd", "1");
    assertInvalidSingleDoubleParameters(new UDTFZScore(), attributes);

    attributes = new HashMap<>();
    attributes.put("k", "Infinity");
    assertInvalidSingleDoubleParameters(new UDTFKSigma(), attributes);

    attributes = new HashMap<>();
    attributes.put("r", "Infinity");
    assertInvalidSingleDoubleParameters(new UDTFOutlier(), attributes);

    attributes = new HashMap<>();
    attributes.put("len", "NaN");
    assertInvalidSingleDoubleParameters(new UDTFTwoSidedFilter(), attributes);

    attributes = new HashMap<>();
    attributes.put("error", "Infinity");
    assertInvalidSingleDoubleParameters(new UDTFSegment(), attributes);

    attributes = new HashMap<>();
    attributes.put("threshold", "Infinity");
    assertInvalidSingleDoubleParameters(new UDTFPtnSym(), attributes);

    attributes = new HashMap<>();
    attributes.put("sigma", "Infinity");
    assertInvalidSingleDoubleParameters(new UDTFValueRepair(), attributes);

    attributes = new HashMap<>();
    attributes.put("frequency", "Infinity");
    assertInvalidSingleDoubleParameters(new UDFEnvelopeAnalysis(), attributes);

    attributes = new HashMap<>();
    attributes.put("coef", "NaN,1");
    assertInvalidSingleDoubleParameters(new UDTFDWT(), attributes);
    assertInvalidSingleDoubleParameters(new UDTFIDWT(), attributes);
  }

  @Test
  public void testRuntimeMethodParametersAreValidated() {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("method", "unknown");
    assertInvalidSingleDoubleParameters(new UDTFValueFill(), attributes);
    assertInvalidSingleDoubleParameters(new UDTFValueRepair(), attributes);
    assertInvalidSingleDoubleParameters(new UDTFTimestampRepair(), attributes);
    assertInvalidSingleDoubleParameters(new UDTFLOF(), attributes);

    attributes = new HashMap<>();
    attributes.put("k", "0");
    assertInvalidSingleDoubleParameters(new UDTFLOF(), attributes);

    attributes = new HashMap<>();
    attributes.put("window", "0");
    assertInvalidSingleDoubleParameters(new UDTFLOF(), attributes);
  }

  @Test
  public void testParseTimeRejectsNonFiniteDurations() {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());

    Assert.assertThrows(
        IllegalArgumentException.class, () -> Util.parseTime("Infinityms", parameters));
    Assert.assertThrows(IllegalArgumentException.class, () -> Util.parseTime("NaNs", parameters));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> Util.parseTime("1e100ms", parameters));
    Assert.assertEquals(Long.MAX_VALUE, Util.parseTime("9223372036854775807ms", parameters));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> Util.parseTime("9223372036854775808ms", parameters));
    Assert.assertEquals(Long.MIN_VALUE, Util.parseTime("-9223372036854775808ms", parameters));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> Util.parseTime("-9223372036854775809ms", parameters));
  }

  @Test
  public void testParseTimeKeepsUnitScaleAtAllTimestampPrecisions() {
    for (String precision : new String[] {"ms", "us", "ns"}) {
      long ticksPerSecond =
          "ns".equals(precision) ? 1_000_000_000L : "us".equals(precision) ? 1_000_000L : 1_000L;
      UDFParameters parameters =
          new UDFParameters(
              Collections.singletonList("s1"),
              Collections.singletonList(Type.DOUBLE),
              Collections.emptyMap(),
              Map.of("timestampPrecision", precision));
      Assert.assertEquals(ticksPerSecond, Util.parseTime("1s", parameters));
      Assert.assertEquals(ticksPerSecond * 60, Util.parseTime("1m", parameters));
      Assert.assertEquals(ticksPerSecond * 3600, Util.parseTime("1h", parameters));
      Assert.assertEquals(ticksPerSecond * 86400, Util.parseTime("1d", parameters));
    }
  }

  @Test
  public void testTimeParameterValidatorsRejectInvalidDurations() {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("unit", "Infinityms");
    assertInvalidSingleDoubleParameters(new UDAFIntegral(), attributes);

    attributes = new HashMap<>();
    attributes.put("gap", "NaNms");
    assertInvalidSingleDoubleParameters(new UDTFConsecutiveSequences(), attributes);

    attributes = new HashMap<>();
    attributes.put("gap", "1ms");
    attributes.put("length", "1e100ms");
    assertInvalidSingleDoubleParameters(new UDTFConsecutiveWindows(), attributes);

    attributes = new HashMap<>();
    attributes.put("every", "Infinityms");
    assertInvalidSingleDoubleParameters(new UDTFResample(), attributes);

    attributes = new HashMap<>();
    attributes.put("every", "1ms");
    attributes.put("start", "invalid datetime");
    assertInvalidSingleDoubleParameters(new UDTFResample(), attributes);

    attributes = new HashMap<>();
    attributes.put("interval", "Infinityms");
    assertInvalidTwoDoubleParameters(new UDTFIFFT(), attributes);

    attributes = new HashMap<>();
    attributes.put("interval", "1ms");
    attributes.put("start", "invalid datetime");
    assertInvalidTwoDoubleParameters(new UDTFIFFT(), attributes);
  }

  @Test
  public void testRowByRowNumericFunctionsSkipNullAndInvalidValues() throws Exception {
    UDFParameters defaultParameters = createSingleDoubleSeriesParameters(Collections.emptyMap());

    Map<String, String> rangeAttributes = new HashMap<>();
    rangeAttributes.put("lower_bound", "0");
    rangeAttributes.put("upper_bound", "10");
    UDFParameters rangeParameters = createSingleDoubleSeriesParameters(rangeAttributes);
    UDTFRange range = new UDTFRange();
    RecordingPointCollector rangeCollector = new RecordingPointCollector();
    range.validate(new UDFParameterValidator(rangeParameters));
    range.beforeStart(rangeParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    range.transform(nullDoubleRow(1), rangeCollector);
    range.transform(new DoubleRow(2, Double.NaN), rangeCollector);
    range.transform(new DoubleRow(3, Double.POSITIVE_INFINITY), rangeCollector);
    Assert.assertTrue(rangeCollector.timestamps.isEmpty());

    Map<String, String> histogramAttributes = new HashMap<>();
    histogramAttributes.put("min", "0");
    histogramAttributes.put("max", "10");
    histogramAttributes.put("count", "2");
    UDFParameters histogramParameters = createSingleDoubleSeriesParameters(histogramAttributes);
    UDTFHistogram histogram = new UDTFHistogram();
    RecordingPointCollector histogramCollector = new RecordingPointCollector();
    histogram.validate(new UDFParameterValidator(histogramParameters));
    histogram.beforeStart(histogramParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    histogram.transform(nullDoubleRow(1), histogramCollector);
    histogram.transform(new DoubleRow(2, Double.NaN), histogramCollector);
    histogram.transform(new DoubleRow(3, 8.0), histogramCollector);
    histogram.terminate(histogramCollector);
    Assert.assertEquals(Arrays.asList(0L, 1L), histogramCollector.timestamps);
    Assert.assertEquals(0.0, histogramCollector.values.get(0), 0.0);
    Assert.assertEquals(1.0, histogramCollector.values.get(1), 0.0);

    Map<String, String> iqrAttributes = new HashMap<>();
    iqrAttributes.put("compute", "stream");
    iqrAttributes.put("q1", "1");
    iqrAttributes.put("q3", "3");
    UDFParameters iqrParameters = createSingleDoubleSeriesParameters(iqrAttributes);
    UDTFIQR iqr = new UDTFIQR();
    RecordingPointCollector iqrCollector = new RecordingPointCollector();
    iqr.validate(new UDFParameterValidator(iqrParameters));
    iqr.beforeStart(iqrParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    iqr.transform(nullDoubleRow(1), iqrCollector);
    iqr.transform(new DoubleRow(2, Double.POSITIVE_INFINITY), iqrCollector);
    iqr.transform(new DoubleRow(3, 10.0), iqrCollector);
    Assert.assertEquals(Collections.singletonList(3L), iqrCollector.timestamps);
    Assert.assertEquals(10.0, iqrCollector.values.get(0), 0.0);

    Map<String, String> minMaxAttributes = new HashMap<>();
    minMaxAttributes.put("compute", "stream");
    minMaxAttributes.put("min", "0");
    minMaxAttributes.put("max", "10");
    UDFParameters minMaxParameters = createSingleDoubleSeriesParameters(minMaxAttributes);
    UDTFMinMax minMax = new UDTFMinMax();
    RecordingPointCollector minMaxCollector = new RecordingPointCollector();
    minMax.validate(new UDFParameterValidator(minMaxParameters));
    minMax.beforeStart(minMaxParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    minMax.transform(nullDoubleRow(1), minMaxCollector);
    minMax.transform(new DoubleRow(2, Double.NaN), minMaxCollector);
    minMax.transform(new DoubleRow(3, 5.0), minMaxCollector);
    Assert.assertEquals(Collections.singletonList(3L), minMaxCollector.timestamps);
    Assert.assertEquals(0.5, minMaxCollector.values.get(0), 0.0);

    Map<String, String> zScoreAttributes = new HashMap<>();
    zScoreAttributes.put("compute", "stream");
    zScoreAttributes.put("avg", "0");
    zScoreAttributes.put("sd", "2");
    UDFParameters zScoreParameters = createSingleDoubleSeriesParameters(zScoreAttributes);
    UDTFZScore zScore = new UDTFZScore();
    RecordingPointCollector zScoreCollector = new RecordingPointCollector();
    zScore.validate(new UDFParameterValidator(zScoreParameters));
    zScore.beforeStart(zScoreParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    zScore.transform(nullDoubleRow(1), zScoreCollector);
    zScore.transform(new DoubleRow(2, Double.NEGATIVE_INFINITY), zScoreCollector);
    zScore.transform(new DoubleRow(3, 4.0), zScoreCollector);
    Assert.assertEquals(Collections.singletonList(3L), zScoreCollector.timestamps);
    Assert.assertEquals(2.0, zScoreCollector.values.get(0), 0.0);

    UDTFKSigma kSigma = new UDTFKSigma();
    RecordingPointCollector kSigmaCollector = new RecordingPointCollector();
    kSigma.validate(new UDFParameterValidator(defaultParameters));
    kSigma.beforeStart(defaultParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    kSigma.transform(nullDoubleRow(1), kSigmaCollector);
    kSigma.transform(new DoubleRow(2, 1.0), kSigmaCollector);

    UDTFPACF pacf = new UDTFPACF();
    RecordingPointCollector pacfCollector = new RecordingPointCollector();
    pacf.validate(new UDFParameterValidator(defaultParameters));
    pacf.beforeStart(defaultParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    pacf.transform(nullDoubleRow(1), pacfCollector);
    pacf.transform(new DoubleRow(2, 1.0), pacfCollector);
    pacf.terminate(pacfCollector);
    Assert.assertEquals(Arrays.asList(1L, 2L), pacfCollector.timestamps);

    pacfCollector.timestamps.clear();
    pacfCollector.values.clear();
    pacf.beforeStart(defaultParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    pacf.transform(new DoubleRow(1, 1.0), pacfCollector);
    pacf.transform(new DoubleRow(2, 1.0), pacfCollector);
    pacf.transform(new DoubleRow(3, 1.0), pacfCollector);
    pacf.terminate(pacfCollector);
    Assert.assertEquals(Collections.singletonList(1L), pacfCollector.timestamps);
    Assert.assertEquals(1.0, pacfCollector.values.get(0), 0.0);

    UDTFSegment segment = new UDTFSegment();
    RecordingPointCollector segmentCollector = new RecordingPointCollector();
    segment.validate(new UDFParameterValidator(defaultParameters));
    segment.beforeStart(defaultParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    segment.transform(nullDoubleRow(1), segmentCollector);
    segment.transform(new DoubleRow(2, 1.0), segmentCollector);

    Map<String, String> splineAttributes = new HashMap<>();
    splineAttributes.put("points", "2");
    UDFParameters splineParameters = createSingleDoubleSeriesParameters(splineAttributes);
    UDTFSpline spline = new UDTFSpline();
    RecordingPointCollector splineCollector = new RecordingPointCollector();
    spline.validate(new UDFParameterValidator(splineParameters));
    spline.beforeStart(splineParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    spline.transform(nullDoubleRow(1), splineCollector);
    spline.transform(new DoubleRow(2, 1.0), splineCollector);
    spline.terminate(splineCollector);
    Assert.assertTrue(splineCollector.timestamps.isEmpty());
  }

  @Test
  public void testMinMaxBatchKeepsTimestampsAlignedWhenSkippingInvalidValues() throws Exception {
    UDTFMinMax minMax = new UDTFMinMax();
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    RecordingPointCollector collector = new RecordingPointCollector();

    minMax.validate(new UDFParameterValidator(parameters));
    minMax.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    minMax.transform(new DoubleRow(1, Double.NaN), collector);
    minMax.transform(new DoubleRow(2, 10.0), collector);
    minMax.transform(new DoubleRow(3, 20.0), collector);
    minMax.terminate(collector);

    Assert.assertEquals(Arrays.asList(2L, 3L), collector.timestamps);
    Assert.assertEquals(0.0, collector.values.get(0), 0.0);
    Assert.assertEquals(1.0, collector.values.get(1), 0.0);
  }

  @Test
  public void testMinMaxBatchSkipsZeroRange() throws Exception {
    UDTFMinMax minMax = new UDTFMinMax();
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    RecordingPointCollector collector = new RecordingPointCollector();

    minMax.validate(new UDFParameterValidator(parameters));
    minMax.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    minMax.transform(new DoubleRow(1, 5.0), collector);
    minMax.transform(new DoubleRow(2, 5.0), collector);
    minMax.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  @Test
  public void testMinMaxNormalizesFiniteValuesAcrossDoubleRange() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDTFMinMax minMax = new UDTFMinMax();
    RecordingPointCollector collector = new RecordingPointCollector();

    minMax.validate(new UDFParameterValidator(parameters));
    minMax.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    minMax.transform(new DoubleRow(1, -Double.MAX_VALUE), collector);
    minMax.transform(new DoubleRow(2, 0.0), collector);
    minMax.transform(new DoubleRow(3, Double.MAX_VALUE), collector);
    minMax.terminate(collector);

    Assert.assertEquals(Arrays.asList(1L, 2L, 3L), collector.timestamps);
    Assert.assertEquals(Arrays.asList(0.0, 0.5, 1.0), collector.values);
  }

  @Test
  public void testZScoreBatchSkipsZeroVariance() throws Exception {
    UDTFZScore zScore = new UDTFZScore();
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    RecordingPointCollector collector = new RecordingPointCollector();

    zScore.validate(new UDFParameterValidator(parameters));
    zScore.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    zScore.transform(new DoubleRow(1, 1.0), collector);
    zScore.transform(new DoubleRow(2, 1.0), collector);
    zScore.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  @Test
  public void testZScoreHandlesFiniteValuesAcrossDoubleRange() throws Exception {
    UDFParameters batchParameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDTFZScore batch = new UDTFZScore();
    RecordingPointCollector batchCollector = new RecordingPointCollector();
    batch.validate(new UDFParameterValidator(batchParameters));
    batch.beforeStart(batchParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    batch.transform(new DoubleRow(1, 1e200), batchCollector);
    batch.transform(new DoubleRow(2, 2e200), batchCollector);
    batch.transform(new DoubleRow(3, 3e200), batchCollector);
    batch.terminate(batchCollector);

    Assert.assertEquals(Arrays.asList(1L, 2L, 3L), batchCollector.timestamps);
    Assert.assertEquals(-Math.sqrt(1.5), batchCollector.values.get(0), 1e-12);
    Assert.assertEquals(0.0, batchCollector.values.get(1), 1e-12);
    Assert.assertEquals(Math.sqrt(1.5), batchCollector.values.get(2), 1e-12);

    UDFParameters streamParameters =
        createSingleDoubleSeriesParameters(
            Map.of(
                "compute",
                "stream",
                "avg",
                "-1.7976931348623157E308",
                "sd",
                "1.7976931348623157E308"));
    UDTFZScore stream = new UDTFZScore();
    RecordingPointCollector streamCollector = new RecordingPointCollector();
    stream.validate(new UDFParameterValidator(streamParameters));
    stream.beforeStart(streamParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    stream.transform(new DoubleRow(1, Double.MAX_VALUE), streamCollector);

    Assert.assertEquals(Collections.singletonList(1L), streamCollector.timestamps);
    Assert.assertEquals(2.0, streamCollector.values.get(0), 0.0);
  }

  @Test
  public void testIQRIgnoresEmptyBatchInput() throws Exception {
    UDTFIQR iqr = new UDTFIQR();
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    RecordingPointCollector collector = new RecordingPointCollector();

    iqr.validate(new UDFParameterValidator(parameters));
    iqr.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    iqr.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  @Test
  public void testStringReplaceRequiresParameters() {
    Assert.assertThrows(
        UDFAttributeNotProvidedException.class,
        () ->
            new UDTFStrReplace()
                .validate(
                    new UDFParameterValidator(
                        createSingleTextSeriesParameters(Collections.emptyMap()))));

    Map<String, String> attributes = new HashMap<>();
    attributes.put("target", "a");
    Assert.assertThrows(
        UDFAttributeNotProvidedException.class,
        () ->
            new UDTFStrReplace()
                .validate(new UDFParameterValidator(createSingleTextSeriesParameters(attributes))));

    Assert.assertThrows(
        UDFAttributeNotProvidedException.class,
        () ->
            new UDTFRegexReplace()
                .validate(
                    new UDFParameterValidator(
                        createSingleTextSeriesParameters(Collections.emptyMap()))));

    attributes.clear();
    attributes.put("regex", "a+");
    Assert.assertThrows(
        UDFAttributeNotProvidedException.class,
        () ->
            new UDTFRegexReplace()
                .validate(new UDFParameterValidator(createSingleTextSeriesParameters(attributes))));

    Assert.assertThrows(
        UDFAttributeNotProvidedException.class,
        () ->
            new UDTFRegexSplit()
                .validate(
                    new UDFParameterValidator(
                        createSingleTextSeriesParameters(Collections.emptyMap()))));
    Assert.assertThrows(
        UDFAttributeNotProvidedException.class,
        () ->
            new UDTFRegexMatch()
                .validate(
                    new UDFParameterValidator(
                        createSingleTextSeriesParameters(Collections.emptyMap()))));

    attributes.clear();
    attributes.put("regex", "[");
    attributes.put("replace", "x");
    Assert.assertThrows(
        UDFParameterNotValidException.class,
        () ->
            new UDTFRegexReplace()
                .validate(new UDFParameterValidator(createSingleTextSeriesParameters(attributes))));

    attributes.remove("replace");
    Assert.assertThrows(
        UDFParameterNotValidException.class,
        () ->
            new UDTFRegexSplit()
                .validate(new UDFParameterValidator(createSingleTextSeriesParameters(attributes))));
    Assert.assertThrows(
        UDFParameterNotValidException.class,
        () ->
            new UDTFRegexMatch()
                .validate(new UDFParameterValidator(createSingleTextSeriesParameters(attributes))));
  }

  @Test
  public void testStringFunctionsSkipNullRows() throws Exception {
    Map<String, String> strReplaceAttributes = new HashMap<>();
    strReplaceAttributes.put("target", "a");
    strReplaceAttributes.put("replace", "b");
    UDFParameters strReplaceParameters = createSingleTextSeriesParameters(strReplaceAttributes);
    UDTFStrReplace strReplace = new UDTFStrReplace();
    strReplace.validate(new UDFParameterValidator(strReplaceParameters));
    strReplace.beforeStart(strReplaceParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    strReplace.transform(nullTextRow(1), new RecordingPointCollector());

    Map<String, String> regexReplaceAttributes = new HashMap<>();
    regexReplaceAttributes.put("regex", "a+");
    regexReplaceAttributes.put("replace", "b");
    UDFParameters regexReplaceParameters = createSingleTextSeriesParameters(regexReplaceAttributes);
    UDTFRegexReplace regexReplace = new UDTFRegexReplace();
    regexReplace.validate(new UDFParameterValidator(regexReplaceParameters));
    regexReplace.beforeStart(
        regexReplaceParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    regexReplace.transform(nullTextRow(2), new RecordingPointCollector());

    Map<String, String> regexAttributes = new HashMap<>();
    regexAttributes.put("regex", "a+");
    UDFParameters regexParameters = createSingleTextSeriesParameters(regexAttributes);
    UDTFRegexSplit regexSplit = new UDTFRegexSplit();
    regexSplit.validate(new UDFParameterValidator(regexParameters));
    regexSplit.beforeStart(regexParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    regexSplit.transform(nullTextRow(3), new RecordingPointCollector());

    UDTFRegexMatch regexMatch = new UDTFRegexMatch();
    regexMatch.validate(new UDFParameterValidator(regexParameters));
    regexMatch.beforeStart(regexParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    regexMatch.transform(nullTextRow(4), new RecordingPointCollector());
  }

  @Test
  public void testRegexMatchHandlesNonParticipatingOptionalGroups() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("regex", "a(b)?");
    attributes.put("group", "1");
    UDFParameters parameters = createSingleTextSeriesParameters(attributes);
    UDTFRegexMatch regexMatch = new UDTFRegexMatch();
    RecordingPointCollector collector = new RecordingPointCollector();

    regexMatch.validate(new UDFParameterValidator(parameters));
    regexMatch.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    TextRow unmatchedOptionalGroup = new TextRow(1, "a", false);
    regexMatch.transform(unmatchedOptionalGroup, collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertNull(regexMatch.transform(unmatchedOptionalGroup));
    Assert.assertEquals("b", regexMatch.transform(new TextRow(2, "ab", false)));

    BinaryColumnBuilder input = new BinaryColumnBuilder(null, 1);
    input.writeBinary(new org.apache.tsfile.utils.Binary("a".getBytes(StandardCharsets.UTF_8)));
    BinaryColumnBuilder output = new BinaryColumnBuilder(null, 1);
    regexMatch.transform(new Column[] {input.build()}, output);
    Assert.assertEquals(1, output.getPositionCount());
    Assert.assertTrue(output.build().isNull(0));
  }

  @Test
  public void testAggregateFunctionsIgnoreEmptyInput() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    RecordingPointCollector collector = new RecordingPointCollector();

    UDAFMedian median = new UDAFMedian();
    median.validate(new UDFParameterValidator(parameters));
    median.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    median.terminate(collector);

    UDAFMad mad = new UDAFMad();
    mad.validate(new UDFParameterValidator(parameters));
    mad.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    mad.terminate(collector);

    UDAFPercentile percentile = new UDAFPercentile();
    percentile.validate(new UDFParameterValidator(parameters));
    percentile.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    percentile.terminate(collector);

    UDAFQuantile quantile = new UDAFQuantile();
    quantile.validate(new UDFParameterValidator(parameters));
    quantile.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    quantile.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  @Test
  public void testAggregateFunctionsSkipNullAndInvalidRows() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());

    UDAFMedian median = new UDAFMedian();
    RecordingPointCollector medianCollector = new RecordingPointCollector();
    median.validate(new UDFParameterValidator(parameters));
    median.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    median.transform(nullDoubleRow(1), medianCollector);
    median.transform(new DoubleRow(2, 2.0), medianCollector);
    median.transform(new DoubleRow(3, 4.0), medianCollector);
    median.transform(new DoubleRow(4, Double.NaN), medianCollector);
    median.transform(new DoubleRow(5, Double.POSITIVE_INFINITY), medianCollector);
    median.terminate(medianCollector);
    Assert.assertEquals(3.0, medianCollector.values.get(0), 0.0);

    UDAFMad mad = new UDAFMad();
    RecordingPointCollector madCollector = new RecordingPointCollector();
    mad.validate(new UDFParameterValidator(parameters));
    mad.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    mad.transform(nullDoubleRow(1), madCollector);
    mad.transform(new DoubleRow(2, 1.0), madCollector);
    mad.transform(new DoubleRow(3, 2.0), madCollector);
    mad.transform(new DoubleRow(4, 4.0), madCollector);
    mad.transform(new DoubleRow(5, Double.NaN), madCollector);
    mad.transform(new DoubleRow(6, Double.NEGATIVE_INFINITY), madCollector);
    mad.terminate(madCollector);
    Assert.assertEquals(1.0, madCollector.values.get(0), 0.0);

    UDAFPercentile percentile = new UDAFPercentile();
    RecordingPointCollector percentileCollector = new RecordingPointCollector();
    percentile.validate(new UDFParameterValidator(parameters));
    percentile.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    percentile.transform(nullDoubleRow(1), percentileCollector);
    percentile.transform(new DoubleRow(2, 2.0), percentileCollector);
    percentile.transform(new DoubleRow(3, 4.0), percentileCollector);
    percentile.transform(new DoubleRow(4, Double.NaN), percentileCollector);
    percentile.transform(new DoubleRow(5, Double.NEGATIVE_INFINITY), percentileCollector);
    percentile.terminate(percentileCollector);
    Assert.assertEquals(Collections.singletonList(2L), percentileCollector.timestamps);
    Assert.assertEquals(2.0, percentileCollector.values.get(0), 0.0);

    Map<String, String> approximateAttributes = new HashMap<>();
    approximateAttributes.put("error", "0.1");
    UDFParameters approximateParameters = createSingleDoubleSeriesParameters(approximateAttributes);

    UDAFMedian approximateMedian = new UDAFMedian();
    RecordingPointCollector approximateMedianCollector = new RecordingPointCollector();
    approximateMedian.validate(new UDFParameterValidator(approximateParameters));
    approximateMedian.beforeStart(
        approximateParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    approximateMedian.transform(nullDoubleRow(1), approximateMedianCollector);
    approximateMedian.transform(new DoubleRow(2, Double.NaN), approximateMedianCollector);
    approximateMedian.terminate(approximateMedianCollector);
    Assert.assertTrue(approximateMedianCollector.timestamps.isEmpty());

    UDAFMad approximateMad = new UDAFMad();
    RecordingPointCollector approximateMadCollector = new RecordingPointCollector();
    approximateMad.validate(new UDFParameterValidator(approximateParameters));
    approximateMad.beforeStart(
        approximateParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    approximateMad.transform(nullDoubleRow(1), approximateMadCollector);
    approximateMad.transform(new DoubleRow(2, Double.POSITIVE_INFINITY), approximateMadCollector);
    approximateMad.terminate(approximateMadCollector);
    Assert.assertTrue(approximateMadCollector.timestamps.isEmpty());

    UDAFPercentile approximatePercentile = new UDAFPercentile();
    RecordingPointCollector approximatePercentileCollector = new RecordingPointCollector();
    approximatePercentile.validate(new UDFParameterValidator(approximateParameters));
    approximatePercentile.beforeStart(
        approximateParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    approximatePercentile.transform(nullDoubleRow(1), approximatePercentileCollector);
    approximatePercentile.transform(
        new DoubleRow(2, Double.NEGATIVE_INFINITY), approximatePercentileCollector);
    approximatePercentile.terminate(approximatePercentileCollector);
    Assert.assertTrue(approximatePercentileCollector.timestamps.isEmpty());

    UDAFQuantile quantile = new UDAFQuantile();
    RecordingPointCollector quantileCollector = new RecordingPointCollector();
    quantile.validate(new UDFParameterValidator(parameters));
    quantile.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    quantile.transform(nullDoubleRow(1), quantileCollector);
    quantile.transform(new DoubleRow(2, Double.NaN), quantileCollector);
    quantile.transform(new DoubleRow(3, 2.0), quantileCollector);
    quantile.transform(new DoubleRow(4, 4.0), quantileCollector);
    quantile.terminate(quantileCollector);
    Assert.assertEquals(1, quantileCollector.values.size());
    Assert.assertEquals(2.0, quantileCollector.values.get(0), 0.0);

    UDAFSkew skew = new UDAFSkew();
    RecordingPointCollector skewCollector = new RecordingPointCollector();
    skew.validate(new UDFParameterValidator(parameters));
    skew.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    skew.transform(nullDoubleRow(1), skewCollector);
    skew.transform(new DoubleRow(2, Double.NaN), skewCollector);
    skew.transform(new DoubleRow(3, 1.0), skewCollector);
    skew.transform(new DoubleRow(4, 2.0), skewCollector);
    skew.transform(new DoubleRow(5, 3.0), skewCollector);
    skew.terminate(skewCollector);
    Assert.assertEquals(0.0, skewCollector.values.get(0), 0.0);
  }

  @Test
  public void testQuantilePreservesNegativeZero() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("rank", "0.5");
    UDFParameters doubleParameters = createSingleDoubleSeriesParameters(attributes);
    UDAFQuantile doubleQuantile = new UDAFQuantile();
    RecordingPointCollector doubleCollector = new RecordingPointCollector();

    doubleQuantile.validate(new UDFParameterValidator(doubleParameters));
    doubleQuantile.beforeStart(doubleParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    doubleQuantile.transform(new DoubleRow(1, -1.0), doubleCollector);
    doubleQuantile.transform(new DoubleRow(2, -0.0), doubleCollector);
    doubleQuantile.transform(new DoubleRow(3, 0.0), doubleCollector);
    doubleQuantile.transform(new DoubleRow(4, 1.0), doubleCollector);
    doubleQuantile.terminate(doubleCollector);

    Assert.assertEquals(1, doubleCollector.values.size());
    Assert.assertEquals(
        Double.doubleToRawLongBits(-0.0),
        Double.doubleToRawLongBits(doubleCollector.values.get(0)));

    UDFParameters floatParameters =
        new UDFParameters(
            Collections.singletonList("s1"), Collections.singletonList(Type.FLOAT), attributes);
    UDAFQuantile floatQuantile = new UDAFQuantile();
    RecordingPointCollector floatCollector = new RecordingPointCollector();

    floatQuantile.validate(new UDFParameterValidator(floatParameters));
    floatQuantile.beforeStart(floatParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    floatQuantile.transform(new FloatRow(1, -1.0f), floatCollector);
    floatQuantile.transform(new FloatRow(2, -0.0f), floatCollector);
    floatQuantile.transform(new FloatRow(3, 0.0f), floatCollector);
    floatQuantile.transform(new FloatRow(4, 1.0f), floatCollector);
    floatQuantile.terminate(floatCollector);

    Assert.assertEquals(1, floatCollector.values.size());
    Assert.assertEquals(
        Float.floatToRawIntBits(-0.0f),
        Float.floatToRawIntBits(floatCollector.values.get(0).floatValue()));
  }

  @Test
  public void testExactMadUsesAbsoluteDeviations() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDAFMad mad = new UDAFMad();
    RecordingPointCollector collector = new RecordingPointCollector();

    mad.validate(new UDFParameterValidator(parameters));
    mad.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    mad.transform(new DoubleRow(1, 1.0), collector);
    mad.transform(new DoubleRow(2, 2.0), collector);
    mad.transform(new DoubleRow(3, 4.0), collector);
    mad.terminate(collector);

    Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
    Assert.assertEquals(1.0, collector.values.get(0), 0.0);
  }

  @Test
  public void testPercentileInstancesKeepIndependentTimestamps() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDAFPercentile first = new UDAFPercentile();
    UDAFPercentile second = new UDAFPercentile();
    RecordingPointCollector firstCollector = new RecordingPointCollector();

    first.validate(new UDFParameterValidator(parameters));
    second.validate(new UDFParameterValidator(parameters));
    first.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    first.transform(new DoubleRow(1, 5.0), firstCollector);

    second.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    second.transform(new DoubleRow(2, 9.0), new RecordingPointCollector());
    first.terminate(firstCollector);

    Assert.assertEquals(Collections.singletonList(1L), firstCollector.timestamps);
    Assert.assertEquals(5.0, firstCollector.values.get(0), 0.0);
  }

  @Test
  public void testPeriodSkipsLeadingInvalidValue() throws Exception {
    UDAFPeriod period = new UDAFPeriod();
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    RecordingPointCollector collector = new RecordingPointCollector();

    period.validate(new UDFParameterValidator(parameters));
    period.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    period.transform(
        new SimpleRowWindow(new DoubleRow(1, Double.NaN), new DoubleRow(2, 1.0)), collector);

    Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
    Assert.assertEquals(0.0, collector.values.get(0), 0.0);
  }

  @Test
  public void testPeriodAndWindowDetectorsHandleNullRows() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());

    UDAFPeriod period = new UDAFPeriod();
    RecordingPointCollector periodCollector = new RecordingPointCollector();
    period.validate(new UDFParameterValidator(parameters));
    period.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    period.transform(
        new SimpleRowWindow(nullDoubleRow(1), new DoubleRow(2, 1.0), nullDoubleRow(3)),
        periodCollector);
    Assert.assertEquals(Collections.singletonList(0L), periodCollector.timestamps);
    Assert.assertEquals(0.0, periodCollector.values.get(0), 0.0);

    UDTFTwoSidedFilter twoSidedFilter = new UDTFTwoSidedFilter();
    RecordingPointCollector filterCollector = new RecordingPointCollector();
    twoSidedFilter.validate(new UDFParameterValidator(parameters));
    twoSidedFilter.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    twoSidedFilter.transform(
        new SimpleRowWindow(new DoubleRow(1, 1.0), nullDoubleRow(2), new DoubleRow(3, 1.0)),
        filterCollector);
    Assert.assertFalse(filterCollector.timestamps.contains(2L));
  }

  @Test
  public void testQualityFunctionsValidateInputsAndWindows() {
    Assert.assertThrows(
        UDFInputSeriesDataTypeNotValidException.class,
        () ->
            new UDTFCompleteness()
                .validate(
                    new UDFParameterValidator(
                        createSingleTextSeriesParameters(Collections.emptyMap()))));

    Map<String, String> attributes = new HashMap<>();
    attributes.put("window", "0");
    Assert.assertThrows(
        UDFParameterNotValidException.class,
        () ->
            new UDTFConsistency()
                .validate(
                    new UDFParameterValidator(createSingleDoubleSeriesParameters(attributes))));

    attributes.put("window", String.valueOf(((long) Integer.MAX_VALUE) + 1));
    Assert.assertThrows(
        UDFParameterNotValidException.class,
        () ->
            new UDTFTimeliness()
                .validate(
                    new UDFParameterValidator(createSingleDoubleSeriesParameters(attributes))));
  }

  @Test
  public void testQualityFunctionsSkipInsufficientValidData() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    Row[] invalidRows = new Row[11];
    for (int i = 0; i < invalidRows.length; i++) {
      invalidRows[i] = i % 2 == 0 ? nullDoubleRow(i) : new DoubleRow(i, Double.NaN);
    }

    assertQualityFunctionSkipsInsufficientValidData(
        new UDTFCompleteness(), parameters, new SimpleRowWindow(invalidRows));
    assertQualityFunctionSkipsInsufficientValidData(
        new UDTFConsistency(), parameters, new SimpleRowWindow(invalidRows));
    assertQualityFunctionSkipsInsufficientValidData(
        new UDTFTimeliness(), parameters, new SimpleRowWindow(invalidRows));
    assertQualityFunctionSkipsInsufficientValidData(
        new UDTFValidity(), parameters, new SimpleRowWindow(invalidRows));
  }

  @Test
  public void testResampleAndMissDetectSkipNullRows() throws Exception {
    Map<String, String> resampleAttributes = new HashMap<>();
    resampleAttributes.put("every", "1ms");
    resampleAttributes.put("aggr", "first");
    resampleAttributes.put("interp", "nan");
    UDFParameters resampleParameters = createSingleDoubleSeriesParameters(resampleAttributes);
    UDTFResample resample = new UDTFResample();
    RecordingPointCollector resampleCollector = new RecordingPointCollector();

    resample.validate(new UDFParameterValidator(resampleParameters));
    resample.beforeStart(resampleParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    resample.transform(nullDoubleRow(0), resampleCollector);
    resample.transform(new DoubleRow(1, 10.0), resampleCollector);
    resample.transform(new DoubleRow(2, 20.0), resampleCollector);
    resample.terminate(resampleCollector);
    Assert.assertFalse(resampleCollector.timestamps.contains(0L));

    UDFParameters missDetectParameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDTFMissDetect missDetect = new UDTFMissDetect();
    RecordingPointCollector missDetectCollector = new RecordingPointCollector();
    missDetect.validate(new UDFParameterValidator(missDetectParameters));
    missDetect.beforeStart(missDetectParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    missDetect.transform(nullDoubleRow(1), missDetectCollector);
    missDetect.transform(new DoubleRow(2, 10.0), missDetectCollector);
    missDetect.terminate(missDetectCollector);
    Assert.assertEquals(Collections.singletonList(2L), missDetectCollector.timestamps);
    Assert.assertEquals(0.0, missDetectCollector.values.get(0), 0.0);
  }

  @Test
  public void testQLBResetsAccumulatedStatisticBetweenRuns() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDTFQLB reused = new UDTFQLB();
    UDTFQLB fresh = new UDTFQLB();
    RecordingPointCollector firstRun = new RecordingPointCollector();
    RecordingPointCollector reusedSecondRun = new RecordingPointCollector();
    RecordingPointCollector freshRun = new RecordingPointCollector();

    reused.validate(new UDFParameterValidator(parameters));
    fresh.validate(new UDFParameterValidator(parameters));
    runQLB(reused, parameters, firstRun);
    runQLB(reused, parameters, reusedSecondRun);
    runQLB(fresh, parameters, freshRun);

    Assert.assertEquals(freshRun.timestamps, reusedSecondRun.timestamps);
    Assert.assertArrayEquals(
        freshRun.values.stream().mapToDouble(Double::doubleValue).toArray(),
        reusedSecondRun.values.stream().mapToDouble(Double::doubleValue).toArray(),
        1e-12);
  }

  @Test
  public void testSkewIgnoresEmptyInputAndResetsBetweenRuns() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDAFSkew skew = new UDAFSkew();
    RecordingPointCollector emptyCollector = new RecordingPointCollector();
    RecordingPointCollector firstRun = new RecordingPointCollector();
    RecordingPointCollector secondRun = new RecordingPointCollector();

    skew.validate(new UDFParameterValidator(parameters));
    skew.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    skew.terminate(emptyCollector);
    Assert.assertTrue(emptyCollector.timestamps.isEmpty());

    skew.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    skew.transform(new DoubleRow(1, 1.0), firstRun);
    skew.transform(new DoubleRow(2, 2.0), firstRun);
    skew.transform(new DoubleRow(3, 3.0), firstRun);
    skew.terminate(firstRun);

    skew.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    skew.transform(new DoubleRow(4, 1.0), secondRun);
    skew.transform(new DoubleRow(5, 2.0), secondRun);
    skew.transform(new DoubleRow(6, 3.0), secondRun);
    skew.terminate(secondRun);

    Assert.assertEquals(firstRun.values.get(0), secondRun.values.get(0), 0.0);
  }

  @Test
  public void testSkewSkipsZeroVarianceInput() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDAFSkew skew = new UDAFSkew();
    RecordingPointCollector collector = new RecordingPointCollector();

    skew.validate(new UDFParameterValidator(parameters));
    skew.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    skew.transform(new DoubleRow(1, 1.0), collector);
    skew.transform(new DoubleRow(2, 1.0), collector);
    skew.transform(new DoubleRow(3, 1.0), collector);
    skew.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  @Test
  public void testSkewUsesCenteredAndScaledMoments() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    double[][] inputs = {
      {1_000_000_000.0, 1_000_000_001.0, 1_000_000_002.0},
      {1e103, 2e103, 4e103},
      {-Double.MAX_VALUE, Double.MAX_VALUE}
    };
    double[] expected = {0.0, 10.0 / (7.0 * Math.sqrt(14.0)), 0.0};
    UDAFSkew skew = new UDAFSkew();
    skew.validate(new UDFParameterValidator(parameters));

    for (int inputIndex = 0; inputIndex < inputs.length; inputIndex++) {
      RecordingPointCollector collector = new RecordingPointCollector();
      skew.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
      for (int valueIndex = 0; valueIndex < inputs[inputIndex].length; valueIndex++) {
        skew.transform(new DoubleRow(valueIndex, inputs[inputIndex][valueIndex]), collector);
      }
      skew.terminate(collector);

      Assert.assertEquals(1, collector.values.size());
      Assert.assertEquals(
          expected[inputIndex], collector.values.get(0), inputIndex == 0 ? 1e-7 : 1e-12);
    }
  }

  @Test
  public void testHistogramRejectsZeroWidthRange() {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("min", "1");
    attributes.put("max", "1");

    Assert.assertThrows(
        UDFParameterNotValidException.class,
        () ->
            new UDTFHistogram()
                .validate(
                    new UDFParameterValidator(createSingleDoubleSeriesParameters(attributes))));
  }

  @Test
  public void testHistogramKeepsPrecisionForLargeCloseBounds() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("min", "10000000000000000");
    attributes.put("max", "10000000000000004");
    attributes.put("count", "3");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    UDTFHistogram histogram = new UDTFHistogram();
    RecordingPointCollector collector = new RecordingPointCollector();

    histogram.validate(new UDFParameterValidator(parameters));
    histogram.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    histogram.transform(new DoubleRow(1, 10000000000000000.0), collector);
    histogram.transform(new DoubleRow(2, 10000000000000002.0), collector);
    histogram.transform(new DoubleRow(3, 10000000000000004.0), collector);
    histogram.terminate(collector);

    Assert.assertEquals(Arrays.asList(0L, 1L, 2L), collector.timestamps);
    Assert.assertEquals(Arrays.asList(1.0, 1.0, 1.0), collector.values);
  }

  @Test
  public void testHistogramKeepsBucketPositionAcrossExtremeRanges() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("min", "-1e308");
    attributes.put("max", "1e308");
    attributes.put("count", "10");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    UDTFHistogram histogram = new UDTFHistogram();
    RecordingPointCollector collector = new RecordingPointCollector();

    histogram.validate(new UDFParameterValidator(parameters));
    histogram.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    histogram.transform(new DoubleRow(1, 7.98e307), collector);
    histogram.terminate(collector);

    Assert.assertEquals(
        Arrays.asList(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L), collector.timestamps);
    Assert.assertEquals(
        Arrays.asList(0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0, 0.0), collector.values);
  }

  @Test
  public void testHistogramHandlesSubnormalBucketWidth() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("min", "0");
    attributes.put("max", "1.0E-323");
    attributes.put("count", "4");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    UDTFHistogram histogram = new UDTFHistogram();
    RecordingPointCollector collector = new RecordingPointCollector();

    histogram.validate(new UDFParameterValidator(parameters));
    histogram.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    histogram.transform(new DoubleRow(1, Double.MIN_VALUE), collector);
    histogram.terminate(collector);

    Assert.assertEquals(Arrays.asList(0L, 1L, 2L, 3L), collector.timestamps);
    Assert.assertEquals(Arrays.asList(0.0, 0.0, 1.0, 0.0), collector.values);
  }

  @Test
  public void testHistogramHandlesRoundedNonzeroSubnormalBucketWidth() throws Exception {
    for (double start : new double[] {0.0, -5 * Double.MIN_VALUE}) {
      UDFParameters parameters =
          createSingleDoubleSeriesParameters(
              Map.of(
                  "min", Double.toString(start),
                  "max", Double.toString(start + 5 * Double.MIN_VALUE),
                  "count", "2"));
      UDTFHistogram histogram = new UDTFHistogram();
      RecordingPointCollector collector = new RecordingPointCollector();
      histogram.validate(new UDFParameterValidator(parameters));
      histogram.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
      histogram.transform(new DoubleRow(1, start + 2 * Double.MIN_VALUE), collector);
      histogram.transform(new DoubleRow(2, start + 3 * Double.MIN_VALUE), collector);
      histogram.terminate(collector);

      Assert.assertEquals(Arrays.asList(0L, 1L), collector.timestamps);
      Assert.assertEquals(Arrays.asList(1.0, 1.0), collector.values);
    }
  }

  @Test
  public void testHistogramKeepsSubnormalBucketBoundaries() throws Exception {
    for (int[] range : new int[][] {{22, 22}, {10, 90}, {11, 55}, {5, 2}}) {
      int span = range[0];
      int count = range[1];
      for (int start : new int[] {0, -span}) {
        UDFParameters parameters =
            createSingleDoubleSeriesParameters(
                Map.of(
                    "min", Double.toString(start * Double.MIN_VALUE),
                    "max", Double.toString((start + span) * Double.MIN_VALUE),
                    "count", Integer.toString(count)));
        UDTFHistogram histogram = new UDTFHistogram();
        RecordingPointCollector collector = new RecordingPointCollector();
        histogram.validate(new UDFParameterValidator(parameters));
        histogram.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
        int[] expected = new int[count];
        for (int offset = 0; offset <= span; offset++) {
          histogram.transform(
              new DoubleRow(offset, (start + offset) * Double.MIN_VALUE), collector);
          expected[Math.min(offset * count / span, count - 1)]++;
        }
        histogram.terminate(collector);

        Assert.assertEquals(count, collector.values.size());
        for (int i = 0; i < count; i++) {
          Assert.assertEquals(
              "start=" + start + ", span=" + span + ", bucket=" + i,
              expected[i],
              collector.values.get(i),
              0);
        }
      }
    }
  }

  @Test
  public void testHistogramKeepsExactBucketBoundaries() throws Exception {
    UDFParameters parameters =
        createSingleDoubleSeriesParameters(Map.of("min", "0", "max", "100", "count", "100"));
    UDTFHistogram histogram = new UDTFHistogram();
    RecordingPointCollector collector = new RecordingPointCollector();

    histogram.validate(new UDFParameterValidator(parameters));
    histogram.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    for (int i = -1; i <= 101; i++) {
      histogram.transform(new DoubleRow(i, i), collector);
    }
    histogram.terminate(collector);

    Assert.assertEquals(100, collector.timestamps.size());
    for (int i = 0; i < 100; i++) {
      Assert.assertEquals(Long.valueOf(i), collector.timestamps.get(i));
      Assert.assertEquals(i == 0 ? 2.0 : i == 99 ? 3.0 : 1.0, collector.values.get(i), 0.0);
    }
  }

  @Test
  public void testReservoirSampleResetsCountBetweenRuns() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("k", "2");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    UDTFSample sample = new UDTFSample();
    RecordingPointCollector firstRun = new RecordingPointCollector();
    RecordingPointCollector secondRun = new RecordingPointCollector();

    sample.validate(new UDFParameterValidator(parameters));
    sample.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    sample.transform(new DoubleRow(1, 1.0), firstRun);
    sample.terminate(firstRun);

    sample.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    sample.transform(new DoubleRow(2, 2.0), secondRun);
    sample.terminate(secondRun);

    Assert.assertEquals(Collections.singletonList(2L), secondRun.timestamps);
    Assert.assertEquals(2.0, secondRun.values.get(0), 0.0);
  }

  @Test
  public void testSampleSkipsNullRows() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("k", "3");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    UDTFSample sample = new UDTFSample();
    RecordingPointCollector collector = new RecordingPointCollector();

    sample.validate(new UDFParameterValidator(parameters));
    sample.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    sample.transform(nullDoubleRow(1), collector);
    sample.transform(new DoubleRow(2, 2.0), collector);
    sample.terminate(collector);

    Assert.assertEquals(Collections.singletonList(2L), collector.timestamps);
    Assert.assertEquals(2.0, collector.values.get(0), 0.0);

    attributes.put("method", "isometric");
    UDFParameters isometricParameters = createSingleDoubleSeriesParameters(attributes);
    collector.timestamps.clear();
    collector.values.clear();

    sample.validate(new UDFParameterValidator(isometricParameters));
    sample.beforeStart(isometricParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    sample.transform(
        new SimpleRowWindow(nullDoubleRow(3), new DoubleRow(4, 4.0), new DoubleRow(5, 5.0)),
        collector);

    Assert.assertEquals(Arrays.asList(4L, 5L), collector.timestamps);
    Assert.assertEquals(Arrays.asList(4.0, 5.0), collector.values);
  }

  @Test
  public void testSampleClearsReservoirStateWhenSwitchingMethod() throws Exception {
    Map<String, String> reservoirAttributes = new HashMap<>();
    reservoirAttributes.put("k", "2");
    UDFParameters reservoirParameters = createSingleDoubleSeriesParameters(reservoirAttributes);

    Map<String, String> isometricAttributes = new HashMap<>();
    isometricAttributes.put("k", "2");
    isometricAttributes.put("method", "isometric");
    UDFParameters isometricParameters = createSingleDoubleSeriesParameters(isometricAttributes);

    UDTFSample sample = new UDTFSample();
    RecordingPointCollector collector = new RecordingPointCollector();

    sample.validate(new UDFParameterValidator(reservoirParameters));
    sample.beforeStart(reservoirParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    sample.transform(new DoubleRow(1, 1.0), collector);

    sample.validate(new UDFParameterValidator(isometricParameters));
    sample.beforeStart(isometricParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    sample.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
  }

  @Test
  public void testIsometricSampleWithReusableRows() throws Exception {
    for (int k : new int[] {2, 4, 6}) {
      Map<String, String> attributes = new HashMap<>();
      attributes.put("method", "isometric");
      attributes.put("k", Integer.toString(k));
      UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
      UDTFSample sample = new UDTFSample();
      RecordingPointCollector collector = new RecordingPointCollector();
      sample.validate(new UDFParameterValidator(parameters));
      sample.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
      SimpleRowWindow window =
          new SimpleRowWindow(
              nullDoubleRow(1),
              new DoubleRow(2, 2.0),
              new DoubleRow(3, 3.0),
              nullDoubleRow(4),
              new DoubleRow(5, 5.0),
              new DoubleRow(7, 7.0),
              nullDoubleRow(8));
      Row reusedRow = window.getRow(1);
      Assert.assertSame(reusedRow, window.getRow(2));
      Assert.assertEquals(3L, reusedRow.getTime());
      sample.transform(window, collector);

      Assert.assertEquals(
          k == 2 ? Arrays.asList(2L, 5L) : Arrays.asList(2L, 3L, 5L, 7L), collector.timestamps);
      Assert.assertEquals(
          k == 2 ? Arrays.asList(2.0, 5.0) : Arrays.asList(2.0, 3.0, 5.0, 7.0), collector.values);
    }
  }

  @Test
  public void testTriangleSamplePreservesLongValues() throws Exception {
    long first = 9007199254740993L;
    long second = 9007199254740995L;
    long third = 9007199254740997L;
    long last = Long.MAX_VALUE - 1;
    Map<Long, Long> valuesByTimestamp = Map.of(1L, first, 2L, second, 3L, third, 4L, last);
    for (int k : new int[] {1, 2, 3, 4, 5}) {
      Map<String, String> attributes = new HashMap<>();
      attributes.put("method", "triangle");
      attributes.put("k", Integer.toString(k));
      UDFParameters parameters =
          new UDFParameters(
              Collections.singletonList("s1"), Collections.singletonList(Type.INT64), attributes);
      UDTFSample sample = new UDTFSample();
      List<Long> values = new ArrayList<>();
      RecordingPointCollector collector =
          new RecordingPointCollector() {
            @Override
            public void putLong(long timestamp, long value) {
              super.putLong(timestamp, value);
              values.add(value);
            }
          };
      sample.validate(new UDFParameterValidator(parameters));
      sample.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
      sample.transform(
          new SimpleRowWindow(
              new LongRow(1, first),
              new LongRow(2, second),
              new LongRow(3, third),
              new LongRow(4, last)),
          collector);

      if (k == 1) {
        Assert.assertEquals(Collections.singletonList(1L), collector.timestamps);
      } else if (k == 2) {
        Assert.assertEquals(Arrays.asList(1L, 4L), collector.timestamps);
      } else if (k >= 4) {
        Assert.assertEquals(Arrays.asList(1L, 2L, 3L, 4L), collector.timestamps);
      } else {
        Assert.assertEquals(3, collector.timestamps.size());
        Assert.assertEquals(Long.valueOf(1L), collector.timestamps.get(0));
        Assert.assertEquals(Long.valueOf(4L), collector.timestamps.get(2));
      }
      List<Long> expectedValues = new ArrayList<>();
      for (long timestamp : collector.timestamps) {
        expectedValues.add(valuesByTimestamp.get(timestamp));
      }
      Assert.assertEquals(expectedValues, values);
    }
  }

  @Test
  public void testDWTRoundTripWithExcessLayers() {
    List<Double> values = Arrays.asList(1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0);
    for (String method : new String[] {"Haar", "DB4", "DB6", "DB8"}) {
      for (int layer : new int[] {1, 2, 3, 4, 31, 32, 33, Integer.MAX_VALUE}) {
        DWTUtil forward = new DWTUtil(method, "", layer, values);
        forward.waveletTransform();
        List<Double> coefficients = new ArrayList<>();
        for (double value : forward.getData()) {
          coefficients.add(value);
        }
        DWTUtil inverse = new DWTUtil(method, "", layer, coefficients);
        inverse.inverse();
        Assert.assertArrayEquals(
            method + " layer=" + layer,
            values.stream().mapToDouble(Double::doubleValue).toArray(),
            inverse.getData(),
            1e-9);
      }
    }
  }

  @Test
  public void testPatternSymmetrySkipsInvalidWindows() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("window", "2");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    UDTFPtnSym ptnSym = new UDTFPtnSym();
    RecordingPointCollector collector = new RecordingPointCollector();

    ptnSym.validate(new UDFParameterValidator(parameters));
    ptnSym.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    ptnSym.transform(new SimpleRowWindow(nullDoubleRow(1), new DoubleRow(2, 2.0)), collector);
    ptnSym.transform(
        new SimpleRowWindow(new DoubleRow(3, Double.POSITIVE_INFINITY), new DoubleRow(4, 4.0)),
        collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  @Test
  public void testPatternSymmetryUsesFullWindowDtwCost() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("window", "4");
    attributes.put("threshold", "1650");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    UDTFPtnSym ptnSym = new UDTFPtnSym();
    RecordingPointCollector collector = new RecordingPointCollector();

    ptnSym.validate(new UDFParameterValidator(parameters));
    ptnSym.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    ptnSym.transform(
        new SimpleRowWindow(
            new DoubleRow(1, 0.0),
            new DoubleRow(2, 10.0),
            new DoubleRow(3, 20.0),
            new DoubleRow(4, 40.0)),
        collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());

    attributes.put("threshold", "0");
    parameters = createSingleDoubleSeriesParameters(attributes);
    ptnSym = new UDTFPtnSym();
    ptnSym.validate(new UDFParameterValidator(parameters));
    ptnSym.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    ptnSym.transform(
        new SimpleRowWindow(
            new DoubleRow(5, 1.0),
            new DoubleRow(6, 2.0),
            new DoubleRow(7, 2.0),
            new DoubleRow(8, 1.0)),
        collector);

    Assert.assertEquals(Collections.singletonList(5L), collector.timestamps);
    Assert.assertEquals(0.0, collector.values.get(0), 0.0);
  }

  @Test
  public void testDtwEmptyInputProducesNoOutput() throws Exception {
    UDAFDtw dtw = new UDAFDtw();
    UDFParameters parameters = createTwoDoubleSeriesParameters(Collections.emptyMap());
    RecordingPointCollector collector = new RecordingPointCollector();

    dtw.validate(new UDFParameterValidator(parameters));
    dtw.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    dtw.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
  }

  @Test
  public void testDtwSkipsInvalidRows() throws Exception {
    UDAFDtw dtw = new UDAFDtw();
    UDFParameters parameters = createTwoDoubleSeriesParameters(Collections.emptyMap());
    RecordingPointCollector collector = new RecordingPointCollector();

    dtw.validate(new UDFParameterValidator(parameters));
    dtw.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    dtw.transform(
        new SimpleRowWindow(
            new DoubleRow(1, new double[] {1.0, 1.0}, new boolean[] {false, false}),
            new DoubleRow(2, new double[] {Double.NaN, 2.0}, new boolean[] {false, false}),
            new DoubleRow(
                3, new double[] {3.0, Double.POSITIVE_INFINITY}, new boolean[] {false, false}),
            new DoubleRow(4, new double[] {2.0, 2.0}, new boolean[] {false, false})),
        collector);
    dtw.terminate(collector);

    Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
    Assert.assertEquals(0.0, collector.values.get(0), 0.0);
  }

  @Test
  public void testDtwClearsPreviousResultForEmptyWindow() throws Exception {
    UDAFDtw dtw = new UDAFDtw();
    UDFParameters parameters = createTwoDoubleSeriesParameters(Collections.emptyMap());
    RecordingPointCollector collector = new RecordingPointCollector();

    dtw.validate(new UDFParameterValidator(parameters));
    dtw.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    dtw.transform(
        new SimpleRowWindow(
            new DoubleRow(1, new double[] {1.0, 1.0}, new boolean[] {false, false})),
        collector);
    dtw.terminate(collector);
    Assert.assertFalse(collector.timestamps.isEmpty());

    collector.timestamps.clear();
    collector.values.clear();
    dtw.transform(
        new SimpleRowWindow(new DoubleRow(2, new double[] {0.0, 0.0}, new boolean[] {true, true})),
        collector);
    dtw.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
  }

  @Test
  public void testCovarianceAndPearsonSkipUndefinedOutputs() throws Exception {
    UDFParameters parameters = createTwoDoubleSeriesParameters(Collections.emptyMap());

    UDAFCov cov = new UDAFCov();
    RecordingPointCollector covCollector = new RecordingPointCollector();
    cov.validate(new UDFParameterValidator(parameters));
    cov.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    cov.terminate(covCollector);
    Assert.assertTrue(covCollector.timestamps.isEmpty());

    cov.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    cov.transform(
        new DoubleRow(1, new double[] {1.0, 2.0}, new boolean[] {false, false}), covCollector);
    cov.transform(
        new DoubleRow(2, new double[] {3.0, 4.0}, new boolean[] {false, false}), covCollector);
    cov.terminate(covCollector);
    Assert.assertEquals(Collections.singletonList(0L), covCollector.timestamps);
    Assert.assertEquals(1.0, covCollector.values.get(0), 0.0);

    UDAFPearson pearson = new UDAFPearson();
    RecordingPointCollector pearsonCollector = new RecordingPointCollector();
    pearson.validate(new UDFParameterValidator(parameters));
    pearson.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    pearson.transform(
        new DoubleRow(1, new double[] {1.0, 1.0}, new boolean[] {false, false}), pearsonCollector);
    pearson.transform(
        new DoubleRow(2, new double[] {1.0, 2.0}, new boolean[] {false, false}), pearsonCollector);
    pearson.transform(
        new DoubleRow(3, new double[] {1.0, 3.0}, new boolean[] {false, false}), pearsonCollector);
    pearson.terminate(pearsonCollector);
    Assert.assertTrue(pearsonCollector.timestamps.isEmpty());

    pearson.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    pearson.transform(
        new DoubleRow(1, new double[] {1.0, 1.0}, new boolean[] {false, false}), pearsonCollector);
    pearson.transform(
        new DoubleRow(2, new double[] {2.0, 2.0}, new boolean[] {false, false}), pearsonCollector);
    pearson.transform(
        new DoubleRow(3, new double[] {3.0, 3.0}, new boolean[] {false, false}), pearsonCollector);
    pearson.terminate(pearsonCollector);
    Assert.assertEquals(Collections.singletonList(0L), pearsonCollector.timestamps);
    Assert.assertEquals(1.0, pearsonCollector.values.get(0), 1e-12);
  }

  @Test
  public void testCovarianceAndPearsonHandleLargeCommonOffsets() throws Exception {
    UDFParameters parameters = createTwoDoubleSeriesParameters(Collections.emptyMap());
    UDAFCov cov = new UDAFCov();
    RecordingPointCollector covCollector = new RecordingPointCollector();
    cov.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    cov.transform(new DoubleRow(1, new double[] {1e12, 1e12}, new boolean[2]), covCollector);
    cov.transform(
        new DoubleRow(2, new double[] {1e12 + 1, 1e12 + 2}, new boolean[2]), covCollector);
    cov.transform(
        new DoubleRow(3, new double[] {1e12 + 2, 1e12 + 4}, new boolean[2]), covCollector);
    cov.terminate(covCollector);
    Assert.assertEquals(4.0 / 3, covCollector.values.get(0), 1e-12);

    UDAFPearson pearson = new UDAFPearson();
    RecordingPointCollector pearsonCollector = new RecordingPointCollector();
    pearson.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    pearson.transform(
        new DoubleRow(1, new double[] {1e12, 1e12}, new boolean[2]), pearsonCollector);
    pearson.transform(
        new DoubleRow(2, new double[] {1e12 + 1, 1e12 + 2}, new boolean[2]), pearsonCollector);
    pearson.transform(
        new DoubleRow(3, new double[] {1e12 + 2, 1e12 + 4}, new boolean[2]), pearsonCollector);
    pearson.terminate(pearsonCollector);
    Assert.assertEquals(1.0, pearsonCollector.values.get(0), 1e-12);
  }

  @Test
  public void testPearsonHandlesFiniteDoubleEndpoints() throws Exception {
    UDFParameters parameters = createTwoDoubleSeriesParameters(Collections.emptyMap());
    for (double[] yValues :
        new double[][] {
          {-Double.MAX_VALUE, Double.MAX_VALUE},
          {Double.MIN_VALUE, -Double.MIN_VALUE}
        }) {
      UDAFPearson pearson = new UDAFPearson();
      RecordingPointCollector collector = new RecordingPointCollector();
      pearson.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
      pearson.transform(
          new DoubleRow(1, new double[] {-Double.MAX_VALUE, yValues[0]}, new boolean[2]),
          collector);
      pearson.transform(
          new DoubleRow(2, new double[] {Double.MAX_VALUE, yValues[1]}, new boolean[2]), collector);
      pearson.terminate(collector);

      Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
      Assert.assertEquals(yValues[0] < yValues[1] ? 1.0 : -1.0, collector.values.get(0), 1e-12);
    }
  }

  @Test
  public void testCovarianceHandlesFiniteMixedRangeEndpoints() throws Exception {
    UDFParameters parameters = createTwoDoubleSeriesParameters(Collections.emptyMap());
    UDAFCov cov = new UDAFCov();
    RecordingPointCollector collector = new RecordingPointCollector();
    cov.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    cov.transform(
        new DoubleRow(1, new double[] {-Double.MAX_VALUE, -Double.MIN_VALUE}, new boolean[2]),
        collector);
    cov.transform(
        new DoubleRow(2, new double[] {Double.MAX_VALUE, Double.MIN_VALUE}, new boolean[2]),
        collector);
    cov.terminate(collector);

    Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
    Assert.assertEquals(Double.MAX_VALUE * Double.MIN_VALUE, collector.values.get(0), 1e-28);
  }

  @Test
  public void testCovariancePreservesCrossMomentAcrossScaleChanges() throws Exception {
    UDFParameters parameters = createTwoDoubleSeriesParameters(Collections.emptyMap());
    UDAFCov cov = new UDAFCov();
    RecordingPointCollector collector = new RecordingPointCollector();
    cov.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    cov.transform(
        new DoubleRow(1, new double[] {-Double.MIN_VALUE, -Double.MAX_VALUE}, new boolean[2]),
        collector);
    cov.transform(
        new DoubleRow(2, new double[] {Double.MIN_VALUE, Double.MAX_VALUE}, new boolean[2]),
        collector);
    cov.transform(
        new DoubleRow(3, new double[] {Double.MAX_VALUE, 0.0}, new boolean[2]), collector);
    cov.transform(
        new DoubleRow(4, new double[] {-Double.MAX_VALUE, 0.0}, new boolean[2]), collector);
    cov.terminate(collector);

    Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
    Assert.assertEquals(Double.MIN_VALUE * Double.MAX_VALUE / 2, collector.values.get(0), 1e-28);
  }

  @Test
  public void testFrequencyFunctionsIgnoreEmptyInput() throws Exception {
    RecordingPointCollector collector = new RecordingPointCollector();
    UDFParameters singleSeries = createSingleDoubleSeriesParameters(Collections.emptyMap());

    UDTFFFT fft = new UDTFFFT();
    fft.validate(new UDFParameterValidator(singleSeries));
    fft.beforeStart(singleSeries, new UDTFConfigurations(ZoneId.systemDefault()));
    fft.terminate(collector);

    Map<String, String> wpassAttributes = new HashMap<>();
    wpassAttributes.put("wpass", "0.5");
    UDFParameters wpassParameters = createSingleDoubleSeriesParameters(wpassAttributes);
    UDTFLowPass lowPass = new UDTFLowPass();
    lowPass.validate(new UDFParameterValidator(wpassParameters));
    lowPass.beforeStart(wpassParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    lowPass.terminate(collector);

    UDTFHighPass highPass = new UDTFHighPass();
    highPass.validate(new UDFParameterValidator(wpassParameters));
    highPass.beforeStart(wpassParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    highPass.terminate(collector);

    Map<String, String> waveletAttributes = new HashMap<>();
    waveletAttributes.put("method", "Haar");
    UDFParameters waveletParameters = createSingleDoubleSeriesParameters(waveletAttributes);
    UDTFDWT dwt = new UDTFDWT();
    dwt.validate(new UDFParameterValidator(waveletParameters));
    dwt.beforeStart(waveletParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    dwt.terminate(collector);

    UDTFIDWT idwt = new UDTFIDWT();
    idwt.validate(new UDFParameterValidator(waveletParameters));
    idwt.beforeStart(waveletParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    idwt.terminate(collector);

    UDFEnvelopeAnalysis envelopeAnalysis = new UDFEnvelopeAnalysis();
    envelopeAnalysis.validate(new UDFParameterValidator(singleSeries));
    envelopeAnalysis.beforeStart(singleSeries, new UDTFConfigurations(ZoneId.systemDefault()));
    envelopeAnalysis.terminate(collector);

    UDFParameters twoSeries = createTwoDoubleSeriesParameters(Collections.emptyMap());
    UDTFIFFT ifft = new UDTFIFFT();
    ifft.validate(new UDFParameterValidator(twoSeries));
    ifft.beforeStart(twoSeries, new UDTFConfigurations(ZoneId.systemDefault()));
    ifft.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  @Test
  public void testFFTAcceptsCaseInsensitiveResultParameter() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("result", "ABS");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    RecordingPointCollector collector = new RecordingPointCollector();
    UDTFFFT fft = new UDTFFFT();

    fft.validate(new UDFParameterValidator(parameters));
    fft.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    fft.transform(new DoubleRow(1, 1.0), collector);
    fft.transform(new DoubleRow(2, 2.0), collector);
    fft.terminate(collector);

    Assert.assertFalse(collector.timestamps.isEmpty());
  }

  @Test
  public void testEnvelopeAnalysisSkipsInvalidAutoFrequency() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    RecordingPointCollector collector = new RecordingPointCollector();
    UDFEnvelopeAnalysis envelopeAnalysis = new UDFEnvelopeAnalysis();

    envelopeAnalysis.validate(new UDFParameterValidator(parameters));
    envelopeAnalysis.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    envelopeAnalysis.transform(new DoubleRow(1, 1.0), collector);
    envelopeAnalysis.transform(new DoubleRow(1, 2.0), collector);
    envelopeAnalysis.transform(new DoubleRow(1, 3.0), collector);
    envelopeAnalysis.transform(new DoubleRow(1, 4.0), collector);
    envelopeAnalysis.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  @Test
  public void testEnvelopeAnalysisSkipsNonFiniteEnvelopeValues() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("frequency", "1");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    RecordingPointCollector collector = new RecordingPointCollector();
    UDFEnvelopeAnalysis envelopeAnalysis = new UDFEnvelopeAnalysis();

    envelopeAnalysis.validate(new UDFParameterValidator(parameters));
    envelopeAnalysis.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    envelopeAnalysis.transform(new DoubleRow(1, Double.MAX_VALUE), collector);
    envelopeAnalysis.transform(new DoubleRow(2, Double.MAX_VALUE), collector);
    envelopeAnalysis.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  @Test
  public void testFrequencyFunctionsSkipNonFiniteComputedOutputs() throws Exception {
    UDFParameters singleSeries = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDFParameters twoSeries = createTwoDoubleSeriesParameters(Collections.emptyMap());

    UDTFFFT fft = new UDTFFFT();
    RecordingPointCollector fftCollector = new RecordingPointCollector();
    fft.validate(new UDFParameterValidator(singleSeries));
    fft.beforeStart(singleSeries, new UDTFConfigurations(ZoneId.systemDefault()));
    fft.transform(new DoubleRow(1, Double.MAX_VALUE), fftCollector);
    fft.transform(new DoubleRow(2, Double.MAX_VALUE), fftCollector);
    fft.terminate(fftCollector);
    assertAllValuesFinite(fftCollector);

    UDTFConv conv = new UDTFConv();
    RecordingPointCollector convCollector = new RecordingPointCollector();
    conv.validate(new UDFParameterValidator(twoSeries));
    conv.beforeStart(twoSeries, new UDTFConfigurations(ZoneId.systemDefault()));
    conv.transform(
        new DoubleRow(
            1, new double[] {Double.MAX_VALUE, Double.MAX_VALUE}, new boolean[] {false, false}),
        convCollector);
    conv.terminate(convCollector);
    assertAllValuesFinite(convCollector);

    UDTFDeconv deconv = new UDTFDeconv();
    RecordingPointCollector deconvCollector = new RecordingPointCollector();
    deconv.validate(new UDFParameterValidator(twoSeries));
    deconv.beforeStart(twoSeries, new UDTFConfigurations(ZoneId.systemDefault()));
    deconv.transform(
        new DoubleRow(1, new double[] {1.0, Double.MIN_VALUE}, new boolean[] {false, false}),
        deconvCollector);
    deconv.terminate(deconvCollector);
    assertAllValuesFinite(deconvCollector);

    Map<String, String> wpassAttributes = new HashMap<>();
    wpassAttributes.put("wpass", "0.5");
    UDFParameters wpassParameters = createSingleDoubleSeriesParameters(wpassAttributes);

    UDTFLowPass lowPass = new UDTFLowPass();
    RecordingPointCollector lowPassCollector = new RecordingPointCollector();
    lowPass.validate(new UDFParameterValidator(wpassParameters));
    lowPass.beforeStart(wpassParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    lowPass.transform(new DoubleRow(1, Double.MAX_VALUE), lowPassCollector);
    lowPass.transform(new DoubleRow(2, Double.MAX_VALUE), lowPassCollector);
    lowPass.terminate(lowPassCollector);
    assertAllValuesFinite(lowPassCollector);

    UDTFHighPass highPass = new UDTFHighPass();
    RecordingPointCollector highPassCollector = new RecordingPointCollector();
    highPass.validate(new UDFParameterValidator(wpassParameters));
    highPass.beforeStart(wpassParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    highPass.transform(new DoubleRow(1, Double.MAX_VALUE), highPassCollector);
    highPass.transform(new DoubleRow(2, Double.MAX_VALUE), highPassCollector);
    highPass.terminate(highPassCollector);
    assertAllValuesFinite(highPassCollector);

    Map<String, String> dwtAttributes = new HashMap<>();
    dwtAttributes.put("method", "Haar");
    UDFParameters dwtParameters = createSingleDoubleSeriesParameters(dwtAttributes);

    UDTFDWT dwt = new UDTFDWT();
    RecordingPointCollector dwtCollector = new RecordingPointCollector();
    dwt.validate(new UDFParameterValidator(dwtParameters));
    dwt.beforeStart(dwtParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    dwt.transform(new DoubleRow(1, Double.MAX_VALUE), dwtCollector);
    dwt.transform(new DoubleRow(2, Double.MAX_VALUE), dwtCollector);
    dwt.terminate(dwtCollector);
    assertAllValuesFinite(dwtCollector);

    UDTFIDWT idwt = new UDTFIDWT();
    RecordingPointCollector idwtCollector = new RecordingPointCollector();
    idwt.validate(new UDFParameterValidator(dwtParameters));
    idwt.beforeStart(dwtParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    idwt.transform(new DoubleRow(1, Double.MAX_VALUE), idwtCollector);
    idwt.transform(new DoubleRow(2, Double.MAX_VALUE), idwtCollector);
    idwt.terminate(idwtCollector);
    assertAllValuesFinite(idwtCollector);

    UDTFIFFT ifft = new UDTFIFFT();
    RecordingPointCollector ifftCollector = new RecordingPointCollector();
    ifft.validate(new UDFParameterValidator(twoSeries));
    ifft.beforeStart(twoSeries, new UDTFConfigurations(ZoneId.systemDefault()));
    ifft.transform(
        new DoubleRow(
            0, new double[] {Double.MAX_VALUE, Double.MAX_VALUE}, new boolean[] {false, false}),
        ifftCollector);
    ifft.transform(
        new DoubleRow(
            1, new double[] {Double.MAX_VALUE, Double.MAX_VALUE}, new boolean[] {false, false}),
        ifftCollector);
    ifft.terminate(ifftCollector);
    assertAllValuesFinite(ifftCollector);
  }

  @Test
  public void testFrequencyFunctionsResetBuffersBetweenRuns() throws Exception {
    UDFParameters singleSeries = createSingleDoubleSeriesParameters(Collections.emptyMap());

    UDTFFFT fft = new UDTFFFT();
    fft.validate(new UDFParameterValidator(singleSeries));
    RecordingPointCollector fftCollector = new RecordingPointCollector();
    fft.beforeStart(singleSeries, new UDTFConfigurations(ZoneId.systemDefault()));
    fft.transform(new DoubleRow(1, 1.0), fftCollector);
    fft.transform(new DoubleRow(2, 2.0), fftCollector);
    fft.terminate(fftCollector);
    Assert.assertFalse(fftCollector.timestamps.isEmpty());

    fftCollector.timestamps.clear();
    fftCollector.values.clear();
    fft.beforeStart(singleSeries, new UDTFConfigurations(ZoneId.systemDefault()));
    fft.transform(nullDoubleRow(3), fftCollector);
    fft.terminate(fftCollector);
    Assert.assertTrue(fftCollector.timestamps.isEmpty());

    Map<String, String> wpassAttributes = new HashMap<>();
    wpassAttributes.put("wpass", "0.5");
    UDFParameters wpassParameters = createSingleDoubleSeriesParameters(wpassAttributes);

    UDTFLowPass lowPass = new UDTFLowPass();
    RecordingPointCollector lowPassCollector = new RecordingPointCollector();
    lowPass.validate(new UDFParameterValidator(wpassParameters));
    lowPass.beforeStart(wpassParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    lowPass.transform(new DoubleRow(1, 1.0), lowPassCollector);
    lowPass.transform(new DoubleRow(2, 2.0), lowPassCollector);
    lowPass.terminate(lowPassCollector);
    Assert.assertFalse(lowPassCollector.timestamps.isEmpty());

    lowPassCollector.timestamps.clear();
    lowPassCollector.values.clear();
    lowPass.beforeStart(wpassParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    lowPass.transform(nullDoubleRow(3), lowPassCollector);
    lowPass.terminate(lowPassCollector);
    Assert.assertTrue(lowPassCollector.timestamps.isEmpty());

    UDTFHighPass highPass = new UDTFHighPass();
    RecordingPointCollector highPassCollector = new RecordingPointCollector();
    highPass.validate(new UDFParameterValidator(wpassParameters));
    highPass.beforeStart(wpassParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    highPass.transform(new DoubleRow(1, 1.0), highPassCollector);
    highPass.transform(new DoubleRow(2, 2.0), highPassCollector);
    highPass.terminate(highPassCollector);
    Assert.assertFalse(highPassCollector.timestamps.isEmpty());

    highPassCollector.timestamps.clear();
    highPassCollector.values.clear();
    highPass.beforeStart(wpassParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    highPass.transform(nullDoubleRow(3), highPassCollector);
    highPass.terminate(highPassCollector);
    Assert.assertTrue(highPassCollector.timestamps.isEmpty());

    UDFEnvelopeAnalysis envelopeAnalysis = new UDFEnvelopeAnalysis();
    RecordingPointCollector envelopeCollector = new RecordingPointCollector();
    envelopeAnalysis.validate(new UDFParameterValidator(singleSeries));
    envelopeAnalysis.beforeStart(singleSeries, new UDTFConfigurations(ZoneId.systemDefault()));
    envelopeAnalysis.transform(new DoubleRow(1, 1.0), envelopeCollector);
    envelopeAnalysis.transform(new DoubleRow(2, 2.0), envelopeCollector);
    envelopeAnalysis.terminate(envelopeCollector);
    Assert.assertFalse(envelopeCollector.timestamps.isEmpty());

    envelopeCollector.timestamps.clear();
    envelopeCollector.values.clear();
    envelopeAnalysis.beforeStart(singleSeries, new UDTFConfigurations(ZoneId.systemDefault()));
    envelopeAnalysis.transform(nullDoubleRow(3), envelopeCollector);
    envelopeAnalysis.terminate(envelopeCollector);
    Assert.assertTrue(envelopeCollector.timestamps.isEmpty());
  }

  @Test
  public void testIFFTClearsBuffersBetweenRuns() throws Exception {
    UDFParameters parameters = createTwoDoubleSeriesParameters(Collections.emptyMap());
    UDTFIFFT ifft = new UDTFIFFT();
    RecordingPointCollector collector = new RecordingPointCollector();

    ifft.validate(new UDFParameterValidator(parameters));
    ifft.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    ifft.transform(
        new DoubleRow(0, new double[] {1.0, 0.0}, new boolean[] {false, false}), collector);
    ifft.transform(
        new DoubleRow(1, new double[] {0.0, 0.0}, new boolean[] {false, false}), collector);
    ifft.terminate(collector);
    Assert.assertFalse(collector.timestamps.isEmpty());

    collector.timestamps.clear();
    collector.values.clear();
    ifft.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    ifft.transform(
        new DoubleRow(0, new double[] {0.0, 0.0}, new boolean[] {true, false}), collector);
    ifft.transform(
        new DoubleRow(1, new double[] {0.0, Double.NaN}, new boolean[] {false, false}), collector);
    ifft.transform(
        new DoubleRow(-1, new double[] {1.0, 0.0}, new boolean[] {false, false}), collector);
    ifft.transform(
        new DoubleRow(Integer.MAX_VALUE / 2, new double[] {1.0, 0.0}, new boolean[] {false, false}),
        collector);
    ifft.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  @Test
  public void testMultiLayerDWTRoundTrip() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("method", "Haar");
    attributes.put("layer", "2");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    RecordingPointCollector dwtCollector = new RecordingPointCollector();

    UDTFDWT dwt = new UDTFDWT();
    dwt.validate(new UDFParameterValidator(parameters));
    dwt.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    dwt.transform(new DoubleRow(1, 1.0), dwtCollector);
    dwt.transform(new DoubleRow(2, 2.0), dwtCollector);
    dwt.transform(new DoubleRow(3, 3.0), dwtCollector);
    dwt.transform(new DoubleRow(4, 4.0), dwtCollector);
    dwt.terminate(dwtCollector);

    UDTFIDWT idwt = new UDTFIDWT();
    RecordingPointCollector idwtCollector = new RecordingPointCollector();
    idwt.validate(new UDFParameterValidator(parameters));
    idwt.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    for (int i = 0; i < dwtCollector.values.size(); i++) {
      idwt.transform(
          new DoubleRow(dwtCollector.timestamps.get(i), dwtCollector.values.get(i)), idwtCollector);
    }
    idwt.terminate(idwtCollector);

    Assert.assertEquals(Arrays.asList(1L, 2L, 3L, 4L), idwtCollector.timestamps);
    Assert.assertArrayEquals(
        new double[] {1.0, 2.0, 3.0, 4.0},
        idwtCollector.values.stream().mapToDouble(Double::doubleValue).toArray(),
        1e-9);
  }

  @Test
  public void testIFFTValidatesImaginaryInputType() {
    UDFParameters parameters =
        new UDFParameters(
            Arrays.asList("s1", "s2"),
            Arrays.asList(Type.DOUBLE, Type.TEXT),
            Collections.emptyMap());

    Assert.assertThrows(
        UDFInputSeriesDataTypeNotValidException.class,
        () -> new UDTFIFFT().validate(new UDFParameterValidator(parameters)));
  }

  @Test
  public void testARValidatesPositiveOrder() {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("p", "0");

    Assert.assertThrows(
        UDFParameterNotValidException.class,
        () ->
            new UDTFAR()
                .validate(
                    new UDFParameterValidator(createSingleDoubleSeriesParameters(attributes))));
  }

  @Test
  public void testARSkipsInvalidRows() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDTFAR ar = new UDTFAR();
    RecordingPointCollector collector = new RecordingPointCollector();

    ar.validate(new UDFParameterValidator(parameters));
    ar.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    ar.transform(new DoubleRow(1, 1.0), collector);
    ar.transform(new DoubleRow(2, Double.NaN), collector);
    ar.transform(new DoubleRow(3, 2.0), collector);
    ar.transform(new DoubleRow(4, 3.0), collector);
    ar.terminate(collector);

    Assert.assertEquals(Collections.singletonList(1L), collector.timestamps);
    Assert.assertTrue(Double.isFinite(collector.values.get(0)));
  }

  @Test
  public void testARSkipsDegenerateCoefficients() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("p", "2");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    UDTFAR ar = new UDTFAR();
    RecordingPointCollector collector = new RecordingPointCollector();

    ar.validate(new UDFParameterValidator(parameters));
    ar.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    ar.transform(new DoubleRow(1, 1.0), collector);
    ar.transform(new DoubleRow(2, 1.0), collector);
    ar.transform(new DoubleRow(3, 1.0), collector);
    ar.transform(new DoubleRow(4, 1.0), collector);
    ar.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  @Test
  public void testARPreservesCoefficientsForSmallAmplitudeInput() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDTFAR ar = new UDTFAR();
    RecordingPointCollector collector = new RecordingPointCollector();

    ar.validate(new UDFParameterValidator(parameters));
    ar.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    ar.transform(new DoubleRow(1, 1e-8), collector);
    ar.transform(new DoubleRow(2, 2e-8), collector);
    ar.transform(new DoubleRow(3, 3e-8), collector);
    ar.terminate(collector);

    Assert.assertEquals(Collections.singletonList(1L), collector.timestamps);
    Assert.assertEquals(6.0 / 7.0, collector.values.get(0), 1e-12);
  }

  @Test
  public void testClusterSkipsInvalidRows() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("l", "1");
    attributes.put("k", "2");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    UDTFCluster cluster = new UDTFCluster();
    RecordingPointCollector collector = new RecordingPointCollector();

    cluster.validate(new UDFParameterValidator(parameters));
    cluster.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    cluster.transform(new DoubleRow(1, 1.0), collector);
    cluster.transform(new DoubleRow(2, Double.POSITIVE_INFINITY), collector);
    cluster.transform(new DoubleRow(3, 2.0), collector);
    cluster.terminate(collector);

    Assert.assertEquals(Arrays.asList(1L, 3L), collector.timestamps);
    Assert.assertEquals(2, collector.values.size());
  }

  @Test
  public void testRequiredParametersAreValidatedBeforeStart() {
    UDFParameterValidator numericValidator =
        new UDFParameterValidator(createSingleDoubleSeriesParameters(Collections.emptyMap()));

    Assert.assertThrows(
        UDFAttributeNotProvidedException.class, () -> new UDTFCluster().validate(numericValidator));
    Assert.assertThrows(
        UDFAttributeNotProvidedException.class,
        () -> new UDTFResample().validate(numericValidator));
    Assert.assertThrows(
        UDFAttributeNotProvidedException.class, () -> new UDTFSpline().validate(numericValidator));
    Assert.assertThrows(
        UDFAttributeNotProvidedException.class,
        () -> new UDTFConsecutiveWindows().validate(numericValidator));
  }

  @Test
  public void testSplineRequiresAtLeastTwoPoints() {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("points", "1");

    Assert.assertThrows(
        UDFParameterNotValidException.class,
        () ->
            new UDTFSpline()
                .validate(
                    new UDFParameterValidator(createSingleDoubleSeriesParameters(attributes))));
  }

  @Test
  public void testSplineSkipsTooFewPointsAndHandlesNegativeTimestamps() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("points", "3");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);

    UDTFSpline spline = new UDTFSpline();
    RecordingPointCollector collector = new RecordingPointCollector();

    spline.validate(new UDFParameterValidator(parameters));
    spline.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    spline.transform(new DoubleRow(1, 1.0), collector);
    spline.transform(new DoubleRow(2, 2.0), collector);
    spline.transform(new DoubleRow(3, 3.0), collector);
    spline.transform(new DoubleRow(4, 4.0), collector);
    spline.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());

    spline.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    spline.transform(new DoubleRow(-5, 1.0), collector);
    spline.transform(new DoubleRow(-4, 2.0), collector);
    spline.transform(new DoubleRow(-3, 3.0), collector);
    spline.transform(new DoubleRow(-2, 4.0), collector);
    spline.transform(new DoubleRow(-1, 5.0), collector);
    spline.terminate(collector);

    Assert.assertEquals(Arrays.asList(-5L, -3L, -1L), collector.timestamps);
  }

  @Test
  public void testSplineHandlesLargeTimestampSpan() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("points", "3");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);

    UDTFSpline spline = new UDTFSpline();
    RecordingPointCollector collector = new RecordingPointCollector();

    spline.validate(new UDFParameterValidator(parameters));
    spline.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    spline.transform(new DoubleRow(0, 0.0), collector);
    spline.transform(new DoubleRow(1_500_000_000L, 1.0), collector);
    spline.transform(new DoubleRow(3_000_000_000L, 2.0), collector);
    spline.transform(new DoubleRow(4_500_000_000L, 3.0), collector);
    spline.transform(new DoubleRow(6_000_000_000L, 4.0), collector);
    spline.terminate(collector);

    Assert.assertEquals(Arrays.asList(0L, 3_000_000_000L, 6_000_000_000L), collector.timestamps);
    Assert.assertEquals(0.0, collector.values.get(0), 1e-9);
    Assert.assertEquals(2.0, collector.values.get(1), 1e-9);
    Assert.assertEquals(4.0, collector.values.get(2), 1e-9);
  }

  @Test
  public void testSplineHandlesFiniteValuesAcrossDoubleRange() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Map.of("points", "9"));
    UDTFSpline spline = new UDTFSpline();
    RecordingPointCollector collector = new RecordingPointCollector();
    double[] values = {-1e308, -5e307, 0.0, 5e307, 1e308};

    spline.validate(new UDFParameterValidator(parameters));
    spline.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    for (int i = 0; i < values.length; i++) {
      spline.transform(new DoubleRow(i * 10L, values[i]), collector);
    }
    spline.terminate(collector);

    Assert.assertEquals(
        Arrays.asList(0L, 5L, 10L, 15L, 20L, 25L, 30L, 35L, 40L), collector.timestamps);
    assertSplineValues(
        collector,
        new double[] {-1e308, -7.5e307, -5e307, -2.5e307, 0.0, 2.5e307, 5e307, 7.5e307, 1e308});
  }

  @Test
  public void testSplinePreservesSmallLocalValuesBesideExtremeValues() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Map.of("points", "9"));
    UDTFSpline spline = new UDTFSpline();
    RecordingPointCollector collector = new RecordingPointCollector();
    double[] values = {1e308, 1.0, 2.0, 3.0, 4.0};

    spline.validate(new UDFParameterValidator(parameters));
    spline.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    for (int i = 0; i < values.length; i++) {
      spline.transform(new DoubleRow(i * 10L, values[i]), collector);
    }
    spline.terminate(collector);

    Assert.assertEquals(
        Arrays.asList(0L, 5L, 10L, 15L, 20L, 25L, 30L, 35L, 40L), collector.timestamps);
    assertSplineValues(collector, new double[] {1e308, 5e307, 1.0, 1.5, 2.0, 2.5, 3.0, 3.5, 4.0});
  }

  @Test
  public void testSplineSkipsNonIncreasingTimestamps() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("points", "3");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);

    UDTFSpline spline = new UDTFSpline();
    RecordingPointCollector collector = new RecordingPointCollector();

    spline.validate(new UDFParameterValidator(parameters));
    spline.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    spline.transform(new DoubleRow(0, 0.0), collector);
    spline.transform(new DoubleRow(10, 1.0), collector);
    spline.transform(new DoubleRow(10, 100.0), collector);
    spline.transform(new DoubleRow(20, 2.0), collector);
    spline.transform(new DoubleRow(30, 3.0), collector);
    spline.transform(new DoubleRow(40, 4.0), collector);
    spline.terminate(collector);

    Assert.assertEquals(Arrays.asList(0L, 20L, 40L), collector.timestamps);
    Assert.assertEquals(0.0, collector.values.get(0), 1e-9);
    Assert.assertEquals(2.0, collector.values.get(1), 1e-9);
    Assert.assertEquals(4.0, collector.values.get(2), 1e-9);
  }

  @Test
  public void testSplinePreservesSmallIntervalsAtLargeTimestamps() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("points", "3");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    UDTFSpline spline = new UDTFSpline();
    RecordingPointCollector collector = new RecordingPointCollector();
    long start = 1_700_000_000_000_000_000L;
    spline.validate(new UDFParameterValidator(parameters));
    spline.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    for (int i = 0; i < 5; i++) {
      spline.transform(new DoubleRow(start + i, i), collector);
    }
    spline.terminate(collector);

    Assert.assertEquals(Arrays.asList(start, start + 2, start + 4), collector.timestamps);
    Assert.assertEquals(Arrays.asList(0.0, 2.0, 4.0), collector.values);
  }

  @Test
  public void testSplineHandlesTimestampRangeAcrossLongBounds() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("points", "3");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    UDTFSpline spline = new UDTFSpline();
    RecordingPointCollector collector = new RecordingPointCollector();
    long[] timestamps = {
      Long.MIN_VALUE, Long.MIN_VALUE / 2, 0L, Long.MAX_VALUE / 2, Long.MAX_VALUE
    };
    spline.validate(new UDFParameterValidator(parameters));
    spline.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    for (int i = 0; i < timestamps.length; i++) {
      spline.transform(new DoubleRow(timestamps[i], i), collector);
    }
    spline.terminate(collector);

    Assert.assertEquals(Arrays.asList(Long.MIN_VALUE, 0L, Long.MAX_VALUE), collector.timestamps);
    Assert.assertEquals(Arrays.asList(0.0, 2.0, 4.0), collector.values);
  }

  @Test
  public void testSplinePreservesCloseTimestampsInsideWideTimestampRange() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("points", "3");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    UDTFSpline spline = new UDTFSpline();
    RecordingPointCollector collector = new RecordingPointCollector();

    spline.validate(new UDFParameterValidator(parameters));
    spline.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    spline.transform(new DoubleRow(Long.MIN_VALUE, -0.5), collector);
    spline.transform(new DoubleRow(-1, -5.421010862427522e-20), collector);
    spline.transform(new DoubleRow(0, 0.0), collector);
    spline.transform(new DoubleRow(1, 5.421010862427522e-20), collector);
    spline.transform(new DoubleRow(Long.MAX_VALUE, 0.5), collector);
    spline.terminate(collector);

    Assert.assertEquals(Arrays.asList(Long.MIN_VALUE, 0L, Long.MAX_VALUE), collector.timestamps);
    Assert.assertEquals(Arrays.asList(-0.5, 0.0, 0.5), collector.values);
  }

  @Test
  public void testSplinePreservesDenseTimestampClustersAcrossWideRange() throws Exception {
    long span = 1L << 60;
    for (long[] times :
        new long[][] {{0, 1, 2, 3, 4, span}, {-span, -4, -3, -2, -1, 0}, {-span, -1, 0, 1, span}}) {
      UDFParameters parameters = createSingleDoubleSeriesParameters(Map.of("points", "5"));
      UDTFSpline spline = new UDTFSpline();
      RecordingPointCollector collector = new RecordingPointCollector();
      spline.validate(new UDFParameterValidator(parameters));
      spline.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
      for (long time : times) {
        spline.transform(new DoubleRow(time, Math.scalb((double) time, -60)), collector);
      }
      spline.terminate(collector);

      long first = times[0];
      long last = times[times.length - 1];
      long step = (last - first) / 4;
      double firstValue = Math.scalb((double) first, -60);
      double valueStep = Math.scalb((double) step, -60);
      Assert.assertEquals(
          Arrays.asList(first, first + step, first + 2 * step, first + 3 * step, last),
          collector.timestamps);
      Assert.assertEquals(
          Arrays.asList(
              firstValue,
              firstValue + valueStep,
              firstValue + 2 * valueStep,
              firstValue + 3 * valueStep,
              Math.scalb((double) last, -60)),
          collector.values);
    }
  }

  @Test
  public void testSplinePreservesDenseTimestampClustersAtBothLongEndpoints() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Map.of("points", "3"));
    UDTFSpline spline = new UDTFSpline();
    RecordingPointCollector collector = new RecordingPointCollector();
    long[] times = {Long.MIN_VALUE, Long.MIN_VALUE + 1, 0L, Long.MAX_VALUE - 1, Long.MAX_VALUE};
    double[] values = {0.0, 10.0, 4.0, 20.0, 30.0};

    spline.validate(new UDFParameterValidator(parameters));
    spline.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    for (int i = 0; i < times.length; i++) {
      spline.transform(new DoubleRow(times[i], values[i]), collector);
    }
    spline.terminate(collector);

    Assert.assertEquals(Arrays.asList(Long.MIN_VALUE, 0L, Long.MAX_VALUE), collector.timestamps);
    Assert.assertEquals(Arrays.asList(0.0, 4.0, 30.0), collector.values);
  }

  @Test
  public void testSplineRetainsAkimaWeightsAndEndpointDerivatives() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Map.of("points", "9"));
    UDTFSpline spline = new UDTFSpline();
    RecordingPointCollector collector = new RecordingPointCollector();
    spline.validate(new UDFParameterValidator(parameters));
    spline.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    double[] values = {0, 1, 1, 2, 6};
    for (int i = 0; i < values.length; i++) {
      spline.transform(new DoubleRow(2L * i, values[i]), collector);
    }
    spline.terminate(collector);

    Assert.assertEquals(Arrays.asList(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L), collector.timestamps);
    Assert.assertEquals(
        Arrays.asList(0.0, 0.625, 1.0, 1.03125, 1.0, 1.21875, 2.0, 3.625, 6.0), collector.values);
  }

  @Test
  public void testSplineEvaluatesAtRoundedOutputTimestamps() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Map.of("points", "4"));
    UDTFSpline spline = new UDTFSpline();
    RecordingPointCollector collector = new RecordingPointCollector();

    spline.validate(new UDFParameterValidator(parameters));
    spline.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    for (int i = 0; i < 5; i++) {
      spline.transform(new DoubleRow(i, i), collector);
    }
    spline.terminate(collector);

    Assert.assertEquals(Arrays.asList(0L, 1L, 3L, 4L), collector.timestamps);
    Assert.assertEquals(Arrays.asList(0.0, 1.0, 3.0, 4.0), collector.values);
  }

  @Test
  public void testSplineEmitsEachAvailableTimestampAtMostOnce() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Map.of("points", "10"));
    UDTFSpline spline = new UDTFSpline();
    RecordingPointCollector collector =
        new RecordingPointCollector() {
          private Long previous;

          @Override
          public void putDouble(long timestamp, double value) {
            if (previous != null) {
              Assert.assertTrue("Output timestamps must increase", timestamp > previous);
            }
            previous = timestamp;
            super.putDouble(timestamp, value);
          }
        };
    spline.validate(new UDFParameterValidator(parameters));
    spline.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    for (int i = 0; i < 5; i++) {
      spline.transform(new DoubleRow(i, i), collector);
    }
    spline.terminate(collector);

    Assert.assertEquals(Arrays.asList(0L, 1L, 2L, 3L, 4L), collector.timestamps);
    Assert.assertEquals(Arrays.asList(0.0, 1.0, 2.0, 3.0, 4.0), collector.values);
  }

  @Test
  public void testSplinePreservesEndpointsWhenCoordinatesCollide() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Map.of("points", "3"));
    UDTFSpline spline = new UDTFSpline();
    RecordingPointCollector collector = new RecordingPointCollector();
    long[] times = {
      Long.MIN_VALUE,
      Long.MIN_VALUE + 1,
      Long.MIN_VALUE / 2,
      0,
      Long.MAX_VALUE / 2,
      Long.MAX_VALUE - 1,
      Long.MAX_VALUE
    };
    double[] values = {0, 99, 1, 2, 3, 99, 4};

    spline.validate(new UDFParameterValidator(parameters));
    spline.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    for (int i = 0; i < times.length; i++) {
      spline.transform(new DoubleRow(times[i], values[i]), collector);
    }
    spline.terminate(collector);

    Assert.assertEquals(Arrays.asList(Long.MIN_VALUE, 0L, Long.MAX_VALUE), collector.timestamps);
    Assert.assertEquals(Arrays.asList(0.0, 2.0, 4.0), collector.values);
  }

  @Test
  public void testOutlierValidatesRuntimeSensitiveParameters() {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("s", "0");

    Assert.assertThrows(
        UDFParameterNotValidException.class,
        () ->
            new UDTFOutlier()
                .validate(
                    new UDFParameterValidator(createSingleDoubleSeriesParameters(attributes))));

    Assert.assertThrows(
        UDFInputSeriesDataTypeNotValidException.class,
        () ->
            new UDTFOutlier()
                .validate(
                    new UDFParameterValidator(
                        createSingleTextSeriesParameters(Collections.emptyMap()))));
  }

  @Test
  public void testOutlierResetsBuffersBetweenRunsAndSkipsInvalidValues() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("w", "3");
    attributes.put("s", "1");
    attributes.put("k", "3");
    attributes.put("r", "0");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    UDTFOutlier outlier = new UDTFOutlier();
    RecordingPointCollector collector = new RecordingPointCollector();

    outlier.validate(new UDFParameterValidator(parameters));
    outlier.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    outlier.transform(new DoubleRow(1, 1.0), collector);
    outlier.transform(new DoubleRow(2, 100.0), collector);
    outlier.transform(new DoubleRow(3, 1.0), collector);
    outlier.transform(new DoubleRow(4, 2.0), collector);
    outlier.terminate(collector);

    Assert.assertFalse(collector.timestamps.isEmpty());

    collector.timestamps.clear();
    collector.values.clear();
    outlier.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    outlier.transform(new DoubleRow(5, new double[] {0.0}, new boolean[] {true}), collector);
    outlier.transform(new DoubleRow(6, Double.NaN), collector);
    outlier.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  @Test
  public void testIntegralResetsBetweenRunsAndIgnoresNullRows() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("unit", "1ms");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    UDAFIntegral integral = new UDAFIntegral();
    RecordingPointCollector collector = new RecordingPointCollector();

    integral.validate(new UDFParameterValidator(parameters));
    integral.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    integral.transform(new DoubleRow(0, 1.0), collector);
    integral.transform(new DoubleRow(1, new double[] {0.0}, new boolean[] {true}), collector);
    integral.transform(new DoubleRow(2, 3.0), collector);
    integral.terminate(collector);

    Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
    Assert.assertEquals(4.0, collector.values.get(0), 0.0);

    collector.timestamps.clear();
    collector.values.clear();
    integral.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    integral.terminate(collector);

    Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
    Assert.assertEquals(0.0, collector.values.get(0), 0.0);

    collector.timestamps.clear();
    collector.values.clear();
    integral.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    integral.transform(new DoubleRow(-2, 1.0), collector);
    integral.transform(new DoubleRow(-1, 3.0), collector);
    integral.terminate(collector);

    Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
    Assert.assertEquals(2.0, collector.values.get(0), 0.0);
  }

  @Test
  public void testIntegralHandlesTimeDifferenceAcrossLongRange() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("unit", "1ms");
    UDFParameters parameters = createSingleDoubleSeriesParameters(attributes);
    UDAFIntegral integral = new UDAFIntegral();
    RecordingPointCollector collector = new RecordingPointCollector();

    integral.validate(new UDFParameterValidator(parameters));
    integral.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    integral.transform(new DoubleRow(Long.MIN_VALUE, 1.0), collector);
    integral.transform(new DoubleRow(0, 1.0), collector);
    integral.transform(new DoubleRow(Long.MAX_VALUE, 1.0), collector);
    integral.terminate(collector);

    Assert.assertEquals(Math.scalb(1.0, 64), collector.values.get(0), 0.0);
  }

  @Test
  public void testIntegralUsesNanosecondHourAndDayUnits() throws Exception {
    String[] units = {"1h", "1d"};
    long[] spans = {3_600_000_000_000L, 86_400_000_000_000L};
    for (int i = 0; i < units.length; i++) {
      UDFParameters parameters =
          new UDFParameters(
              Collections.singletonList("s1"),
              Collections.singletonList(Type.DOUBLE),
              Map.of("unit", units[i]),
              Map.of("timestampPrecision", "ns"));
      UDAFIntegral integral = new UDAFIntegral();
      RecordingPointCollector collector = new RecordingPointCollector();
      integral.validate(new UDFParameterValidator(parameters));
      integral.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
      integral.transform(new DoubleRow(0, 2.0), collector);
      integral.transform(new DoubleRow(spans[i], 2.0), collector);
      integral.terminate(collector);

      Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
      Assert.assertEquals(2.0, collector.values.get(0), 0.0);
    }
  }

  @Test
  public void testIntegralScalesExtremeAreasBeforeConvertingToDouble() throws Exception {
    UDAFIntegral integral = new UDAFIntegral();
    UDFParameters parameters =
        createSingleDoubleSeriesParameters(Map.of("unit", Long.MAX_VALUE + "ms"));
    integral.validate(new UDFParameterValidator(parameters));
    for (double value : new double[] {1e300, -1e300}) {
      RecordingPointCollector collector = new RecordingPointCollector();
      integral.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
      integral.transform(new DoubleRow(Long.MIN_VALUE, value), collector);
      integral.transform(new DoubleRow(0, value), collector);
      integral.transform(new DoubleRow(Long.MAX_VALUE, value), collector);
      integral.terminate(collector);

      Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
      Assert.assertEquals(value * 2, collector.values.get(0), 0.0);
    }
  }

  @Test
  public void testIntegralPreservesExtremeAndSubnormalEndpointValues() throws Exception {
    UDAFIntegral integral = new UDAFIntegral();
    UDFParameters parameters = createSingleDoubleSeriesParameters(Map.of("unit", "1ms"));
    for (double value : new double[] {Double.MAX_VALUE, -Double.MAX_VALUE, Double.MIN_VALUE}) {
      RecordingPointCollector collector = new RecordingPointCollector();
      integral.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
      integral.transform(new DoubleRow(Long.MAX_VALUE - 1, value), collector);
      integral.transform(new DoubleRow(Long.MAX_VALUE, value), collector);
      integral.terminate(collector);

      Assert.assertEquals(value, collector.values.get(0), 0.0);
    }
  }

  @Test
  public void testIntegralAvgUsesFirstFinitePointAndResetsBetweenRuns() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDAFIntegralAvg integralAvg = new UDAFIntegralAvg();
    RecordingPointCollector collector = new RecordingPointCollector();

    integralAvg.validate(new UDFParameterValidator(parameters));
    integralAvg.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    integralAvg.transform(new DoubleRow(1, new double[] {0.0}, new boolean[] {true}), collector);
    integralAvg.transform(new DoubleRow(2, 5.0), collector);
    integralAvg.terminate(collector);

    Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
    Assert.assertEquals(5.0, collector.values.get(0), 0.0);

    collector.timestamps.clear();
    collector.values.clear();
    integralAvg.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    integralAvg.terminate(collector);

    Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
    Assert.assertEquals(0.0, collector.values.get(0), 0.0);

    collector.timestamps.clear();
    collector.values.clear();
    integralAvg.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    integralAvg.transform(new DoubleRow(-2, 1.0), collector);
    integralAvg.transform(new DoubleRow(-1, 3.0), collector);
    integralAvg.terminate(collector);

    Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
    Assert.assertEquals(2.0, collector.values.get(0), 0.0);
  }

  @Test
  public void testIntegralAvgHandlesTimeDifferenceAcrossLongRange() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDAFIntegralAvg integralAvg = new UDAFIntegralAvg();
    RecordingPointCollector collector = new RecordingPointCollector();

    integralAvg.validate(new UDFParameterValidator(parameters));
    integralAvg.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    integralAvg.transform(new DoubleRow(Long.MIN_VALUE, 0.0), collector);
    integralAvg.transform(new DoubleRow(0, 0.0), collector);
    integralAvg.transform(new DoubleRow(Long.MAX_VALUE, 1.0), collector);
    integralAvg.terminate(collector);

    Assert.assertEquals(0.25, collector.values.get(0), 0.0);
  }

  @Test
  public void testIntegralAvgNormalizesExtremeAreasBeforeConvertingToDouble() throws Exception {
    UDAFIntegralAvg integralAvg = new UDAFIntegralAvg();
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    for (double value :
        new double[] {1e300, -1e300, Double.MAX_VALUE, -Double.MAX_VALUE, Double.MIN_VALUE}) {
      RecordingPointCollector collector = new RecordingPointCollector();
      integralAvg.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
      integralAvg.transform(new DoubleRow(Long.MIN_VALUE, value), collector);
      integralAvg.transform(new DoubleRow(0, value), collector);
      integralAvg.transform(new DoubleRow(Long.MAX_VALUE, value), collector);
      integralAvg.terminate(collector);

      Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
      Assert.assertEquals(value, collector.values.get(0), 0.0);
    }
  }

  @Test
  public void testSpreadSkipsInvalidRowsAndResetsBetweenRuns() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDAFSpread spread = new UDAFSpread();
    RecordingPointCollector collector = new RecordingPointCollector();

    spread.validate(new UDFParameterValidator(parameters));
    spread.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    spread.transform(nullDoubleRow(1), collector);
    spread.transform(new DoubleRow(2, Double.NaN), collector);
    spread.transform(new DoubleRow(3, 1.0), collector);
    spread.transform(new DoubleRow(4, 4.0), collector);
    spread.terminate(collector);

    Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
    Assert.assertEquals(3.0, collector.values.get(0), 0.0);

    collector.timestamps.clear();
    collector.values.clear();
    spread.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    spread.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  @Test
  public void testSpreadRejectsIntegerOverflow() throws Exception {
    UDFParameters intParameters =
        new UDFParameters(
            Collections.singletonList("s1"),
            Collections.singletonList(Type.INT32),
            Collections.emptyMap());
    UDAFSpread intSpread = new UDAFSpread();
    RecordingPointCollector intCollector = new RecordingPointCollector();
    intSpread.validate(new UDFParameterValidator(intParameters));
    intSpread.beforeStart(intParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    intSpread.transform(new IntRow(1, Integer.MIN_VALUE), intCollector);
    intSpread.transform(new IntRow(2, Integer.MAX_VALUE), intCollector);
    Assert.assertThrows(UDFException.class, () -> intSpread.terminate(intCollector));

    UDFParameters longParameters =
        new UDFParameters(
            Collections.singletonList("s1"),
            Collections.singletonList(Type.INT64),
            Collections.emptyMap());
    UDAFSpread longSpread = new UDAFSpread();
    RecordingPointCollector longCollector = new RecordingPointCollector();
    longSpread.validate(new UDFParameterValidator(longParameters));
    longSpread.beforeStart(longParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    longSpread.transform(new LongRow(1, Long.MIN_VALUE), longCollector);
    longSpread.transform(new LongRow(2, Long.MAX_VALUE), longCollector);
    Assert.assertThrows(UDFException.class, () -> longSpread.terminate(longCollector));
  }

  @Test
  public void testDistinctSkipsNullRows() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDTFDistinct distinct = new UDTFDistinct();
    RecordingPointCollector collector = new RecordingPointCollector();

    distinct.validate(new UDFParameterValidator(parameters));
    distinct.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    distinct.transform(nullDoubleRow(1), collector);
    distinct.transform(new DoubleRow(2, 2.0), collector);
    distinct.terminate(collector);

    Assert.assertEquals(Collections.singletonList(0L), collector.timestamps);
    Assert.assertEquals(2.0, collector.values.get(0), 0.0);
  }

  @Test
  public void testRepairFunctionsHandleNullAndShortInputs() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    RecordingPointCollector collector = new RecordingPointCollector();

    UDTFValueFill valueFill = new UDTFValueFill();
    valueFill.validate(new UDFParameterValidator(parameters));
    valueFill.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    valueFill.transform(
        new SimpleRowWindow(nullDoubleRow(1), new DoubleRow(2, 5.0), new DoubleRow(3, 7.0)),
        collector);
    Assert.assertEquals(Arrays.asList(1L, 2L, 3L), collector.timestamps);
    Assert.assertEquals(5.0, collector.values.get(0), 0.0);

    collector.timestamps.clear();
    collector.values.clear();
    valueFill.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    valueFill.transform(new SimpleRowWindow(nullDoubleRow(1), nullDoubleRow(2)), collector);
    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());

    collector.timestamps.clear();
    collector.values.clear();
    Map<String, String> screenFillAttributes = new HashMap<>();
    screenFillAttributes.put("method", "screen");
    UDFParameters screenFillParameters = createSingleDoubleSeriesParameters(screenFillAttributes);
    UDTFValueFill screenFill = new UDTFValueFill();
    screenFill.validate(new UDFParameterValidator(screenFillParameters));
    screenFill.beforeStart(screenFillParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    screenFill.transform(new SimpleRowWindow(nullDoubleRow(1), nullDoubleRow(2)), collector);
    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());

    collector.timestamps.clear();
    collector.values.clear();
    Map<String, String> arFillAttributes = new HashMap<>();
    arFillAttributes.put("method", "ar");
    UDFParameters arFillParameters = createSingleDoubleSeriesParameters(arFillAttributes);
    UDTFValueFill arFill = new UDTFValueFill();
    arFill.validate(new UDFParameterValidator(arFillParameters));
    arFill.beforeStart(arFillParameters, new UDTFConfigurations(ZoneId.systemDefault()));
    arFill.transform(
        new SimpleRowWindow(new DoubleRow(1, 4.0), new DoubleRow(2, 2.0), nullDoubleRow(3)),
        collector);
    Assert.assertEquals(Arrays.asList(1L, 2L, 3L), collector.timestamps);
    Assert.assertEquals(1.2, collector.values.get(2), 1e-9);

    collector.timestamps.clear();
    collector.values.clear();
    UDTFValueRepair valueRepair = new UDTFValueRepair();
    valueRepair.validate(new UDFParameterValidator(parameters));
    valueRepair.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    valueRepair.transform(
        new SimpleRowWindow(nullDoubleRow(1), new DoubleRow(2, 5.0), new DoubleRow(3, 7.0)),
        collector);
    Assert.assertEquals(Arrays.asList(1L, 2L, 3L), collector.timestamps);

    collector.timestamps.clear();
    collector.values.clear();
    valueRepair.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    valueRepair.transform(new SimpleRowWindow(nullDoubleRow(1), nullDoubleRow(2)), collector);
    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());

    collector.timestamps.clear();
    collector.values.clear();
    UDTFTimestampRepair timestampRepair = new UDTFTimestampRepair();
    timestampRepair.validate(new UDFParameterValidator(parameters));
    timestampRepair.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    timestampRepair.transform(new SimpleRowWindow(new DoubleRow(1, 1.0)), collector);
    Assert.assertEquals(Collections.singletonList(1L), collector.timestamps);
    Assert.assertEquals(1.0, collector.values.get(0), 0.0);

    collector.timestamps.clear();
    collector.values.clear();
    timestampRepair.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    timestampRepair.transform(
        new SimpleRowWindow(nullDoubleRow(1), new DoubleRow(2, Double.POSITIVE_INFINITY)),
        collector);
    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());

    collector.timestamps.clear();
    collector.values.clear();
    timestampRepair.transform(
        new SimpleRowWindow(new DoubleRow(1, 1.0), new DoubleRow(3, 2.0), new DoubleRow(5, 3.0)),
        collector);
    Assert.assertEquals(Arrays.asList(1L, 3L, 5L), collector.timestamps);
  }

  @Test
  public void testNegativeTimestampStateInitialization() throws Exception {
    StreamMissDetector detector = new StreamMissDetector(10);
    detector.insert(-5, 1.0);
    detector.insert(-4, 2.0);

    Field startTime = StreamMissDetector.class.getDeclaredField("startTime");
    startTime.setAccessible(true);
    Assert.assertEquals(-5L, startTime.getLong(detector));

    Resampler resampler = new Resampler(2, "first", "nan");
    resampler.insert(-5, 1.0);
    resampler.insert(-4, 2.0);

    Field currentTime = Resampler.class.getDeclaredField("currentTime");
    currentTime.setAccessible(true);
    Assert.assertEquals(-5L, currentTime.getLong(resampler));
  }

  @Test
  public void testSegmentInstancesKeepIndependentBuffers() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDTFSegment first = new UDTFSegment();
    UDTFSegment second = new UDTFSegment();
    RecordingPointCollector firstCollector = new RecordingPointCollector();

    first.validate(new UDFParameterValidator(parameters));
    second.validate(new UDFParameterValidator(parameters));
    first.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    first.transform(new DoubleRow(1, 10.0), firstCollector);

    second.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    second.transform(new DoubleRow(2, 20.0), new RecordingPointCollector());
    first.terminate(firstCollector);

    Assert.assertEquals(Collections.singletonList(1L), firstCollector.timestamps);
    Assert.assertEquals(10.0, firstCollector.values.get(0), 0.0);
  }

  @Test
  public void testSegmentSkipsEmptyValidInput() throws Exception {
    UDFParameters parameters = createSingleDoubleSeriesParameters(Collections.emptyMap());
    UDTFSegment segment = new UDTFSegment();
    RecordingPointCollector collector = new RecordingPointCollector();

    segment.validate(new UDFParameterValidator(parameters));
    segment.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    segment.transform(nullDoubleRow(1), collector);
    segment.transform(new DoubleRow(2, Double.NaN), collector);
    segment.terminate(collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  @Test
  public void testCircularQueueRejectsNonPositiveCapacity() {
    Assert.assertThrows(IllegalArgumentException.class, () -> new CircularQueue<>(0));
    Assert.assertThrows(IllegalArgumentException.class, () -> new CircularQueue<>(-1));
    Assert.assertThrows(IllegalArgumentException.class, () -> new DoubleCircularQueue(0));
    Assert.assertThrows(IllegalArgumentException.class, () -> new DoubleCircularQueue(-1));
    Assert.assertThrows(IllegalArgumentException.class, () -> new LongCircularQueue(0));
    Assert.assertThrows(IllegalArgumentException.class, () -> new LongCircularQueue(-1));
    Assert.assertThrows(IllegalArgumentException.class, () -> new BooleanCircularQueue(0));
    Assert.assertThrows(IllegalArgumentException.class, () -> new BooleanCircularQueue(-1));
  }

  @Test
  public void testObjectCircularQueueMaintainsOrderAfterWrapAndResize() {
    CircularQueue<String> queue = new CircularQueue<>(2);

    queue.push("a");
    queue.push("b");
    Assert.assertTrue(queue.isFull());
    Assert.assertEquals("a", queue.pop());

    queue.push("c");
    queue.push("d");

    Assert.assertEquals(3, queue.getSize());
    Assert.assertEquals("b", queue.get(0));
    Assert.assertEquals("c", queue.get(1));
    Assert.assertEquals("d", queue.get(2));
    Assert.assertEquals("b", queue.pop());
    Assert.assertEquals("c", queue.pop());
    Assert.assertEquals("d", queue.pop());
    Assert.assertTrue(queue.isEmpty());
  }

  @Test
  public void testPrimitiveCircularQueuesMaintainOrderAfterWrapAndResize() {
    DoubleCircularQueue doubleQueue = new DoubleCircularQueue(2);
    doubleQueue.push(1.5);
    doubleQueue.push(2.5);
    Assert.assertTrue(doubleQueue.isFull());
    Assert.assertEquals(1.5, doubleQueue.pop(), 0.0);
    doubleQueue.push(3.5);
    doubleQueue.push(4.5);
    Assert.assertEquals(2.5, doubleQueue.get(0), 0.0);
    Assert.assertEquals(3.5, doubleQueue.get(1), 0.0);
    Assert.assertEquals(4.5, doubleQueue.get(2), 0.0);

    LongCircularQueue longQueue = new LongCircularQueue(2);
    longQueue.push(1);
    longQueue.push(2);
    Assert.assertEquals(1, longQueue.pop());
    longQueue.push(3);
    longQueue.push(4);
    Assert.assertEquals(2, longQueue.get(0));
    Assert.assertEquals(3, longQueue.get(1));
    Assert.assertEquals(4, longQueue.get(2));

    BooleanCircularQueue booleanQueue = new BooleanCircularQueue(2);
    booleanQueue.push(true);
    booleanQueue.push(false);
    Assert.assertTrue(booleanQueue.pop());
    booleanQueue.push(true);
    booleanQueue.push(false);
    Assert.assertFalse(booleanQueue.get(0));
    Assert.assertTrue(booleanQueue.get(1));
    Assert.assertFalse(booleanQueue.get(2));
  }

  @Test
  public void testCircularQueuesRejectEmptyPopAndHead() {
    CircularQueue<String> objectQueue = new CircularQueue<>();
    Assert.assertThrows(IllegalArgumentException.class, () -> objectQueue.pop());
    Assert.assertThrows(IllegalArgumentException.class, () -> objectQueue.getHead());

    DoubleCircularQueue doubleQueue = new DoubleCircularQueue();
    Assert.assertThrows(IllegalArgumentException.class, () -> doubleQueue.pop());
    Assert.assertThrows(IllegalArgumentException.class, () -> doubleQueue.getHead());

    LongCircularQueue longQueue = new LongCircularQueue();
    Assert.assertThrows(IllegalArgumentException.class, () -> longQueue.pop());
    Assert.assertThrows(IllegalArgumentException.class, () -> longQueue.getHead());

    BooleanCircularQueue booleanQueue = new BooleanCircularQueue();
    Assert.assertThrows(IllegalArgumentException.class, () -> booleanQueue.pop());
    Assert.assertThrows(IllegalArgumentException.class, () -> booleanQueue.getHead());
  }

  private static UDFParameters createSingleDoubleSeriesParameters(Map<String, String> attributes) {
    return new UDFParameters(
        Collections.singletonList("s1"), Collections.singletonList(Type.DOUBLE), attributes);
  }

  private static UDFParameters createSingleTextSeriesParameters(Map<String, String> attributes) {
    return new UDFParameters(
        Collections.singletonList("s1"), Collections.singletonList(Type.TEXT), attributes);
  }

  private static UDFParameters createTwoDoubleSeriesParameters(Map<String, String> attributes) {
    return new UDFParameters(
        Arrays.asList("s1", "s2"), Arrays.asList(Type.DOUBLE, Type.DOUBLE), attributes);
  }

  private static void assertInvalidSingleDoubleParameters(
      UDTF function, Map<String, String> attributes) {
    Assert.assertThrows(
        UDFParameterNotValidException.class,
        () ->
            function.validate(
                new UDFParameterValidator(createSingleDoubleSeriesParameters(attributes))));
  }

  private static void assertInvalidTwoDoubleParameters(
      UDTF function, Map<String, String> attributes) {
    Assert.assertThrows(
        UDFParameterNotValidException.class,
        () ->
            function.validate(
                new UDFParameterValidator(createTwoDoubleSeriesParameters(attributes))));
  }

  private static void assertAllValuesFinite(RecordingPointCollector collector) {
    for (double value : collector.values) {
      Assert.assertTrue(Double.isFinite(value));
    }
  }

  private static void assertSplineValues(RecordingPointCollector collector, double[] expected) {
    Assert.assertEquals(expected.length, collector.values.size());
    for (int i = 0; i < expected.length; i++) {
      double tolerance = Math.max(1e-12, Math.abs(expected[i]) * 1e-15);
      Assert.assertEquals(expected[i], collector.values.get(i), tolerance);
    }
  }

  private static void assertQualityFunctionSkipsInsufficientValidData(
      UDTF function, UDFParameters parameters, RowWindow invalidWindow) throws Exception {
    RecordingPointCollector collector = new RecordingPointCollector();
    function.validate(new UDFParameterValidator(parameters));
    function.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    function.transform(invalidWindow, collector);

    Assert.assertTrue(collector.timestamps.isEmpty());
    Assert.assertTrue(collector.values.isEmpty());
  }

  private static DoubleRow nullDoubleRow(long time) {
    return new DoubleRow(time, new double[] {0.0}, new boolean[] {true});
  }

  private static TextRow nullTextRow(long time) {
    return new TextRow(time, null, true);
  }

  private static int getWindowSize(UDTFKSigma kSigma) throws Exception {
    Field windowSize = UDTFKSigma.class.getDeclaredField("windowSize");
    windowSize.setAccessible(true);
    return (int) windowSize.get(kSigma);
  }

  private static void runQLB(
      UDTFQLB qlb, UDFParameters parameters, RecordingPointCollector collector) throws Exception {
    qlb.beforeStart(parameters, new UDTFConfigurations(ZoneId.systemDefault()));
    qlb.transform(new DoubleRow(1, 0.1), collector);
    qlb.transform(new DoubleRow(2, 0.2), collector);
    qlb.transform(new DoubleRow(3, 0.3), collector);
    qlb.terminate(collector);
  }

  private static class DoubleRow implements Row {

    private final long time;
    private final double[] values;
    private final boolean[] nulls;

    private DoubleRow(long time, double value) {
      this(time, new double[] {value}, new boolean[] {false});
    }

    private DoubleRow(long time, double[] values, boolean[] nulls) {
      this.time = time;
      this.values = values;
      this.nulls = nulls;
    }

    @Override
    public long getTime() {
      return time;
    }

    @Override
    public int getInt(int columnIndex) {
      throw new UnsupportedOperationException();
    }

    @Override
    public long getLong(int columnIndex) {
      throw new UnsupportedOperationException();
    }

    @Override
    public float getFloat(int columnIndex) {
      throw new UnsupportedOperationException();
    }

    @Override
    public double getDouble(int columnIndex) {
      if (nulls[columnIndex]) {
        throw new IllegalStateException("Null value should not be read");
      }
      return values[columnIndex];
    }

    @Override
    public boolean getBoolean(int columnIndex) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Binary getBinary(int columnIndex) {
      throw new UnsupportedOperationException();
    }

    @Override
    public String getString(int columnIndex) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Type getDataType(int columnIndex) {
      return Type.DOUBLE;
    }

    @Override
    public boolean isNull(int columnIndex) {
      return nulls[columnIndex];
    }

    @Override
    public int size() {
      return values.length;
    }
  }

  private static class FloatRow extends DoubleRow {

    private FloatRow(long time, float value) {
      super(time, value);
    }

    @Override
    public float getFloat(int columnIndex) {
      return (float) getDouble(columnIndex);
    }

    @Override
    public Type getDataType(int columnIndex) {
      return Type.FLOAT;
    }
  }

  private static class IntRow extends DoubleRow {
    private final int value;

    private IntRow(long time, int value) {
      super(time, value);
      this.value = value;
    }

    @Override
    public int getInt(int columnIndex) {
      return value;
    }

    @Override
    public Type getDataType(int columnIndex) {
      return Type.INT32;
    }
  }

  private static class LongRow extends DoubleRow {
    private final long value;

    private LongRow(long time, long value) {
      super(time, value);
      this.value = value;
    }

    @Override
    public long getLong(int columnIndex) {
      return value;
    }

    @Override
    public Type getDataType(int columnIndex) {
      return Type.INT64;
    }
  }

  private static class TextRow implements Row {

    private final long time;
    private final String value;
    private final boolean isNull;

    private TextRow(long time, String value, boolean isNull) {
      this.time = time;
      this.value = value;
      this.isNull = isNull;
    }

    @Override
    public long getTime() {
      return time;
    }

    @Override
    public int getInt(int columnIndex) {
      throw new UnsupportedOperationException();
    }

    @Override
    public long getLong(int columnIndex) {
      throw new UnsupportedOperationException();
    }

    @Override
    public float getFloat(int columnIndex) {
      throw new UnsupportedOperationException();
    }

    @Override
    public double getDouble(int columnIndex) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean getBoolean(int columnIndex) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Binary getBinary(int columnIndex) {
      throw new UnsupportedOperationException();
    }

    @Override
    public String getString(int columnIndex) {
      if (isNull) {
        throw new IllegalStateException("Null value should not be read");
      }
      return value;
    }

    @Override
    public Type getDataType(int columnIndex) {
      return Type.TEXT;
    }

    @Override
    public boolean isNull(int columnIndex) {
      return isNull;
    }

    @Override
    public int size() {
      return 1;
    }
  }

  private static class SimpleRowWindow implements RowWindow {

    private final Row[] rows;
    private final Row row;
    private int rowIndex;

    private SimpleRowWindow(Row... rows) {
      this.rows = rows;
      this.row =
          (Row)
              Proxy.newProxyInstance(
                  Row.class.getClassLoader(),
                  new Class<?>[] {Row.class},
                  (proxy, method, args) -> {
                    try {
                      return method.invoke(this.rows[rowIndex], args);
                    } catch (InvocationTargetException e) {
                      throw e.getCause();
                    }
                  });
    }

    @Override
    public int windowSize() {
      return rows.length;
    }

    @Override
    public Row getRow(int rowIndex) {
      this.rowIndex = rowIndex;
      return row;
    }

    @Override
    public Type getDataType(int columnIndex) {
      return rows.length == 0 ? Type.DOUBLE : rows[0].getDataType(columnIndex);
    }

    @Override
    public RowIterator getRowIterator() {
      return new SimpleRowIterator(rows);
    }

    @Override
    public long windowStartTime() {
      throw new UnsupportedOperationException();
    }

    @Override
    public long windowEndTime() {
      throw new UnsupportedOperationException();
    }
  }

  private static class SimpleRowIterator implements RowIterator {

    private final Row[] rows;
    private int index;
    private final Row row;

    private SimpleRowIterator(Row[] rows) {
      this.rows = rows;
      this.index = 0;
      this.row =
          (Row)
              Proxy.newProxyInstance(
                  Row.class.getClassLoader(),
                  new Class<?>[] {Row.class},
                  (proxy, method, args) -> {
                    try {
                      return method.invoke(this.rows[index - 1], args);
                    } catch (InvocationTargetException e) {
                      throw e.getCause();
                    }
                  });
    }

    @Override
    public boolean hasNextRow() {
      return index < rows.length;
    }

    @Override
    public Row next() {
      index++;
      return row;
    }

    @Override
    public void reset() {
      index = 0;
    }
  }

  private static class RecordingPointCollector implements PointCollector {

    private final List<Long> timestamps = new ArrayList<>();
    private final List<Double> values = new ArrayList<>();

    @Override
    public void putInt(long timestamp, int value) {
      timestamps.add(timestamp);
      values.add((double) value);
    }

    @Override
    public void putLong(long timestamp, long value) {
      timestamps.add(timestamp);
      values.add((double) value);
    }

    @Override
    public void putFloat(long timestamp, float value) {
      timestamps.add(timestamp);
      values.add((double) value);
    }

    @Override
    public void putDouble(long timestamp, double value) {
      timestamps.add(timestamp);
      values.add(value);
    }

    @Override
    public void putBoolean(long timestamp, boolean value) {
      timestamps.add(timestamp);
      values.add(value ? 1.0 : 0.0);
    }

    @Override
    public void putBinary(long timestamp, Binary value) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void putString(long timestamp, String value) {
      throw new UnsupportedOperationException();
    }
  }
}
