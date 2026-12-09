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

package org.apache.iotdb.commons.queryengine.plan.relational.function.tvf;

import org.apache.iotdb.commons.i18n.QueryMessages;
import org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.match.QetchAlgorithm;
import org.apache.iotdb.udf.api.exception.UDFException;
import org.apache.iotdb.udf.api.relational.access.Record;
import org.apache.iotdb.udf.api.relational.table.TableFunctionProcessorProvider;
import org.apache.iotdb.udf.api.relational.table.argument.Argument;
import org.apache.iotdb.udf.api.relational.table.argument.ScalarArgument;
import org.apache.iotdb.udf.api.relational.table.argument.TableArgument;
import org.apache.iotdb.udf.api.relational.table.processor.TableFunctionDataProcessor;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.block.column.DoubleColumnBuilder;
import org.apache.tsfile.read.common.block.column.IntColumnBuilder;
import org.apache.tsfile.read.common.block.column.LongColumnBuilder;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class PatternMatchTableFunctionTest {

  @Test
  public void testRejectEmptyRepetitionGroups() {
    for (String pattern :
        new String[] {
          "1,{,}+,1",
          "1,{}+,1",
          "1,{ , , }*,1",
          "{,}+,1,2",
          "1,2,{,}+",
          "1,{2,{,}+,3}+,1",
          "1,{{,}*}+,1"
        }) {
      String expectedMessage =
          String.format(
              QueryMessages
                  .EXCEPTION_INVALID_PATTERN_ARG_REPETITION_GROUPS_MUST_CONTAIN_AT_LEAST_ONE_NUMERIC_DATA_POINT_E1880CCB,
              pattern);
      assertInvalidPattern(pattern, expectedMessage);
      IllegalArgumentException exception =
          assertThrows(
              IllegalArgumentException.class,
              () -> new QetchAlgorithm().parsePattern2Automaton(pattern));
      assertEquals(expectedMessage, exception.getMessage());
    }
  }

  @Test
  public void testRejectMisplacedRepetitionSigns() {
    for (String pattern :
        new String[] {
          "1,+,2",
          "1,*,2",
          "1, + ,2",
          "1, * ,2",
          "+,1,2",
          "*,1,2",
          "1,2,+",
          "1,2,*",
          "1+,2",
          "1*,2",
          "1,{2,+,3}+,1",
          "1,{2,*,3}*,1",
          "1,{2,3}++,1",
          "1,{2,3}+*,1",
          "1,{2,3}*+,1",
          "1,{2,3}**,1"
        }) {
      String expectedMessage =
          String.format(
              QueryMessages
                  .EXCEPTION_INVALID_PATTERN_ARG_REPETITION_SIGNS_AND_MUST_IMMEDIATELY_FOLLOW_30FC3998,
              pattern);
      assertInvalidPattern(pattern, expectedMessage);
      IllegalArgumentException exception =
          assertThrows(
              IllegalArgumentException.class,
              () -> new QetchAlgorithm().parsePattern2Automaton(pattern));
      assertEquals(expectedMessage, exception.getMessage());
    }
  }

  @Test
  public void testRejectMalformedPatternsDuringAnalysis() {
    for (String pattern : new String[] {null, "", "1", "abc,def,ghi"}) {
      assertInvalidPattern(
          pattern, String.format(QueryMessages.INVALID_PATTERN_MUST_CONTAIN_DATA_POINTS, pattern));
    }
    for (String pattern : new String[] {"1,{2,3,1", "1,2,3}+,1"}) {
      assertInvalidPattern(
          pattern,
          String.format(
              QueryMessages.EXCEPTION_INVALID_PATTERN_ARG_UNMATCHED_OR_9B5E4AE4, pattern));
    }
    assertInvalidPattern(
        "1,{2,3},1", String.format(QueryMessages.INVALID_PATTERN_MISSING_REPEAT_SIGN, "1,{2,3},1"));
    assertInvalidPattern(
        "1,--2,3",
        String.format(
            QueryMessages.EXCEPTION_INVALID_PATTERN_ARG_INVALID_NUMERIC_DATA_POINT_ARG_12165323,
            "1,--2,3",
            "--2"));
  }

  @Test
  public void testAcceptNonEmptyRepetitionGroups() {
    for (String pattern :
        new String[] {
          "1,{2,3,2}+,1",
          "1,{2,3,2}*,1",
          "1,{,2,3,2,}*,1",
          "1,{{2,3,2}+}+,1",
          "1,{{2,3,2}*}+,1",
          "1,{2,{3,2}+,1}+,1",
          "1,{2,{3,2}*,1}+,1"
        }) {
      assertNotNull(createProvider(pattern).getDataProcessor());
    }
  }

  private void assertInvalidPattern(String pattern, String expectedMessage) {
    UDFException exception =
        assertThrows(
            UDFException.class,
            () -> new PatternMatchTableFunction().analyze(createArguments(pattern)));
    assertEquals(expectedMessage, exception.getMessage());
  }

  @Test
  public void testPartitionStateIsIsolated() {
    assertPartitionStateIsIsolated("1,2,3,2,1");
  }

  @Test
  public void testRegexPartitionStateIsIsolated() {
    assertPartitionStateIsIsolated("1,{2,3,2}+,1");
  }

  @Test
  public void testSingletonPartitions() {
    assertSingletonPartitions("1,2,3,2,1");
  }

  @Test
  public void testRegexSingletonPartitions() {
    assertSingletonPartitions("1,{2,3,2}+,1");
  }

  private void assertSingletonPartitions(String pattern) {
    assertPartitionStateIsIsolated(
        pattern, new double[][] {{1}, {1, 2, 3, 2, 1}, {10}, {10, 20, 30, 20, 10}, {1}});
  }

  private void assertPartitionStateIsIsolated(String pattern) {
    assertPartitionStateIsIsolated(
        pattern, new double[][] {{1, 2, 3, 2, 1}, {10, 20, 30, 20, 10}, {2, 3, 2, 1}});
  }

  private void assertPartitionStateIsIsolated(String pattern, double[][] partitions) {
    TableFunctionProcessorProvider provider = createProvider(pattern);
    for (double[] values : partitions) {
      Column[] expected = processPartition(createProvider(pattern).getDataProcessor(), values);
      Column[] actual = processPartition(provider.getDataProcessor(), values);
      int expectedRows = values.length == 1 ? 0 : values.length;
      for (int column = 0; column < actual.length; column++) {
        assertEquals(expectedRows, expected[column].getPositionCount());
        assertEquals(expectedRows, actual[column].getPositionCount());
      }
      for (int i = 0; i < expectedRows; i++) {
        assertEquals(i, actual[2].getLong(i));
        assertEquals(expected[0].getInt(i), actual[0].getInt(i));
        assertEquals(expected[1].getDouble(i), actual[1].getDouble(i), 1e-9);
      }
    }
  }

  @Test
  public void testCreatingProcessorDoesNotResetAnotherPartition() {
    TableFunctionProcessorProvider provider = createProvider("1,2,3,2,1");
    TableFunctionDataProcessor first = provider.getDataProcessor();
    first.beforeStart();
    List<ColumnBuilder> properBuilders = createProperBuilders();
    ColumnBuilder indexes = new LongColumnBuilder(null, 5);
    first.process(record(1, 1), properBuilders, indexes);
    first.process(record(2, 2), properBuilders, indexes);

    Column[] second =
        processPartition(provider.getDataProcessor(), new double[] {10, 20, 30, 20, 10});

    first.process(record(3, 3), properBuilders, indexes);
    first.process(record(4, 2), properBuilders, indexes);
    first.process(record(5, 1), properBuilders, indexes);
    first.finish(properBuilders, indexes);
    first.beforeDestroy();

    Column[] expected =
        processPartition(
            createProvider("1,2,3,2,1").getDataProcessor(), new double[] {1, 2, 3, 2, 1});
    Column firstIndexes = indexes.build();
    Column firstSimilarities = properBuilders.get(1).build();
    assertEquals(5, second[2].getPositionCount());
    assertEquals(5, firstIndexes.getPositionCount());
    for (int i = 0; i < 5; i++) {
      assertEquals(i, second[2].getLong(i));
      assertEquals(i, firstIndexes.getLong(i));
      assertEquals(expected[1].getDouble(i), firstSimilarities.getDouble(i), 1e-9);
    }
  }

  @Test
  public void testStarAndPlusRegexWithDelayedMatchDrain() {
    // Previously threw NullPointerException in QetchAlgorithm.checkNextRegexMatchResult when a
    // regex match drained buffered sections and subsequent width-bounded sections failed.
    double[] values = new double[400];
    for (int i = 0; i < values.length; i++) {
      int m = i % 10;
      if (m < 4) {
        values[i] = 1.0;
      } else if (m == 4) {
        values[i] = 2.0;
      } else if (m == 5) {
        values[i] = 3.0;
      } else if (m == 6) {
        values[i] = 2.0;
      } else {
        values[i] = 1.0;
      }
    }
    Column[] starResult =
        processPartition(
            createProvider(
                    "1.0,1.0,{1.0,2.0,3.0,2.0}*,1.0,1.0,1.0,1.0,1.0", 0.5, 100.0, 200.0, 500.0)
                .getDataProcessor(),
            values);
    assertTrue(starResult[0].getPositionCount() > 0);

    Column[] plusResult =
        processPartition(
            createProvider("1.0,{2.0,3.0,2.0}+,1.0", 0.0, 100.0, 20.0, 500.0).getDataProcessor(),
            values);
    assertTrue(plusResult[0].getPositionCount() > 0);
  }

  @Test
  public void testNestedRepetitionDeduplicatesEdges() {
    // Previously caused exponential ReDoS (hanging for >10s at 100 rows) due to duplicate loop
    // edges in PatternSegment.concat.
    int n = 400;
    double[] values = new double[n];
    for (int i = 0; i < n; i++) {
      int m = i % 4;
      values[i] = m == 0 ? 1.0 : (m == 1 ? 2.0 : (m == 2 ? 3.0 : 2.0));
    }
    Column[] result =
        processPartition(
            createProvider("1,{{2,3,2}+}+,1", 0.0, 1000.0, 40.0, 1000.0).getDataProcessor(),
            values);
    assertTrue(result[0].getPositionCount() > 0);
  }

  @Test
  public void testAmbiguousRegexExceedsActiveStateLimit() {
    // Adjacent star groups inside an outer plus loop create distinct automaton sections with
    // identical (+1, -1) signs, causing 2^k frontier growth on alternating peaks; verify the
    // active-state guardrail fires cleanly with a UDFException.
    int n = 120;
    double[] values = new double[n];
    for (int i = 0; i < n; i++) {
      int m = i % 3;
      values[i] = m == 0 ? 1.0 : (m == 1 ? 2.0 : 3.0);
    }
    TableFunctionDataProcessor processor =
        createProvider(
                "1,{{2,3,1}*,{2,3,1}*}+,2,3,1", 0.0, 1000.0, Double.MAX_VALUE, Double.MAX_VALUE)
            .getDataProcessor();
    UDFException ex = assertThrows(UDFException.class, () -> processPartition(processor, values));
    assertTrue(ex.getMessage().contains("10000"));
  }

  @Test
  public void testRegexExecutionRespectsThreadInterruption() {
    int n = 200;
    double[] values = new double[n];
    for (int i = 0; i < n; i++) {
      int m = i % 4;
      values[i] = m == 0 ? 1.0 : (m == 1 ? 2.0 : (m == 2 ? 3.0 : 2.0));
    }
    TableFunctionDataProcessor processor =
        createProvider("1,{2,3,2}+,1", 0.0, 1000.0, Double.MAX_VALUE, Double.MAX_VALUE)
            .getDataProcessor();
    Thread.currentThread().interrupt();
    try {
      UDFException ex = assertThrows(UDFException.class, () -> processPartition(processor, values));
      assertEquals(
          QueryMessages.EXCEPTION_PATTERN_MATCH_EXECUTION_WAS_INTERRUPTED_F2C6068F,
          ex.getMessage());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  public void testOverlappingConstantMultiPeakMatches() {
    // 4 alternating peaks form 8 sections (+1,-1,+1,-1,+1,-1,+1,-1).
    // Constant pattern 1,3,1,3,1 (4 sections) must match at 3 overlapping windows: [0..4], [2..6],
    // [4..8]. Previously calcMatchValue polled dataSectionQueue and lost the 2nd and 3rd matches.
    double[] values = {1, 3, 1, 3, 1, 3, 1, 3, 1};
    Column[] result =
        processPartition(
            createProvider("1,3,1,3,1", 0.0, 10.0, 1000.0, 1000.0).getDataProcessor(), values);
    assertEquals(15, result[0].getPositionCount());
    int[][] expectedWindows = {{0, 1, 2, 3, 4}, {2, 3, 4, 5, 6}, {4, 5, 6, 7, 8}};
    for (int m = 0; m < expectedWindows.length; m++) {
      for (int k = 0; k < 5; k++) {
        int pos = m * 5 + k;
        assertEquals(m, result[0].getInt(pos));
        assertEquals(0.0, result[1].getDouble(pos), 1e-9);
        assertEquals(expectedWindows[m][k], result[2].getLong(pos));
      }
    }
  }

  @Test
  public void testVerticalScaleInvarianceInGlobalHeightRatio() {
    // Scaling amplitudes by 10x or 100x must preserve exact similarity 0.0 in both constant and
    // regex modes (previously broken by ternary operator precedence in calcGlobalRadio).
    double[][] scaledData = {
      {1, 2, 3, 2, 1},
      {10, 20, 30, 20, 10},
      {100, 200, 300, 200, 100}
    };
    for (String pattern : new String[] {"1,2,3,2,1", "1,{2,3,2}+,1"}) {
      TableFunctionProcessorProvider provider = createProvider(pattern, 0.0, 10.0, 1000.0, 1000.0);
      for (double[] values : scaledData) {
        Column[] result = processPartition(provider.getDataProcessor(), values);
        assertEquals(5, result[0].getPositionCount());
        for (int i = 0; i < 5; i++) {
          assertEquals(0.0, result[1].getDouble(i), 1e-9);
        }
      }
    }
  }

  @Test
  public void testNullValuesSkippedWithAlignedPassThroughIndices() {
    // Rows 0 and 1 have NULL value/time; rows 2..6 contain an exact match; row 7 is NULL;
    // rows 8..12 contain a second exact match. Pass-through indices must match original row
    // positions [2..6] and [8..12], without synthesizing 0.0 points for NULLs.
    TableFunctionDataProcessor processor =
        createProvider("1,2,3,2,1", 0.0, 10.0, 1000.0, 1000.0).getDataProcessor();
    List<ColumnBuilder> properBuilders = createProperBuilders();
    ColumnBuilder indexes = new LongColumnBuilder(null, 16);
    processor.beforeStart();
    processor.process(nullRecord(true, false), properBuilders, indexes); // row 0 (null time)
    processor.process(nullRecord(false, true), properBuilders, indexes); // row 1 (null value)
    double[] firstMatch = {1, 2, 3, 2, 1};
    for (int i = 0; i < firstMatch.length; i++) {
      processor.process(record(10 + i, firstMatch[i]), properBuilders, indexes); // rows 2..6
    }
    processor.process(nullRecord(false, true), properBuilders, indexes); // row 7 (null value)
    // Gap > GAP_TOLERANCE * 1 starts a clean second segment at rows 8..12.
    double[] secondMatch = {1, 2, 3, 2, 1};
    for (int i = 0; i < secondMatch.length; i++) {
      processor.process(record(100 + i, secondMatch[i]), properBuilders, indexes); // rows 8..12
    }
    processor.finish(properBuilders, indexes);
    processor.beforeDestroy();

    Column matchIds = properBuilders.get(0).build();
    Column similarities = properBuilders.get(1).build();
    Column passThrough = indexes.build();
    assertEquals(10, passThrough.getPositionCount());
    long[] expectedIdx = {2, 3, 4, 5, 6, 8, 9, 10, 11, 12};
    for (int i = 0; i < expectedIdx.length; i++) {
      assertEquals(i < 5 ? 0 : 1, matchIds.getInt(i));
      assertEquals(0.0, similarities.getDouble(i), 1e-9);
      assertEquals(expectedIdx[i], passThrough.getLong(i));
    }
  }

  @Test
  public void testNegativeValuesAndNegativeTimestamps() {
    long[] times = {-50, -40, -30, -20, -10};
    double[] values = {-30, -20, -10, -20, -30};
    for (String pattern : new String[] {"-3,-2,-1,-2,-3", "-3,{-2,-1,-2}+,-3"}) {
      TableFunctionDataProcessor processor =
          createProvider(pattern, 0.0, 10.0, 1000.0, 1000.0).getDataProcessor();
      List<ColumnBuilder> properBuilders = createProperBuilders();
      ColumnBuilder indexes = new LongColumnBuilder(null, 5);
      processor.beforeStart();
      for (int i = 0; i < values.length; i++) {
        processor.process(record(times[i], values[i]), properBuilders, indexes);
      }
      processor.finish(properBuilders, indexes);
      processor.beforeDestroy();

      Column similarities = properBuilders.get(1).build();
      Column passThrough = indexes.build();
      assertEquals(5, passThrough.getPositionCount());
      for (int i = 0; i < 5; i++) {
        assertEquals(i, passThrough.getLong(i));
        assertEquals(0.0, similarities.getDouble(i), 1e-9);
      }
    }
  }

  @Test
  public void testDeepChainedRegexMatchesDoNotStackOverflow() {
    // 40,000 points -> 10,000 chained single-peak matches drained iteratively during finish/drain;
    // previously recursive outputWindowRegex threw StackOverflowError.
    int n = 40_000;
    double[] values = new double[n];
    for (int i = 0; i < n; i++) {
      int m = i % 4;
      values[i] = m == 0 ? 1.0 : (m == 1 ? 2.0 : (m == 2 ? 3.0 : 2.0));
    }
    Column[] result =
        processPartition(
            createProvider("1,{2,3,2}+,1", 0.0, 10.0, 4.0, 100.0).getDataProcessor(), values);
    assertTrue(result[0].getPositionCount() >= 40_000);
  }

  @Test
  public void testGapAtFinalPointDoesNotDuplicateMatches() {
    TableFunctionDataProcessor processor =
        createProvider("1,2,3,2,1", 0.0, 10.0, 1000.0, 1000.0).getDataProcessor();
    List<ColumnBuilder> properBuilders = createProperBuilders();
    ColumnBuilder indexes = new LongColumnBuilder(null, 10);
    processor.beforeStart();
    double[] values = {1, 2, 3, 2, 1};
    for (int i = 0; i < values.length; i++) {
      processor.process(record(i + 1L, values[i]), properBuilders, indexes);
    }
    // Trailing single point after a large time gap closes the previous segment during process();
    // calling finish() afterwards must not re-emit the previous segment.
    processor.process(record(1000L, 5.0), properBuilders, indexes);
    processor.finish(properBuilders, indexes);
    processor.beforeDestroy();

    Column passThrough = indexes.build();
    assertEquals(5, passThrough.getPositionCount());
    for (int i = 0; i < 5; i++) {
      assertEquals(i, passThrough.getLong(i));
    }
  }

  @Test
  public void testPassThroughWatermarkAdvancesMonotonically() {
    TableFunctionDataProcessor processor =
        createProvider("1,2,3,2,1", 0.0, 10.0, 1000.0, 1000.0).getDataProcessor();
    assertTrue(processor instanceof PassThroughWatermarkProvider);
    PassThroughWatermarkProvider watermarkProvider = (PassThroughWatermarkProvider) processor;
    List<ColumnBuilder> properBuilders = createProperBuilders();
    ColumnBuilder indexes = new LongColumnBuilder(null, 64);
    processor.beforeStart();
    long prevWatermark = 0;
    for (int i = 0; i < 1000; i++) {
      double v = (i % 4 == 0) ? 1.0 : (i % 4 == 1 ? 2.0 : (i % 4 == 2 ? 3.0 : 2.0));
      processor.process(record(i + 1L, v), properBuilders, indexes);
      long wm = watermarkProvider.getMinRetainedPassThroughIndex();
      assertTrue("Watermark moved backwards: " + wm + " < " + prevWatermark, wm >= prevWatermark);
      prevWatermark = wm;
    }
    // After 1000 rows of 4-point peaks, watermark should be well past the early rows.
    assertTrue("Expected watermark > 950, got " + prevWatermark, prevWatermark > 950);
    processor.finish(properBuilders, indexes);
    processor.beforeDestroy();
  }

  private TableFunctionProcessorProvider createProvider(String pattern) {
    return createProvider(pattern, 0.0, 100.0, 1000.0, 1000.0);
  }

  private TableFunctionProcessorProvider createProvider(
      String pattern, double smooth, double threshold, double width, double height) {
    PatternMatchTableFunction function = new PatternMatchTableFunction();
    return function.getProcessorProvider(
        function
            .analyze(createArguments(pattern, smooth, threshold, width, height))
            .getTableFunctionHandle());
  }

  private Map<String, Argument> createArguments(String pattern) {
    return createArguments(pattern, 0.0, 100.0, 1000.0, 1000.0);
  }

  private Map<String, Argument> createArguments(
      String pattern, double smooth, double threshold, double width, double height) {
    Map<String, Argument> arguments = new HashMap<>();
    arguments.put(
        "DATA",
        new TableArgument(
            Arrays.asList(Optional.of("time"), Optional.of("value")),
            Arrays.asList(Type.TIMESTAMP, Type.DOUBLE),
            Collections.emptyList(),
            Collections.singletonList("time"),
            false));
    arguments.put("TIME_COL", new ScalarArgument(Type.STRING, "time"));
    arguments.put("DATA_COL", new ScalarArgument(Type.STRING, "value"));
    arguments.put("PATTERN", new ScalarArgument(Type.STRING, pattern));
    arguments.put("SMOOTH", new ScalarArgument(Type.DOUBLE, smooth));
    arguments.put("THRESHOLD", new ScalarArgument(Type.DOUBLE, threshold));
    arguments.put("WIDTH", new ScalarArgument(Type.DOUBLE, width));
    arguments.put("HEIGHT", new ScalarArgument(Type.DOUBLE, height));
    arguments.put("SMOOTH_ON_PATTERN", new ScalarArgument(Type.BOOLEAN, false));
    return arguments;
  }

  private Column[] processPartition(TableFunctionDataProcessor processor, double[] values) {
    List<ColumnBuilder> properBuilders = createProperBuilders();
    ColumnBuilder indexes = new LongColumnBuilder(null, values.length);
    processor.beforeStart();
    for (int i = 0; i < values.length; i++) {
      processor.process(record(i + 1, values[i]), properBuilders, indexes);
    }
    processor.finish(properBuilders, indexes);
    processor.beforeDestroy();
    return new Column[] {
      properBuilders.get(0).build(), properBuilders.get(1).build(), indexes.build()
    };
  }

  private List<ColumnBuilder> createProperBuilders() {
    return Arrays.asList(new IntColumnBuilder(null, 5), new DoubleColumnBuilder(null, 5));
  }

  private Record record(long time, double value) {
    Record record = mock(Record.class);
    when(record.getLong(0)).thenReturn(time);
    when(record.getDouble(1)).thenReturn(value);
    return record;
  }

  private Record nullRecord(boolean timeNull, boolean valueNull) {
    Record record = mock(Record.class);
    when(record.isNull(0)).thenReturn(timeNull);
    when(record.isNull(1)).thenReturn(valueNull);
    return record;
  }
}
