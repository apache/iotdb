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

package org.apache.iotdb.db.queryengine.execution.operator;

import org.apache.iotdb.calc.execution.operator.Operator;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.parameter.InputLocation;
import org.apache.iotdb.db.queryengine.execution.operator.process.join.HorizontallyConcatOperator;
import org.apache.iotdb.db.queryengine.execution.operator.process.join.InnerTimeJoinOperator;
import org.apache.iotdb.db.queryengine.execution.operator.process.join.LeftOuterTimeJoinOperator;
import org.apache.iotdb.db.queryengine.execution.operator.process.join.merge.AscTimeComparator;
import org.apache.iotdb.db.queryengine.execution.operator.process.last.LastQueryMergeOperator;
import org.apache.iotdb.db.queryengine.execution.operator.process.last.LastQueryOperator;
import org.apache.iotdb.db.queryengine.execution.operator.process.last.LastQuerySortOperator;
import org.apache.iotdb.db.queryengine.execution.operator.process.last.LastQueryUtil;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.SettableFuture;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.utils.Binary;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Operators that may emit TsBlocks across an exchange must bound them by max_tsblock_size_in_bytes,
 * otherwise a single reservation may exceed the per-handle quota of the DataExchange memory and the
 * query is aborted with "requests more memory than can be allocated".
 */
public class MaxTsBlockSizeBoundTest {

  private static final long MAX_TSBLOCK_SIZE_IN_BYTES =
      TSFileDescriptor.getInstance().getConfig().getMaxTsBlockSizeInBytes();

  // a TsBlockBuilder is regarded as full after the row that exceeds the limit is written, so the
  // result may exceed the limit by at most one row (one wide row in these tests is about 8KB)
  private static final long ONE_ROW_SLACK_IN_BYTES = 16 * 1024L;

  private static final String PATH_PADDING = String.join("", Collections.nCopies(64, "x"));

  @Test
  public void lastQueryOperatorSplitsLargeLastCacheResult() throws Exception {
    int rowCount = 20_000;
    TsBlock cachedTsBlock = buildLastQueryTsBlock(0, rowCount, 1);
    assertTrue(cachedTsBlock.getSizeInBytes() > MAX_TSBLOCK_SIZE_IN_BYTES);

    LastQueryOperator operator =
        new LastQueryOperator(mockOperatorContext(), new ArrayList<>(), cachedTsBlock);

    List<TsBlock> results = drain(operator);
    assertTrue(results.size() > 1);
    assertBounded(results);
    // there is no child, so the order of last cache values is kept
    assertEquals(timeseriesOf(cachedTsBlock), timeseriesOf(results));
  }

  @Test
  public void lastQueryOperatorSplitsLargeChildResult() throws Exception {
    TsBlock cachedTsBlock = buildLastQueryTsBlock(0, 100, 1);
    TsBlock childTsBlock = buildLastQueryTsBlock(100, 20_000, 1);
    assertTrue(childTsBlock.getSizeInBytes() > MAX_TSBLOCK_SIZE_IN_BYTES);

    List<Operator> children = new ArrayList<>();
    children.add(new TsBlockSourceOperator(Collections.singletonList(childTsBlock)));
    LastQueryOperator operator =
        new LastQueryOperator(mockOperatorContext(), children, cachedTsBlock);

    List<TsBlock> results = drain(operator);
    assertTrue(results.size() > 1);
    assertBounded(results);
    List<String> expected = timeseriesOf(cachedTsBlock);
    expected.addAll(timeseriesOf(childTsBlock));
    assertEquals(expected, timeseriesOf(results));
  }

  @Test
  public void lastQuerySortOperatorSplitsLargeLastCacheResult() throws Exception {
    int rowCount = 20_000;
    TsBlock cachedTsBlock = buildLastQueryTsBlock(0, rowCount, 1);
    assertTrue(cachedTsBlock.getSizeInBytes() > MAX_TSBLOCK_SIZE_IN_BYTES);

    LastQuerySortOperator operator =
        new LastQuerySortOperator(
            mockOperatorContext(), cachedTsBlock, new ArrayList<>(), Comparator.naturalOrder());

    List<TsBlock> results = drain(operator);
    assertTrue(results.size() > 1);
    assertBounded(results);
    assertEquals(timeseriesOf(cachedTsBlock), timeseriesOf(results));
  }

  @Test
  public void lastQuerySortOperatorMergesWithBoundedTsBlocks() throws Exception {
    // even series hit the last cache and odd series are read from the child, the child only
    // contains the first part of series, so that lots of cached values remain after the child is
    // consumed up
    TsBlock cachedTsBlock = buildLastQueryTsBlock(0, 20_000, 2);
    TsBlock childTsBlock = buildLastQueryTsBlock(1, 10_000, 2);
    assertTrue(cachedTsBlock.getSizeInBytes() > MAX_TSBLOCK_SIZE_IN_BYTES);
    assertTrue(childTsBlock.getSizeInBytes() > MAX_TSBLOCK_SIZE_IN_BYTES);

    List<Operator> children = new ArrayList<>();
    children.add(new TsBlockSourceOperator(Collections.singletonList(childTsBlock)));
    LastQuerySortOperator operator =
        new LastQuerySortOperator(
            mockOperatorContext(), cachedTsBlock, children, Comparator.naturalOrder());

    List<TsBlock> results = drain(operator);
    assertTrue(results.size() > 1);
    assertBounded(results);
    List<String> actual = timeseriesOf(results);
    assertEquals(30_000, actual.size());
    List<String> expected = new ArrayList<>(actual);
    expected.sort(Comparator.naturalOrder());
    assertEquals(expected, actual);
  }

  @Test
  public void horizontallyConcatOperatorSplitsWideResult() throws Exception {
    int rowCount = 1_000;
    int columnCountOfEachChild = 30;
    List<Operator> children = new ArrayList<>();
    List<TSDataType> dataTypes = new ArrayList<>();
    for (int child = 0; child < 2; child++) {
      children.add(
          new TsBlockSourceOperator(
              Collections.singletonList(
                  buildWideTsBlock(child, rowCount, columnCountOfEachChild))));
      dataTypes.addAll(Collections.nCopies(columnCountOfEachChild, TSDataType.TEXT));
    }

    HorizontallyConcatOperator operator =
        new HorizontallyConcatOperator(mockOperatorContext(), children, dataTypes);

    List<TsBlock> results = drain(operator);
    assertTrue(results.size() > 1);
    assertBounded(results);

    int row = 0;
    for (TsBlock result : results) {
      assertEquals(2 * columnCountOfEachChild, result.getValueColumnCount());
      for (int i = 0; i < result.getPositionCount(); i++, row++) {
        assertEquals(row, result.getTimeByIndex(i));
        for (int column = 0; column < 2 * columnCountOfEachChild; column++) {
          assertEquals(
              wideValue(column / columnCountOfEachChild, column % columnCountOfEachChild, row),
              result.getColumn(column).getBinary(i).toString());
        }
      }
    }
    assertEquals(rowCount, row);
  }

  @Test
  public void horizontallyConcatOperatorSplitsWideResultAfterAllNullBatch() throws Exception {
    int rowCount = 1_000;
    int columnCountOfEachChild = 30;
    List<Operator> children = new ArrayList<>();
    List<TSDataType> dataTypes = new ArrayList<>();
    for (int child = 0; child < 2; child++) {
      // the first batch only contains null values, which are compacted into RunLengthEncodedColumns
      TsBlock allNullTsBlock = buildAllNullTsBlock(0, rowCount, columnCountOfEachChild);
      assertTrue(allNullTsBlock.getColumn(0) instanceof RunLengthEncodedColumn);
      TsBlock wideTsBlock = buildWideTsBlock(child, rowCount, rowCount, 1, columnCountOfEachChild);
      assertTrue(wideTsBlock.getSizeInBytes() > MAX_TSBLOCK_SIZE_IN_BYTES);
      List<TsBlock> tsBlocks = new ArrayList<>();
      tsBlocks.add(allNullTsBlock);
      tsBlocks.add(wideTsBlock);
      children.add(new TsBlockSourceOperator(tsBlocks));
      dataTypes.addAll(Collections.nCopies(columnCountOfEachChild, TSDataType.TEXT));
    }

    HorizontallyConcatOperator operator =
        new HorizontallyConcatOperator(mockOperatorContext(), children, dataTypes);

    List<TsBlock> results = drain(operator);
    assertBounded(results);

    int row = 0;
    for (TsBlock result : results) {
      for (int i = 0; i < result.getPositionCount(); i++, row++) {
        assertEquals(row, result.getTimeByIndex(i));
        for (int column = 0; column < 2 * columnCountOfEachChild; column++) {
          if (row < rowCount) {
            assertTrue(result.getColumn(column).isNull(i));
          } else {
            assertEquals(
                wideValue(column / columnCountOfEachChild, column % columnCountOfEachChild, row),
                result.getColumn(column).getBinary(i).toString());
          }
        }
      }
    }
    assertEquals(2 * rowCount, row);
  }

  @Test
  public void horizontallyConcatOperatorOutputsAllSlicesBeforeBlocked() throws Exception {
    int rowCount = 1_000;
    int columnCountOfEachChild = 30;
    List<Operator> children = new ArrayList<>();
    List<TsBlockSourceOperator> sources = new ArrayList<>();
    List<TSDataType> dataTypes = new ArrayList<>();
    for (int child = 0; child < 2; child++) {
      List<TsBlock> tsBlocks = new ArrayList<>();
      tsBlocks.add(buildWideTsBlock(child, 0, rowCount, 1, columnCountOfEachChild));
      tsBlocks.add(buildWideTsBlock(child, rowCount, rowCount, 1, columnCountOfEachChild));
      // the second batch is not ready until it is released
      TsBlockSourceOperator source = new TsBlockSourceOperator(tsBlocks, 1);
      sources.add(source);
      children.add(source);
      dataTypes.addAll(Collections.nCopies(columnCountOfEachChild, TSDataType.TEXT));
    }

    HorizontallyConcatOperator operator =
        new HorizontallyConcatOperator(mockOperatorContext(), children, dataTypes);

    List<TsBlock> resultsBeforeBlocked = new ArrayList<>();
    while (operator.isBlocked().isDone() && operator.hasNext()) {
      TsBlock result = operator.next();
      if (result != null && !result.isEmpty()) {
        resultsBeforeBlocked.add(result);
      }
    }
    // all the rows of the first batch should be output without waiting for the second batch
    assertFalse(operator.isBlocked().isDone());
    assertTrue(resultsBeforeBlocked.size() > 1);
    assertBounded(resultsBeforeBlocked);
    assertEquals(rowCount, rowCountOf(resultsBeforeBlocked));

    sources.forEach(TsBlockSourceOperator::release);
    List<TsBlock> resultsAfterReleased = drain(operator);
    assertBounded(resultsAfterReleased);
    assertEquals(rowCount, rowCountOf(resultsAfterReleased));
    assertEquals(rowCount, resultsAfterReleased.get(0).getTimeByIndex(0));
  }

  @Test
  public void lastQueryMergeOperatorMergesWithBoundedTsBlocks() throws Exception {
    // series are distributed to 3 DataRegions, so that TsBlocks of each child cover nearly the same
    // range of time series
    int childCount = 3;
    int rowCountOfEachChild = 8_000;
    List<Operator> children = new ArrayList<>();
    for (int child = 0; child < childCount; child++) {
      children.add(
          new TsBlockSourceOperator(
              Collections.singletonList(
                  buildLastQueryTsBlock(child, rowCountOfEachChild, childCount))));
    }
    LastQueryMergeOperator operator =
        new LastQueryMergeOperator(mockOperatorContext(), children, Comparator.naturalOrder());

    List<TsBlock> results = drain(operator);
    assertTrue(results.size() > 1);
    assertBounded(results);
    List<String> actual = timeseriesOf(results);
    assertEquals(childCount * rowCountOfEachChild, actual.size());
    List<String> expected = new ArrayList<>(actual);
    expected.sort(Comparator.naturalOrder());
    assertEquals(expected, actual);
  }

  @Test
  public void innerTimeJoinOperatorSplitsWideResult() throws Exception {
    int columnCountOfEachChild = 30;
    List<Operator> children = new ArrayList<>();
    // child 0 has all the time in [0, 2000), child 1 only has even time in [0, 2000)
    children.add(
        new TsBlockSourceOperator(
            Collections.singletonList(buildWideTsBlock(0, 0, 2_000, 1, columnCountOfEachChild))));
    children.add(
        new TsBlockSourceOperator(
            Collections.singletonList(buildWideTsBlock(1, 0, 1_000, 2, columnCountOfEachChild))));
    List<TSDataType> dataTypes = new ArrayList<>();
    Map<InputLocation, Integer> outputColumnMap = new HashMap<>();
    for (int child = 0; child < 2; child++) {
      for (int column = 0; column < columnCountOfEachChild; column++) {
        outputColumnMap.put(
            new InputLocation(child, column), child * columnCountOfEachChild + column);
        dataTypes.add(TSDataType.TEXT);
      }
    }

    InnerTimeJoinOperator operator =
        new InnerTimeJoinOperator(
            mockOperatorContext(), children, dataTypes, new AscTimeComparator(), outputColumnMap);

    List<TsBlock> results = drain(operator);
    assertTrue(results.size() > 1);
    assertBounded(results);

    int row = 0;
    for (TsBlock result : results) {
      for (int i = 0; i < result.getPositionCount(); i++, row++) {
        long time = 2L * row;
        assertEquals(time, result.getTimeByIndex(i));
        for (int column = 0; column < 2 * columnCountOfEachChild; column++) {
          assertEquals(
              wideValue(column / columnCountOfEachChild, column % columnCountOfEachChild, time),
              result.getColumn(column).getBinary(i).toString());
        }
      }
    }
    assertEquals(1_000, row);
  }

  @Test
  public void leftOuterTimeJoinOperatorSplitsWideResult() throws Exception {
    int rowCount = 1_000;
    int columnCountOfEachChild = 30;
    // all the time of the right child is larger than that of the left child, so that all the rows
    // of the left child are output with null values for the right child
    Operator left =
        new TsBlockSourceOperator(
            Collections.singletonList(buildWideTsBlock(0, 0, rowCount, 1, columnCountOfEachChild)));
    Operator right =
        new TsBlockSourceOperator(
            Collections.singletonList(
                buildWideTsBlock(1, 10 * rowCount, 10, 1, columnCountOfEachChild)));
    List<TSDataType> dataTypes =
        new ArrayList<>(Collections.nCopies(2 * columnCountOfEachChild, TSDataType.TEXT));

    LeftOuterTimeJoinOperator operator =
        new LeftOuterTimeJoinOperator(
            mockOperatorContext(),
            left,
            columnCountOfEachChild,
            right,
            dataTypes,
            new AscTimeComparator());

    List<TsBlock> results = drain(operator);
    assertTrue(results.size() > 1);
    assertBounded(results);

    int row = 0;
    for (TsBlock result : results) {
      for (int i = 0; i < result.getPositionCount(); i++, row++) {
        assertEquals(row, result.getTimeByIndex(i));
        for (int column = 0; column < columnCountOfEachChild; column++) {
          assertEquals(wideValue(0, column, row), result.getColumn(column).getBinary(i).toString());
          assertTrue(result.getColumn(columnCountOfEachChild + column).isNull(i));
        }
      }
    }
    assertEquals(rowCount, row);
  }

  private static List<TsBlock> drain(Operator operator) throws Exception {
    List<TsBlock> results = new ArrayList<>();
    while (!operator.isFinished()) {
      assertTrue(operator.isBlocked().isDone());
      if (!operator.hasNext()) {
        break;
      }
      TsBlock result = operator.next();
      if (result != null && !result.isEmpty()) {
        results.add(result);
      }
    }
    operator.close();
    return results;
  }

  private static void assertBounded(List<TsBlock> results) {
    for (TsBlock result : results) {
      assertTrue(
          "TsBlock size " + result.getSizeInBytes() + " exceeds " + MAX_TSBLOCK_SIZE_IN_BYTES,
          result.getSizeInBytes() <= MAX_TSBLOCK_SIZE_IN_BYTES + ONE_ROW_SLACK_IN_BYTES);
    }
  }

  private static int rowCountOf(List<TsBlock> tsBlocks) {
    return tsBlocks.stream().mapToInt(TsBlock::getPositionCount).sum();
  }

  private static List<String> timeseriesOf(TsBlock tsBlock) {
    return timeseriesOf(Collections.singletonList(tsBlock));
  }

  private static List<String> timeseriesOf(List<TsBlock> tsBlocks) {
    List<String> res = new ArrayList<>();
    Set<String> seen = new HashSet<>();
    for (TsBlock tsBlock : tsBlocks) {
      for (int i = 0; i < tsBlock.getPositionCount(); i++) {
        String timeseries = tsBlock.getColumn(0).getBinary(i).toString();
        assertTrue("duplicated timeseries " + timeseries, seen.add(timeseries));
        res.add(timeseries);
      }
    }
    return res;
  }

  /** Last query result of series [start, start + step, ...), sorted by timeseries. */
  private static TsBlock buildLastQueryTsBlock(int start, int rowCount, int step) {
    TsBlockBuilder builder = LastQueryUtil.createTsBlockBuilder(rowCount);
    for (int i = 0; i < rowCount; i++) {
      int series = start + i * step;
      LastQueryUtil.appendLastValue(
          builder,
          series,
          String.format("root.sg.d%08d.%s", series, PATH_PADDING),
          String.valueOf(series),
          TSDataType.INT64.name());
    }
    return builder.build();
  }

  private static TsBlock buildWideTsBlock(int child, int rowCount, int columnCount) {
    return buildWideTsBlock(child, 0, rowCount, 1, columnCount);
  }

  /** TsBlock with time [startTime, startTime + step, ...) and wide TEXT values. */
  private static TsBlock buildWideTsBlock(
      int child, long startTime, int rowCount, int step, int columnCount) {
    TsBlockBuilder builder =
        new TsBlockBuilder(rowCount, Collections.nCopies(columnCount, TSDataType.TEXT));
    for (int row = 0; row < rowCount; row++) {
      long time = startTime + (long) row * step;
      builder.getTimeColumnBuilder().writeLong(time);
      for (int column = 0; column < columnCount; column++) {
        builder
            .getColumnBuilder(column)
            .writeBinary(new Binary(wideValue(child, column, time), TSFileConfig.STRING_CHARSET));
      }
      builder.declarePosition();
    }
    return builder.build();
  }

  private static TsBlock buildAllNullTsBlock(long startTime, int rowCount, int columnCount) {
    TsBlockBuilder builder =
        new TsBlockBuilder(rowCount, Collections.nCopies(columnCount, TSDataType.TEXT));
    for (int row = 0; row < rowCount; row++) {
      builder.getTimeColumnBuilder().writeLong(startTime + row);
      for (int column = 0; column < columnCount; column++) {
        builder.getColumnBuilder(column).appendNull();
      }
      builder.declarePosition();
    }
    return builder.build();
  }

  private static String wideValue(int child, int column, long time) {
    return String.format("c%d_s%02d_r%06d_%s", child, column, time, PATH_PADDING);
  }

  private static OperatorContext mockOperatorContext() {
    // getMaxRunTime() is static, so the mocked context still returns the default time slice
    return Mockito.mock(OperatorContext.class);
  }

  private static class TsBlockSourceOperator implements Operator {

    private final OperatorContext operatorContext = mockOperatorContext();
    private final List<TsBlock> tsBlocks;
    // the TsBlocks from this index are not ready until release() is called
    private final int blockedFromIndex;
    private final SettableFuture<Void> blocked = SettableFuture.create();
    private int index;

    private TsBlockSourceOperator(List<TsBlock> tsBlocks) {
      this(tsBlocks, Integer.MAX_VALUE);
    }

    private TsBlockSourceOperator(List<TsBlock> tsBlocks, int blockedFromIndex) {
      this.tsBlocks = tsBlocks;
      this.blockedFromIndex = blockedFromIndex;
    }

    private void release() {
      blocked.set(null);
    }

    @Override
    public ListenableFuture<?> isBlocked() {
      return index >= blockedFromIndex && !blocked.isDone() ? blocked : NOT_BLOCKED;
    }

    @Override
    public OperatorContext getOperatorContext() {
      return operatorContext;
    }

    @Override
    public TsBlock next() {
      return index < tsBlocks.size() ? tsBlocks.get(index++) : null;
    }

    @Override
    public boolean hasNext() {
      return index < tsBlocks.size();
    }

    @Override
    public void close() {
      // No resources.
    }

    @Override
    public boolean isFinished() {
      return index >= tsBlocks.size();
    }

    @Override
    public long calculateMaxPeekMemory() {
      return 0;
    }

    @Override
    public long calculateMaxReturnSize() {
      return 0;
    }

    @Override
    public long calculateRetainedSizeAfterCallingNext() {
      return 0;
    }

    @Override
    public long ramBytesUsed() {
      return 0;
    }
  }
}
