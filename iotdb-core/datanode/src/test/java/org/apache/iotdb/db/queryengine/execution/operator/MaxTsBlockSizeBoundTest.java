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
import org.apache.iotdb.db.queryengine.execution.operator.process.join.HorizontallyConcatOperator;
import org.apache.iotdb.db.queryengine.execution.operator.process.last.LastQueryOperator;
import org.apache.iotdb.db.queryengine.execution.operator.process.last.LastQuerySortOperator;
import org.apache.iotdb.db.queryengine.execution.operator.process.last.LastQueryUtil;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.utils.Binary;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Operators that may emit TsBlocks across an exchange must bound them by max_tsblock_size_in_bytes,
 * otherwise a single reservation may exceed the per-handle quota of the DataExchange memory and the
 * query is aborted with "requests more memory than can be allocated".
 */
public class MaxTsBlockSizeBoundTest {

  private static final long MAX_TSBLOCK_SIZE_IN_BYTES =
      TSFileDescriptor.getInstance().getConfig().getMaxTsBlockSizeInBytes();

  // a TsBlockBuilder is regarded as full after the row that exceeds the limit is written
  private static final long ONE_ROW_SLACK_IN_BYTES = 4 * 1024L;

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
    TsBlockBuilder builder =
        new TsBlockBuilder(rowCount, Collections.nCopies(columnCount, TSDataType.TEXT));
    for (int row = 0; row < rowCount; row++) {
      builder.getTimeColumnBuilder().writeLong(row);
      for (int column = 0; column < columnCount; column++) {
        builder
            .getColumnBuilder(column)
            .writeBinary(new Binary(wideValue(child, column, row), TSFileConfig.STRING_CHARSET));
      }
      builder.declarePosition();
    }
    return builder.build();
  }

  private static String wideValue(int child, int column, int row) {
    return String.format("c%d_s%02d_r%06d_%s", child, column, row, PATH_PADDING);
  }

  private static OperatorContext mockOperatorContext() {
    // getMaxRunTime() is static, so the mocked context still returns the default time slice
    return Mockito.mock(OperatorContext.class);
  }

  private static class TsBlockSourceOperator implements Operator {

    private final OperatorContext operatorContext = mockOperatorContext();
    private final List<TsBlock> tsBlocks;
    private int index;

    private TsBlockSourceOperator(List<TsBlock> tsBlocks) {
      this.tsBlocks = tsBlocks;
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
