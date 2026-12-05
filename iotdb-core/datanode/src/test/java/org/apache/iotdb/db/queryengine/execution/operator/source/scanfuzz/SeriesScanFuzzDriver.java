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

package org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz;

import org.apache.iotdb.db.queryengine.execution.operator.source.SeriesScanUtil;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.Row;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.common.block.TsBlock;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Ways of driving a {@link SeriesScanUtil}. Each one mirrors the call sequence of one production
 * caller, so that the scan is exercised exactly the way an operator exercises it.
 */
public final class SeriesScanFuzzDriver {

  private SeriesScanFuzzDriver() {
    // utility class
  }

  /** A scan may yield with Optional.empty(), but it may not keep yielding forever. */
  private static final int MAX_YIELDS_IN_A_ROW = 2000;

  /** hasNextPage() must not keep announcing pages that nextPage() does not deliver. */
  private static final int MAX_EMPTY_PAGES_IN_A_ROW = 2000;

  private static final class YieldGuard {
    private int yieldsInARow;

    <T> Optional<T> check(Optional<T> result) {
      if (result.isPresent()) {
        yieldsInARow = 0;
      } else if (++yieldsInARow > MAX_YIELDS_IN_A_ROW) {
        throw new IllegalStateException(
            "scan stopped progressing: a hasNext* call returned Optional.empty() "
                + yieldsInARow
                + " times in a row");
      }
      return result;
    }
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // rows
  /////////////////////////////////////////////////////////////////////////////////////////////////

  public static List<Row> rowsOf(TsBlock block, int columnCount) {
    List<Row> rows = new ArrayList<>();
    if (block == null) {
      return rows;
    }
    for (int i = 0; i < block.getPositionCount(); i++) {
      Object[] values = new Object[columnCount];
      for (int c = 0; c < columnCount; c++) {
        Column column = block.getColumn(c);
        values[c] = column.isNull(i) ? null : column.getTsPrimitiveType(i).getValue();
      }
      rows.add(new Row(block.getTimeByIndex(i), values));
    }
    return rows;
  }

  /** The first position where the two row lists differ, or null when they are equal. */
  public static String firstDifference(List<Row> expected, List<Row> actual) {
    int common = Math.min(expected.size(), actual.size());
    for (int i = 0; i < common; i++) {
      Row expectedRow = expected.get(i);
      Row actualRow = actual.get(i);
      if (expectedRow.time != actualRow.time || !sameValues(expectedRow.values, actualRow.values)) {
        return "row " + i + ": expected " + expectedRow + " but got " + actualRow;
      }
    }
    if (expected.size() != actual.size()) {
      return "row count: expected "
          + expected.size()
          + " but got "
          + actual.size()
          + (expected.size() > common ? "; first missing " + expected.get(common) : "")
          + (actual.size() > common ? "; first extra " + actual.get(common) : "");
    }
    return null;
  }

  private static boolean sameValues(Object[] expected, Object[] actual) {
    if (expected.length != actual.length) {
      return false;
    }
    for (int i = 0; i < expected.length; i++) {
      Object expectedValue = expected[i];
      Object actualValue = actual[i];
      if (expectedValue == null || actualValue == null) {
        if (expectedValue != actualValue) {
          return false;
        }
      } else if (expectedValue instanceof Double || expectedValue instanceof Float) {
        if (((Number) expectedValue).doubleValue() != ((Number) actualValue).doubleValue()) {
          return false;
        }
      } else if (!expectedValue.equals(actualValue)) {
        return false;
      }
    }
    return true;
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // driver 1: AbstractSeriesScanOperator
  /////////////////////////////////////////////////////////////////////////////////////////////////

  /**
   * Same loop as {@code AbstractSeriesScanOperator#hasNext}: pages first, then chunks, then files.
   */
  public static List<Row> scanLikeSeriesScanOperator(SeriesScanUtil util, int columnCount)
      throws IOException {
    List<Row> rows = new ArrayList<>();
    YieldGuard guard = new YieldGuard();
    int emptyPagesInARow = 0;
    while (true) {
      if (util.hasNextPage()) {
        TsBlock block = util.nextPage();
        List<Row> blockRows = rowsOf(block, columnCount);
        if (blockRows.isEmpty()) {
          if (++emptyPagesInARow > MAX_EMPTY_PAGES_IN_A_ROW) {
            throw new IllegalStateException(
                "hasNextPage() keeps returning true while nextPage() returns no row");
          }
        } else {
          emptyPagesInARow = 0;
          rows.addAll(blockRows);
        }
        continue;
      }
      Optional<Boolean> hasNextChunk = guard.check(util.hasNextChunk());
      if (!hasNextChunk.isPresent() || hasNextChunk.get()) {
        continue;
      }
      Optional<Boolean> hasNextFile = guard.check(util.hasNextFile());
      if (!hasNextFile.isPresent() || hasNextFile.get()) {
        continue;
      }
      return rows;
    }
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // driver 2: file -> chunk -> page, checking every "statistics are usable" claim in place
  /////////////////////////////////////////////////////////////////////////////////////////////////

  /**
   * Walks files, chunks and pages explicitly. Whenever the scan claims that the statistics of the
   * current chunk or page are usable, those statistics are compared with the raw rows that the same
   * chunk or page actually yields. Nothing is skipped, so the returned rows are the full result of
   * the scan.
   *
   * <p>Only meaningful without limit and offset, because pagination truncates what a page yields.
   */
  public static List<Row> scanCheckingStatistics(
      SeriesScanUtil util, List<TSDataType> types, List<String> problems) throws IOException {
    List<Row> rows = new ArrayList<>();
    YieldGuard guard = new YieldGuard();
    while (true) {
      Optional<Boolean> hasNextFile = guard.check(util.hasNextFile());
      if (!hasNextFile.isPresent()) {
        continue;
      }
      if (!hasNextFile.get()) {
        return rows;
      }
      // hasNextChunk() reports false as soon as the current file has no chunk left, even when a
      // later file has some: the aggregation operator then comes back to hasNextFile().
      while (true) {
        Optional<Boolean> hasNextChunk = guard.check(util.hasNextChunk());
        if (!hasNextChunk.isPresent()) {
          continue;
        }
        if (!hasNextChunk.get()) {
          break;
        }
        boolean chunkUsable = util.canUseCurrentChunkStatistics();
        boolean chunkTimeUsable = util.canUseCurrentChunkTimeStatistics();
        Agg chunkStatistics = chunkUsable ? readChunkStatistics(util, types) : null;
        Agg chunkRaw = new Agg(types);
        while (util.hasNextPage()) {
          boolean pageUsable = util.canUseCurrentPageStatistics();
          boolean pageTimeUsable = util.canUseCurrentPageTimeStatistics();
          Agg pageStatistics = pageUsable ? readPageStatistics(util, types) : null;
          Agg pageRaw = new Agg(types);
          List<Row> pageRows = rowsOf(util.nextPage(), types.size());
          pageRows.forEach(pageRaw::addRow);
          if (pageUsable) {
            String mismatch =
                pageTimeUsable
                    ? pageStatistics.mismatch(pageRaw)
                    : pageStatistics.mismatchValues(pageRaw);
            if (mismatch != null) {
              problems.add("page statistics claimed usable but " + mismatch);
            }
          }
          rows.addAll(pageRows);
          chunkRaw.add(pageRaw);
        }
        if (chunkUsable) {
          String mismatch =
              chunkTimeUsable
                  ? chunkStatistics.mismatch(chunkRaw)
                  : chunkStatistics.mismatchValues(chunkRaw);
          if (mismatch != null) {
            problems.add("chunk statistics claimed usable but " + mismatch);
          }
        }
      }
    }
  }

  /** The statistics the aggregation operator would use instead of reading the current chunk. */
  public static Agg readChunkStatistics(SeriesScanUtil util, List<TSDataType> types) {
    Agg result = new Agg(types);
    result.addTimeStatistics(util.currentChunkTimeStatistics());
    for (int c = 0; c < types.size(); c++) {
      result.addValueStatistics(c, util.currentChunkStatistics(c));
    }
    return result;
  }

  /** The statistics the aggregation operator would use instead of reading the current page. */
  public static Agg readPageStatistics(SeriesScanUtil util, List<TSDataType> types) {
    Agg result = new Agg(types);
    result.addTimeStatistics(util.currentPageTimeStatistics());
    for (int c = 0; c < types.size(); c++) {
      result.addValueStatistics(c, util.currentPageStatistics(c));
    }
    return result;
  }

  /** The statistics the aggregation operator would use instead of reading the current file. */
  public static Agg readFileStatistics(SeriesScanUtil util, List<TSDataType> types) {
    Agg result = new Agg(types);
    result.addTimeStatistics(util.currentFileTimeStatistics());
    for (int c = 0; c < types.size(); c++) {
      result.addValueStatistics(c, util.currentFileStatistics(c));
    }
    return result;
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // driver 3: AbstractSeriesAggregationScanOperator, which skips what statistics can replace
  /////////////////////////////////////////////////////////////////////////////////////////////////

  /**
   * Same decisions as {@code AbstractSeriesAggregationScanOperator} for a window covering every
   * timestamp: use the file, chunk or page statistics whenever the scan says they are usable, and
   * skip the data; otherwise aggregate the raw rows. Returns the aggregate obtained this way.
   */
  public static Agg aggregateLikeAggregationScanOperator(
      SeriesScanUtil util, List<TSDataType> types) throws IOException {
    Agg total = new Agg(types);
    YieldGuard guard = new YieldGuard();
    while (true) {
      if (util.hasNextPage()) {
        if (util.canUseCurrentPageTimeStatistics()) {
          total.add(readPageStatistics(util, types));
          util.skipCurrentPage();
        } else {
          for (Row row : rowsOf(util.nextPage(), types.size())) {
            total.addRow(row);
          }
        }
        continue;
      }
      Optional<Boolean> hasNextChunk = guard.check(util.hasNextChunk());
      if (!hasNextChunk.isPresent() || hasNextChunk.get()) {
        if (hasNextChunk.isPresent()
            && hasNextChunk.get()
            && util.canUseCurrentChunkTimeStatistics()) {
          total.add(readChunkStatistics(util, types));
          util.skipCurrentChunk();
        }
        continue;
      }
      Optional<Boolean> hasNextFile = guard.check(util.hasNextFile());
      if (!hasNextFile.isPresent() || hasNextFile.get()) {
        if (hasNextFile.isPresent()
            && hasNextFile.get()
            && util.canUseCurrentFileTimeStatistics()) {
          total.add(readFileStatistics(util, types));
          util.skipCurrentFile();
        }
        continue;
      }
      return total;
    }
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // aggregate used to compare statistics with raw rows
  /////////////////////////////////////////////////////////////////////////////////////////////////

  /** Count, min and max of the time column, and count, min, max and sum of every value column. */
  public static final class Agg {
    private final List<TSDataType> types;
    private long timeCount;
    private long minTime = Long.MAX_VALUE;
    private long maxTime = Long.MIN_VALUE;
    private final long[] count;
    private final Object[] min;
    private final Object[] max;
    private final double[] sum;
    private final boolean[] ordered;

    public Agg(List<TSDataType> types) {
      this.types = types;
      this.count = new long[types.size()];
      this.min = new Object[types.size()];
      this.max = new Object[types.size()];
      this.sum = new double[types.size()];
      this.ordered = new boolean[types.size()];
      for (int c = 0; c < types.size(); c++) {
        ordered[c] = isOrdered(types.get(c));
      }
    }

    private static boolean isOrdered(TSDataType type) {
      switch (type) {
        case INT32:
        case INT64:
        case FLOAT:
        case DOUBLE:
          return true;
        default:
          return false;
      }
    }

    public void addRow(Row row) {
      timeCount++;
      minTime = Math.min(minTime, row.time);
      maxTime = Math.max(maxTime, row.time);
      for (int c = 0; c < types.size(); c++) {
        Object value = row.values[c];
        if (value == null) {
          continue;
        }
        count[c]++;
        if (ordered[c]) {
          min[c] = min[c] == null ? value : lesser(min[c], value);
          max[c] = max[c] == null ? value : greater(max[c], value);
          sum[c] += ((Number) value).doubleValue();
        }
      }
    }

    public void addTimeStatistics(Statistics statistics) {
      if (statistics == null || statistics.isEmpty()) {
        return;
      }
      timeCount += statistics.getCount();
      minTime = Math.min(minTime, statistics.getStartTime());
      maxTime = Math.max(maxTime, statistics.getEndTime());
    }

    public void addValueStatistics(int column, Statistics statistics) {
      if (statistics == null || statistics.isEmpty()) {
        return;
      }
      count[column] += statistics.getCount();
      if (ordered[column]) {
        Object statisticsMin = statistics.getMinValue();
        Object statisticsMax = statistics.getMaxValue();
        min[column] = min[column] == null ? statisticsMin : lesser(min[column], statisticsMin);
        max[column] = max[column] == null ? statisticsMax : greater(max[column], statisticsMax);
        sum[column] += statistics.getSumDoubleValue();
      }
    }

    public void add(Agg other) {
      timeCount += other.timeCount;
      minTime = Math.min(minTime, other.minTime);
      maxTime = Math.max(maxTime, other.maxTime);
      for (int c = 0; c < types.size(); c++) {
        count[c] += other.count[c];
        if (ordered[c]) {
          min[c] =
              other.min[c] == null
                  ? min[c]
                  : min[c] == null ? other.min[c] : lesser(min[c], other.min[c]);
          max[c] =
              other.max[c] == null
                  ? max[c]
                  : max[c] == null ? other.max[c] : greater(max[c], other.max[c]);
          sum[c] += other.sum[c];
        }
      }
    }

    @SuppressWarnings("unchecked")
    private static Object lesser(Object a, Object b) {
      return ((Comparable<Object>) a).compareTo(b) <= 0 ? a : b;
    }

    @SuppressWarnings("unchecked")
    private static Object greater(Object a, Object b) {
      return ((Comparable<Object>) a).compareTo(b) >= 0 ? a : b;
    }

    /** Why {@code raw} (or any other aggregate) differs from this one; null when they agree. */
    public String mismatch(Agg other) {
      StringBuilder sb = new StringBuilder();
      if (timeCount != other.timeCount) {
        sb.append("time count ")
            .append(timeCount)
            .append(" != ")
            .append(other.timeCount)
            .append("; ");
      }
      if (timeCount > 0 && (minTime != other.minTime || maxTime != other.maxTime)) {
        sb.append("time range [")
            .append(minTime)
            .append(", ")
            .append(maxTime)
            .append("] != [")
            .append(other.minTime)
            .append(", ")
            .append(other.maxTime)
            .append("]; ");
      }
      appendValueMismatches(other, sb);
      return sb.length() == 0 ? null : sb.toString();
    }

    /** Why value-column aggregates differ from {@code other}; ignores time-column count/range. */
    public String mismatchValues(Agg other) {
      StringBuilder sb = new StringBuilder();
      appendValueMismatches(other, sb);
      return sb.length() == 0 ? null : sb.toString();
    }

    private void appendValueMismatches(Agg other, StringBuilder sb) {
      for (int c = 0; c < types.size(); c++) {
        if (count[c] != other.count[c]) {
          sb.append("column ")
              .append(c)
              .append(" count ")
              .append(count[c])
              .append(" != ")
              .append(other.count[c])
              .append("; ");
        }
        if (!ordered[c] || count[c] == 0) {
          continue;
        }
        if (min[c] != other.min[c] && (min[c] == null || !min[c].equals(other.min[c]))) {
          sb.append("column ")
              .append(c)
              .append(" min ")
              .append(min[c])
              .append(" != ")
              .append(other.min[c])
              .append("; ");
        }
        if (max[c] != other.max[c] && (max[c] == null || !max[c].equals(other.max[c]))) {
          sb.append("column ")
              .append(c)
              .append(" max ")
              .append(max[c])
              .append(" != ")
              .append(other.max[c])
              .append("; ");
        }
        if (Math.abs(sum[c] - other.sum[c]) > 1e-6 * Math.max(1.0, Math.abs(sum[c]))) {
          sb.append("column ")
              .append(c)
              .append(" sum ")
              .append(sum[c])
              .append(" != ")
              .append(other.sum[c])
              .append("; ");
        }
      }
    }

    @Override
    public String toString() {
      StringBuilder sb = new StringBuilder();
      sb.append("rows=")
          .append(timeCount)
          .append(" time=[")
          .append(minTime)
          .append(", ")
          .append(maxTime)
          .append(']');
      for (int c = 0; c < types.size(); c++) {
        sb.append(" col").append(c).append("{count=").append(count[c]);
        if (ordered[c]) {
          sb.append(", min=")
              .append(min[c])
              .append(", max=")
              .append(max[c])
              .append(", sum=")
              .append(sum[c]);
        }
        sb.append('}');
      }
      return sb.toString();
    }
  }
}
