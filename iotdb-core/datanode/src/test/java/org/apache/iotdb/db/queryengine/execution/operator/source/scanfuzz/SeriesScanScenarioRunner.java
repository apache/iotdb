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

import org.apache.iotdb.commons.path.AlignedFullPath;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext;
import org.apache.iotdb.db.queryengine.execution.operator.source.AlignedSeriesScanUtil;
import org.apache.iotdb.db.queryengine.execution.operator.source.SeriesScanUtil;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanFuzzDriver.Agg;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanMaterializer.Handle;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.Row;
import org.apache.iotdb.db.queryengine.plan.planner.plan.parameter.SeriesScanOptions;
import org.apache.iotdb.db.storageengine.dataregion.read.QueryDataSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

/**
 * Runs the scans of one scenario the way the operators do, and reports what they got wrong.
 * Materializes the scenario afresh for every scan, because a scan cannot be rewound.
 */
public final class SeriesScanScenarioRunner {

  private static final AtomicInteger QUERY_IDS = new AtomicInteger();
  private static final Pattern NUMBER = Pattern.compile("-?\\d+");

  private SeriesScanScenarioRunner() {
    // utility class
  }

  /** One thing a scan did that it should not have. */
  public static final class Problem {
    /** The shape of the problem; problems of one shape share it even when their numbers differ. */
    public final String kind;

    /** What happened, with the numbers. */
    public final String detail;

    Problem(String kind, String detail) {
      this.kind = kind;
      this.detail = detail;
    }

    @Override
    public String toString() {
      return detail;
    }
  }

  private interface HandleAction<T> {
    T run(Handle handle) throws Exception;
  }

  interface ScanAction<T> {
    T run(SeriesScanUtil scan, FragmentInstanceContext context) throws Exception;
  }

  static <T> T runWithScan(
      SeriesScanScenario scenario, boolean withPagination, ScanAction<T> action)
      throws IOException {
    return withMaterialized(
        scenario, handle -> action.run(newScan(handle, withPagination), handle.context));
  }

  /**
   * Scans like {@code SeriesScanOperator} and returns the rows, in scan order. Every setting of the
   * scenario applies, limit and offset included.
   */
  public static List<Row> scanRows(SeriesScanScenario scenario) throws IOException {
    return withMaterialized(
        scenario,
        handle -> {
          SeriesScanUtil scan = newScan(handle, true);
          return SeriesScanFuzzDriver.scanLikeSeriesScanOperator(scan, scenario.columnCount());
        });
  }

  /**
   * Aggregates like {@code SeriesAggregationScanOperator}: the statistics of a file, chunk or page
   * replace its data whenever the scan says they are usable. Only for scenarios without limit and
   * offset, which such an aggregation never combines with statistics.
   */
  public static Agg aggregateWithStatistics(SeriesScanScenario scenario) throws IOException {
    return withMaterialized(
        scenario,
        handle ->
            SeriesScanFuzzDriver.aggregateLikeAggregationScanOperator(
                newScan(handle, false), scenario.columnTypes()));
  }

  /** The aggregate of the rows the oracle expects. */
  public static Agg expectedAggregate(SeriesScanScenario scenario) {
    Agg result = new Agg(scenario.columnTypes());
    for (Row row : scenario.expectedRows()) {
      result.addRow(row);
    }
    return result;
  }

  /**
   * Runs every driver on the scenario and reports the problems. {@code statisticsChecks} adds the
   * two drivers that compare statistics with raw data.
   */
  public static List<Problem> check(SeriesScanScenario scenario, boolean statisticsChecks) {
    List<Problem> problems = new ArrayList<>();
    try {
      List<Row> expected = scenario.expectedRows();
      List<Row> operatorRows = scanRows(scenario);
      checkRows(problems, "rows differ [SeriesScanOperator]", expected, operatorRows);
      if (statisticsChecks && scenario.offset == 0 && scenario.limit == 0) {
        List<String> statisticsProblems = new ArrayList<>();
        List<Row> explicitRows =
            withMaterialized(
                scenario,
                handle ->
                    SeriesScanFuzzDriver.scanCheckingStatistics(
                        newScan(handle, false), scenario.columnTypes(), statisticsProblems));
        checkRows(problems, "rows differ [file-to-page walk]", expected, explicitRows);
        for (String statisticsProblem : statisticsProblems) {
          problems.add(new Problem("statistics claimed usable but inexact", statisticsProblem));
        }
        Agg expectedAggregate = expectedAggregate(scenario);
        Agg actualAggregate = aggregateWithStatistics(scenario);
        String mismatch = expectedAggregate.mismatch(actualAggregate);
        if (mismatch != null) {
          problems.add(
              new Problem(
                  "aggregate from statistics differs from raw data",
                  "SeriesAggregationScanOperator-style scan: expected "
                      + expectedAggregate
                      + " but got "
                      + actualAggregate
                      + " ("
                      + mismatch
                      + ")"));
        }
      }
    } catch (Throwable t) {
      String description = describe(t);
      problems.add(new Problem("scan threw " + kindOf(description), "scan threw " + description));
    }
    return problems;
  }

  /** Problems of the same shape share a kind even when their numbers differ. */
  public static String kindOf(String detail) {
    return NUMBER
        .matcher(detail.substring(0, Math.min(detail.length(), 160)))
        .replaceAll("#")
        .replaceAll("expected.*", "...");
  }

  private static void checkRows(
      List<Problem> problems, String kind, List<Row> expected, List<Row> actual) {
    String difference = SeriesScanFuzzDriver.firstDifference(expected, actual);
    if (difference != null) {
      problems.add(
          new Problem(
              kind,
              kind
                  + ": "
                  + difference
                  + "\n    expected "
                  + expected
                  + "\n    actual   "
                  + actual));
    }
  }

  private static <T> T withMaterialized(SeriesScanScenario scenario, HandleAction<T> action)
      throws IOException {
    FragmentInstanceContext context =
        FragmentInstanceContext.createFragmentInstanceContextForCompaction(
            QUERY_IDS.incrementAndGet());
    context.setIgnoreAllNullRows(scenario.ignoreAllNullRows());
    if (scenario.globalTimeFilter != null) {
      // production keeps the fragment-level time filter and the scan-level one in sync
      context.setTimeFilterForTableModel(scenario.globalTimeFilter);
    }
    try (Handle handle = SeriesScanMaterializer.materialize(scenario, context)) {
      return action.run(handle);
    } catch (IOException | RuntimeException | Error e) {
      throw e;
    } catch (Exception e) {
      throw new IOException(e);
    }
  }

  private static SeriesScanUtil newScan(Handle handle, boolean withPagination) {
    SeriesScanScenario scenario = handle.scenario;
    SeriesScanOptions.Builder builder = new SeriesScanOptions.Builder();
    builder.withAllSensors(new HashSet<>(handle.measurements()));
    builder.withGlobalTimeFilter(scenario.globalTimeFilter);
    builder.withPushDownFilter(scenario.pushDownFilter);
    if (withPagination) {
      builder.withPushDownLimit(scenario.limit);
      builder.withPushDownOffset(scenario.offset);
    }
    SeriesScanUtil scanUtil =
        scenario.aligned()
            ? new AlignedSeriesScanUtil(
                (AlignedFullPath) handle.path,
                scenario.ordering,
                builder.build(),
                handle.context,
                null)
            : new SeriesScanUtil(handle.path, scenario.ordering, builder.build(), handle.context);
    scanUtil.initQueryDataSource(
        new QueryDataSource(handle.seqResources(), handle.unseqResources()));
    return scanUtil;
  }

  /**
   * The exception and its causes with their first frames. Surefire trims stack traces, so the cause
   * of a wrapped failure would not reach the report otherwise.
   */
  public static String describe(Throwable t) {
    StringBuilder sb = new StringBuilder();
    int depth = 0;
    for (Throwable cause = t; cause != null && depth < 4; cause = cause.getCause(), depth++) {
      sb.append(depth == 0 ? "" : "\n    caused by ").append(cause.toString());
      int shown = 0;
      for (StackTraceElement frame : cause.getStackTrace()) {
        if (shown >= 7) {
          break;
        }
        String className = frame.getClassName();
        if (className.startsWith("org.apache.") && !className.contains("scanfuzz")) {
          sb.append("\n        at ")
              .append(className, className.lastIndexOf('.') + 1, className.length())
              .append('.')
              .append(frame.getMethodName())
              .append(':')
              .append(frame.getLineNumber());
          shown++;
        }
      }
    }
    return sb.toString();
  }
}
