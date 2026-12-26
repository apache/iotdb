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

package org.apache.iotdb.db.storageengine.dataregion.memtable;

import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/** Manual comparison of full aligned Tablet writes and one-column-at-a-time aligned writes. */
public class MemTableWritePatternPerformanceTest {

  private static final String ENABLED_PROPERTY = "iotdb.memtable.write.pattern.perf.enabled";
  private static final String DEVICES_PROPERTY = "iotdb.memtable.write.pattern.perf.devices";
  private static final String COLUMNS_PROPERTY = "iotdb.memtable.write.pattern.perf.columns";
  private static final String ROWS_PROPERTY = "iotdb.memtable.write.pattern.perf.rows";
  private static final String CONCURRENCY_PROPERTY =
      "iotdb.memtable.write.pattern.perf.concurrency";
  private static final String WARMUP_PROPERTY = "iotdb.memtable.write.pattern.perf.warmup.rounds";
  private static final String ROUNDS_PROPERTY = "iotdb.memtable.write.pattern.perf.rounds";

  @Test
  public void compareAlignedTabletWritePatterns() throws Exception {
    Assume.assumeTrue(
        "Manual performance test. Enable with -D" + ENABLED_PROPERTY + "=true",
        Boolean.getBoolean(ENABLED_PROPERTY));

    int deviceCount = Integer.getInteger(DEVICES_PROPERTY, 1000);
    int columnCount = Integer.getInteger(COLUMNS_PROPERTY, 256);
    int rowCount = Integer.getInteger(ROWS_PROPERTY, 256);
    int concurrency = Integer.getInteger(CONCURRENCY_PROPERTY, 10);
    int warmupRounds = Integer.getInteger(WARMUP_PROPERTY, 1);
    int rounds = Integer.getInteger(ROUNDS_PROPERTY, 5);
    Assert.assertTrue(deviceCount > 0);
    Assert.assertTrue(columnCount > 0);
    Assert.assertTrue(rowCount > 0);
    Assert.assertTrue(concurrency > 0 && deviceCount % concurrency == 0);
    Assert.assertTrue(warmupRounds > 0);
    Assert.assertTrue(rounds > 0);

    Workload workload = createWorkload(deviceCount, columnCount, rowCount);
    ExecutorService executor = Executors.newFixedThreadPool(concurrency);
    try {
      for (int i = 0; i < warmupRounds; i++) {
        runRound(workload, executor, concurrency, WritePattern.FULL_TABLET);
        runRound(workload, executor, concurrency, WritePattern.PER_COLUMN);
      }

      long[] fullTabletNanos = new long[rounds];
      long[] perColumnNanos = new long[rounds];
      long fullTabletMemSize = 0;
      long perColumnMemSize = 0;
      for (int round = 0; round < rounds; round++) {
        if ((round & 1) == 0) {
          RoundResult fullTabletResult =
              runRound(workload, executor, concurrency, WritePattern.FULL_TABLET);
          fullTabletNanos[round] = fullTabletResult.elapsedNanos;
          fullTabletMemSize = fullTabletResult.memSize;
          RoundResult perColumnResult =
              runRound(workload, executor, concurrency, WritePattern.PER_COLUMN);
          perColumnNanos[round] = perColumnResult.elapsedNanos;
          perColumnMemSize = perColumnResult.memSize;
        } else {
          RoundResult perColumnResult =
              runRound(workload, executor, concurrency, WritePattern.PER_COLUMN);
          perColumnNanos[round] = perColumnResult.elapsedNanos;
          perColumnMemSize = perColumnResult.memSize;
          RoundResult fullTabletResult =
              runRound(workload, executor, concurrency, WritePattern.FULL_TABLET);
          fullTabletNanos[round] = fullTabletResult.elapsedNanos;
          fullTabletMemSize = fullTabletResult.memSize;
        }
      }
      printSummary(
          deviceCount,
          columnCount,
          rowCount,
          concurrency,
          warmupRounds,
          rounds,
          fullTabletNanos,
          perColumnNanos,
          fullTabletMemSize,
          perColumnMemSize);
    } finally {
      executor.shutdownNow();
    }
  }

  private static Workload createWorkload(int deviceCount, int columnCount, int rowCount)
      throws Exception {
    String[] measurements = new String[columnCount];
    TSDataType[] dataTypes = new TSDataType[columnCount];
    MeasurementSchema[] schemas = new MeasurementSchema[columnCount];
    Object[] columns = new Object[columnCount];
    String[][] oneMeasurement = new String[columnCount][];
    TSDataType[][] oneDataType = new TSDataType[columnCount][];
    MeasurementSchema[][] oneSchema = new MeasurementSchema[columnCount][];
    Object[][] oneColumn = new Object[columnCount][];
    for (int column = 0; column < columnCount; column++) {
      measurements[column] = "s" + column;
      dataTypes[column] = TSDataType.INT32;
      schemas[column] = new MeasurementSchema(measurements[column], TSDataType.INT32);
      int[] values = new int[rowCount];
      Arrays.fill(values, column);
      columns[column] = values;
      oneMeasurement[column] = new String[] {measurements[column]};
      oneDataType[column] = new TSDataType[] {TSDataType.INT32};
      oneSchema[column] = new MeasurementSchema[] {schemas[column]};
      oneColumn[column] = new Object[] {values};
    }
    long[] times = new long[rowCount];
    for (int row = 0; row < rowCount; row++) {
      times[row] = row;
    }

    PlanNodeId planNodeId = new PlanNodeId("memtable_write_pattern_perf");
    InsertTabletNode[] fullTablets = new InsertTabletNode[deviceCount];
    InsertTabletNode[][] columnTablets = new InsertTabletNode[deviceCount][columnCount];
    for (int device = 0; device < deviceCount; device++) {
      PartialPath devicePath = new PartialPath("root.writeperf.d" + device);
      fullTablets[device] =
          new InsertTabletNode(
              planNodeId,
              devicePath,
              true,
              measurements,
              dataTypes,
              schemas,
              times,
              null,
              columns,
              rowCount);
      for (int column = 0; column < columnCount; column++) {
        columnTablets[device][column] =
            new InsertTabletNode(
                planNodeId,
                devicePath,
                true,
                oneMeasurement[column],
                oneDataType[column],
                oneSchema[column],
                times,
                null,
                oneColumn[column],
                rowCount);
      }
    }
    return new Workload(deviceCount, rowCount, fullTablets, columnTablets);
  }

  private static RoundResult runRound(
      Workload workload, ExecutorService executor, int concurrency, WritePattern pattern)
      throws Exception {
    IMemTable[] memTables = new IMemTable[concurrency];
    CountDownLatch ready = new CountDownLatch(concurrency);
    CountDownLatch start = new CountDownLatch(1);
    @SuppressWarnings("unchecked")
    Future<Long>[] futures = new Future[concurrency];
    for (int worker = 0; worker < concurrency; worker++) {
      memTables[worker] = new PrimitiveMemTable("root.writeperf", Integer.toString(worker));
      int workerIndex = worker;
      futures[worker] =
          executor.submit(
              () -> {
                ready.countDown();
                start.await();
                int firstDevice = workerIndex * workload.deviceCount / concurrency;
                int endDevice = (workerIndex + 1) * workload.deviceCount / concurrency;
                for (int device = firstDevice; device < endDevice; device++) {
                  if (pattern == WritePattern.FULL_TABLET) {
                    memTables[workerIndex].insertAlignedTablet(
                        workload.fullTablets[device], 0, workload.rowCount, null);
                  } else {
                    for (InsertTabletNode tablet : workload.columnTablets[device]) {
                      memTables[workerIndex].insertAlignedTablet(
                          tablet, 0, workload.rowCount, null);
                    }
                  }
                }
                return memTables[workerIndex].memSize();
              });
    }
    ready.await();
    long startNanos = System.nanoTime();
    start.countDown();
    long actualMemSize = 0;
    try {
      for (Future<Long> future : futures) {
        actualMemSize += future.get();
      }
    } finally {
      for (IMemTable memTable : memTables) {
        if (memTable != null) {
          memTable.release();
        }
      }
    }
    return new RoundResult(System.nanoTime() - startNanos, actualMemSize);
  }

  private static void printSummary(
      int deviceCount,
      int columnCount,
      int rowCount,
      int concurrency,
      int warmupRounds,
      int rounds,
      long[] fullTabletNanos,
      long[] perColumnNanos,
      long fullTabletMemSize,
      long perColumnMemSize) {
    long fullCalls = (long) deviceCount;
    long columnCalls = (long) deviceCount * columnCount;
    long points = (long) deviceCount * columnCount * rowCount;
    double fullMedianNanos = median(fullTabletNanos);
    double columnMedianNanos = median(perColumnNanos);
    System.out.printf(
        Locale.ROOT,
        "Aligned MemTable write pattern benchmark: devices=%d, columns=%d, rows/device=%d, concurrency=%d, warmup rounds=%d, measured rounds=%d%n",
        deviceCount,
        columnCount,
        rowCount,
        concurrency,
        warmupRounds,
        rounds);
    System.out.printf(
        Locale.ROOT,
        "  full-tablet: calls=%d, median=%.3f s, throughput=%.0f values/s, memSize=%d bytes%n",
        fullCalls,
        fullMedianNanos / 1_000_000_000.0,
        points / (fullMedianNanos / 1_000_000_000.0),
        fullTabletMemSize);
    System.out.printf(
        Locale.ROOT,
        "  per-column:  calls=%d, median=%.3f s, throughput=%.0f values/s, memSize=%d bytes%n",
        columnCalls,
        columnMedianNanos / 1_000_000_000.0,
        points / (columnMedianNanos / 1_000_000_000.0),
        perColumnMemSize);
    System.out.printf(
        Locale.ROOT,
        "  per-column/full-tablet time ratio=%.2f%%%n",
        columnMedianNanos * 100.0 / fullMedianNanos);
  }

  private static double median(long[] values) {
    long[] sorted = Arrays.copyOf(values, values.length);
    Arrays.sort(sorted);
    int middle = sorted.length / 2;
    return sorted.length % 2 == 0 ? (sorted[middle - 1] + sorted[middle]) / 2.0 : sorted[middle];
  }

  private enum WritePattern {
    FULL_TABLET,
    PER_COLUMN
  }

  private static final class Workload {

    private final int deviceCount;
    private final int rowCount;
    private final InsertTabletNode[] fullTablets;
    private final InsertTabletNode[][] columnTablets;

    private Workload(
        int deviceCount,
        int rowCount,
        InsertTabletNode[] fullTablets,
        InsertTabletNode[][] columnTablets) {
      this.deviceCount = deviceCount;
      this.rowCount = rowCount;
      this.fullTablets = fullTablets;
      this.columnTablets = columnTablets;
    }
  }

  private static final class RoundResult {

    private final long elapsedNanos;
    private final long memSize;

    private RoundResult(long elapsedNanos, long memSize) {
      this.elapsedNanos = elapsedNanos;
      this.memSize = memSize;
    }
  }
}
