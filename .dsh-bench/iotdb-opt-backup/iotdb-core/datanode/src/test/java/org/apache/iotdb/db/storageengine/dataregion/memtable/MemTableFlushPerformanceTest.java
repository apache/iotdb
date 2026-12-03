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
package org.apache.iotdb.db.storageengine.dataregion.memtable;

import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.db.exception.WriteProcessException;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;
import org.apache.iotdb.db.storageengine.dataregion.flush.MemTableFlushTask;
import org.apache.iotdb.db.utils.EnvironmentUtils;
import org.apache.iotdb.db.utils.constant.TestConstant;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.writer.RestorableTsFileIOWriter;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * Manual end-to-end flush benchmark.
 *
 * <p>It builds a real memtable (several aligned devices with null holes), flushes it through {@link
 * MemTableFlushTask} (sort + encode + concurrent IO) into a real TsFile, and reports throughput,
 * allocated bytes, GC count/time and the produced file size. Because the flush runs on the flush
 * sub task pool, allocation is summed over all threads of the JVM instead of only the caller.
 *
 * <p>Enable with {@code -Diotdb.flush.perf.enabled=true}; the data size and round count can be
 * tuned with the other properties.
 */
public class MemTableFlushPerformanceTest {

  private static final String ENABLED_PROPERTY = "iotdb.flush.perf.enabled";
  private static final String DEVICES_PROPERTY = "iotdb.flush.perf.devices";
  private static final String MEASUREMENTS_PROPERTY = "iotdb.flush.perf.measurements";
  private static final String ROWS_PROPERTY = "iotdb.flush.perf.rows";
  private static final String ROUNDS_PROPERTY = "iotdb.flush.perf.rounds";

  private static final int DEFAULT_DEVICES = 4;
  private static final int DEFAULT_MEASUREMENTS = 4;
  private static final int DEFAULT_ROWS = 50_000;
  private static final int WARMUP_ROUNDS = 2;

  private static final ThreadMXBean THREAD_MX_BEAN = ManagementFactory.getThreadMXBean();
  private static final com.sun.management.ThreadMXBean ALLOCATION_MX_BEAN =
      THREAD_MX_BEAN instanceof com.sun.management.ThreadMXBean
          ? (com.sun.management.ThreadMXBean) THREAD_MX_BEAN
          : null;

  private int fileIndex;

  @Before
  public void setUp() throws Exception {
    EnvironmentUtils.envSetUp();
  }

  @After
  public void tearDown() throws Exception {
    EnvironmentUtils.cleanEnv();
    EnvironmentUtils.cleanDir(TestConstant.OUTPUT_DATA_DIR);
  }

  @Test
  public void flushBenchmark() throws Exception {
    Assume.assumeTrue(
        String.format(
            Locale.ROOT,
            "Manual performance UT. Enable with -D%s=true; optionally tune -D%s, -D%s, -D%s and "
                + "-D%s.",
            ENABLED_PROPERTY,
            DEVICES_PROPERTY,
            MEASUREMENTS_PROPERTY,
            ROWS_PROPERTY,
            ROUNDS_PROPERTY),
        Boolean.getBoolean(ENABLED_PROPERTY));
    Assume.assumeTrue(
        "Thread allocation metrics are required.", enableAllocationMetrics());

    int devices = Integer.getInteger(DEVICES_PROPERTY, DEFAULT_DEVICES);
    int measurements = Integer.getInteger(MEASUREMENTS_PROPERTY, DEFAULT_MEASUREMENTS);
    int rows = Integer.getInteger(ROWS_PROPERTY, DEFAULT_ROWS);
    int rounds = Integer.getInteger(ROUNDS_PROPERTY, 5);
    if (measurements > 4) {
      measurements = 4;
    }

    long totalPoints = (long) devices * measurements * rows;
    for (int i = 0; i < WARMUP_ROUNDS; i++) {
      runOneFlush(devices, measurements, rows, false);
    }

    double[] throughputRounds = new double[rounds];
    double[] allocatedRounds = new double[rounds];
    long[] gcCountRounds = new long[rounds];
    long[] gcTimeRounds = new long[rounds];
    long[] fileSizeRounds = new long[rounds];
    for (int i = 0; i < rounds; i++) {
      FlushResult result = runOneFlush(devices, measurements, rows, true);
      throughputRounds[i] = result.nanos;
      allocatedRounds[i] = result.allocatedBytes;
      gcCountRounds[i] = result.gcCount;
      gcTimeRounds[i] = result.gcMillis;
      fileSizeRounds[i] = result.fileSize;
    }

    double medianNanos = median(throughputRounds);
    double medianAllocated = median(allocatedRounds);
    System.out.printf(
        Locale.ROOT,
        "Flush benchmark: devices=%d, measurements=%d, rows=%d, points=%d, rounds=%d%n"
            + "  flush time: %.1f ms (%.2f M points/s, %.1f MiB/s)%n"
            + "  allocated: %.1f MiB/flush (%.1f B/point)%n"
            + "  gc: %.1f collections, %.1f ms per flush%n"
            + "  tsfile: %.1f MiB%n",
        devices,
        measurements,
        rows,
        totalPoints,
        rounds,
        medianNanos / 1_000_000.0D,
        totalPoints / (medianNanos / 1_000_000_000.0D) / 1_000_000.0D,
        median(fileSizeRounds) / (medianNanos / 1_000_000_000.0D) / 1024.0D / 1024.0D,
        medianAllocated / 1024.0D / 1024.0D,
        medianAllocated / totalPoints,
        median(gcCountRounds),
        median(gcTimeRounds),
        median(fileSizeRounds) / 1024.0D / 1024.0D);
  }

  private FlushResult runOneFlush(int devices, int measurements, int rows, boolean measure)
      throws Exception {
    IMemTable memTable = buildMemTable(devices, measurements, rows);
    File file = new File(TestConstant.OUTPUT_DATA_DIR + "flush-benchmark-" + (fileIndex++) + ".tsfile");
    RestorableTsFileIOWriter writer = new RestorableTsFileIOWriter(file);

    long[] threadIds = THREAD_MX_BEAN.getAllThreadIds();
    long allocatedBefore = measure ? allocatedBytes(threadIds) : 0L;
    long[] gcBefore = measure ? gcStats() : new long[] {0L, 0L};
    long start = System.nanoTime();
    try {
      new MemTableFlushTask(memTable, writer, "root.sg", "0", true).syncFlushMemTable();
    } finally {
      writer.close();
    }
    long elapsed = System.nanoTime() - start;
    long allocatedAfter = measure ? allocatedBytes(threadIds) : 0L;
    long[] gcAfter = measure ? gcStats() : new long[] {0L, 0L};
    long fileSize = file.length();
    if (file.exists()) {
      // The next round writes a new file; keep the directory small.
      file.delete();
    }

    if (!measure) {
      return new FlushResult(elapsed, 0L, 0L, 0L, fileSize);
    }
    return new FlushResult(
        elapsed,
        allocatedAfter - allocatedBefore,
        gcAfter[0] - gcBefore[0],
        gcAfter[1] - gcBefore[1],
        fileSize);
  }

  private static IMemTable buildMemTable(int devices, int measurements, int rows)
      throws IllegalPathException, WriteProcessException {
    IMemTable memTable = new PrimitiveMemTable("root.sg", "0");
    TSDataType[] dataTypes = {
      TSDataType.INT64, TSDataType.DOUBLE, TSDataType.INT32, TSDataType.BOOLEAN
    };
    TSEncoding[] encodings = {
      TSEncoding.GORILLA, TSEncoding.GORILLA, TSEncoding.TS_2DIFF, TSEncoding.RLE
    };
    String[] measurementNames = new String[measurements];
    MeasurementSchema[] schemas = new MeasurementSchema[measurements];
    for (int m = 0; m < measurements; m++) {
      measurementNames[m] = "s" + m;
      schemas[m] = new MeasurementSchema(measurementNames[m], dataTypes[m], encodings[m]);
    }
    for (int d = 0; d < devices; d++) {
      long[] times = new long[rows];
      Object[] columns = new Object[measurements];
      BitMap[] bitMaps = new BitMap[measurements];
      for (int m = 0; m < measurements; m++) {
        bitMaps[m] = new BitMap(rows);
      }
      for (int r = 0; r < rows; r++) {
        times[r] = r;
        for (int m = 0; m < measurements; m++) {
          // Every column has null holes, but never all columns at the same row.
          if ((r + m + d) % 7 == 0) {
            bitMaps[m].mark(r);
          }
        }
      }
      for (int m = 0; m < measurements; m++) {
        // Pseudo random values keep the encoders and the compressor busy; linear ramps would
        // compress unrealistically well.
        long seed = 0x9E3779B97F4A7C15L * (d + 1) + m;
        switch (dataTypes[m]) {
          case INT64:
            long[] longs = new long[rows];
            for (int r = 0; r < rows; r++) {
              seed = seed * 6364136223846793005L + 1442695040888963407L;
              longs[r] = seed;
            }
            columns[m] = longs;
            break;
          case DOUBLE:
            double[] doubles = new double[rows];
            for (int r = 0; r < rows; r++) {
              seed = seed * 6364136223846793005L + 1442695040888963407L;
              doubles[r] = (seed >>> 11) * 0.125D;
            }
            columns[m] = doubles;
            break;
          case INT32:
            int[] ints = new int[rows];
            for (int r = 0; r < rows; r++) {
              seed = seed * 6364136223846793005L + 1442695040888963407L;
              ints[r] = (int) (seed >>> 40);
            }
            columns[m] = ints;
            break;
          default:
            boolean[] booleans = new boolean[rows];
            for (int r = 0; r < rows; r++) {
              seed = seed * 6364136223846793005L + 1442695040888963407L;
              booleans[r] = (seed & 1) == 0;
            }
            columns[m] = booleans;
            break;
        }
      }
      InsertTabletNode node =
          new InsertTabletNode(
              new PlanNodeId("flush-benchmark-" + d),
              new PartialPath("root.sg.d" + d),
              true,
              measurementNames,
              Arrays.copyOf(dataTypes, measurements),
              times,
              bitMaps,
              columns,
              rows);
      node.setMeasurementSchemas(schemas);
      memTable.insertTablet(node, 0, rows);
    }
    return memTable;
  }

  private static boolean enableAllocationMetrics() {
    if (ALLOCATION_MX_BEAN == null || !ALLOCATION_MX_BEAN.isThreadAllocatedMemorySupported()) {
      return false;
    }
    if (!ALLOCATION_MX_BEAN.isThreadAllocatedMemoryEnabled()) {
      try {
        ALLOCATION_MX_BEAN.setThreadAllocatedMemoryEnabled(true);
      } catch (UnsupportedOperationException | SecurityException e) {
        return false;
      }
    }
    return true;
  }

  private static long allocatedBytes(long[] threadIds) {
    long sum = 0L;
    long[] allocated = ALLOCATION_MX_BEAN.getThreadAllocatedBytes(threadIds);
    for (long value : allocated) {
      if (value > 0) {
        sum += value;
      }
    }
    return sum;
  }

  private static long[] gcStats() {
    long count = 0L;
    long millis = 0L;
    for (GarbageCollectorMXBean bean : ManagementFactory.getGarbageCollectorMXBeans()) {
      count += bean.getCollectionCount();
      millis += bean.getCollectionTime();
    }
    return new long[] {count, millis};
  }

  private static double median(double[] values) {
    double[] copy = values.clone();
    Arrays.sort(copy);
    int middle = copy.length / 2;
    return (copy.length & 1) == 1
        ? copy[middle]
        : (copy[middle - 1] + copy[middle]) / 2.0D;
  }

  private static double median(long[] values) {
    long[] copy = values.clone();
    Arrays.sort(copy);
    int middle = copy.length / 2;
    return (copy.length & 1) == 1
        ? copy[middle]
        : (copy[middle - 1] + copy[middle]) / 2.0D;
  }

  private static final class FlushResult {
    private final long nanos;
    private final long allocatedBytes;
    private final long gcCount;
    private final long gcMillis;
    private final long fileSize;

    private FlushResult(
        long nanos, long allocatedBytes, long gcCount, long gcMillis, long fileSize) {
      this.nanos = nanos;
      this.allocatedBytes = allocatedBytes;
      this.gcCount = gcCount;
      this.gcMillis = gcMillis;
      this.fileSize = fileSize;
    }
  }
}
