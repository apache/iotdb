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

import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.storageengine.dataregion.flush.ChunkWriterPool;
import org.apache.iotdb.db.storageengine.dataregion.flush.PooledChunkWriterTask;
import org.apache.iotdb.db.utils.ManualPerformanceTestUtils;
import org.apache.iotdb.db.utils.ManualPerformanceTestUtils.Measurement;
import org.apache.iotdb.db.utils.ManualPerformanceTestUtils.Summary;
import org.apache.iotdb.db.utils.datastructure.BatchEncodeInfo;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.PlainDeviceID;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.write.chunk.IChunkWriter;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * Manual benchmark of the aligned memtable encoding stage of a flush.
 *
 * <p>The measured operation is {@link AlignedWritableMemChunk#encode} with the default flush
 * configuration (no sorted-list spill), which is what the encoding worker runs before the IO worker
 * writes the chunks to the TsFile. It reports the CPU time and the allocated bytes per encode so
 * that allocation reductions are visible.
 *
 * <p>Enable with {@code -Diotdb.aligned.flush.encode.perf.enabled=true}. The row count, the text
 * column and the nullability pattern ({@code dense}, {@code holes}, {@code allnull}) can be tuned
 * with the other properties.
 */
public class AlignedFlushEncodePerformanceTest {

  private static final String ENABLED_PROPERTY = "iotdb.aligned.flush.encode.perf.enabled";
  private static final String ROUNDS_PROPERTY = "iotdb.aligned.flush.encode.perf.rounds";
  private static final String ROWS_PROPERTY = "iotdb.aligned.flush.encode.perf.rows";
  private static final String TEXT_PROPERTY = "iotdb.aligned.flush.encode.perf.text";
  private static final String MODES_PROPERTY = "iotdb.aligned.flush.encode.perf.modes";
  private static final String IO_PROPERTY = "iotdb.aligned.flush.encode.perf.io";
  private static final String CHUNK_POINTS_PROPERTY =
      "iotdb.aligned.flush.encode.perf.targetChunkPoints";

  private static final int DEFAULT_ROWS = 200_000;
  private static final int WARMUP_ROUNDS = 10;

  private static final Object IO_END = new Object();

  private static volatile long benchmarkBlackhole;

  @Test
  public void encodeBenchmark() {
    Assume.assumeTrue(
        String.format(
            Locale.ROOT,
            "Manual performance UT. Enable with -D%s=true; optionally tune -D%s, -D%s and -D%s.",
            ENABLED_PROPERTY,
            ROUNDS_PROPERTY,
            ROWS_PROPERTY,
            MODES_PROPERTY),
        Boolean.getBoolean(ENABLED_PROPERTY));
    Assume.assumeTrue(
        "Current-thread CPU time and allocation metrics are required.",
        ManualPerformanceTestUtils.enableThreadMetrics());

    int rounds = Integer.getInteger(ROUNDS_PROPERTY, 10);
    int rows = Integer.getInteger(ROWS_PROPERTY, DEFAULT_ROWS);
    boolean withText = Boolean.parseBoolean(System.getProperty(TEXT_PROPERTY, "true"));
    String modes = System.getProperty(MODES_PROPERTY, "dense");
    boolean writeChunks = Boolean.getBoolean(IO_PROPERTY);
    int targetChunkPoints = Integer.getInteger(CHUNK_POINTS_PROPERTY, -1);
    if (targetChunkPoints > 0) {
      IoTDBDescriptor.getInstance().getConfig().setTargetChunkPointNum(targetChunkPoints);
    }
    Assert.assertTrue(rounds > 0);
    Assert.assertTrue(rows > 0);

    for (String mode : modes.split(",")) {
      List<IMeasurementSchema> schemaList = createSchemaList(withText);
      AlignedWritableMemChunk chunk = createChunk(schemaList, rows, mode);
      chunk.sortTvListForFlush();
      printDeletedMapState(chunk, mode);

      for (int i = 0; i < WARMUP_ROUNDS; i++) {
        encodeOnce(chunk, writeChunks);
      }

      Measurement[] measurements = new Measurement[rounds];
      for (int i = 0; i < rounds; i++) {
        measurements[i] =
            ManualPerformanceTestUtils.measure(1, () -> encodeOnce(chunk, writeChunks));
      }
      printResult(
          ManualPerformanceTestUtils.summarize(measurements, 1),
          rows,
          schemaList.size(),
          withText,
          mode);
    }
    Assert.assertTrue(benchmarkBlackhole != Long.MIN_VALUE);
  }

  private static void encodeOnce(AlignedWritableMemChunk chunk, boolean writeChunks) {
    int maxPointsInPage = TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage();
    BatchEncodeInfo encodeInfo =
        new BatchEncodeInfo(
            0,
            0,
            0,
            maxPointsInPage,
            IoTDBDescriptor.getInstance().getConfig().getTargetChunkPointNum(),
            IoTDBDescriptor.getInstance().getConfig().getTargetChunkSize());
    // The real flush task allocates this buffer once per aligned chunk and reuses it for every
    // page; the benchmark does the same so that only flush-code allocations are counted.
    long[] times = new long[maxPointsInPage];
    BlockingQueue<Object> ioTaskQueue = new LinkedBlockingQueue<>();
    if (writeChunks) {
      encodeWithConcurrentIo(chunk, encodeInfo, times, ioTaskQueue);
    } else {
      chunk.encode(ioTaskQueue, encodeInfo, times, true);
      benchmarkBlackhole += ioTaskQueue.size();
      ioTaskQueue.clear();
    }
  }

  /**
   * Runs the IO sub task on its own thread while the current thread encodes, like the real flush
   * pipeline. The IO thread writing a chunk releases its page buffer, so a following chunk can take
   * that buffer from the pool.
   */
  private static void encodeWithConcurrentIo(
      AlignedWritableMemChunk chunk,
      BatchEncodeInfo encodeInfo,
      long[] times,
      BlockingQueue<Object> ioTaskQueue) {
    Path path = null;
    TsFileIOWriter writer = null;
    Thread consumer = null;
    try {
      path = Files.createTempFile("flush-encode-", ".tsfile");
      writer = new TsFileIOWriter(path.toFile());
      writer.startChunkGroup(new PlainDeviceID("root.sg.d1"));
      TsFileIOWriter finalWriter = writer;
      java.util.concurrent.atomic.AtomicReference<Throwable> failure =
          new java.util.concurrent.atomic.AtomicReference<>();
      consumer =
          new Thread(
              () -> {
                try {
                  while (true) {
                    Object task = ioTaskQueue.take();
                    if (task == IO_END) {
                      break;
                    }
                    if (task instanceof PooledChunkWriterTask) {
                      PooledChunkWriterTask pooledTask = (PooledChunkWriterTask) task;
                      pooledTask.getChunkWriter().writeToFileWriter(finalWriter);
                      pooledTask.getPool().release(pooledTask.getChunkWriter());
                    } else if (task instanceof IChunkWriter) {
                      ((IChunkWriter) task).writeToFileWriter(finalWriter);
                    }
                  }
                } catch (Throwable t) {
                  failure.set(t);
                }
              },
              "flush-encode-benchmark-io");
      consumer.start();
      ChunkWriterPool pool = new ChunkWriterPool(2, chunk::createIChunkWriter);
      chunk.encode(ioTaskQueue, encodeInfo, times, true, pool);
      benchmarkBlackhole += 1;
      ioTaskQueue.put(IO_END);
      consumer.join();
      if (failure.get() != null) {
        throw new IllegalStateException(failure.get());
      }
      writer.endChunkGroup();
      writer.endFile();
    } catch (IOException e) {
      throw new IllegalStateException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    } finally {
      if (writer != null) {
        try {
          writer.close();
        } catch (IOException ignored) {
          // Best effort close of the benchmark file.
        }
      }
      if (path != null) {
        try {
          Files.deleteIfExists(path);
        } catch (IOException ignored) {
          // Best effort cleanup of the benchmark file.
        }
      }
    }
  }

  private static List<IMeasurementSchema> createSchemaList(boolean withText) {
    List<IMeasurementSchema> schemaList = new ArrayList<>();
    schemaList.add(new MeasurementSchema("s_int32", TSDataType.INT32, TSEncoding.TS_2DIFF));
    schemaList.add(new MeasurementSchema("s_int64", TSDataType.INT64, TSEncoding.TS_2DIFF));
    schemaList.add(new MeasurementSchema("s_float", TSDataType.FLOAT, TSEncoding.GORILLA));
    schemaList.add(new MeasurementSchema("s_double", TSDataType.DOUBLE, TSEncoding.GORILLA));
    schemaList.add(new MeasurementSchema("s_boolean", TSDataType.BOOLEAN, TSEncoding.RLE));
    if (withText) {
      schemaList.add(new MeasurementSchema("s_text", TSDataType.TEXT, TSEncoding.DICTIONARY));
    }
    return schemaList;
  }

  private static AlignedWritableMemChunk createChunk(
      List<IMeasurementSchema> schemaList, int rows, String mode) {
    AlignedWritableMemChunk chunk = new AlignedWritableMemChunk(schemaList, null);
    long[] times = new long[rows];
    int columnCount = schemaList.size();
    int[] intValues = new int[rows];
    long[] longValues = new long[rows];
    float[] floatValues = new float[rows];
    double[] doubleValues = new double[rows];
    boolean[] booleanValues = new boolean[rows];
    Binary[] textValues = columnCount > 5 ? new Binary[rows] : null;
    BitMap[] bitMaps = "dense".equals(mode) ? null : new BitMap[columnCount];
    if (bitMaps != null) {
      for (int column = 0; column < columnCount; column++) {
        bitMaps[column] = new BitMap(rows);
      }
    }
    Binary emptyText = new Binary("", TSFileConfig.STRING_CHARSET);
    long seed = 0x5DEECE66DL;
    for (int i = 0; i < rows; i++) {
      seed = seed * 6364136223846793005L + 1442695040888963407L;
      times[i] = i;
      intValues[i] = (int) (seed >>> 40);
      longValues[i] = seed;
      floatValues[i] = (float) (seed >>> 32) * 0.5F;
      doubleValues[i] = (seed >>> 20) * 0.125D;
      booleanValues[i] = (i & 1) == 0;
      if (textValues != null) {
        textValues[i] = new Binary("value-" + (i & 511), TSFileConfig.STRING_CHARSET);
      }
      if (bitMaps != null) {
        markNulls(bitMaps, i, columnCount, mode);
        for (int column = 0; column < columnCount; column++) {
          if (!bitMaps[column].isMarked(i)) {
            continue;
          }
          switch (column) {
            case 0:
              intValues[i] = 0;
              break;
            case 1:
              longValues[i] = 0L;
              break;
            case 2:
              floatValues[i] = 0F;
              break;
            case 3:
              doubleValues[i] = 0D;
              break;
            case 4:
              booleanValues[i] = false;
              break;
            default:
              textValues[i] = emptyText;
              break;
          }
        }
      }
    }
    Object[] values = new Object[columnCount];
    values[0] = intValues;
    values[1] = longValues;
    values[2] = floatValues;
    values[3] = doubleValues;
    values[4] = booleanValues;
    if (textValues != null) {
      values[5] = textValues;
    }
    chunk.writeAlignedTablet(times, values, bitMaps, schemaList, 0, rows, null);
    return chunk;
  }

  private static void markNulls(BitMap[] bitMaps, int row, int columnCount, String mode) {
    if ("holes".equals(mode)) {
      // Every column has null holes, but each row keeps exactly one non-null value, so no row is
      // entirely null.
      int nonNullColumn = row % columnCount;
      for (int column = 0; column < columnCount; column++) {
        if (column != nonNullColumn) {
          bitMaps[column].mark(row);
        }
      }
    } else if ("allnull".equals(mode)) {
      // Dense rows with a periodic entirely-null row.
      if (row % 1000 == 0) {
        for (int column = 0; column < columnCount; column++) {
          bitMaps[column].mark(row);
        }
      }
    } else {
      throw new IllegalArgumentException("Unknown mode: " + mode);
    }
  }

  private static void printDeletedMapState(AlignedWritableMemChunk chunk, String mode) {
    BitMap allValueColDeletedMap = chunk.getWorkingTVList().getAllValueColDeletedMap();
    System.out.printf(
        Locale.ROOT,
        "  mode=%s allValueColDeletedMap: null=%s allUnmarked=%s allMarked=%s%n",
        mode,
        allValueColDeletedMap == null,
        allValueColDeletedMap == null || allValueColDeletedMap.isAllUnmarked(),
        allValueColDeletedMap != null && allValueColDeletedMap.isAllMarked());
  }

  private static void printResult(
      Summary summary, int rows, int columnCount, boolean withText, String mode) {
    System.out.printf(
        Locale.ROOT,
        "Aligned flush encode benchmark: mode=%s, rows=%d, columns=%d, text=%s, "
            + "io=%s, cpu=%.0f us/encode, allocated=%.1f KiB/encode, peakHeapDelta=%.1f MiB%n",
        mode,
        rows,
        columnCount,
        withText,
        Boolean.getBoolean(IO_PROPERTY),
        summary.getCpuNanosPerOperation() / 1000.0D,
        summary.getAllocatedBytesPerOperation() / 1024.0D,
        summary.getPeakHeapDeltaBytes() / 1024.0D / 1024.0D);
  }
}
