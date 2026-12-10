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

package org.apache.iotdb.db.pipe.metric.overview;

import org.apache.iotdb.commons.pipe.datastructure.pattern.TablePattern;
import org.apache.iotdb.commons.service.metric.enums.Metric;
import org.apache.iotdb.commons.service.metric.enums.Tag;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.table.TsFileInsertionEventTableParser;
import org.apache.iotdb.db.pipe.source.dataregion.IoTDBDataRegionSource;
import org.apache.iotdb.metrics.AbstractMetricService;
import org.apache.iotdb.metrics.type.Counter;
import org.apache.iotdb.metrics.type.Gauge;
import org.apache.iotdb.metrics.type.Rate;
import org.apache.iotdb.metrics.type.Timer;
import org.apache.iotdb.metrics.utils.MetricLevel;
import org.apache.iotdb.metrics.utils.MetricType;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;

import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class PipeTsFileToTabletsMetricsTest {

  /**
   * Every metric that a pipe creates has to be removed when the pipe is deregistered, so a metric
   * that is added here without a matching removal fails the test below.
   */
  private static final Object[][] PIPE_METRICS = {
    {MetricType.TIMER, Metric.PIPE_TSFILE_TO_TABLETS_TIME},
    {MetricType.RATE, Metric.PIPE_TSFILE_TO_TABLETS_RATE},
    {MetricType.COUNTER, Metric.PIPE_TSFILE_TO_TABLETS_COUNT},
    {MetricType.COUNTER, Metric.PIPE_TSFILE_TO_TABLETS_TOTAL_MEMORY},
    {MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_FILE_COUNT},
    {MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_BYTES},
    {MetricType.RATE, Metric.PIPE_TSFILE_PARSE_BYTES_RATE},
    {MetricType.COUNTER, Metric.PIPE_TSFILE_TO_TABLETS_ROW_COUNT},
    {MetricType.RATE, Metric.PIPE_TSFILE_TO_TABLETS_ROW_RATE},
    {MetricType.RATE, Metric.PIPE_TSFILE_TO_TABLETS_TABLET_RATE},
    {MetricType.TIMER, Metric.PIPE_TSFILE_TO_TABLETS_TABLET_TIME},
    {MetricType.COUNTER, Metric.PIPE_TSFILE_TO_TABLETS_EMPTY_COUNT},
    {MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_EXCEPTION_COUNT},
    {MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_FAILED_BYTES},
    {MetricType.TIMER, Metric.PIPE_TSFILE_PARSE_FAILED_TIME},
    {MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_FAILED_THROUGHPUT},
    {MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_PEAK_CHUNK_MEMORY},
    {MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_PEAK_PAGE_MEMORY},
    {MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_PEAK_TABLET_MEMORY},
    {MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_PREALLOCATED_MEMORY},
    {MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_SUBSET_COUNT},
    {MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_COLUMNS},
    {MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_CHUNK_MEMORY},
    {MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_PAGE_MEMORY},
    {MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_TABLETS},
    {MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_PAGE_COUNT},
    {MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_CHUNK_COUNT},
  };

  private static final Object[][] PIPE_METRICS_TYPED = {
    {MetricType.TIMER, Metric.PIPE_TSFILE_TO_TABLETS_TIME},
    {MetricType.RATE, Metric.PIPE_TSFILE_TO_TABLETS_RATE},
    {MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_FILE_COUNT},
    {MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_BYTES},
    {MetricType.RATE, Metric.PIPE_TSFILE_PARSE_BYTES_RATE},
    {MetricType.RATE, Metric.PIPE_TSFILE_TO_TABLETS_ROW_RATE},
  };

  /**
   * The throughput of a parse is the rate of the bytes of the TsFile, of the rows of the tablets
   * and of the tablets themselves, and the cost of one tablet is the timer of the tablets, so that
   * a slow disk and a slow decode can be told apart from the outside.
   */
  /**
   * The metric service is bound when the node starts, but a pipe may be registered before that (the
   * registration of a metric set is not part of the pipe lifecycle) and dropped after the service
   * is gone: dropping such a pipe must clear the registration and must not touch the absent
   * service.
   */
  @Test
  public void testDeregisterWithoutABoundMetricService() throws Exception {
    final PipeTsFileToTabletsMetrics metrics = PipeTsFileToTabletsMetrics.getInstance();
    final Field serviceField = PipeTsFileToTabletsMetrics.class.getDeclaredField("metricService");
    serviceField.setAccessible(true);
    final Field pipeField = PipeTsFileToTabletsMetrics.class.getDeclaredField("pipe");
    pipeField.setAccessible(true);
    @SuppressWarnings("unchecked")
    final Set<String> registered = (Set<String>) pipeField.get(metrics);

    final Object boundService = serviceField.get(metrics);
    final IoTDBDataRegionSource source = Mockito.mock(IoTDBDataRegionSource.class);
    Mockito.when(source.getPipeName()).thenReturn("unbound_pipe");
    Mockito.when(source.getCreationTime()).thenReturn(7L);
    final String pipeID = "unbound_pipe_7";
    try {
      // Without a bound service the registration keeps the pipe and creates no metric
      serviceField.set(metrics, null);
      metrics.register(source);
      assertTrue(registered.contains(pipeID));

      // The drop neither throws nor leaves the registration behind
      metrics.deregister(pipeID);
      assertFalse(registered.contains(pipeID));

      // A drop of a pipe that is already dropped is a no-op
      metrics.deregister(pipeID);
      assertFalse(registered.contains(pipeID));
    } finally {
      registered.remove(pipeID);
      serviceField.set(metrics, boundService);
    }
  }

  @Test
  public void testParseThroughputAndTabletCostAreRecordedPerPipe() throws Exception {
    final String pipeName = "test_pipe_" + System.nanoTime();
    final long creationTime = 1L;
    final String taskId = pipeName + "_" + creationTime;
    boolean deregistered = false;

    // The metric service is a singleton shared with the other tests, so a pipe that another test
    // registered is bound here as well: every metric that is not stubbed still returns a mock
    final AbstractMetricService metricService =
        Mockito.mock(AbstractMetricService.class, Mockito.RETURNS_MOCKS);
    final IoTDBDataRegionSource source = Mockito.mock(IoTDBDataRegionSource.class);
    final Counter fileCount = Mockito.mock(Counter.class);
    final Counter bytesCounter = Mockito.mock(Counter.class);
    final Rate bytesRate = Mockito.mock(Rate.class);
    final Counter tabletCount = Mockito.mock(Counter.class);
    final Counter tabletMemory = Mockito.mock(Counter.class);
    final Counter rowCount = Mockito.mock(Counter.class);
    final Rate rowRate = Mockito.mock(Rate.class);
    final Rate tabletRate = Mockito.mock(Rate.class);
    final Timer tabletTime = Mockito.mock(Timer.class);
    final Timer fileTime = Mockito.mock(Timer.class);
    final Rate fileRate = Mockito.mock(Rate.class);
    final Counter emptyTabletCount = Mockito.mock(Counter.class);
    final Counter exceptionCount = Mockito.mock(Counter.class);
    final Counter exceptionTypeCount = Mockito.mock(Counter.class);
    final Counter failedBytes = Mockito.mock(Counter.class);
    final Timer failedTime = Mockito.mock(Timer.class);
    final Gauge failedThroughput = Mockito.mock(Gauge.class);
    final Gauge peakChunkMemory = Mockito.mock(Gauge.class);
    final Gauge peakPageMemory = Mockito.mock(Gauge.class);
    final Gauge peakTabletMemory = Mockito.mock(Gauge.class);
    final Gauge preallocatedMemory = Mockito.mock(Gauge.class);
    final Counter subsetCount = Mockito.mock(Counter.class);
    final Gauge maxSubsetColumns = Mockito.mock(Gauge.class);
    final Gauge maxSubsetChunkMemory = Mockito.mock(Gauge.class);
    final Gauge maxSubsetPageMemory = Mockito.mock(Gauge.class);
    final Gauge maxSubsetTablets = Mockito.mock(Gauge.class);
    final Counter pageCount = Mockito.mock(Counter.class);
    final Counter chunkCount = Mockito.mock(Counter.class);

    when(source.getPipeName()).thenReturn(pipeName);
    when(source.getCreationTime()).thenReturn(creationTime);

    mockMetric(
        metricService, Metric.PIPE_TSFILE_PARSE_FILE_COUNT, MetricType.COUNTER, taskId, fileCount);
    mockMetric(
        metricService, Metric.PIPE_TSFILE_PARSE_BYTES, MetricType.COUNTER, taskId, bytesCounter);
    mockMetric(
        metricService, Metric.PIPE_TSFILE_PARSE_BYTES_RATE, MetricType.RATE, taskId, bytesRate);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_TO_TABLETS_COUNT,
        MetricType.COUNTER,
        taskId,
        tabletCount);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_TO_TABLETS_TOTAL_MEMORY,
        MetricType.COUNTER,
        taskId,
        tabletMemory);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_TO_TABLETS_ROW_COUNT,
        MetricType.COUNTER,
        taskId,
        rowCount);
    mockMetric(
        metricService, Metric.PIPE_TSFILE_TO_TABLETS_ROW_RATE, MetricType.RATE, taskId, rowRate);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_TO_TABLETS_TABLET_RATE,
        MetricType.RATE,
        taskId,
        tabletRate);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_TO_TABLETS_TABLET_TIME,
        MetricType.TIMER,
        taskId,
        tabletTime);
    mockMetric(
        metricService, Metric.PIPE_TSFILE_TO_TABLETS_TIME, MetricType.TIMER, taskId, fileTime);
    mockMetric(
        metricService, Metric.PIPE_TSFILE_TO_TABLETS_RATE, MetricType.RATE, taskId, fileRate);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_TO_TABLETS_EMPTY_COUNT,
        MetricType.COUNTER,
        taskId,
        emptyTabletCount);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_PARSE_EXCEPTION_COUNT,
        MetricType.COUNTER,
        taskId,
        exceptionCount);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_PARSE_FAILED_BYTES,
        MetricType.COUNTER,
        taskId,
        failedBytes);
    mockMetric(
        metricService, Metric.PIPE_TSFILE_PARSE_FAILED_TIME, MetricType.TIMER, taskId, failedTime);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_PARSE_FAILED_THROUGHPUT,
        MetricType.GAUGE,
        taskId,
        failedThroughput);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_PARSE_PEAK_CHUNK_MEMORY,
        MetricType.GAUGE,
        taskId,
        peakChunkMemory);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_PARSE_PEAK_PAGE_MEMORY,
        MetricType.GAUGE,
        taskId,
        peakPageMemory);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_PARSE_PEAK_TABLET_MEMORY,
        MetricType.GAUGE,
        taskId,
        peakTabletMemory);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_PARSE_PREALLOCATED_MEMORY,
        MetricType.GAUGE,
        taskId,
        preallocatedMemory);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_PARSE_SUBSET_COUNT,
        MetricType.COUNTER,
        taskId,
        subsetCount);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_COLUMNS,
        MetricType.GAUGE,
        taskId,
        maxSubsetColumns);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_CHUNK_MEMORY,
        MetricType.GAUGE,
        taskId,
        maxSubsetChunkMemory);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_PAGE_MEMORY,
        MetricType.GAUGE,
        taskId,
        maxSubsetPageMemory);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_TABLETS,
        MetricType.GAUGE,
        taskId,
        maxSubsetTablets);
    mockMetric(
        metricService, Metric.PIPE_TSFILE_PARSE_PAGE_COUNT, MetricType.COUNTER, taskId, pageCount);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_PARSE_CHUNK_COUNT,
        MetricType.COUNTER,
        taskId,
        chunkCount);
    when(metricService.getOrCreateCounter(
            eq(Metric.PIPE_TSFILE_PARSE_EXCEPTION_TYPE_COUNT.toString()),
            eq(MetricLevel.IMPORTANT),
            eq(Tag.NAME.toString()),
            eq(taskId),
            eq(Tag.TYPE.toString()),
            eq("IOException")))
        .thenReturn(exceptionTypeCount);

    final PipeTsFileToTabletsMetrics metrics = PipeTsFileToTabletsMetrics.getInstance();
    final Field metricServiceField =
        PipeTsFileToTabletsMetrics.class.getDeclaredField("metricService");
    metricServiceField.setAccessible(true);
    clearRegistrations(metrics);
    metricServiceField.set(metrics, null);

    try {
      metrics.register(source);
      metrics.bindTo(metricService);

      for (final String parserType : new String[] {"table", "scan", "query"}) {
        verify(metricService)
            .getOrCreateTimer(
                Metric.PIPE_TSFILE_TO_TABLETS_TIME.toString(),
                MetricLevel.IMPORTANT,
                Tag.NAME.toString(),
                taskId,
                Tag.TYPE.toString(),
                parserType);
        verify(metricService)
            .getOrCreateCounter(
                Metric.PIPE_TSFILE_PARSE_BYTES.toString(),
                MetricLevel.IMPORTANT,
                Tag.NAME.toString(),
                taskId,
                Tag.TYPE.toString(),
                parserType);
        verify(metricService)
            .getOrCreateRate(
                Metric.PIPE_TSFILE_PARSE_BYTES_RATE.toString(),
                MetricLevel.IMPORTANT,
                Tag.NAME.toString(),
                taskId,
                Tag.TYPE.toString(),
                parserType);
      }

      metrics.recordTsFileParseBytes(taskId, 1_000_000L);
      verify(bytesCounter).inc(1_000_000L);
      verify(bytesRate).mark(1_000_000L);

      metrics.recordTabletGenerated(taskId, 2_048L, 128, 4_000L);
      verify(tabletCount).inc();
      verify(tabletMemory).inc(2_048L);
      verify(rowCount).inc(128L);
      verify(rowRate).mark(128L);
      verify(tabletRate).mark();
      verify(tabletTime).updateNanos(4_000L);

      // A tablet whose cost the caller does not measure still counts as a tablet and its rows still
      // count as rows, but it must not turn the average cost of a tablet into a wrong number
      metrics.recordTabletGenerated(taskId, 1_024L, 64, -1);
      verify(tabletTime, times(1)).updateNanos(4_000L);
      verify(rowCount).inc(64L);

      // A tablet that the parser dropped because it carries no insertable row is counted apart, so
      // that the wasted work of a parse is visible
      metrics.recordEmptyTablet(taskId);
      verify(emptyTabletCount).inc();

      metrics.recordTsFileToTabletTime(taskId, 500_000_000L);
      verify(fileTime).updateNanos(500_000_000L);
      verify(fileCount).inc();

      metrics.recordParseException(taskId, "IOException");
      verify(exceptionCount).inc();
      verify(exceptionTypeCount).inc();

      metrics.recordParseFailure(taskId, 1_000L, 1_000_000L);
      verify(failedBytes).inc(1_000L);
      verify(failedTime).updateNanos(1_000_000L);
      verify(failedThroughput).set(1_000_000L);

      metrics.recordParseMemory(taskId, 100L, 200L, 300L, 400L);
      verify(peakChunkMemory).set(100L);
      verify(peakPageMemory).set(200L);
      verify(peakTabletMemory).set(300L);
      verify(preallocatedMemory).set(400L);

      metrics.recordParseStructure(taskId, 10L, 20L, 3L, 7, 800L, 900L, 4);
      verify(chunkCount).inc(10L);
      verify(pageCount).inc(20L);
      verify(subsetCount).inc(3L);
      verify(maxSubsetColumns).set(7);
      verify(maxSubsetChunkMemory).set(800L);
      verify(maxSubsetPageMemory).set(900L);
      verify(maxSubsetTablets).set(4);

      metrics.deregister(taskId);
      deregistered = true;
      verifyAllMetricsRemoved(metricService, taskId);
      verify(metricService)
          .remove(
              MetricType.COUNTER,
              Metric.PIPE_TSFILE_PARSE_EXCEPTION_TYPE_COUNT.toString(),
              Tag.NAME.toString(),
              taskId,
              Tag.TYPE.toString(),
              "IOException");
    } finally {
      if (!deregistered) {
        metrics.deregister(taskId);
      }
      clearRegistrations(metrics);
      metricServiceField.set(metrics, null);
    }
  }

  /**
   * The parse of one TsFile, driven through the parser itself, must leave the bytes of the file,
   * the rows of the tablets and the cost of one tablet in the metrics of its pipe, so that the
   * outside can tell how fast a pipe turns TsFiles into tablets.
   */
  @Test
  public void testParseOfATsFileIsRecordedForItsPipe() throws Exception {
    final String pipeName = "parse_pipe_" + System.nanoTime();
    final long creationTime = 2L;
    final String taskId = pipeName + "_" + creationTime;
    boolean deregistered = false;

    // The metric service is a singleton shared with the other tests, so a pipe that another test
    // registered is bound here as well: every metric that is not stubbed still returns a mock
    final AbstractMetricService metricService =
        Mockito.mock(AbstractMetricService.class, Mockito.RETURNS_MOCKS);
    final IoTDBDataRegionSource source = Mockito.mock(IoTDBDataRegionSource.class);
    final Counter bytesCounter = Mockito.mock(Counter.class);
    final Counter rowCount = Mockito.mock(Counter.class);
    final Rate rowRate = Mockito.mock(Rate.class);
    final Rate tabletRate = Mockito.mock(Rate.class);
    final Timer tabletTime = Mockito.mock(Timer.class);
    final Counter tabletCount = Mockito.mock(Counter.class);
    final Counter fileCount = Mockito.mock(Counter.class);
    final Timer fileTime = Mockito.mock(Timer.class);

    when(source.getPipeName()).thenReturn(pipeName);
    when(source.getCreationTime()).thenReturn(creationTime);
    mockMetric(
        metricService, Metric.PIPE_TSFILE_PARSE_FILE_COUNT, MetricType.COUNTER, taskId, fileCount);
    mockMetric(
        metricService, Metric.PIPE_TSFILE_PARSE_BYTES, MetricType.COUNTER, taskId, bytesCounter);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_TO_TABLETS_COUNT,
        MetricType.COUNTER,
        taskId,
        tabletCount);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_TO_TABLETS_ROW_COUNT,
        MetricType.COUNTER,
        taskId,
        rowCount);
    mockMetric(
        metricService, Metric.PIPE_TSFILE_TO_TABLETS_ROW_RATE, MetricType.RATE, taskId, rowRate);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_TO_TABLETS_TABLET_RATE,
        MetricType.RATE,
        taskId,
        tabletRate);
    mockMetric(
        metricService,
        Metric.PIPE_TSFILE_TO_TABLETS_TABLET_TIME,
        MetricType.TIMER,
        taskId,
        tabletTime);
    mockMetric(
        metricService, Metric.PIPE_TSFILE_TO_TABLETS_TIME, MetricType.TIMER, taskId, fileTime);

    final File tsFile =
        new File(Files.createTempDirectory("pipe-parser-metrics").toFile(), "metrics.tsfile");
    writeTableModelTsFile(tsFile);

    final PipeTsFileToTabletsMetrics metrics = PipeTsFileToTabletsMetrics.getInstance();
    final Field metricServiceField =
        PipeTsFileToTabletsMetrics.class.getDeclaredField("metricService");
    metricServiceField.setAccessible(true);
    clearRegistrations(metrics);
    metricServiceField.set(metrics, null);

    try {
      metrics.register(source);
      metrics.bindTo(metricService);

      long rows = 0;
      try (final TsFileInsertionEventTableParser parser =
          new TsFileInsertionEventTableParser(
              pipeName,
              creationTime,
              tsFile,
              new TablePattern(true, null, null),
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              null,
              null,
              null,
              false)) {
        final Iterator<TabletInsertionEvent> iterator = parser.toTabletInsertionEvents().iterator();
        while (iterator.hasNext()) {
          rows += ((PipeRawTabletInsertionEvent) iterator.next()).convertToTablet().getRowSize();
        }
      }

      assertTrue(rows > 0);
      verify(bytesCounter).inc(anyLong());
      verify(fileCount).inc();
      verify(fileTime).updateNanos(anyLong());
      verify(rowCount).inc(rows);
      verify(rowRate).mark(rows);
      verify(tabletRate, atLeastOnce()).mark();
      verify(tabletTime, atLeastOnce()).updateNanos(anyLong());

      metrics.deregister(taskId);
      deregistered = true;
    } finally {
      if (!deregistered) {
        metrics.deregister(taskId);
      }
      clearRegistrations(metrics);
      metricServiceField.set(metrics, null);
      Files.deleteIfExists(tsFile.toPath());
    }
  }

  private static void writeTableModelTsFile(final File file) throws Exception {
    final List<IMeasurementSchema> schemas =
        Arrays.asList(
            new MeasurementSchema("tag0", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4),
            new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTableSchema(
          new TableSchema(
              "metrics_table", schemas, Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD)));
      final Tablet tablet =
          new Tablet(
              "metrics_table",
              Arrays.asList("tag0", "s0"),
              Arrays.asList(TSDataType.STRING, TSDataType.INT64),
              Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD),
              64);
      for (int row = 0; row < 64; ++row) {
        tablet.addTimestamp(row, row);
        tablet.addValue(row, 0, "d0");
        tablet.addValue(row, 1, (long) row);
      }
      writer.writeTable(tablet);
    }
  }

  private static void verifyAllMetricsRemoved(
      final AbstractMetricService metricService, final String taskId) {
    for (final Object[] metric : PIPE_METRICS) {
      verify(metricService)
          .remove(
              (MetricType) metric[0], ((Metric) metric[1]).toString(), Tag.NAME.toString(), taskId);
    }
    for (final String parserType : new String[] {"table", "scan", "query"}) {
      for (final Object[] metric : PIPE_METRICS_TYPED) {
        verify(metricService)
            .remove(
                (MetricType) metric[0],
                ((Metric) metric[1]).toString(),
                Tag.NAME.toString(),
                taskId,
                Tag.TYPE.toString(),
                parserType);
      }
    }
  }

  @SuppressWarnings("unchecked")
  private static void mockMetric(
      final AbstractMetricService metricService,
      final Metric metric,
      final MetricType type,
      final String taskId,
      final Object value) {
    switch (type) {
      case COUNTER:
        when(metricService.getOrCreateCounter(
                eq(metric.toString()),
                eq(MetricLevel.IMPORTANT),
                eq(Tag.NAME.toString()),
                eq(taskId)))
            .thenReturn((Counter) value);
        break;
      case RATE:
        when(metricService.getOrCreateRate(
                eq(metric.toString()),
                eq(MetricLevel.IMPORTANT),
                eq(Tag.NAME.toString()),
                eq(taskId)))
            .thenReturn((Rate) value);
        break;
      case TIMER:
        when(metricService.getOrCreateTimer(
                eq(metric.toString()),
                eq(MetricLevel.IMPORTANT),
                eq(Tag.NAME.toString()),
                eq(taskId)))
            .thenReturn((Timer) value);
        break;
      case GAUGE:
        when(metricService.getOrCreateGauge(
                eq(metric.toString()),
                eq(MetricLevel.IMPORTANT),
                eq(Tag.NAME.toString()),
                eq(taskId)))
            .thenReturn((Gauge) value);
        break;
      default:
        throw new IllegalArgumentException(metric.toString());
    }
  }

  @SuppressWarnings("unchecked")
  private static void clearRegistrations(final PipeTsFileToTabletsMetrics metrics)
      throws Exception {
    for (final String fieldName :
        new String[] {
          "pipe",
          "pipeTimerMap",
          "pipeRateMap",
          "pipeTabletCountMap",
          "pipeTabletMemoryMap",
          "pipeParseFileCountMap",
          "pipeParseBytesMap",
          "pipeParseBytesRateMap",
          "pipeTabletRowCountMap",
          "pipeTabletRowRateMap",
          "pipeTabletRateMap",
          "pipeTabletTimeMap",
          "pipeEmptyTabletCountMap",
          "pipeParseExceptionCountMap",
          "pipeParseExceptionTypeCountMap",
          "pipeParseExceptionTypes",
          "pipeParseFailedBytesMap",
          "pipeParseFailedTimeMap",
          "pipeParseFailedThroughputMap",
          "pipeParsePeakChunkMemoryMap",
          "pipeParsePeakPageMemoryMap",
          "pipeParsePeakTabletMemoryMap",
          "pipeParsePreallocatedMemoryMap",
          "pipeParseSubsetCountMap",
          "pipeParseMaxSubsetColumnsMap",
          "pipeParseMaxSubsetChunkMemoryMap",
          "pipeParseMaxSubsetPageMemoryMap",
          "pipeParseMaxSubsetTabletsMap",
          "pipeParsePageCountMap",
          "pipeParseChunkCountMap"
        }) {
      final Field field = PipeTsFileToTabletsMetrics.class.getDeclaredField(fieldName);
      field.setAccessible(true);
      final Object value = field.get(metrics);
      if (value instanceof Map) {
        ((Map<Object, Object>) value).clear();
      } else if (value instanceof Collection) {
        ((Collection<Object>) value).clear();
      }
    }
  }
}
