/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.pipe.metric.overview;

import org.apache.iotdb.commons.service.metric.enums.Metric;
import org.apache.iotdb.commons.service.metric.enums.Tag;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileParserType;
import org.apache.iotdb.db.pipe.source.dataregion.IoTDBDataRegionSource;
import org.apache.iotdb.metrics.AbstractMetricService;
import org.apache.iotdb.metrics.metricsets.IMetricSet;
import org.apache.iotdb.metrics.type.Counter;
import org.apache.iotdb.metrics.type.Gauge;
import org.apache.iotdb.metrics.type.Rate;
import org.apache.iotdb.metrics.type.Timer;
import org.apache.iotdb.metrics.utils.MetricLevel;
import org.apache.iotdb.metrics.utils.MetricType;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicLong;

public class PipeTsFileToTabletsMetrics implements IMetricSet {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeTsFileToTabletsMetrics.class);

  @SuppressWarnings("java:S3077")
  private volatile AbstractMetricService metricService;

  private final Set<String> pipe = new ConcurrentSkipListSet<>();
  private final ConcurrentHashMap<String, PipeMetricGroup> groups = new ConcurrentHashMap<>();

  @Override
  public synchronized void bindTo(final AbstractMetricService metricService) {
    this.metricService = metricService;
    ImmutableSet.copyOf(pipe).forEach(this::createMetrics);
  }

  private void createMetrics(final String pipeID) {
    groups.computeIfAbsent(pipeID, id -> new PipeMetricGroup(metricService, id));
  }

  @Override
  public synchronized void unbindFrom(final AbstractMetricService metricService) {
    // Keep registrations across service restarts, but never reuse detached metric handles.
    try {
      ImmutableSet.copyOf(pipe).forEach(this::removeMetrics);
    } finally {
      groups.clear();
      this.metricService = null;
    }
  }

  private void removeMetrics(final String pipeID) {
    final PipeMetricGroup group = groups.remove(pipeID);
    if (group != null) {
      group.remove(metricService, pipeID);
    }
  }

  public synchronized void register(final IoTDBDataRegionSource extractor) {
    final String pipeID = extractor.getPipeName() + "_" + extractor.getCreationTime();
    pipe.add(pipeID);
    if (metricService != null) {
      createMetrics(pipeID);
    }
  }

  public synchronized void deregister(final String pipeID) {
    if (!pipe.remove(pipeID)) {
      LOGGER.info(DataNodePipeMessages.SKIP_DEREGISTER_PIPE_TSFILE_TO_TABLETS, pipeID);
      return;
    }
    removeMetrics(pipeID);
  }

  private static final class TypedMetrics {
    private final Timer timer;
    private final Rate rate;
    private final Counter parseFileCount;
    private final Counter parseBytes;
    private final Rate parseBytesRate;
    private final Rate tabletRowRate;

    private TypedMetrics(final AbstractMetricService service, final String... tags) {
      timer =
          service.getOrCreateTimer(
              Metric.PIPE_TSFILE_TO_TABLETS_TIME.toString(), MetricLevel.IMPORTANT, tags);
      rate =
          service.getOrCreateRate(
              Metric.PIPE_TSFILE_TO_TABLETS_RATE.toString(), MetricLevel.IMPORTANT, tags);
      parseFileCount =
          service.getOrCreateCounter(
              Metric.PIPE_TSFILE_PARSE_FILE_COUNT.toString(), MetricLevel.IMPORTANT, tags);
      parseBytes =
          service.getOrCreateCounter(
              Metric.PIPE_TSFILE_PARSE_BYTES.toString(), MetricLevel.IMPORTANT, tags);
      parseBytesRate =
          service.getOrCreateRate(
              Metric.PIPE_TSFILE_PARSE_BYTES_RATE.toString(), MetricLevel.IMPORTANT, tags);
      tabletRowRate =
          service.getOrCreateRate(
              Metric.PIPE_TSFILE_TO_TABLETS_ROW_RATE.toString(), MetricLevel.IMPORTANT, tags);
    }

    private static void remove(final AbstractMetricService service, final String... tags) {
      service.remove(MetricType.TIMER, Metric.PIPE_TSFILE_TO_TABLETS_TIME.toString(), tags);
      service.remove(MetricType.RATE, Metric.PIPE_TSFILE_TO_TABLETS_RATE.toString(), tags);
      service.remove(MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_FILE_COUNT.toString(), tags);
      service.remove(MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_BYTES.toString(), tags);
      service.remove(MetricType.RATE, Metric.PIPE_TSFILE_PARSE_BYTES_RATE.toString(), tags);
      service.remove(MetricType.RATE, Metric.PIPE_TSFILE_TO_TABLETS_ROW_RATE.toString(), tags);
    }
  }

  private static final class PipeMetricGroup {
    private final TypedMetrics totals;
    private final Map<String, TypedMetrics> byParser = new HashMap<>();
    // Only accessed under the outer lifecycle lock, including lazy creation.
    private final Map<String, Counter> exceptions = new HashMap<>();
    private final AtomicLong peakChunkHighWater = new AtomicLong();
    private final AtomicLong peakPageHighWater = new AtomicLong();
    private final AtomicLong peakTabletHighWater = new AtomicLong();
    private final Counter tabletCount;
    private final Counter tabletMemory;
    private final Counter tabletOutputMemory;
    private final Counter tabletRowCount;
    private final Rate tabletRate;
    private final Timer tabletTime;
    private final Counter emptyTabletCount;
    private final Counter parseExceptionCount;
    private final Counter parseFailedBytes;
    private final Timer parseFailedTime;
    private final Gauge parseFailedThroughput;
    private final Gauge parsePeakChunkMemory;
    private final Gauge parsePeakPageMemory;
    private final Gauge parsePeakTabletMemory;
    private final Gauge parsePreallocatedMemory;
    private final Counter parseSubsetCount;
    private final Gauge parseMaxSubsetColumns;
    private final Gauge parseMaxSubsetChunkMemory;
    private final Gauge parseMaxSubsetPageMemory;
    private final Gauge parseMaxSubsetTablets;
    private final Counter parsePageCount;
    private final Counter parseChunkCount;

    private PipeMetricGroup(final AbstractMetricService service, final String id) {
      final String[] tags = {Tag.NAME.toString(), id};
      totals = new TypedMetrics(service, tags);
      tabletCount =
          service.getOrCreateCounter(
              Metric.PIPE_TSFILE_TO_TABLETS_COUNT.toString(), MetricLevel.IMPORTANT, tags);
      tabletMemory =
          service.getOrCreateCounter(
              Metric.PIPE_TSFILE_TO_TABLETS_TOTAL_MEMORY.toString(), MetricLevel.IMPORTANT, tags);
      tabletOutputMemory =
          service.getOrCreateCounter(
              Metric.PIPE_TSFILE_TO_TABLETS_OUTPUT_MEMORY.toString(), MetricLevel.IMPORTANT, tags);
      tabletRowCount =
          service.getOrCreateCounter(
              Metric.PIPE_TSFILE_TO_TABLETS_ROW_COUNT.toString(), MetricLevel.IMPORTANT, tags);
      tabletRate =
          service.getOrCreateRate(
              Metric.PIPE_TSFILE_TO_TABLETS_TABLET_RATE.toString(), MetricLevel.IMPORTANT, tags);
      tabletTime =
          service.getOrCreateTimer(
              Metric.PIPE_TSFILE_TO_TABLETS_TABLET_TIME.toString(), MetricLevel.IMPORTANT, tags);
      emptyTabletCount =
          service.getOrCreateCounter(
              Metric.PIPE_TSFILE_TO_TABLETS_EMPTY_COUNT.toString(), MetricLevel.IMPORTANT, tags);
      parseExceptionCount =
          service.getOrCreateCounter(
              Metric.PIPE_TSFILE_PARSE_EXCEPTION_COUNT.toString(), MetricLevel.IMPORTANT, tags);
      parseFailedBytes =
          service.getOrCreateCounter(
              Metric.PIPE_TSFILE_PARSE_FAILED_BYTES.toString(), MetricLevel.IMPORTANT, tags);
      parseFailedTime =
          service.getOrCreateTimer(
              Metric.PIPE_TSFILE_PARSE_FAILED_TIME.toString(), MetricLevel.IMPORTANT, tags);
      parseFailedThroughput =
          service.getOrCreateGauge(
              Metric.PIPE_TSFILE_PARSE_FAILED_THROUGHPUT.toString(), MetricLevel.IMPORTANT, tags);
      parsePeakChunkMemory =
          service.getOrCreateGauge(
              Metric.PIPE_TSFILE_PARSE_PEAK_CHUNK_MEMORY.toString(), MetricLevel.IMPORTANT, tags);
      parsePeakPageMemory =
          service.getOrCreateGauge(
              Metric.PIPE_TSFILE_PARSE_PEAK_PAGE_MEMORY.toString(), MetricLevel.IMPORTANT, tags);
      parsePeakTabletMemory =
          service.getOrCreateGauge(
              Metric.PIPE_TSFILE_PARSE_PEAK_TABLET_MEMORY.toString(), MetricLevel.IMPORTANT, tags);
      parsePreallocatedMemory =
          service.getOrCreateGauge(
              Metric.PIPE_TSFILE_PARSE_PREALLOCATED_MEMORY.toString(), MetricLevel.IMPORTANT, tags);
      parseSubsetCount =
          service.getOrCreateCounter(
              Metric.PIPE_TSFILE_PARSE_SUBSET_COUNT.toString(), MetricLevel.IMPORTANT, tags);
      parseMaxSubsetColumns =
          service.getOrCreateGauge(
              Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_COLUMNS.toString(), MetricLevel.IMPORTANT, tags);
      parseMaxSubsetChunkMemory =
          service.getOrCreateGauge(
              Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_CHUNK_MEMORY.toString(),
              MetricLevel.IMPORTANT,
              tags);
      parseMaxSubsetPageMemory =
          service.getOrCreateGauge(
              Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_PAGE_MEMORY.toString(),
              MetricLevel.IMPORTANT,
              tags);
      parseMaxSubsetTablets =
          service.getOrCreateGauge(
              Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_TABLETS.toString(), MetricLevel.IMPORTANT, tags);
      parsePageCount =
          service.getOrCreateCounter(
              Metric.PIPE_TSFILE_PARSE_PAGE_COUNT.toString(), MetricLevel.IMPORTANT, tags);
      parseChunkCount =
          service.getOrCreateCounter(
              Metric.PIPE_TSFILE_PARSE_CHUNK_COUNT.toString(), MetricLevel.IMPORTANT, tags);
      for (final TsFileParserType type : TsFileParserType.values()) {
        final String tag = type.getMetricTag();
        byParser.put(
            tag, new TypedMetrics(service, Tag.NAME.toString(), id, Tag.TYPE.toString(), tag));
      }
    }

    private void remove(final AbstractMetricService service, final String id) {
      final String[] tags = {Tag.NAME.toString(), id};
      TypedMetrics.remove(service, tags);
      service.remove(MetricType.COUNTER, Metric.PIPE_TSFILE_TO_TABLETS_COUNT.toString(), tags);
      service.remove(
          MetricType.COUNTER, Metric.PIPE_TSFILE_TO_TABLETS_TOTAL_MEMORY.toString(), tags);
      service.remove(
          MetricType.COUNTER, Metric.PIPE_TSFILE_TO_TABLETS_OUTPUT_MEMORY.toString(), tags);
      service.remove(MetricType.COUNTER, Metric.PIPE_TSFILE_TO_TABLETS_ROW_COUNT.toString(), tags);
      service.remove(MetricType.RATE, Metric.PIPE_TSFILE_TO_TABLETS_TABLET_RATE.toString(), tags);
      service.remove(MetricType.TIMER, Metric.PIPE_TSFILE_TO_TABLETS_TABLET_TIME.toString(), tags);
      service.remove(
          MetricType.COUNTER, Metric.PIPE_TSFILE_TO_TABLETS_EMPTY_COUNT.toString(), tags);
      service.remove(MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_EXCEPTION_COUNT.toString(), tags);
      service.remove(MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_FAILED_BYTES.toString(), tags);
      service.remove(MetricType.TIMER, Metric.PIPE_TSFILE_PARSE_FAILED_TIME.toString(), tags);
      service.remove(MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_FAILED_THROUGHPUT.toString(), tags);
      service.remove(MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_PEAK_CHUNK_MEMORY.toString(), tags);
      service.remove(MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_PEAK_PAGE_MEMORY.toString(), tags);
      service.remove(
          MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_PEAK_TABLET_MEMORY.toString(), tags);
      service.remove(
          MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_PREALLOCATED_MEMORY.toString(), tags);
      service.remove(MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_SUBSET_COUNT.toString(), tags);
      service.remove(
          MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_COLUMNS.toString(), tags);
      service.remove(
          MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_CHUNK_MEMORY.toString(), tags);
      service.remove(
          MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_PAGE_MEMORY.toString(), tags);
      service.remove(
          MetricType.GAUGE, Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_TABLETS.toString(), tags);
      service.remove(MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_PAGE_COUNT.toString(), tags);
      service.remove(MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_CHUNK_COUNT.toString(), tags);
      for (final String tag : byParser.keySet()) {
        TypedMetrics.remove(service, Tag.NAME.toString(), id, Tag.TYPE.toString(), tag);
      }
      for (final String exception : exceptions.keySet()) {
        service.remove(
            MetricType.COUNTER,
            Metric.PIPE_TSFILE_PARSE_EXCEPTION_TYPE_COUNT.toString(),
            Tag.NAME.toString(),
            id,
            Tag.TYPE.toString(),
            exception);
      }
    }
  }

  private PipeMetricGroup lookup(final String taskID, final String missingMessage) {
    final PipeMetricGroup group = groups.get(taskID);
    if (group == null && metricService != null) {
      LOGGER.info(missingMessage, taskID);
    }
    return group;
  }

  //////////////////////////// pipe integration ////////////////////////////

  public void markTsFileToTabletInvocation(final String taskID) {
    markTsFileToTabletInvocation(taskID, null);
  }

  public void markTsFileToTabletInvocation(final String taskID, final String parserType) {
    final PipeMetricGroup group =
        lookup(taskID, DataNodePipeMessages.FAILED_TO_MARK_PIPE_TSFILE_TO_TABLETS);
    if (group == null) {
      return;
    }
    group.totals.rate.mark();
    final TypedMetrics typed = parserType == null ? null : group.byParser.get(parserType);
    if (typed != null) {
      typed.rate.mark();
    }
  }

  public void recordTsFileToTabletTime(final String taskID, final long costTimeInNanos) {
    recordTsFileToTabletTime(taskID, costTimeInNanos, null);
  }

  public void recordTsFileToTabletTime(
      final String taskID, final long costTimeInNanos, final String parserType) {
    final PipeMetricGroup group =
        lookup(taskID, DataNodePipeMessages.FAILED_TO_RECORD_PIPE_TSFILE_TO_TABLETS);
    if (group == null) {
      return;
    }
    group.totals.timer.updateNanos(costTimeInNanos);
    group.totals.parseFileCount.inc();
    final TypedMetrics typed = group.byParser.get(parserType);
    if (typed != null) {
      typed.timer.updateNanos(costTimeInNanos);
      typed.parseFileCount.inc();
    }
  }

  /**
   * Records one tablet that the parser produced: its count and memory, the rows that it carries
   * and, when the parser measures it, the time that was spent on producing it.
   *
   * @param rowCount the rows of the tablet, 0 when the caller does not know them
   * @param costTimeInNanos the time that was spent on producing the tablet, negative when the
   *     caller does not measure it
   */
  public void recordTabletGenerated(
      final String taskID,
      final long tabletMemorySize,
      final int rowCount,
      final long costTimeInNanos) {
    recordTabletGenerated(taskID, tabletMemorySize, rowCount, costTimeInNanos, null);
  }

  public void recordTabletGenerated(
      final String taskID,
      final long tabletMemorySize,
      final int rowCount,
      final long costTimeInNanos,
      final String parserType) {
    final PipeMetricGroup group =
        lookup(taskID, DataNodePipeMessages.FAILED_TO_RECORD_TABLET_GENERATED_PIPEID_DOES);
    if (group == null) {
      return;
    }
    group.tabletCount.inc();
    group.tabletMemory.inc(tabletMemorySize);
    group.tabletRowCount.inc(rowCount);
    group.totals.tabletRowRate.mark(rowCount);
    group.tabletRate.mark();
    final TypedMetrics typed = group.byParser.get(parserType);
    if (typed != null) {
      typed.tabletRowRate.mark(rowCount);
    }
    if (costTimeInNanos >= 0) {
      group.tabletTime.updateNanos(costTimeInNanos);
    }
  }

  /**
   * Records a tablet that the parser produced and then dropped, because the rows that it carries
   * are all null or all deleted, so that the work that the parse wasted is visible next to the
   * tablets that it kept.
   */
  public void recordEmptyTablet(final String taskID) {
    final PipeMetricGroup group =
        lookup(taskID, DataNodePipeMessages.FAILED_TO_RECORD_TABLET_GENERATED_PIPEID_DOES);
    if (group == null) {
      return;
    }
    group.emptyTabletCount.inc();
  }

  /**
   * Records the memory size of a TsFile-derived tablet after it was accepted by the output queue.
   */
  public void recordTabletOutput(final String taskID, final long tabletMemorySize) {
    final PipeMetricGroup group =
        lookup(taskID, DataNodePipeMessages.FAILED_TO_RECORD_TABLET_GENERATED_PIPEID_DOES);
    if (group == null) {
      return;
    }
    group.tabletOutputMemory.inc(tabletMemorySize);
  }

  /**
   * Records the bytes of a TsFile that the parser read, so that the rate of these bytes is the IO
   * throughput of the parse and the sum over the files divided by the parse time is the cost of one
   * byte of TsFile.
   */
  public void recordTsFileParseBytes(final String taskID, final long bytes) {
    recordTsFileParseBytes(taskID, bytes, null);
  }

  public void recordTsFileParseBytes(
      final String taskID, final long bytes, final String parserType) {
    final PipeMetricGroup group =
        lookup(taskID, DataNodePipeMessages.FAILED_TO_RECORD_PIPE_TSFILE_TO_TABLETS);
    if (group == null) {
      return;
    }
    group.totals.parseBytes.inc(bytes);
    group.totals.parseBytesRate.mark(bytes);
    final TypedMetrics typed = group.byParser.get(parserType);
    if (typed != null) {
      typed.parseBytes.inc(bytes);
      typed.parseBytesRate.mark(bytes);
    }
  }

  /**
   * Records one parser failure by its exception type, so that the number of failures and the
   * distribution of their causes are visible per pipe.
   */
  public synchronized void recordParseException(final String taskID, final String exceptionType) {
    final PipeMetricGroup group = groups.get(taskID);
    if (group == null) {
      return;
    }
    group.parseExceptionCount.inc();
    group
        .exceptions
        .computeIfAbsent(
            exceptionType,
            type ->
                metricService.getOrCreateCounter(
                    Metric.PIPE_TSFILE_PARSE_EXCEPTION_TYPE_COUNT.toString(),
                    MetricLevel.IMPORTANT,
                    Tag.NAME.toString(),
                    taskID,
                    Tag.TYPE.toString(),
                    type))
        .inc();
  }

  /**
   * Records the bytes that a failed parse read and its elapsed time, so that the IO throughput of
   * the failed parses is separate from the throughput of the parses that completed.
   *
   * @param bytesRead bytes of the TsFile that the parser had read when it failed
   * @param elapsedNanos time from the start of the parse to the failure
   */
  public void recordParseFailure(
      final String taskID, final long bytesRead, final long elapsedNanos) {
    final PipeMetricGroup group =
        lookup(taskID, DataNodePipeMessages.FAILED_TO_RECORD_PIPE_TSFILE_TO_TABLETS);
    if (group == null) {
      return;
    }
    group.parseFailedBytes.inc(bytesRead);
    group.parseFailedTime.updateNanos(elapsedNanos);
    group.parseFailedThroughput.set(
        elapsedNanos > 0 ? (long) (bytesRead / (elapsedNanos / 1_000_000_000.0D)) : 0L);
  }

  /** Records the peak memory that one parse reserved for its chunks, pages and tablets. */
  public void recordParseMemory(
      final String taskID,
      final long peakChunkMemory,
      final long peakPageMemory,
      final long peakTabletMemory,
      final long preallocatedMemory) {
    final PipeMetricGroup group =
        lookup(taskID, DataNodePipeMessages.FAILED_TO_RECORD_PIPE_TSFILE_TO_TABLETS);
    if (group == null) {
      return;
    }
    // Serialize publication as well as accumulation so a slower writer cannot lower a gauge.
    synchronized (group) {
      group.parsePeakChunkMemory.set(
          group.peakChunkHighWater.accumulateAndGet(peakChunkMemory, Math::max));
      group.parsePeakPageMemory.set(
          group.peakPageHighWater.accumulateAndGet(peakPageMemory, Math::max));
      group.parsePeakTabletMemory.set(
          group.peakTabletHighWater.accumulateAndGet(peakTabletMemory, Math::max));
      group.parsePreallocatedMemory.set(preallocatedMemory);
    }
  }

  /**
   * Records how a TsFile was decomposed: the chunks and pages that were read, the number of column
   * subsets that a wide chunk group was split into, and the largest subset by columns, chunk RAM,
   * page RAM and tablets. These are the numbers that decide how to tune the reader chunk budget and
   * the tablet row size.
   */
  public void recordParseStructure(
      final String taskID,
      final long chunkCount,
      final long pageCount,
      final long subsetCount,
      final int maxSubsetColumns,
      final long maxSubsetChunkMemory,
      final long maxSubsetPageMemory,
      final int maxSubsetTablets) {
    final PipeMetricGroup group =
        lookup(taskID, DataNodePipeMessages.FAILED_TO_RECORD_PIPE_TSFILE_TO_TABLETS);
    if (group == null) {
      return;
    }
    group.parseChunkCount.inc(chunkCount);
    group.parsePageCount.inc(pageCount);
    group.parseSubsetCount.inc(subsetCount);
    group.parseMaxSubsetColumns.set(maxSubsetColumns);
    group.parseMaxSubsetChunkMemory.set(maxSubsetChunkMemory);
    group.parseMaxSubsetPageMemory.set(maxSubsetPageMemory);
    group.parseMaxSubsetTablets.set(maxSubsetTablets);
  }

  //////////////////////////// singleton ////////////////////////////

  private static class Holder {

    private static final PipeTsFileToTabletsMetrics INSTANCE = new PipeTsFileToTabletsMetrics();

    private Holder() {
      // Empty constructor
    }
  }

  public static PipeTsFileToTabletsMetrics getInstance() {
    return Holder.INSTANCE;
  }
}
