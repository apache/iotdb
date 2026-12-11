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

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;

public class PipeTsFileToTabletsMetrics implements IMetricSet {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeTsFileToTabletsMetrics.class);

  @SuppressWarnings("java:S3077")
  private volatile AbstractMetricService metricService;

  private final ConcurrentSkipListSet<String> pipe = new ConcurrentSkipListSet<>();
  private final Map<String, Timer> pipeTimerMap = new ConcurrentHashMap<>();
  private final Map<String, Rate> pipeRateMap = new ConcurrentHashMap<>();
  private final Map<String, Counter> pipeTabletCountMap = new ConcurrentHashMap<>();
  private final Map<String, Counter> pipeTabletMemoryMap = new ConcurrentHashMap<>();
  private final Map<String, Counter> pipeParseFileCountMap = new ConcurrentHashMap<>();
  private final Map<String, Counter> pipeParseBytesMap = new ConcurrentHashMap<>();
  private final Map<String, Rate> pipeParseBytesRateMap = new ConcurrentHashMap<>();
  private final Map<String, Counter> pipeTabletRowCountMap = new ConcurrentHashMap<>();
  private final Map<String, Rate> pipeTabletRowRateMap = new ConcurrentHashMap<>();
  private final Map<String, Rate> pipeTabletRateMap = new ConcurrentHashMap<>();
  private final Map<String, Timer> pipeTabletTimeMap = new ConcurrentHashMap<>();
  private final Map<String, Counter> pipeEmptyTabletCountMap = new ConcurrentHashMap<>();
  private final Map<String, Counter> pipeParseExceptionCountMap = new ConcurrentHashMap<>();
  private final Map<String, Counter> pipeParseExceptionTypeCountMap = new ConcurrentHashMap<>();
  private final Map<String, Set<String>> pipeParseExceptionTypes = new ConcurrentHashMap<>();
  private final Map<String, Counter> pipeParseFailedBytesMap = new ConcurrentHashMap<>();
  private final Map<String, Timer> pipeParseFailedTimeMap = new ConcurrentHashMap<>();
  private final Map<String, Gauge> pipeParseFailedThroughputMap = new ConcurrentHashMap<>();
  private final Map<String, Gauge> pipeParsePeakChunkMemoryMap = new ConcurrentHashMap<>();
  private final Map<String, java.util.concurrent.atomic.AtomicLong> peakChunkHighWaterMap =
      new ConcurrentHashMap<>();
  private final Map<String, java.util.concurrent.atomic.AtomicLong> peakPageHighWaterMap =
      new ConcurrentHashMap<>();
  private final Map<String, java.util.concurrent.atomic.AtomicLong> peakTabletHighWaterMap =
      new ConcurrentHashMap<>();
  private final Map<String, Gauge> pipeParsePeakPageMemoryMap = new ConcurrentHashMap<>();
  private final Map<String, Gauge> pipeParsePeakTabletMemoryMap = new ConcurrentHashMap<>();
  private final Map<String, Gauge> pipeParsePreallocatedMemoryMap = new ConcurrentHashMap<>();
  private final Map<String, Counter> pipeParseSubsetCountMap = new ConcurrentHashMap<>();
  private final Map<String, Gauge> pipeParseMaxSubsetColumnsMap = new ConcurrentHashMap<>();
  private final Map<String, Gauge> pipeParseMaxSubsetChunkMemoryMap = new ConcurrentHashMap<>();
  private final Map<String, Gauge> pipeParseMaxSubsetPageMemoryMap = new ConcurrentHashMap<>();
  private final Map<String, Gauge> pipeParseMaxSubsetTabletsMap = new ConcurrentHashMap<>();
  private final Map<String, Counter> pipeParsePageCountMap = new ConcurrentHashMap<>();
  private final Map<String, Counter> pipeParseChunkCountMap = new ConcurrentHashMap<>();

  // The same time/throughput metrics split by the parser that produced them. The key is
  // taskID + "|" + TsFileParserType#getMetricTag().
  private final Map<String, Timer> pipeTimerTypeMap = new ConcurrentHashMap<>();
  private final Map<String, Rate> pipeRateTypeMap = new ConcurrentHashMap<>();
  private final Map<String, Counter> pipeParseFileCountTypeMap = new ConcurrentHashMap<>();
  private final Map<String, Counter> pipeParseBytesTypeMap = new ConcurrentHashMap<>();
  private final Map<String, Rate> pipeParseBytesRateTypeMap = new ConcurrentHashMap<>();
  private final Map<String, Rate> pipeTabletRowRateTypeMap = new ConcurrentHashMap<>();

  //////////////////////////// bindTo & unbindFrom (metric framework) ////////////////////////////

  @Override
  public synchronized void bindTo(final AbstractMetricService metricService) {
    this.metricService = metricService;
    ImmutableSet.copyOf(pipe).forEach(this::createMetrics);
  }

  private void createMetrics(final String pipeID) {
    pipeTimerMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateTimer(
            Metric.PIPE_TSFILE_TO_TABLETS_TIME.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeRateMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateRate(
            Metric.PIPE_TSFILE_TO_TABLETS_RATE.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeTabletCountMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateCounter(
            Metric.PIPE_TSFILE_TO_TABLETS_COUNT.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeTabletMemoryMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateCounter(
            Metric.PIPE_TSFILE_TO_TABLETS_TOTAL_MEMORY.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParseFileCountMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateCounter(
            Metric.PIPE_TSFILE_PARSE_FILE_COUNT.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParseBytesMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateCounter(
            Metric.PIPE_TSFILE_PARSE_BYTES.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParseBytesRateMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateRate(
            Metric.PIPE_TSFILE_PARSE_BYTES_RATE.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeTabletRowCountMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateCounter(
            Metric.PIPE_TSFILE_TO_TABLETS_ROW_COUNT.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeTabletRowRateMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateRate(
            Metric.PIPE_TSFILE_TO_TABLETS_ROW_RATE.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeTabletRateMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateRate(
            Metric.PIPE_TSFILE_TO_TABLETS_TABLET_RATE.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeTabletTimeMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateTimer(
            Metric.PIPE_TSFILE_TO_TABLETS_TABLET_TIME.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeEmptyTabletCountMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateCounter(
            Metric.PIPE_TSFILE_TO_TABLETS_EMPTY_COUNT.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParseExceptionCountMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateCounter(
            Metric.PIPE_TSFILE_PARSE_EXCEPTION_COUNT.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParseFailedBytesMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateCounter(
            Metric.PIPE_TSFILE_PARSE_FAILED_BYTES.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParseFailedTimeMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateTimer(
            Metric.PIPE_TSFILE_PARSE_FAILED_TIME.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParseFailedThroughputMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateGauge(
            Metric.PIPE_TSFILE_PARSE_FAILED_THROUGHPUT.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParsePeakChunkMemoryMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateGauge(
            Metric.PIPE_TSFILE_PARSE_PEAK_CHUNK_MEMORY.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParsePeakPageMemoryMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateGauge(
            Metric.PIPE_TSFILE_PARSE_PEAK_PAGE_MEMORY.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParsePeakTabletMemoryMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateGauge(
            Metric.PIPE_TSFILE_PARSE_PEAK_TABLET_MEMORY.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParsePreallocatedMemoryMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateGauge(
            Metric.PIPE_TSFILE_PARSE_PREALLOCATED_MEMORY.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParseSubsetCountMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateCounter(
            Metric.PIPE_TSFILE_PARSE_SUBSET_COUNT.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParseMaxSubsetColumnsMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateGauge(
            Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_COLUMNS.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParseMaxSubsetChunkMemoryMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateGauge(
            Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_CHUNK_MEMORY.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParseMaxSubsetPageMemoryMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateGauge(
            Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_PAGE_MEMORY.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParseMaxSubsetTabletsMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateGauge(
            Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_TABLETS.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParsePageCountMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateCounter(
            Metric.PIPE_TSFILE_PARSE_PAGE_COUNT.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    pipeParseChunkCountMap.putIfAbsent(
        pipeID,
        metricService.getOrCreateCounter(
            Metric.PIPE_TSFILE_PARSE_CHUNK_COUNT.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            pipeID));
    for (final TsFileParserType parserType : TsFileParserType.values()) {
      final String typeKey = pipeID + "|" + parserType.getMetricTag();
      pipeTimerTypeMap.putIfAbsent(
          typeKey,
          metricService.getOrCreateTimer(
              Metric.PIPE_TSFILE_TO_TABLETS_TIME.toString(),
              MetricLevel.IMPORTANT,
              Tag.NAME.toString(),
              pipeID,
              Tag.TYPE.toString(),
              parserType.getMetricTag()));
      pipeRateTypeMap.putIfAbsent(
          typeKey,
          metricService.getOrCreateRate(
              Metric.PIPE_TSFILE_TO_TABLETS_RATE.toString(),
              MetricLevel.IMPORTANT,
              Tag.NAME.toString(),
              pipeID,
              Tag.TYPE.toString(),
              parserType.getMetricTag()));
      pipeParseFileCountTypeMap.putIfAbsent(
          typeKey,
          metricService.getOrCreateCounter(
              Metric.PIPE_TSFILE_PARSE_FILE_COUNT.toString(),
              MetricLevel.IMPORTANT,
              Tag.NAME.toString(),
              pipeID,
              Tag.TYPE.toString(),
              parserType.getMetricTag()));
      pipeParseBytesTypeMap.putIfAbsent(
          typeKey,
          metricService.getOrCreateCounter(
              Metric.PIPE_TSFILE_PARSE_BYTES.toString(),
              MetricLevel.IMPORTANT,
              Tag.NAME.toString(),
              pipeID,
              Tag.TYPE.toString(),
              parserType.getMetricTag()));
      pipeParseBytesRateTypeMap.putIfAbsent(
          typeKey,
          metricService.getOrCreateRate(
              Metric.PIPE_TSFILE_PARSE_BYTES_RATE.toString(),
              MetricLevel.IMPORTANT,
              Tag.NAME.toString(),
              pipeID,
              Tag.TYPE.toString(),
              parserType.getMetricTag()));
      pipeTabletRowRateTypeMap.putIfAbsent(
          typeKey,
          metricService.getOrCreateRate(
              Metric.PIPE_TSFILE_TO_TABLETS_ROW_RATE.toString(),
              MetricLevel.IMPORTANT,
              Tag.NAME.toString(),
              pipeID,
              Tag.TYPE.toString(),
              parserType.getMetricTag()));
    }
    final Set<String> exceptionTypes = pipeParseExceptionTypes.get(pipeID);
    if (exceptionTypes != null) {
      for (final String exceptionType : exceptionTypes) {
        getOrCreateExceptionTypeCounter(pipeID, exceptionType);
      }
    }
  }

  @Override
  public synchronized void unbindFrom(final AbstractMetricService metricService) {
    // Keep the pipes registered: they register only once, so a metric service restart
    // must be able to bind them again.
    // Synchronized with the (de)registrations, which may remove a registration being unbound.
    try {
      ImmutableSet.copyOf(pipe).forEach(this::removeMetrics);
    } finally {
      // A later register must not create metrics on the detached service.
      this.metricService = null;
    }
  }

  private void removeMetrics(final String pipeID) {
    // The state of the pipe is dropped here, and the metric service is only told about it when it
    // is bound: a pipe can be registered before the service is bound, and its drop must neither
    // fail nor leave the maps behind. The exception types have to be read before the maps are
    // dropped, otherwise their tagged counters stay registered.
    final Set<String> exceptionTypes = pipeParseExceptionTypes.get(pipeID);
    removeMetricMaps(pipeID);
    if (Objects.isNull(metricService)) {
      return;
    }
    metricService.remove(
        MetricType.TIMER,
        Metric.PIPE_TSFILE_TO_TABLETS_TIME.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.RATE,
        Metric.PIPE_TSFILE_TO_TABLETS_RATE.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.COUNTER,
        Metric.PIPE_TSFILE_TO_TABLETS_COUNT.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.COUNTER,
        Metric.PIPE_TSFILE_TO_TABLETS_TOTAL_MEMORY.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.COUNTER,
        Metric.PIPE_TSFILE_PARSE_FILE_COUNT.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.COUNTER, Metric.PIPE_TSFILE_PARSE_BYTES.toString(), Tag.NAME.toString(), pipeID);
    metricService.remove(
        MetricType.RATE,
        Metric.PIPE_TSFILE_PARSE_BYTES_RATE.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.COUNTER,
        Metric.PIPE_TSFILE_TO_TABLETS_ROW_COUNT.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.RATE,
        Metric.PIPE_TSFILE_TO_TABLETS_ROW_RATE.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.RATE,
        Metric.PIPE_TSFILE_TO_TABLETS_TABLET_RATE.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.TIMER,
        Metric.PIPE_TSFILE_TO_TABLETS_TABLET_TIME.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.COUNTER,
        Metric.PIPE_TSFILE_TO_TABLETS_EMPTY_COUNT.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.COUNTER,
        Metric.PIPE_TSFILE_PARSE_EXCEPTION_COUNT.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.COUNTER,
        Metric.PIPE_TSFILE_PARSE_FAILED_BYTES.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.TIMER,
        Metric.PIPE_TSFILE_PARSE_FAILED_TIME.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.GAUGE,
        Metric.PIPE_TSFILE_PARSE_FAILED_THROUGHPUT.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.GAUGE,
        Metric.PIPE_TSFILE_PARSE_PEAK_CHUNK_MEMORY.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.GAUGE,
        Metric.PIPE_TSFILE_PARSE_PEAK_PAGE_MEMORY.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.GAUGE,
        Metric.PIPE_TSFILE_PARSE_PEAK_TABLET_MEMORY.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.GAUGE,
        Metric.PIPE_TSFILE_PARSE_PREALLOCATED_MEMORY.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.COUNTER,
        Metric.PIPE_TSFILE_PARSE_SUBSET_COUNT.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.GAUGE,
        Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_COLUMNS.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.GAUGE,
        Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_CHUNK_MEMORY.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.GAUGE,
        Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_PAGE_MEMORY.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.GAUGE,
        Metric.PIPE_TSFILE_PARSE_MAX_SUBSET_TABLETS.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.COUNTER,
        Metric.PIPE_TSFILE_PARSE_PAGE_COUNT.toString(),
        Tag.NAME.toString(),
        pipeID);
    metricService.remove(
        MetricType.COUNTER,
        Metric.PIPE_TSFILE_PARSE_CHUNK_COUNT.toString(),
        Tag.NAME.toString(),
        pipeID);
    for (final TsFileParserType parserType : TsFileParserType.values()) {
      final String parserTypeTag = parserType.getMetricTag();
      metricService.remove(
          MetricType.TIMER,
          Metric.PIPE_TSFILE_TO_TABLETS_TIME.toString(),
          Tag.NAME.toString(),
          pipeID,
          Tag.TYPE.toString(),
          parserTypeTag);
      metricService.remove(
          MetricType.RATE,
          Metric.PIPE_TSFILE_TO_TABLETS_RATE.toString(),
          Tag.NAME.toString(),
          pipeID,
          Tag.TYPE.toString(),
          parserTypeTag);
      metricService.remove(
          MetricType.COUNTER,
          Metric.PIPE_TSFILE_PARSE_FILE_COUNT.toString(),
          Tag.NAME.toString(),
          pipeID,
          Tag.TYPE.toString(),
          parserTypeTag);
      metricService.remove(
          MetricType.COUNTER,
          Metric.PIPE_TSFILE_PARSE_BYTES.toString(),
          Tag.NAME.toString(),
          pipeID,
          Tag.TYPE.toString(),
          parserTypeTag);
      metricService.remove(
          MetricType.RATE,
          Metric.PIPE_TSFILE_PARSE_BYTES_RATE.toString(),
          Tag.NAME.toString(),
          pipeID,
          Tag.TYPE.toString(),
          parserTypeTag);
      metricService.remove(
          MetricType.RATE,
          Metric.PIPE_TSFILE_TO_TABLETS_ROW_RATE.toString(),
          Tag.NAME.toString(),
          pipeID,
          Tag.TYPE.toString(),
          parserTypeTag);
    }
    if (exceptionTypes != null) {
      for (final String exceptionType : exceptionTypes) {
        metricService.remove(
            MetricType.COUNTER,
            Metric.PIPE_TSFILE_PARSE_EXCEPTION_TYPE_COUNT.toString(),
            Tag.NAME.toString(),
            pipeID,
            Tag.TYPE.toString(),
            exceptionType);
      }
    }
  }

  /**
   * Drops the state of the pipe that the recording methods keep: the service entries of a bound
   * service are removed by {@link #removeMetrics(String)}, the maps are always dropped here.
   */
  private void removeMetricMaps(final String pipeID) {
    pipeTimerMap.remove(pipeID);
    pipeRateMap.remove(pipeID);
    pipeTabletCountMap.remove(pipeID);
    pipeTabletMemoryMap.remove(pipeID);
    pipeTabletRowCountMap.remove(pipeID);
    pipeTabletRowRateMap.remove(pipeID);
    pipeTabletRateMap.remove(pipeID);
    pipeTabletTimeMap.remove(pipeID);
    pipeParseFileCountMap.remove(pipeID);
    pipeParseBytesMap.remove(pipeID);
    pipeParseBytesRateMap.remove(pipeID);
    pipeEmptyTabletCountMap.remove(pipeID);
    pipeParseExceptionCountMap.remove(pipeID);
    pipeParseFailedBytesMap.remove(pipeID);
    pipeParseFailedTimeMap.remove(pipeID);
    pipeParseFailedThroughputMap.remove(pipeID);
    pipeParsePeakChunkMemoryMap.remove(pipeID);
    peakChunkHighWaterMap.remove(pipeID);
    peakPageHighWaterMap.remove(pipeID);
    peakTabletHighWaterMap.remove(pipeID);
    pipeParsePeakPageMemoryMap.remove(pipeID);
    pipeParsePeakTabletMemoryMap.remove(pipeID);
    pipeParsePreallocatedMemoryMap.remove(pipeID);
    pipeParseSubsetCountMap.remove(pipeID);
    pipeParseMaxSubsetColumnsMap.remove(pipeID);
    pipeParseMaxSubsetChunkMemoryMap.remove(pipeID);
    pipeParseMaxSubsetPageMemoryMap.remove(pipeID);
    pipeParseMaxSubsetTabletsMap.remove(pipeID);
    pipeParsePageCountMap.remove(pipeID);
    pipeParseChunkCountMap.remove(pipeID);
    for (final TsFileParserType parserType : TsFileParserType.values()) {
      final String typeKey = pipeID + "|" + parserType.getMetricTag();
      pipeTimerTypeMap.remove(typeKey);
      pipeRateTypeMap.remove(typeKey);
      pipeParseFileCountTypeMap.remove(typeKey);
      pipeParseBytesTypeMap.remove(typeKey);
      pipeParseBytesRateTypeMap.remove(typeKey);
      pipeTabletRowRateTypeMap.remove(typeKey);
    }
    final Set<String> exceptionTypes = pipeParseExceptionTypes.remove(pipeID);
    if (exceptionTypes != null) {
      for (final String exceptionType : exceptionTypes) {
        pipeParseExceptionTypeCountMap.remove(pipeID + "|" + exceptionType);
      }
    }
  }

  //////////////////////////// register & deregister ////////////////////////////

  public synchronized void register(final IoTDBDataRegionSource extractor) {
    final String pipeID = extractor.getPipeName() + "_" + extractor.getCreationTime();
    pipe.add(pipeID);
    if (Objects.nonNull(metricService)) {
      createMetrics(pipeID);
    }
  }

  public synchronized void deregister(final String pipeID) {
    if (!pipe.contains(pipeID)) {
      LOGGER.info(DataNodePipeMessages.SKIP_DEREGISTER_PIPE_TSFILE_TO_TABLETS, pipeID);
      return;
    }
    try {
      // The maps of the counters are cleared even when the service is not bound, otherwise a
      // deregistered pipe leaves its entries behind
      removeMetrics(pipeID);
    } finally {
      pipe.remove(pipeID);
    }
  }

  //////////////////////////// pipe integration ////////////////////////////

  public void markTsFileToTabletInvocation(final String taskID) {
    if (Objects.isNull(metricService)) {
      return;
    }
    final Rate rate = pipeRateMap.get(taskID);
    if (rate == null) {
      LOGGER.info(DataNodePipeMessages.FAILED_TO_MARK_PIPE_TSFILE_TO_TABLETS, taskID);
      return;
    }
    rate.mark();
  }

  public void recordTsFileToTabletTime(final String taskID, final long costTimeInNanos) {
    recordTsFileToTabletTime(taskID, costTimeInNanos, null);
  }

  public void recordTsFileToTabletTime(
      final String taskID, final long costTimeInNanos, final String parserType) {
    if (Objects.isNull(metricService)) {
      return;
    }
    final Timer timer = pipeTimerMap.get(taskID);
    if (timer == null) {
      LOGGER.info(DataNodePipeMessages.FAILED_TO_RECORD_PIPE_TSFILE_TO_TABLETS, taskID);
      return;
    }
    timer.updateNanos(costTimeInNanos);
    // Increment file count for this pipe when parsing ends
    final Counter fileCount = pipeParseFileCountMap.get(taskID);
    if (fileCount != null) {
      fileCount.inc();
    }
    if (parserType != null) {
      final String typeKey = taskID + "|" + parserType;
      final Timer typeTimer = pipeTimerTypeMap.get(typeKey);
      if (typeTimer != null) {
        typeTimer.updateNanos(costTimeInNanos);
      }
      final Counter typeFileCount = pipeParseFileCountTypeMap.get(typeKey);
      if (typeFileCount != null) {
        typeFileCount.inc();
      }
      final Rate typeRate = pipeRateTypeMap.get(typeKey);
      if (typeRate != null) {
        typeRate.mark();
      }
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
    if (Objects.isNull(metricService)) {
      return;
    }
    final Counter tabletCount = pipeTabletCountMap.get(taskID);
    if (tabletCount == null) {
      LOGGER.info(DataNodePipeMessages.FAILED_TO_RECORD_TABLET_GENERATED_PIPEID_DOES, taskID);
      return;
    }
    tabletCount.inc();
    final Counter tabletMemory = pipeTabletMemoryMap.get(taskID);
    if (tabletMemory != null) {
      tabletMemory.inc(tabletMemorySize);
    }

    // The rows of the tablets are the output of the parser, so their rate is the rate at which the
    // parser turns the TsFile into rows of a tablet, next to the rate of the bytes of the TsFile
    final Counter tabletRowCount = pipeTabletRowCountMap.get(taskID);
    if (tabletRowCount != null) {
      tabletRowCount.inc(rowCount);
    }
    final Rate tabletRowRate = pipeTabletRowRateMap.get(taskID);
    if (tabletRowRate != null) {
      tabletRowRate.mark(rowCount);
    }
    final Rate tabletRate = pipeTabletRateMap.get(taskID);
    if (tabletRate != null) {
      tabletRate.mark();
    }
    if (parserType != null) {
      final Rate typeRowRate = pipeTabletRowRateTypeMap.get(taskID + "|" + parserType);
      if (typeRowRate != null) {
        typeRowRate.mark(rowCount);
      }
    }

    if (costTimeInNanos >= 0) {
      final Timer tabletTime = pipeTabletTimeMap.get(taskID);
      if (tabletTime != null) {
        tabletTime.updateNanos(costTimeInNanos);
      }
    }
  }

  /**
   * Records a tablet that the parser produced and then dropped, because the rows that it carries
   * are all null or all deleted, so that the work that the parse wasted is visible next to the
   * tablets that it kept.
   */
  public void recordEmptyTablet(final String taskID) {
    if (Objects.isNull(metricService)) {
      return;
    }
    final Counter emptyTabletCount = pipeEmptyTabletCountMap.get(taskID);
    if (emptyTabletCount == null) {
      LOGGER.info(DataNodePipeMessages.FAILED_TO_RECORD_TABLET_GENERATED_PIPEID_DOES, taskID);
      return;
    }
    emptyTabletCount.inc();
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
    if (Objects.isNull(metricService)) {
      return;
    }
    final Counter bytesCounter = pipeParseBytesMap.get(taskID);
    if (bytesCounter == null) {
      LOGGER.info(DataNodePipeMessages.FAILED_TO_RECORD_PIPE_TSFILE_TO_TABLETS, taskID);
      return;
    }
    bytesCounter.inc(bytes);
    final Rate bytesRate = pipeParseBytesRateMap.get(taskID);
    if (bytesRate != null) {
      bytesRate.mark(bytes);
    }
    if (parserType != null) {
      final String typeKey = taskID + "|" + parserType;
      final Counter typeBytesCounter = pipeParseBytesTypeMap.get(typeKey);
      if (typeBytesCounter != null) {
        typeBytesCounter.inc(bytes);
      }
      final Rate typeBytesRate = pipeParseBytesRateTypeMap.get(typeKey);
      if (typeBytesRate != null) {
        typeBytesRate.mark(bytes);
      }
    }
  }

  /**
   * Records one parser failure by its exception type, so that the number of failures and the
   * distribution of their causes are visible per pipe.
   */
  public synchronized void recordParseException(final String taskID, final String exceptionType) {
    // The type counter is created lazily, so it must not race with deregister/unbind. Holding the
    // lock and checking the registration keeps a counter from being created after the pipe is gone.
    if (Objects.isNull(metricService) || !pipe.contains(taskID)) {
      return;
    }
    final Counter total = pipeParseExceptionCountMap.get(taskID);
    if (total == null) {
      LOGGER.info(DataNodePipeMessages.FAILED_TO_RECORD_PIPE_TSFILE_TO_TABLETS, taskID);
      return;
    }
    total.inc();

    pipeParseExceptionTypes
        .computeIfAbsent(taskID, key -> ConcurrentHashMap.newKeySet())
        .add(exceptionType);
    final Counter typeCounter = getOrCreateExceptionTypeCounter(taskID, exceptionType);
    if (typeCounter != null) {
      typeCounter.inc();
    }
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
    if (Objects.isNull(metricService)) {
      return;
    }
    final Counter failedBytes = pipeParseFailedBytesMap.get(taskID);
    if (failedBytes == null) {
      LOGGER.info(DataNodePipeMessages.FAILED_TO_RECORD_PIPE_TSFILE_TO_TABLETS, taskID);
      return;
    }
    failedBytes.inc(bytesRead);

    final Timer failedTime = pipeParseFailedTimeMap.get(taskID);
    if (failedTime != null) {
      failedTime.updateNanos(elapsedNanos);
    }
    final Gauge throughput = pipeParseFailedThroughputMap.get(taskID);
    if (throughput != null) {
      throughput.set(
          elapsedNanos > 0 ? (long) (bytesRead / (elapsedNanos / 1_000_000_000.0D)) : 0L);
    }
  }

  private Counter getOrCreateExceptionTypeCounter(final String taskID, final String exceptionType) {
    if (Objects.isNull(metricService)) {
      return null;
    }
    return pipeParseExceptionTypeCountMap.computeIfAbsent(
        taskID + "|" + exceptionType,
        key ->
            metricService.getOrCreateCounter(
                Metric.PIPE_TSFILE_PARSE_EXCEPTION_TYPE_COUNT.toString(),
                MetricLevel.IMPORTANT,
                Tag.NAME.toString(),
                taskID,
                Tag.TYPE.toString(),
                exceptionType));
  }

  /** Records the peak memory that one parse reserved for its chunks, pages and tablets. */
  public void recordParseMemory(
      final String taskID,
      final long peakChunkMemory,
      final long peakPageMemory,
      final long peakTabletMemory,
      final long preallocatedMemory) {
    if (Objects.isNull(metricService)) {
      return;
    }
    final Gauge chunkGauge = pipeParsePeakChunkMemoryMap.get(taskID);
    final Gauge pageGauge = pipeParsePeakPageMemoryMap.get(taskID);
    final Gauge tabletGauge = pipeParsePeakTabletMemoryMap.get(taskID);
    final Gauge preallocatedGauge = pipeParsePreallocatedMemoryMap.get(taskID);
    if (chunkGauge == null
        || pageGauge == null
        || tabletGauge == null
        || preallocatedGauge == null) {
      LOGGER.info(DataNodePipeMessages.FAILED_TO_RECORD_PIPE_TSFILE_TO_TABLETS, taskID);
      return;
    }
    chunkGauge.set(
        peakChunkHighWaterMap
            .computeIfAbsent(taskID, ignored -> new java.util.concurrent.atomic.AtomicLong())
            .accumulateAndGet(peakChunkMemory, Math::max));
    pageGauge.set(
        peakPageHighWaterMap
            .computeIfAbsent(taskID, ignored -> new java.util.concurrent.atomic.AtomicLong())
            .accumulateAndGet(peakPageMemory, Math::max));
    tabletGauge.set(
        peakTabletHighWaterMap
            .computeIfAbsent(taskID, ignored -> new java.util.concurrent.atomic.AtomicLong())
            .accumulateAndGet(peakTabletMemory, Math::max));
    preallocatedGauge.set(preallocatedMemory);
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
    if (Objects.isNull(metricService)) {
      return;
    }
    final Counter chunkCounter = pipeParseChunkCountMap.get(taskID);
    final Counter pageCounter = pipeParsePageCountMap.get(taskID);
    final Counter subsetCounter = pipeParseSubsetCountMap.get(taskID);
    final Gauge columnsGauge = pipeParseMaxSubsetColumnsMap.get(taskID);
    final Gauge chunkGauge = pipeParseMaxSubsetChunkMemoryMap.get(taskID);
    final Gauge pageGauge = pipeParseMaxSubsetPageMemoryMap.get(taskID);
    final Gauge tabletGauge = pipeParseMaxSubsetTabletsMap.get(taskID);
    if (chunkCounter == null
        || pageCounter == null
        || subsetCounter == null
        || columnsGauge == null
        || chunkGauge == null
        || pageGauge == null
        || tabletGauge == null) {
      LOGGER.info(DataNodePipeMessages.FAILED_TO_RECORD_PIPE_TSFILE_TO_TABLETS, taskID);
      return;
    }
    chunkCounter.inc(chunkCount);
    pageCounter.inc(pageCount);
    subsetCounter.inc(subsetCount);
    columnsGauge.set(maxSubsetColumns);
    chunkGauge.set(maxSubsetChunkMemory);
    pageGauge.set(maxSubsetPageMemory);
    tabletGauge.set(maxSubsetTablets);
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
