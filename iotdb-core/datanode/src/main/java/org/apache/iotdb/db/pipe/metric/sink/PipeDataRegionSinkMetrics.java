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

package org.apache.iotdb.db.pipe.metric.sink;

import org.apache.iotdb.commons.service.metric.enums.Metric;
import org.apache.iotdb.commons.service.metric.enums.Tag;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.task.subtask.sink.PipeSinkSubtask;
import org.apache.iotdb.metrics.AbstractMetricService;
import org.apache.iotdb.metrics.metricsets.IMetricSet;
import org.apache.iotdb.metrics.type.Counter;
import org.apache.iotdb.metrics.type.Histogram;
import org.apache.iotdb.metrics.type.Rate;
import org.apache.iotdb.metrics.type.Timer;
import org.apache.iotdb.metrics.utils.MetricLevel;
import org.apache.iotdb.metrics.utils.MetricType;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;

public class PipeDataRegionSinkMetrics implements IMetricSet {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeDataRegionSinkMetrics.class);

  @SuppressWarnings("java:S3077")
  private volatile AbstractMetricService metricService;

  private final Map<String, PipeSinkSubtask> sinkMap = new ConcurrentHashMap<>();

  private final Map<String, Rate> tabletRateMap = new ConcurrentHashMap<>();

  private final Map<String, Rate> tsFileRateMap = new ConcurrentHashMap<>();

  private final Map<String, Rate> pipeHeartbeatRateMap = new ConcurrentHashMap<>();

  private final Map<String, Counter> tabletPointCountCounterMap = new ConcurrentHashMap<>();

  private final Map<String, Counter> tsFileTransferSizeCounterMap = new ConcurrentHashMap<>();

  private final Map<String, Timer> compressionTimerMap = new ConcurrentHashMap<>();

  //////////////////////////// bindTo & unbindFrom (metric framework) ////////////////////////////

  @Override
  public synchronized void bindTo(final AbstractMetricService metricService) {
    this.metricService = metricService;
    final ImmutableSet<String> taskIDs = ImmutableSet.copyOf(sinkMap.keySet());
    for (String taskID : taskIDs) {
      createMetrics(taskID);
    }
  }

  private void createMetrics(final String taskID) {
    createAutoGauge(taskID);
    createRate(taskID);
    createCounter(taskID);
    createTimer(taskID);
    createHistogram(taskID);
  }

  private static String[] getIndexedTags(final PipeSinkSubtask sink) {
    return sink.getPipeName() == null
        ? new String[] {
          Tag.NAME.toString(),
          sink.getAttributeSortedString(),
          Tag.INDEX.toString(),
          String.valueOf(sink.getSinkIndex()),
          Tag.CREATION_TIME.toString(),
          String.valueOf(sink.getCreationTime())
        }
        : new String[] {
          Tag.NAME.toString(),
          sink.getAttributeSortedString(),
          Tag.PIPE.toString(),
          sink.getPipeName(),
          Tag.INDEX.toString(),
          String.valueOf(sink.getSinkIndex()),
          Tag.CREATION_TIME.toString(),
          String.valueOf(sink.getCreationTime())
        };
  }

  private static String[] getCreationTimeTags(final PipeSinkSubtask sink) {
    return sink.getPipeName() == null
        ? new String[] {
          Tag.NAME.toString(),
          sink.getAttributeSortedString(),
          Tag.CREATION_TIME.toString(),
          String.valueOf(sink.getCreationTime())
        }
        : new String[] {
          Tag.NAME.toString(),
          sink.getAttributeSortedString(),
          Tag.PIPE.toString(),
          sink.getPipeName(),
          Tag.CREATION_TIME.toString(),
          String.valueOf(sink.getCreationTime())
        };
  }

  private static String[] getNameTags(final PipeSinkSubtask sink) {
    return sink.getPipeName() == null
        ? new String[] {Tag.NAME.toString(), sink.getAttributeSortedString()}
        : new String[] {
          Tag.NAME.toString(),
          sink.getAttributeSortedString(),
          Tag.PIPE.toString(),
          sink.getPipeName(),
          Tag.CREATION_TIME.toString(),
          String.valueOf(sink.getCreationTime())
        };
  }

  private void createAutoGauge(final String taskID) {
    final PipeSinkSubtask sink = sinkMap.get(taskID);
    // Pending event count
    metricService.createAutoGauge(
        Metric.UNTRANSFERRED_TABLET_COUNT.toString(),
        MetricLevel.IMPORTANT,
        sink,
        PipeSinkSubtask::getTabletInsertionEventCount,
        getIndexedTags(sink));
    metricService.createAutoGauge(
        Metric.UNTRANSFERRED_TSFILE_COUNT.toString(),
        MetricLevel.IMPORTANT,
        sink,
        PipeSinkSubtask::getTsFileInsertionEventCount,
        getIndexedTags(sink));
    metricService.createAutoGauge(
        Metric.UNTRANSFERRED_HEARTBEAT_COUNT.toString(),
        MetricLevel.IMPORTANT,
        sink,
        PipeSinkSubtask::getPipeHeartbeatEventCount,
        getIndexedTags(sink));
    // Metrics related to IoTDBThriftAsyncSink
    metricService.createAutoGauge(
        Metric.PIPE_ASYNC_CONNECTOR_RETRY_EVENT_QUEUE_SIZE.toString(),
        MetricLevel.IMPORTANT,
        sink,
        PipeSinkSubtask::getAsyncSinkRetryEventQueueSize,
        getIndexedTags(sink));
    metricService.createAutoGauge(
        Metric.PIPE_PENDING_HANDLERS_SIZE.toString(),
        MetricLevel.IMPORTANT,
        sink,
        PipeSinkSubtask::getPendingHandlersSize,
        getIndexedTags(sink));
    // Metrics related to IoTDB sink
    metricService.createAutoGauge(
        Metric.PIPE_TOTAL_UNCOMPRESSED_SIZE.toString(),
        MetricLevel.IMPORTANT,
        sink,
        PipeSinkSubtask::getTotalUncompressedSize,
        getIndexedTags(sink));
    metricService.createAutoGauge(
        Metric.PIPE_TOTAL_COMPRESSED_SIZE.toString(),
        MetricLevel.IMPORTANT,
        sink,
        PipeSinkSubtask::getTotalCompressedSize,
        getIndexedTags(sink));
  }

  private void createRate(final String taskID) {
    final PipeSinkSubtask sink = sinkMap.get(taskID);
    // Transfer event rate
    tabletRateMap.put(
        taskID,
        metricService.getOrCreateRate(
            Metric.PIPE_CONNECTOR_TABLET_TRANSFER.toString(),
            MetricLevel.IMPORTANT,
            getIndexedTags(sink)));
    tsFileRateMap.put(
        taskID,
        metricService.getOrCreateRate(
            Metric.PIPE_CONNECTOR_TSFILE_TRANSFER.toString(),
            MetricLevel.IMPORTANT,
            getIndexedTags(sink)));
    pipeHeartbeatRateMap.put(
        taskID,
        metricService.getOrCreateRate(
            Metric.PIPE_CONNECTOR_HEARTBEAT_TRANSFER.toString(),
            MetricLevel.IMPORTANT,
            getIndexedTags(sink)));
  }

  private void createTimer(final String taskID) {
    final PipeSinkSubtask sink = sinkMap.get(taskID);
    compressionTimerMap.put(
        taskID,
        metricService.getOrCreateTimer(
            Metric.PIPE_COMPRESSION_TIME.toString(),
            MetricLevel.IMPORTANT,
            getCreationTimeTags(sink)));
  }

  private void createCounter(final String taskID) {
    final PipeSinkSubtask sink = sinkMap.get(taskID);
    tabletPointCountCounterMap.put(
        taskID,
        metricService.getOrCreateCounter(
            Metric.PIPE_CONNECTOR_TABLET_POINT_COUNT.toString(),
            MetricLevel.IMPORTANT,
            getIndexedTags(sink)));
    tsFileTransferSizeCounterMap.put(
        taskID,
        metricService.getOrCreateCounter(
            Metric.PIPE_CONNECTOR_TSFILE_TRANSFER_SIZE.toString(),
            MetricLevel.IMPORTANT,
            getIndexedTags(sink)));
  }

  private void createHistogram(final String taskID) {
    final PipeSinkSubtask sink = sinkMap.get(taskID);

    final Histogram tabletBatchSizeHistogram =
        metricService.getOrCreateHistogram(
            Metric.PIPE_INSERT_NODE_BATCH_SIZE.toString(),
            MetricLevel.IMPORTANT,
            getCreationTimeTags(sink));
    sink.setTabletBatchSizeHistogram(tabletBatchSizeHistogram);

    final Histogram tsFileBatchSizeHistogram =
        metricService.getOrCreateHistogram(
            Metric.PIPE_TSFILE_BATCH_SIZE.toString(),
            MetricLevel.IMPORTANT,
            getCreationTimeTags(sink));
    sink.setTsFileBatchSizeHistogram(tsFileBatchSizeHistogram);

    final Histogram tabletBatchTimeIntervalHistogram =
        metricService.getOrCreateHistogram(
            Metric.PIPE_INSERT_NODE_BATCH_TIME_COST.toString(),
            MetricLevel.IMPORTANT,
            getCreationTimeTags(sink));
    sink.setTabletBatchTimeIntervalHistogram(tabletBatchTimeIntervalHistogram);

    final Histogram tsFileBatchTimeIntervalHistogram =
        metricService.getOrCreateHistogram(
            Metric.PIPE_TSFILE_BATCH_TIME_COST.toString(),
            MetricLevel.IMPORTANT,
            getCreationTimeTags(sink));
    sink.setTsFileBatchTimeIntervalHistogram(tsFileBatchTimeIntervalHistogram);

    Histogram eventSizeHistogram =
        metricService.getOrCreateHistogram(
            Metric.PIPE_CONNECTOR_BATCH_SIZE.toString(), MetricLevel.IMPORTANT, getNameTags(sink));
    sink.setEventSizeHistogram(eventSizeHistogram);
  }

  @Override
  public synchronized void unbindFrom(final AbstractMetricService metricService) {
    // Keep the subtasks registered: they register only once, so a metric service restart
    // must be able to bind them again.
    // Synchronized with the (de)registrations, which may remove a registration being unbound.
    ImmutableSet.copyOf(sinkMap.keySet()).forEach(this::removeMetrics);
  }

  private void removeMetrics(final String taskID) {
    removeAutoGauge(taskID);
    removeRate(taskID);
    removeCounter(taskID);
    removeTimer(taskID);
    removeHistogram(taskID);
  }

  private void removeAutoGauge(final String taskID) {
    final PipeSinkSubtask sink = sinkMap.get(taskID);
    // Pending event count
    metricService.remove(
        MetricType.AUTO_GAUGE, Metric.UNTRANSFERRED_TABLET_COUNT.toString(), getIndexedTags(sink));
    metricService.remove(
        MetricType.AUTO_GAUGE, Metric.UNTRANSFERRED_TSFILE_COUNT.toString(), getIndexedTags(sink));
    metricService.remove(
        MetricType.AUTO_GAUGE,
        Metric.UNTRANSFERRED_HEARTBEAT_COUNT.toString(),
        getIndexedTags(sink));
    // Metrics related to IoTDBThriftAsyncSink
    metricService.remove(
        MetricType.AUTO_GAUGE,
        Metric.PIPE_ASYNC_CONNECTOR_RETRY_EVENT_QUEUE_SIZE.toString(),
        getIndexedTags(sink));
    metricService.remove(
        MetricType.AUTO_GAUGE, Metric.PIPE_PENDING_HANDLERS_SIZE.toString(), getIndexedTags(sink));
    // Metrics related to IoTDB sink
    metricService.remove(
        MetricType.AUTO_GAUGE,
        Metric.PIPE_TOTAL_UNCOMPRESSED_SIZE.toString(),
        getIndexedTags(sink));
    metricService.remove(
        MetricType.AUTO_GAUGE, Metric.PIPE_TOTAL_COMPRESSED_SIZE.toString(), getIndexedTags(sink));
  }

  private void removeRate(final String taskID) {
    final PipeSinkSubtask sink = sinkMap.get(taskID);
    // Transfer event rate
    metricService.remove(
        MetricType.RATE, Metric.PIPE_CONNECTOR_TABLET_TRANSFER.toString(), getIndexedTags(sink));
    metricService.remove(
        MetricType.RATE, Metric.PIPE_CONNECTOR_TSFILE_TRANSFER.toString(), getIndexedTags(sink));
    metricService.remove(
        MetricType.RATE, Metric.PIPE_CONNECTOR_HEARTBEAT_TRANSFER.toString(), getIndexedTags(sink));
    tabletRateMap.remove(taskID);
    tsFileRateMap.remove(taskID);
    pipeHeartbeatRateMap.remove(taskID);
  }

  private void removeTimer(final String taskID) {
    final PipeSinkSubtask sink = sinkMap.get(taskID);
    metricService.remove(
        MetricType.TIMER, Metric.PIPE_COMPRESSION_TIME.toString(), getCreationTimeTags(sink));
    compressionTimerMap.remove(taskID);
  }

  private void removeCounter(final String taskID) {
    final PipeSinkSubtask sink = sinkMap.get(taskID);
    metricService.remove(
        MetricType.COUNTER,
        Metric.PIPE_CONNECTOR_TABLET_POINT_COUNT.toString(),
        getIndexedTags(sink));
    metricService.remove(
        MetricType.COUNTER,
        Metric.PIPE_CONNECTOR_TSFILE_TRANSFER_SIZE.toString(),
        getIndexedTags(sink));
    tabletPointCountCounterMap.remove(taskID);
    tsFileTransferSizeCounterMap.remove(taskID);
  }

  private void removeHistogram(final String taskID) {
    final PipeSinkSubtask sink = sinkMap.get(taskID);
    metricService.remove(
        MetricType.HISTOGRAM,
        Metric.PIPE_INSERT_NODE_BATCH_SIZE.toString(),
        getCreationTimeTags(sink));
    metricService.remove(
        MetricType.HISTOGRAM, Metric.PIPE_TSFILE_BATCH_SIZE.toString(), getCreationTimeTags(sink));
    metricService.remove(
        MetricType.HISTOGRAM,
        Metric.PIPE_INSERT_NODE_BATCH_TIME_COST.toString(),
        getCreationTimeTags(sink));
    metricService.remove(
        MetricType.HISTOGRAM,
        Metric.PIPE_TSFILE_BATCH_TIME_COST.toString(),
        getCreationTimeTags(sink));

    metricService.remove(
        MetricType.HISTOGRAM, Metric.PIPE_CONNECTOR_BATCH_SIZE.toString(), getNameTags(sink));
  }

  //////////////////////////// register & deregister (pipe integration) ////////////////////////////

  public synchronized void register(final PipeSinkSubtask pipeSinkSubtask) {
    final String taskID = pipeSinkSubtask.getTaskID();
    sinkMap.putIfAbsent(taskID, pipeSinkSubtask);
    if (Objects.nonNull(metricService)) {
      createMetrics(taskID);
    }
  }

  public synchronized void deregister(final String taskID) {
    if (!sinkMap.containsKey(taskID)) {
      LOGGER.warn(
          DataNodePipeMessages.FAILED_TO_DEREGISTER_PIPE_DATA_REGION_SINK,
          getDisplayTaskID(taskID));
      return;
    }
    if (Objects.nonNull(metricService)) {
      removeMetrics(taskID);
    }
    sinkMap.remove(taskID);
  }

  public void markTabletEvent(final String taskID) {
    markTabletEvent(taskID, OptionalLong.empty());
  }

  public void markTabletEvent(final String taskID, final OptionalLong pointCount) {
    if (Objects.isNull(metricService)) {
      return;
    }
    final Rate rate = tabletRateMap.get(taskID);
    if (rate == null) {
      LOGGER.info(
          DataNodePipeMessages.FAILED_TO_MARK_PIPE_DATA_REGION_SINK, getDisplayTaskID(taskID));
      return;
    }
    rate.mark();
    if (pointCount.isPresent()) {
      final Counter pointCountCounter = tabletPointCountCounterMap.get(taskID);
      if (pointCountCounter != null) {
        pointCountCounter.inc(pointCount.getAsLong());
      }
    }
  }

  public void markTsFileEvent(final String taskID, final long fileSize) {
    markTsFileEvent(taskID, OptionalLong.of(fileSize));
  }

  public void markTsFileEvent(final String taskID) {
    markTsFileEvent(taskID, OptionalLong.empty());
  }

  private void markTsFileEvent(final String taskID, final OptionalLong fileSize) {
    if (Objects.isNull(metricService)) {
      return;
    }
    final Rate rate = tsFileRateMap.get(taskID);
    if (rate == null) {
      LOGGER.info(
          DataNodePipeMessages.FAILED_TO_MARK_PIPE_DATA_REGION_SINK_1, getDisplayTaskID(taskID));
      return;
    }
    rate.mark();
    if (fileSize.isPresent()) {
      final Counter fileSizeCounter = tsFileTransferSizeCounterMap.get(taskID);
      if (fileSizeCounter != null) {
        fileSizeCounter.inc(fileSize.getAsLong());
      }
    }
  }

  private String getDisplayTaskID(final String taskID) {
    final PipeSinkSubtask sink = sinkMap.get(taskID);
    return Objects.nonNull(sink) ? sink.getDisplayTaskID() : "unknown";
  }

  public void markPipeHeartbeatEvent(final String taskID) {
    if (Objects.isNull(metricService)) {
      return;
    }
    final Rate rate = pipeHeartbeatRateMap.get(taskID);
    if (rate == null) {
      // Do not warn for the schema region events
      return;
    }
    rate.mark();
  }

  public Timer getCompressionTimer(final String taskID) {
    return Objects.isNull(metricService) ? null : compressionTimerMap.get(taskID);
  }

  //////////////////////////// singleton ////////////////////////////

  private static class PipeSinkMetricsHolder {

    private static final PipeDataRegionSinkMetrics INSTANCE = new PipeDataRegionSinkMetrics();

    private PipeSinkMetricsHolder() {
      // Empty constructor
    }
  }

  public static PipeDataRegionSinkMetrics getInstance() {
    return PipeSinkMetricsHolder.INSTANCE;
  }

  private PipeDataRegionSinkMetrics() {
    // Empty constructor
  }
}
