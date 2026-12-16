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

package org.apache.iotdb.db.pipe.metric.schema;

import org.apache.iotdb.commons.service.metric.enums.Metric;
import org.apache.iotdb.commons.service.metric.enums.Tag;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.task.subtask.sink.PipeSinkSubtask;
import org.apache.iotdb.metrics.AbstractMetricService;
import org.apache.iotdb.metrics.metricsets.IMetricSet;
import org.apache.iotdb.metrics.type.Histogram;
import org.apache.iotdb.metrics.type.Rate;
import org.apache.iotdb.metrics.utils.MetricLevel;
import org.apache.iotdb.metrics.utils.MetricType;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class PipeSchemaRegionSinkMetrics implements IMetricSet {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeSchemaRegionSinkMetrics.class);

  @SuppressWarnings("java:S3077")
  private volatile AbstractMetricService metricService;

  private final ConcurrentMap<String, PipeSinkSubtask> sinkSubtaskMap = new ConcurrentHashMap<>();
  private final ConcurrentMap<String, Rate> schemaRateMap = new ConcurrentHashMap<>();

  //////////////////////////// bindTo & unbindFrom (metric framework) ////////////////////////////

  @Override
  public synchronized void bindTo(final AbstractMetricService metricService) {
    this.metricService = metricService;
    ImmutableSet.copyOf(sinkSubtaskMap.keySet()).forEach(this::createMetrics);
  }

  private void createMetrics(final String taskID) {
    createRate(taskID);
    createHistogram(taskID);
  }

  private static String[] getCreationTimeTags(final PipeSinkSubtask connector) {
    return connector.getPipeName() == null
        ? new String[] {
          Tag.NAME.toString(),
          connector.getMetricName(),
          Tag.CREATION_TIME.toString(),
          String.valueOf(connector.getCreationTime())
        }
        : new String[] {
          Tag.NAME.toString(),
          connector.getMetricName(),
          Tag.PIPE.toString(),
          connector.getPipeName(),
          Tag.CREATION_TIME.toString(),
          String.valueOf(connector.getCreationTime())
        };
  }

  private static String[] getNameTags(final PipeSinkSubtask connector) {
    return new String[] {
      Tag.NAME.toString(),
      connector.getMetricName(),
      Tag.TYPE.toString(),
      "schema_region_sink",
      Tag.PIPE.toString(),
      connector.getPipeName() == null
          ? PipeSinkSubtask.METRIC_TAG_NO_PIPE
          : connector.getPipeName(),
      Tag.REGION.toString(),
      PipeSinkSubtask.METRIC_TAG_SHARED_REGION,
      Tag.CREATION_TIME.toString(),
      String.valueOf(connector.getCreationTime())
    };
  }

  private void createRate(final String taskID) {
    final PipeSinkSubtask connector = sinkSubtaskMap.get(taskID);
    // Transfer event rate
    schemaRateMap.put(
        taskID,
        metricService.getOrCreateRate(
            Metric.PIPE_CONNECTOR_SCHEMA_TRANSFER.toString(),
            MetricLevel.IMPORTANT,
            getCreationTimeTags(connector)));
  }

  private void createHistogram(final String taskID) {
    final PipeSinkSubtask connector = sinkSubtaskMap.get(taskID);

    final Histogram schemaBatchSizeHistogram =
        metricService.getOrCreateHistogram(
            Metric.PIPE_SCHEMA_BATCH_SIZE.toString(),
            MetricLevel.IMPORTANT,
            getCreationTimeTags(connector));
    connector.setSchemaBatchSizeHistogram(schemaBatchSizeHistogram);

    final Histogram schemaBatchTimeIntervalHistogram =
        metricService.getOrCreateHistogram(
            Metric.PIPE_SCHEMA_BATCH_TIME_COST.toString(),
            MetricLevel.IMPORTANT,
            getCreationTimeTags(connector));
    connector.setSchemaBatchTimeIntervalHistogram(schemaBatchTimeIntervalHistogram);

    final Histogram schemaBatchEventSizeHistogram =
        metricService.getOrCreateHistogram(
            Metric.PIPE_CONNECTOR_BATCH_SIZE.toString(),
            MetricLevel.IMPORTANT,
            getNameTags(connector));
    connector.setEventSizeHistogram(schemaBatchEventSizeHistogram);
  }

  @Override
  public synchronized void unbindFrom(final AbstractMetricService metricService) {
    // Keep the subtasks registered: they register only once, so a metric service restart
    // must be able to bind them again.
    // Synchronized with the (de)registrations, which may remove a registration being unbound.
    ImmutableSet.copyOf(sinkSubtaskMap.keySet()).forEach(this::removeMetrics);
  }

  private void removeMetrics(final String taskID) {
    removeRate(taskID);
    removeHistogram(taskID);
  }

  private void removeRate(final String taskID) {
    final PipeSinkSubtask connector = sinkSubtaskMap.get(taskID);
    // Transfer event rate
    metricService.remove(
        MetricType.RATE,
        Metric.PIPE_CONNECTOR_SCHEMA_TRANSFER.toString(),
        getCreationTimeTags(connector));
    schemaRateMap.remove(taskID);
  }

  private void removeHistogram(final String taskID) {
    final PipeSinkSubtask connector = sinkSubtaskMap.get(taskID);
    metricService.remove(
        MetricType.HISTOGRAM,
        Metric.PIPE_SCHEMA_BATCH_SIZE.toString(),
        getCreationTimeTags(connector));
    metricService.remove(
        MetricType.HISTOGRAM,
        Metric.PIPE_SCHEMA_BATCH_TIME_COST.toString(),
        getCreationTimeTags(connector));
    metricService.remove(
        MetricType.HISTOGRAM, Metric.PIPE_CONNECTOR_BATCH_SIZE.toString(), getNameTags(connector));
  }

  //////////////////////////// Register & deregister (pipe integration) ////////////////////////////

  public synchronized void register(final PipeSinkSubtask pipeSinkSubtask) {
    final String taskID = pipeSinkSubtask.getTaskID();
    sinkSubtaskMap.putIfAbsent(taskID, pipeSinkSubtask);
    if (Objects.nonNull(metricService)) {
      createMetrics(taskID);
    }
  }

  public synchronized void deregister(final String taskID) {
    if (!sinkSubtaskMap.containsKey(taskID)) {
      LOGGER.warn(
          DataNodePipeMessages.FAILED_TO_DEREGISTER_PIPE_SCHEMA_REGION_CONNECTOR,
          getDisplayTaskID(taskID));
      return;
    }
    if (Objects.nonNull(metricService)) {
      removeMetrics(taskID);
    }
    sinkSubtaskMap.remove(taskID);
  }

  public void markSchemaEvent(final String taskID) {
    if (Objects.isNull(metricService)) {
      return;
    }
    final Rate rate = schemaRateMap.get(taskID);
    if (rate == null) {
      LOGGER.info(
          DataNodePipeMessages.FAILED_TO_MARK_PIPE_SCHEMA_REGION_WRITE, getDisplayTaskID(taskID));
      return;
    }
    rate.mark();
  }

  private String getDisplayTaskID(final String taskID) {
    final PipeSinkSubtask connector = sinkSubtaskMap.get(taskID);
    return Objects.nonNull(connector) ? connector.getDisplayTaskID() : "unknown";
  }

  //////////////////////////// singleton ////////////////////////////

  private static class PipeSchemaRegionSinkMetricsHolder {

    private static final PipeSchemaRegionSinkMetrics INSTANCE = new PipeSchemaRegionSinkMetrics();

    private PipeSchemaRegionSinkMetricsHolder() {
      // Empty constructor
    }
  }

  public static PipeSchemaRegionSinkMetrics getInstance() {
    return PipeSchemaRegionSinkMetricsHolder.INSTANCE;
  }

  private PipeSchemaRegionSinkMetrics() {
    // Empty constructor
  }
}
