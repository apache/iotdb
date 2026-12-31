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

package org.apache.iotdb.db.pipe.metric.sink;

import org.apache.iotdb.commons.service.metric.enums.Metric;
import org.apache.iotdb.commons.service.metric.enums.Tag;
import org.apache.iotdb.db.pipe.agent.task.subtask.sink.PipeSinkSubtask;
import org.apache.iotdb.metrics.AbstractMetricService;
import org.apache.iotdb.metrics.impl.DoNothingMetricManager;
import org.apache.iotdb.metrics.type.Rate;
import org.apache.iotdb.metrics.utils.MetricLevel;
import org.apache.iotdb.metrics.utils.MetricType;

import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.when;

public class PipeDataRegionSinkMetricsTest {

  @Test
  public void testMarkTransferPointCountAndTsFileSize() throws Exception {
    final String taskId = "data-region-sink-task";
    final PipeSinkSubtask subtask = Mockito.mock(PipeSinkSubtask.class);
    when(subtask.getTaskID()).thenReturn(taskId);
    when(subtask.getPipeName()).thenReturn("pipe");
    when(subtask.getMetricName()).thenReturn(PipeSinkSubtask.SINK_METRIC_NAME);
    when(subtask.getMetricRegionId()).thenReturn(null);
    when(subtask.getCreationTime()).thenReturn(1L);
    when(subtask.getSinkIndex()).thenReturn(0);

    final AbstractMetricService metricService =
        Mockito.mock(AbstractMetricService.class, Mockito.RETURNS_MOCKS);

    final Constructor<PipeDataRegionSinkMetrics> constructor =
        PipeDataRegionSinkMetrics.class.getDeclaredConstructor();
    constructor.setAccessible(true);
    final PipeDataRegionSinkMetrics metrics = constructor.newInstance();
    metrics.register(subtask);
    metrics.bindTo(metricService);

    final Rate tabletPointCountRate = getRate(metrics, "tabletPointCountRateMap", taskId);
    final Rate tsFileTransferSizeRate = getRate(metrics, "tsFileTransferSizeRateMap", taskId);
    final Rate tabletRate = getRate(metrics, "tabletRateMap", taskId);
    metrics.markTabletEvent(taskId, () -> OptionalLong.of(42));
    metrics.markTabletEvent(taskId, OptionalLong.empty());
    metrics.markTsFileEvent(taskId, 1024);

    Mockito.verify(tabletPointCountRate).mark(42);
    Mockito.verify(tabletPointCountRate, Mockito.times(1)).mark(Mockito.anyLong());
    Mockito.verify(tabletPointCountRate, Mockito.never()).mark();
    Mockito.verify(tabletRate, Mockito.times(2)).mark();
    Mockito.verify(tsFileTransferSizeRate).mark(1024);
    Mockito.verify(tsFileTransferSizeRate, Mockito.never()).mark();
    Mockito.verify(metricService)
        .getOrCreateRate(
            Metric.PIPE_CONNECTOR_TABLET_POINT_COUNT.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            PipeSinkSubtask.SINK_METRIC_NAME,
            Tag.PIPE.toString(),
            "pipe",
            Tag.REGION.toString(),
            PipeSinkSubtask.METRIC_TAG_SHARED_REGION,
            Tag.INDEX.toString(),
            "0",
            Tag.CREATION_TIME.toString(),
            "1");
    Mockito.verify(metricService)
        .getOrCreateRate(
            Metric.PIPE_CONNECTOR_TSFILE_TRANSFER_SIZE.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            PipeSinkSubtask.SINK_METRIC_NAME,
            Tag.PIPE.toString(),
            "pipe",
            Tag.REGION.toString(),
            PipeSinkSubtask.METRIC_TAG_SHARED_REGION,
            Tag.INDEX.toString(),
            "0",
            Tag.CREATION_TIME.toString(),
            "1");
    metrics.deregister(taskId);
    Mockito.verify(metricService)
        .remove(
            MetricType.RATE,
            Metric.PIPE_CONNECTOR_TABLET_POINT_COUNT.toString(),
            Tag.NAME.toString(),
            PipeSinkSubtask.SINK_METRIC_NAME,
            Tag.PIPE.toString(),
            "pipe",
            Tag.REGION.toString(),
            PipeSinkSubtask.METRIC_TAG_SHARED_REGION,
            Tag.INDEX.toString(),
            "0",
            Tag.CREATION_TIME.toString(),
            "1");
    Mockito.verify(metricService)
        .remove(
            MetricType.RATE,
            Metric.PIPE_CONNECTOR_TSFILE_TRANSFER_SIZE.toString(),
            Tag.NAME.toString(),
            PipeSinkSubtask.SINK_METRIC_NAME,
            Tag.PIPE.toString(),
            "pipe",
            Tag.REGION.toString(),
            PipeSinkSubtask.METRIC_TAG_SHARED_REGION,
            Tag.INDEX.toString(),
            "0",
            Tag.CREATION_TIME.toString(),
            "1");
  }

  private Rate getRate(
      final PipeDataRegionSinkMetrics metrics, final String fieldName, final String taskId)
      throws Exception {
    final Field rateMapField = PipeDataRegionSinkMetrics.class.getDeclaredField(fieldName);
    rateMapField.setAccessible(true);
    return (Rate) ((Map<?, ?>) rateMapField.get(metrics)).get(taskId);
  }

  @SuppressWarnings("unchecked")
  private void setRate(
      final PipeDataRegionSinkMetrics metrics,
      final String fieldName,
      final String taskId,
      final Rate rate)
      throws Exception {
    final Field rateMapField = PipeDataRegionSinkMetrics.class.getDeclaredField(fieldName);
    rateMapField.setAccessible(true);
    ((Map<String, Rate>) rateMapField.get(metrics)).put(taskId, rate);
  }

  @Test
  public void testTabletPointCountSupplierIsSkippedWhenMetricsAreUnavailable() throws Exception {
    final Constructor<PipeDataRegionSinkMetrics> constructor =
        PipeDataRegionSinkMetrics.class.getDeclaredConstructor();
    constructor.setAccessible(true);
    final PipeDataRegionSinkMetrics metrics = constructor.newInstance();
    final AtomicBoolean pointCountRequested = new AtomicBoolean();

    metrics.markTabletEvent(
        "task",
        () -> {
          pointCountRequested.set(true);
          return OptionalLong.of(42);
        });
    Assert.assertFalse(pointCountRequested.get());

    metrics.bindTo(Mockito.mock(AbstractMetricService.class, Mockito.RETURNS_MOCKS));
    metrics.markTabletEvent(
        "unregistered-task",
        () -> {
          pointCountRequested.set(true);
          return OptionalLong.of(42);
        });
    Assert.assertFalse(pointCountRequested.get());

    final Rate tabletRate = Mockito.mock(Rate.class);
    setRate(metrics, "tabletRateMap", "task", tabletRate);
    setRate(metrics, "tabletPointCountRateMap", "task", DoNothingMetricManager.DO_NOTHING_RATE);
    metrics.markTabletEvent(
        "task",
        () -> {
          pointCountRequested.set(true);
          return OptionalLong.of(42);
        });
    Assert.assertFalse(pointCountRequested.get());
    Mockito.verify(tabletRate).mark();
  }

  @Test
  public void testDeregisterWaitsForBind() throws Exception {
    final String taskId = "data-region-sink-task";
    final CountDownLatch bindEntered = new CountDownLatch(1);
    final CountDownLatch continueBind = new CountDownLatch(1);
    final AtomicBoolean blockBindOnce = new AtomicBoolean(true);
    final PipeSinkSubtask subtask = Mockito.mock(PipeSinkSubtask.class);
    when(subtask.getTaskID()).thenReturn(taskId);
    when(subtask.getPipeName())
        .thenAnswer(
            invocation -> {
              if (blockBindOnce.compareAndSet(true, false)) {
                bindEntered.countDown();
                continueBind.await();
              }
              return "pipe";
            });
    when(subtask.getAttributeSortedString()).thenReturn("data_sink.password=plain-text-password");
    when(subtask.getMetricName()).thenReturn(PipeSinkSubtask.SINK_METRIC_NAME);
    when(subtask.getMetricRegionId()).thenReturn(null);
    when(subtask.getCreationTime()).thenReturn(1L);
    when(subtask.getSinkIndex()).thenReturn(0);

    final AbstractMetricService metricService =
        Mockito.mock(AbstractMetricService.class, Mockito.RETURNS_MOCKS);

    final Constructor<PipeDataRegionSinkMetrics> constructor =
        PipeDataRegionSinkMetrics.class.getDeclaredConstructor();
    constructor.setAccessible(true);
    final PipeDataRegionSinkMetrics metrics = constructor.newInstance();
    metrics.register(subtask);

    final ExecutorService executor = Executors.newFixedThreadPool(2);
    final Future<?> bindFuture = executor.submit(() -> metrics.bindTo(metricService));
    try {
      Assert.assertTrue(bindEntered.await(30, TimeUnit.SECONDS));
      final AtomicReference<Thread> deregisterThread = new AtomicReference<>();
      final Future<?> deregisterFuture =
          executor.submit(
              () -> {
                deregisterThread.set(Thread.currentThread());
                metrics.deregister(taskId);
              });
      try {
        await()
            .atMost(30, TimeUnit.SECONDS)
            .until(
                () ->
                    deregisterFuture.isDone()
                        || (deregisterThread.get() != null
                            && deregisterThread.get().getState() == Thread.State.BLOCKED));
        Assert.assertFalse(
            "Deregistration must wait until metric binding completes", deregisterFuture.isDone());
      } finally {
        continueBind.countDown();
      }

      bindFuture.get(30, TimeUnit.SECONDS);
      deregisterFuture.get(30, TimeUnit.SECONDS);
      Mockito.verify(subtask, Mockito.atLeastOnce()).getMetricName();
      Mockito.verify(subtask, Mockito.never()).getAttributeDisplayString();
      Mockito.verify(subtask, Mockito.never()).getAttributeSortedString();
      Mockito.verify(metricService, Mockito.atLeastOnce())
          .getOrCreateRate(
              Mockito.eq(Metric.PIPE_CONNECTOR_TABLET_TRANSFER.toString()),
              Mockito.eq(MetricLevel.IMPORTANT),
              Mockito.eq(Tag.NAME.toString()),
              Mockito.eq(PipeSinkSubtask.SINK_METRIC_NAME),
              Mockito.eq(Tag.PIPE.toString()),
              Mockito.eq("pipe"),
              Mockito.eq(Tag.REGION.toString()),
              Mockito.eq(PipeSinkSubtask.METRIC_TAG_SHARED_REGION),
              Mockito.eq(Tag.INDEX.toString()),
              Mockito.eq("0"),
              Mockito.eq(Tag.CREATION_TIME.toString()),
              Mockito.eq("1"));
      Mockito.verify(metricService)
          .remove(
              MetricType.RATE,
              Metric.PIPE_CONNECTOR_TABLET_TRANSFER.toString(),
              Tag.NAME.toString(),
              PipeSinkSubtask.SINK_METRIC_NAME,
              Tag.PIPE.toString(),
              "pipe",
              Tag.REGION.toString(),
              PipeSinkSubtask.METRIC_TAG_SHARED_REGION,
              Tag.INDEX.toString(),
              "0",
              Tag.CREATION_TIME.toString(),
              "1");
    } finally {
      continueBind.countDown();
      executor.shutdownNow();
      Assert.assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testRegionSpecificSinkTagsAreUniqueAndRemoved() throws Exception {
    final PipeSinkSubtask firstSubtask = Mockito.mock(PipeSinkSubtask.class);
    when(firstSubtask.getTaskID()).thenReturn("region-10-task");
    when(firstSubtask.getPipeName()).thenReturn("pipe");
    when(firstSubtask.getMetricName()).thenReturn(PipeSinkSubtask.SINK_METRIC_NAME);
    when(firstSubtask.getMetricRegionId()).thenReturn(10);
    when(firstSubtask.getCreationTime()).thenReturn(1L);
    when(firstSubtask.getSinkIndex()).thenReturn(0);

    final PipeSinkSubtask secondSubtask = Mockito.mock(PipeSinkSubtask.class);
    when(secondSubtask.getTaskID()).thenReturn("region-11-task");
    when(secondSubtask.getPipeName()).thenReturn("pipe");
    when(secondSubtask.getMetricName()).thenReturn(PipeSinkSubtask.SINK_METRIC_NAME);
    when(secondSubtask.getMetricRegionId()).thenReturn(11);
    when(secondSubtask.getCreationTime()).thenReturn(1L);
    when(secondSubtask.getSinkIndex()).thenReturn(0);

    final AbstractMetricService metricService =
        Mockito.mock(AbstractMetricService.class, Mockito.RETURNS_MOCKS);
    final Constructor<PipeDataRegionSinkMetrics> constructor =
        PipeDataRegionSinkMetrics.class.getDeclaredConstructor();
    constructor.setAccessible(true);
    final PipeDataRegionSinkMetrics metrics = constructor.newInstance();
    metrics.bindTo(metricService);

    metrics.register(firstSubtask);
    metrics.register(secondSubtask);
    metrics.deregister(firstSubtask.getTaskID());
    metrics.deregister(secondSubtask.getTaskID());

    Mockito.verify(metricService)
        .getOrCreateRate(
            Mockito.eq(Metric.PIPE_CONNECTOR_TABLET_TRANSFER.toString()),
            Mockito.eq(MetricLevel.IMPORTANT),
            Mockito.eq(Tag.NAME.toString()),
            Mockito.eq(PipeSinkSubtask.SINK_METRIC_NAME),
            Mockito.eq(Tag.PIPE.toString()),
            Mockito.eq("pipe"),
            Mockito.eq(Tag.REGION.toString()),
            Mockito.eq("10"),
            Mockito.eq(Tag.INDEX.toString()),
            Mockito.eq("0"),
            Mockito.eq(Tag.CREATION_TIME.toString()),
            Mockito.eq("1"));
    Mockito.verify(metricService)
        .getOrCreateRate(
            Mockito.eq(Metric.PIPE_CONNECTOR_TABLET_TRANSFER.toString()),
            Mockito.eq(MetricLevel.IMPORTANT),
            Mockito.eq(Tag.NAME.toString()),
            Mockito.eq(PipeSinkSubtask.SINK_METRIC_NAME),
            Mockito.eq(Tag.PIPE.toString()),
            Mockito.eq("pipe"),
            Mockito.eq(Tag.REGION.toString()),
            Mockito.eq("11"),
            Mockito.eq(Tag.INDEX.toString()),
            Mockito.eq("0"),
            Mockito.eq(Tag.CREATION_TIME.toString()),
            Mockito.eq("1"));
    Mockito.verify(metricService)
        .remove(
            MetricType.RATE,
            Metric.PIPE_CONNECTOR_TABLET_TRANSFER.toString(),
            Tag.NAME.toString(),
            PipeSinkSubtask.SINK_METRIC_NAME,
            Tag.PIPE.toString(),
            "pipe",
            Tag.REGION.toString(),
            "10",
            Tag.INDEX.toString(),
            "0",
            Tag.CREATION_TIME.toString(),
            "1");
    Mockito.verify(metricService)
        .getOrCreateHistogram(
            Mockito.eq(Metric.PIPE_CONNECTOR_BATCH_SIZE.toString()),
            Mockito.eq(MetricLevel.IMPORTANT),
            Mockito.eq(Tag.NAME.toString()),
            Mockito.eq(PipeSinkSubtask.SINK_METRIC_NAME),
            Mockito.eq(Tag.TYPE.toString()),
            Mockito.eq("data_region_sink"),
            Mockito.eq(Tag.PIPE.toString()),
            Mockito.eq("pipe"),
            Mockito.eq(Tag.REGION.toString()),
            Mockito.eq("10"),
            Mockito.eq(Tag.CREATION_TIME.toString()),
            Mockito.eq("1"));
    Mockito.verify(metricService)
        .getOrCreateHistogram(
            Mockito.eq(Metric.PIPE_CONNECTOR_BATCH_SIZE.toString()),
            Mockito.eq(MetricLevel.IMPORTANT),
            Mockito.eq(Tag.NAME.toString()),
            Mockito.eq(PipeSinkSubtask.SINK_METRIC_NAME),
            Mockito.eq(Tag.TYPE.toString()),
            Mockito.eq("data_region_sink"),
            Mockito.eq(Tag.PIPE.toString()),
            Mockito.eq("pipe"),
            Mockito.eq(Tag.REGION.toString()),
            Mockito.eq("11"),
            Mockito.eq(Tag.CREATION_TIME.toString()),
            Mockito.eq("1"));
    Mockito.verify(metricService)
        .remove(
            MetricType.HISTOGRAM,
            Metric.PIPE_CONNECTOR_BATCH_SIZE.toString(),
            Tag.NAME.toString(),
            PipeSinkSubtask.SINK_METRIC_NAME,
            Tag.TYPE.toString(),
            "data_region_sink",
            Tag.PIPE.toString(),
            "pipe",
            Tag.REGION.toString(),
            "10",
            Tag.CREATION_TIME.toString(),
            "1");
    Mockito.verify(metricService)
        .remove(
            MetricType.HISTOGRAM,
            Metric.PIPE_CONNECTOR_BATCH_SIZE.toString(),
            Tag.NAME.toString(),
            PipeSinkSubtask.SINK_METRIC_NAME,
            Tag.TYPE.toString(),
            "data_region_sink",
            Tag.PIPE.toString(),
            "pipe",
            Tag.REGION.toString(),
            "11",
            Tag.CREATION_TIME.toString(),
            "1");
    Mockito.verify(metricService)
        .remove(
            MetricType.RATE,
            Metric.PIPE_CONNECTOR_TABLET_TRANSFER.toString(),
            Tag.NAME.toString(),
            PipeSinkSubtask.SINK_METRIC_NAME,
            Tag.PIPE.toString(),
            "pipe",
            Tag.REGION.toString(),
            "11",
            Tag.INDEX.toString(),
            "0",
            Tag.CREATION_TIME.toString(),
            "1");
  }
}
