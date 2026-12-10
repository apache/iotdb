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

import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.resource.ref.PipePhantomReferenceManager;
import org.apache.iotdb.commons.service.metric.enums.Metric;
import org.apache.iotdb.commons.service.metric.enums.Tag;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryManager;
import org.apache.iotdb.metrics.AbstractMetricService;
import org.apache.iotdb.metrics.impl.DoNothingMetricManager;
import org.apache.iotdb.metrics.metricsets.IMetricSet;
import org.apache.iotdb.metrics.type.Counter;
import org.apache.iotdb.metrics.type.Timer;
import org.apache.iotdb.metrics.utils.MetricLevel;
import org.apache.iotdb.metrics.utils.MetricType;

import org.apache.tsfile.common.constant.TsFileConstant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public class PipeResourceMetrics implements IMetricSet {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeResourceMetrics.class);

  private static final String PIPE_USED_MEMORY = "PipeUsedMemory";
  private static final String PIPE_USED_FLOATING_MEMORY = "PipeUsedFloatingMemory";

  private static final String PIPE_TABLET_USED_MEMORY = "PipeTabletUsedMemory";

  private static final String PIPE_TS_FILE_USED_MEMORY = "PipeTsFileUsedMemory";

  private static final String PIPE_TOTAL_MEMORY = "PipeTotalMemory";

  private static final long PENDING_TSFILE_SIZE_REFRESH_INTERVAL_NANOS =
      TimeUnit.MINUTES.toNanos(1);

  private final AtomicReference<PendingTsFileSizeCache> pendingTsFileSizeCache =
      new AtomicReference<>(new PendingTsFileSizeCache(0, 0, false));
  private final AtomicBoolean pendingTsFileSizeRefreshInProgress = new AtomicBoolean();

  private Counter diskIOCounter = DoNothingMetricManager.DO_NOTHING_COUNTER;
  private volatile Counter tsFileParserAdmissionRejectCounter =
      DoNothingMetricManager.DO_NOTHING_COUNTER;

  public enum TsFileParserAdmissionRejectReason {
    CAP("cap"),
    MEMORY("memory"),
    FAIRNESS("fairness");

    private final String tag;

    TsFileParserAdmissionRejectReason(final String tag) {
      this.tag = tag;
    }
  }

  // Replaced as a whole on bind/unbind; the published map is never modified.
  private final AtomicReference<Map<TsFileParserAdmissionRejectReason, Counter>>
      tsFileParserAdmissionRejectCounters = new AtomicReference<>(Collections.emptyMap());
  private volatile Counter tsFileParserAdmissionYieldCounter =
      DoNothingMetricManager.DO_NOTHING_COUNTER;
  private volatile Timer tsFileParserAdmissionWaitTimer = DoNothingMetricManager.DO_NOTHING_TIMER;
  private static final String PIPE_FLOATING_MEMORY = "PipeFloatingMemory";

  //////////////////////////// bindTo & unbindFrom (metric framework) ////////////////////////////

  @Override
  public void bindTo(final AbstractMetricService metricService) {
    resetPendingTsFileSizeCache();
    // pipe memory related
    metricService.createAutoGauge(
        Metric.PIPE_MEM.toString(),
        MetricLevel.IMPORTANT,
        PipeDataNodeResourceManager.memory(),
        PipeMemoryManager::getUsedMemorySizeInBytes,
        Tag.NAME.toString(),
        PIPE_USED_MEMORY);
    metricService.createAutoGauge(
        Metric.PIPE_MEM.toString(),
        MetricLevel.IMPORTANT,
        PipeDataNodeResourceManager.memory(),
        PipeMemoryManager::getUsedMemorySizeInBytesOfTablets,
        Tag.NAME.toString(),
        PIPE_TABLET_USED_MEMORY);
    metricService.createAutoGauge(
        Metric.PIPE_MEM.toString(),
        MetricLevel.IMPORTANT,
        PipeDataNodeResourceManager.memory(),
        PipeMemoryManager::getUsedMemorySizeInBytesOfTsFiles,
        Tag.NAME.toString(),
        PIPE_TS_FILE_USED_MEMORY);
    metricService.createAutoGauge(
        Metric.PIPE_MEM.toString(),
        MetricLevel.IMPORTANT,
        PipeDataNodeResourceManager.memory(),
        PipeMemoryManager::getTotalNonFloatingMemorySizeInBytes,
        Tag.NAME.toString(),
        PIPE_TOTAL_MEMORY);
    metricService.createAutoGauge(
        Metric.PIPE_MEM.toString(),
        MetricLevel.IMPORTANT,
        PipeDataNodeResourceManager.memory(),
        o -> PipeDataNodeResourceManager.memory().getTotalFloatingMemorySizeInBytes(),
        Tag.NAME.toString(),
        PIPE_FLOATING_MEMORY);
    metricService.createAutoGauge(
        Metric.PIPE_MEM.toString(),
        MetricLevel.IMPORTANT,
        PipeDataNodeResourceManager.memory(),
        o -> PipeDataNodeAgent.task().getAllFloatingMemoryUsageInByte(),
        Tag.NAME.toString(),
        PIPE_USED_FLOATING_MEMORY);
    // phantom reference count
    metricService.createAutoGauge(
        Metric.PIPE_PHANTOM_REFERENCE_COUNT.toString(),
        MetricLevel.IMPORTANT,
        PipeDataNodeResourceManager.ref(),
        PipePhantomReferenceManager::getPhantomReferenceCount);
    metricService.createAutoGauge(
        Metric.PIPE_PENDING_TSFILE_SIZE.toString(),
        MetricLevel.IMPORTANT,
        PipeDataNodeResourceManager.tsfile(),
        ignored -> getPendingTsFileSize());
    // tsFile send rate
    diskIOCounter =
        metricService.getOrCreateCounter(
            Metric.PIPE_TSFILE_SEND_DISK_IO.toString(), MetricLevel.IMPORTANT);
    final Map<TsFileParserAdmissionRejectReason, Counter> rejectCounters =
        new EnumMap<>(TsFileParserAdmissionRejectReason.class);
    tsFileParserAdmissionRejectCounter =
        metricService.getOrCreateCounter(
            Metric.PIPE_TSFILE_PARSER_ADMISSION_REJECT.toString(), MetricLevel.IMPORTANT);
    for (final TsFileParserAdmissionRejectReason reason :
        TsFileParserAdmissionRejectReason.values()) {
      rejectCounters.put(
          reason,
          metricService.getOrCreateCounter(
              Metric.PIPE_TSFILE_PARSER_ADMISSION_REJECT_REASON.toString(),
              MetricLevel.IMPORTANT,
              Tag.REASON.toString(),
              reason.tag));
    }
    tsFileParserAdmissionRejectCounters.set(Collections.unmodifiableMap(rejectCounters));
    tsFileParserAdmissionYieldCounter =
        metricService.getOrCreateCounter(
            Metric.PIPE_TSFILE_PARSER_ADMISSION_YIELD.toString(), MetricLevel.IMPORTANT);
    tsFileParserAdmissionWaitTimer =
        metricService.getOrCreateTimer(
            Metric.PIPE_TSFILE_PARSER_ADMISSION_WAIT.toString(), MetricLevel.IMPORTANT);
    metricService.createAutoGauge(
        Metric.PIPE_TSFILE_PARSER_IN_FLIGHT.toString(),
        MetricLevel.IMPORTANT,
        PipeDataNodeResourceManager.memory(),
        PipeMemoryManager::getReservedTsFileParserCount);
    metricService.createAutoGauge(
        Metric.PIPE_TSFILE_PARSER_WAITING.toString(),
        MetricLevel.IMPORTANT,
        PipeDataNodeResourceManager.memory(),
        PipeMemoryManager::getWaitingTsFileParserCount);
  }

  @Override
  public void unbindFrom(final AbstractMetricService metricService) {
    // pipe memory related
    metricService.remove(
        MetricType.AUTO_GAUGE, Metric.PIPE_MEM.toString(), Tag.NAME.toString(), PIPE_USED_MEMORY);
    metricService.remove(
        MetricType.AUTO_GAUGE,
        Metric.PIPE_MEM.toString(),
        Tag.NAME.toString(),
        PIPE_TABLET_USED_MEMORY);
    metricService.remove(
        MetricType.AUTO_GAUGE,
        Metric.PIPE_MEM.toString(),
        Tag.NAME.toString(),
        PIPE_TS_FILE_USED_MEMORY);
    metricService.remove(
        MetricType.AUTO_GAUGE, Metric.PIPE_MEM.toString(), Tag.NAME.toString(), PIPE_TOTAL_MEMORY);
    metricService.remove(
        MetricType.AUTO_GAUGE,
        Metric.PIPE_MEM.toString(),
        Tag.NAME.toString(),
        PIPE_FLOATING_MEMORY);
    metricService.remove(
        MetricType.AUTO_GAUGE,
        Metric.PIPE_MEM.toString(),
        Tag.NAME.toString(),
        PIPE_USED_FLOATING_MEMORY);
    // resource reference count
    metricService.remove(MetricType.AUTO_GAUGE, Metric.PIPE_LINKED_TSFILE_COUNT.toString());
    metricService.remove(MetricType.AUTO_GAUGE, Metric.PIPE_LINKED_TSFILE_SIZE.toString());
    // phantom reference count
    metricService.remove(MetricType.AUTO_GAUGE, Metric.PIPE_PHANTOM_REFERENCE_COUNT.toString());
    metricService.remove(MetricType.AUTO_GAUGE, Metric.PIPE_PENDING_TSFILE_SIZE.toString());

    metricService.remove(MetricType.COUNTER, Metric.PIPE_TSFILE_SEND_DISK_IO.toString());
    metricService.remove(MetricType.COUNTER, Metric.PIPE_TSFILE_PARSER_ADMISSION_REJECT.toString());
    for (final TsFileParserAdmissionRejectReason reason :
        TsFileParserAdmissionRejectReason.values()) {
      metricService.remove(
          MetricType.COUNTER,
          Metric.PIPE_TSFILE_PARSER_ADMISSION_REJECT_REASON.toString(),
          Tag.REASON.toString(),
          reason.tag);
    }
    metricService.remove(MetricType.COUNTER, Metric.PIPE_TSFILE_PARSER_ADMISSION_YIELD.toString());
    metricService.remove(MetricType.TIMER, Metric.PIPE_TSFILE_PARSER_ADMISSION_WAIT.toString());
    metricService.remove(MetricType.AUTO_GAUGE, Metric.PIPE_TSFILE_PARSER_IN_FLIGHT.toString());
    metricService.remove(MetricType.AUTO_GAUGE, Metric.PIPE_TSFILE_PARSER_WAITING.toString());
    tsFileParserAdmissionRejectCounters.set(Collections.emptyMap());
    tsFileParserAdmissionRejectCounter = DoNothingMetricManager.DO_NOTHING_COUNTER;
    tsFileParserAdmissionYieldCounter = DoNothingMetricManager.DO_NOTHING_COUNTER;
    tsFileParserAdmissionWaitTimer = DoNothingMetricManager.DO_NOTHING_TIMER;
  }

  public void recordDiskIO(final long bytes) {
    diskIOCounter.inc(bytes);
  }

  public void recordTsFileParserAdmissionReject(final TsFileParserAdmissionRejectReason reason) {
    tsFileParserAdmissionRejectCounter.inc();
    tsFileParserAdmissionRejectCounters
        .get()
        .getOrDefault(reason, DoNothingMetricManager.DO_NOTHING_COUNTER)
        .inc();
  }

  public void recordTsFileParserAdmissionYield() {
    tsFileParserAdmissionYieldCounter.inc();
  }

  public void recordTsFileParserAdmissionWait(final long waitTimeInNanos) {
    tsFileParserAdmissionWaitTimer.update(waitTimeInNanos, TimeUnit.NANOSECONDS);
  }

  private long getPendingTsFileSize() {
    final long currentTimeNanos = System.nanoTime();
    final PendingTsFileSizeCache cache = pendingTsFileSizeCache.get();
    if (!cache.initialized()
        || currentTimeNanos - cache.updatedAtNanos()
            >= PENDING_TSFILE_SIZE_REFRESH_INTERVAL_NANOS) {
      refreshPendingTsFileSizeCache(cache);
    }
    return cache.size();
  }

  private void refreshPendingTsFileSizeCache(final PendingTsFileSizeCache cache) {
    if (!pendingTsFileSizeRefreshInProgress.compareAndSet(false, true)) {
      return;
    }

    try {
      final String[] localDataDirs = IoTDBDescriptor.getInstance().getConfig().getLocalDataDirs();
      final String pipeHardlinkBaseDirName = PipeConfig.getInstance().getPipeHardlinkBaseDirName();
      final String pipeHardlinkTsFileDirName =
          PipeConfig.getInstance().getPipeHardlinkTsFileDirName();
      CompletableFuture.runAsync(
              () -> {
                final long pendingTsFileSize =
                    calculatePendingTsFileSize(
                        localDataDirs, pipeHardlinkBaseDirName, pipeHardlinkTsFileDirName);
                pendingTsFileSizeCache.compareAndSet(
                    cache, new PendingTsFileSizeCache(pendingTsFileSize, System.nanoTime(), true));
              })
          .whenComplete(
              (ignored, failure) -> {
                pendingTsFileSizeRefreshInProgress.set(false);
                if (failure != null) {
                  LOGGER.warn(
                      DataNodePipeMessages
                          .LOG_FAILED_TO_REFRESH_THE_PENDING_PIPE_TSFILE_SIZE_METRIC_ASYNCHRONOUSLY_DD521070,
                      failure);
                }
              });
    } catch (final RuntimeException e) {
      pendingTsFileSizeRefreshInProgress.set(false);
      LOGGER.warn(
          DataNodePipeMessages
              .LOG_FAILED_TO_REFRESH_THE_PENDING_PIPE_TSFILE_SIZE_METRIC_ASYNCHRONOUSLY_DD521070,
          e);
    }
  }

  private void resetPendingTsFileSizeCache() {
    pendingTsFileSizeCache.set(new PendingTsFileSizeCache(0, 0, false));
  }

  static long calculatePendingTsFileSize(
      final String[] localDataDirs,
      final String pipeHardlinkBaseDirName,
      final String pipeHardlinkTsFileDirName) {
    final long[] pendingTsFileSize = {0};
    final Set<Path> visitedPipeTsFileDirs = new HashSet<>();
    for (final String localDataDir : localDataDirs) {
      final Path pipeTsFileDir =
          Path.of(localDataDir, pipeHardlinkBaseDirName, pipeHardlinkTsFileDirName);
      if (!Files.isDirectory(pipeTsFileDir)) {
        continue;
      }
      try {
        if (!visitedPipeTsFileDirs.add(pipeTsFileDir.toRealPath())) {
          continue;
        }
        Files.walkFileTree(
            pipeTsFileDir,
            new SimpleFileVisitor<Path>() {
              @Override
              public FileVisitResult visitFile(
                  final Path file, final BasicFileAttributes attributes) {
                if (attributes.isRegularFile()
                    && file.getFileName().toString().endsWith(TsFileConstant.TSFILE_SUFFIX)) {
                  pendingTsFileSize[0] += attributes.size();
                }
                return FileVisitResult.CONTINUE;
              }

              @Override
              public FileVisitResult visitFileFailed(final Path file, final IOException exception) {
                return FileVisitResult.CONTINUE;
              }
            });
      } catch (final IOException ignored) {
        continue;
      }
    }
    return pendingTsFileSize[0];
  }

  private record PendingTsFileSizeCache(long size, long updatedAtNanos, boolean initialized) {}

  //////////////////////////// singleton ////////////////////////////

  private static class PipeResourceMetricsHolder {

    private static final PipeResourceMetrics INSTANCE = new PipeResourceMetrics();

    private PipeResourceMetricsHolder() {
      // empty constructor
    }
  }

  public static PipeResourceMetrics getInstance() {
    return PipeResourceMetrics.PipeResourceMetricsHolder.INSTANCE;
  }

  private PipeResourceMetrics() {
    // empty constructor
  }
}
