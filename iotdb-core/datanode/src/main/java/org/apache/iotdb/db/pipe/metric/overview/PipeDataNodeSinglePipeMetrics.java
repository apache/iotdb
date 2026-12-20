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

import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.agent.task.progress.CommitterKey;
import org.apache.iotdb.commons.pipe.agent.task.progress.PipeEventCommitManager;
import org.apache.iotdb.commons.service.metric.enums.Metric;
import org.apache.iotdb.commons.service.metric.enums.Tag;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryBlockCategory;
import org.apache.iotdb.db.pipe.resource.tsfile.PipeTsFileResourceManager;
import org.apache.iotdb.db.pipe.source.dataregion.IoTDBDataRegionSource;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.PipeRealtimeDataRegionSource;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.assigner.PipeDataRegionAssigner;
import org.apache.iotdb.db.pipe.source.schemaregion.IoTDBSchemaRegionSource;
import org.apache.iotdb.metrics.AbstractMetricService;
import org.apache.iotdb.metrics.metricsets.IMetricSet;
import org.apache.iotdb.metrics.utils.MetricLevel;
import org.apache.iotdb.metrics.utils.MetricType;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableSet;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

public class PipeDataNodeSinglePipeMetrics implements IMetricSet {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeDataNodeSinglePipeMetrics.class);
  private static final String PARSER_MEMORY_TYPE = "parser";
  private static final String TABLET_MEMORY_TYPE = "tablet";

  @SuppressWarnings("java:S3077")
  private volatile AbstractMetricService metricService;

  public final Map<String, PipeDataNodeRemainingEventAndTimeOperator>
      remainingEventAndTimeOperatorMap = new ConcurrentHashMap<>();
  final Map<String, PipeDataNodeCompletionOperator> completionOperatorMap =
      new ConcurrentHashMap<>();

  //////////////////////////// bindTo & unbindFrom (metric framework) ////////////////////////////

  @Override
  public synchronized void bindTo(final AbstractMetricService metricService) {
    this.metricService = metricService;
    ImmutableSet.copyOf(remainingEventAndTimeOperatorMap.keySet()).forEach(this::createMetrics);
  }

  private void createMetrics(final String pipeID) {
    createAutoGauge(pipeID);
  }

  private void createAutoGauge(final String pipeID) {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        remainingEventAndTimeOperatorMap.get(pipeID);
    final String pipeTsFileResourcePipeName =
        PipeTsFileResourceManager.getPipeTsFileResourcePipeName(
            operator.getPipeName(), operator.getCreationTime());
    metricService.createAutoGauge(
        Metric.PIPE_DATANODE_REMAINING_EVENT_COUNT.toString(),
        MetricLevel.IMPORTANT,
        operator,
        PipeDataNodeRemainingEventAndTimeOperator::getRemainingNonHeartbeatEvents,
        Tag.NAME.toString(),
        operator.getPipeName(),
        Tag.CREATION_TIME.toString(),
        String.valueOf(operator.getCreationTime()));
    metricService.createAutoGauge(
        Metric.PIPE_DATANODE_REMAINING_TIME.toString(),
        MetricLevel.IMPORTANT,
        operator,
        PipeDataNodeRemainingEventAndTimeOperator::getRemainingTime,
        Tag.NAME.toString(),
        operator.getPipeName(),
        Tag.CREATION_TIME.toString(),
        String.valueOf(operator.getCreationTime()));

    final PipeDataNodeCompletionOperator completionOperator = completionOperatorMap.get(pipeID);
    if (completionOperator != null) {
      metricService.createAutoGauge(
          Metric.PIPE_DATANODE_COMPLETION_READY.toString(),
          MetricLevel.IMPORTANT,
          completionOperator,
          PipeDataNodeCompletionOperator::getCompletion,
          Tag.NAME.toString(),
          operator.getPipeName(),
          Tag.CREATION_TIME.toString(),
          String.valueOf(operator.getCreationTime()));
    }

    // Resources
    metricService.createAutoGauge(
        Metric.PIPE_FLOATING_MEMORY_USAGE.toString(),
        MetricLevel.IMPORTANT,
        PipeDataNodeAgent.task(),
        a -> a.getFloatingMemoryUsageInByte(operator.getPipeName(), operator.getCreationTime()),
        Tag.NAME.toString(),
        operator.getPipeName(),
        Tag.CREATION_TIME.toString(),
        String.valueOf(operator.getCreationTime()));
    metricService.createAutoGauge(
        Metric.PIPE_MEMORY_USAGE.toString(),
        MetricLevel.IMPORTANT,
        PipeDataNodeResourceManager.memory(),
        memoryManager ->
            memoryManager.getUsedMemorySizeInBytesByPipe(
                operator.getPipeName(), operator.getCreationTime(), PipeMemoryBlockCategory.PARSER),
        Tag.NAME.toString(),
        operator.getPipeName(),
        Tag.CREATION_TIME.toString(),
        String.valueOf(operator.getCreationTime()),
        Tag.TYPE.toString(),
        PARSER_MEMORY_TYPE);
    metricService.createAutoGauge(
        Metric.PIPE_MEMORY_USAGE.toString(),
        MetricLevel.IMPORTANT,
        PipeDataNodeResourceManager.memory(),
        memoryManager ->
            memoryManager.getUsedMemorySizeInBytesByPipe(
                operator.getPipeName(), operator.getCreationTime(), PipeMemoryBlockCategory.TABLET),
        Tag.NAME.toString(),
        operator.getPipeName(),
        Tag.CREATION_TIME.toString(),
        String.valueOf(operator.getCreationTime()),
        Tag.TYPE.toString(),
        TABLET_MEMORY_TYPE);
    metricService.createAutoGauge(
        Metric.PIPE_LINKED_TSFILE_COUNT.toString(),
        MetricLevel.IMPORTANT,
        PipeDataNodeResourceManager.tsfile(),
        a -> a.getLinkedTsFileCount(pipeTsFileResourcePipeName),
        Tag.NAME.toString(),
        operator.getPipeName(),
        Tag.CREATION_TIME.toString(),
        String.valueOf(operator.getCreationTime()));
    metricService.createAutoGauge(
        Metric.PIPE_LINKED_TSFILE_SIZE.toString(),
        MetricLevel.IMPORTANT,
        PipeDataNodeResourceManager.tsfile(),
        a -> a.getTotalLinkedTsFileSize(pipeTsFileResourcePipeName),
        Tag.NAME.toString(),
        operator.getPipeName(),
        Tag.CREATION_TIME.toString(),
        String.valueOf(operator.getCreationTime()));

    operator.setInsertNodeTransferTimer(
        metricService.getOrCreateTimer(
            Metric.PIPE_INSERT_NODE_EVENT_TRANSFER_TIME.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            operator.getPipeName()));

    operator.setTsFileTransferTimer(
        metricService.getOrCreateTimer(
            Metric.PIPE_TSFILE_EVENT_TRANSFER_TIME.toString(),
            MetricLevel.IMPORTANT,
            Tag.NAME.toString(),
            operator.getPipeName()));
  }

  @Override
  public synchronized void unbindFrom(final AbstractMetricService metricService) {
    // Keep the operators registered: they hold the states of the pipes and register only once, so
    // a metric service restart must be able to bind them again.
    // Synchronized with the (de)registrations, which may remove a registration being unbound.
    ImmutableSet.copyOf(remainingEventAndTimeOperatorMap.keySet()).forEach(this::removeMetrics);
  }

  private void removeMetrics(final String pipeID) {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        remainingEventAndTimeOperatorMap.get(pipeID);
    if (Objects.nonNull(operator) && Objects.nonNull(metricService)) {
      removeAutoGauge(operator);
    }
  }

  private void removeAutoGauge(final PipeDataNodeRemainingEventAndTimeOperator operator) {
    metricService.remove(
        MetricType.AUTO_GAUGE,
        Metric.PIPE_DATANODE_REMAINING_EVENT_COUNT.toString(),
        Tag.NAME.toString(),
        operator.getPipeName(),
        Tag.CREATION_TIME.toString(),
        String.valueOf(operator.getCreationTime()));
    metricService.remove(
        MetricType.AUTO_GAUGE,
        Metric.PIPE_DATANODE_REMAINING_TIME.toString(),
        Tag.NAME.toString(),
        operator.getPipeName(),
        Tag.CREATION_TIME.toString(),
        String.valueOf(operator.getCreationTime()));
    if (completionOperatorMap.containsKey(
        generatePipeID(operator.getPipeName(), operator.getCreationTime()))) {
      metricService.remove(
          MetricType.AUTO_GAUGE,
          Metric.PIPE_DATANODE_COMPLETION_READY.toString(),
          Tag.NAME.toString(),
          operator.getPipeName(),
          Tag.CREATION_TIME.toString(),
          String.valueOf(operator.getCreationTime()));
    }
    metricService.remove(
        MetricType.AUTO_GAUGE,
        Metric.PIPE_FLOATING_MEMORY_USAGE.toString(),
        Tag.NAME.toString(),
        operator.getPipeName(),
        Tag.CREATION_TIME.toString(),
        String.valueOf(operator.getCreationTime()));
    metricService.remove(
        MetricType.AUTO_GAUGE,
        Metric.PIPE_MEMORY_USAGE.toString(),
        Tag.NAME.toString(),
        operator.getPipeName(),
        Tag.CREATION_TIME.toString(),
        String.valueOf(operator.getCreationTime()),
        Tag.TYPE.toString(),
        PARSER_MEMORY_TYPE);
    metricService.remove(
        MetricType.AUTO_GAUGE,
        Metric.PIPE_MEMORY_USAGE.toString(),
        Tag.NAME.toString(),
        operator.getPipeName(),
        Tag.CREATION_TIME.toString(),
        String.valueOf(operator.getCreationTime()),
        Tag.TYPE.toString(),
        TABLET_MEMORY_TYPE);
    metricService.remove(
        MetricType.AUTO_GAUGE,
        Metric.PIPE_LINKED_TSFILE_COUNT.toString(),
        Tag.NAME.toString(),
        operator.getPipeName(),
        Tag.CREATION_TIME.toString(),
        String.valueOf(operator.getCreationTime()));
    metricService.remove(
        MetricType.AUTO_GAUGE,
        Metric.PIPE_LINKED_TSFILE_SIZE.toString(),
        Tag.NAME.toString(),
        operator.getPipeName(),
        Tag.CREATION_TIME.toString(),
        String.valueOf(operator.getCreationTime()));
    metricService.remove(
        MetricType.TIMER,
        Metric.PIPE_INSERT_NODE_EVENT_TRANSFER_TIME.toString(),
        Tag.NAME.toString(),
        operator.getPipeName());
    metricService.remove(
        MetricType.TIMER,
        Metric.PIPE_TSFILE_EVENT_TRANSFER_TIME.toString(),
        Tag.NAME.toString(),
        operator.getPipeName());
  }

  //////////////////////////// register & deregister (pipe integration) ////////////////////////////

  private static String generatePipeID(final String pipeName, final long creationTime) {
    return pipeName + "_" + creationTime;
  }

  private boolean isPipeAlive(final String pipeName, final long creationTime) {
    return PipeDataNodeAgent.task().isPipeAlive(pipeName, creationTime);
  }

  private PipeDataNodeRemainingEventAndTimeOperator getOrCreateOperatorIfPipeAlive(
      final String pipeName, final long creationTime) {
    final String pipeID = generatePipeID(pipeName, creationTime);
    PipeDataNodeRemainingEventAndTimeOperator operator =
        remainingEventAndTimeOperatorMap.get(pipeID);
    if (Objects.nonNull(operator)) {
      return operator;
    }

    // Serialize creation with deregistration so a late update cannot restore a removed operator.
    synchronized (this) {
      operator = remainingEventAndTimeOperatorMap.get(pipeID);
      if (Objects.nonNull(operator)) {
        return operator;
      }
      if (!isPipeAlive(pipeName, creationTime)) {
        return null;
      }
      return remainingEventAndTimeOperatorMap.computeIfAbsent(
          pipeID, key -> new PipeDataNodeRemainingEventAndTimeOperator(pipeName, creationTime));
    }
  }

  public synchronized void register(final IoTDBDataRegionSource source) {
    // The metric is global thus the regionId is omitted
    final String pipeID = generatePipeID(source.getPipeName(), source.getCreationTime());
    final PipeDataNodeRemainingEventAndTimeOperator remainingOperator =
        remainingEventAndTimeOperatorMap.computeIfAbsent(
            pipeID,
            k ->
                new PipeDataNodeRemainingEventAndTimeOperator(
                    source.getPipeName(), source.getCreationTime()));
    remainingOperator.register(source);
    final PipeDataNodeCompletionOperator completionOperator =
        completionOperatorMap.computeIfAbsent(
            pipeID,
            k ->
                new PipeDataNodeCompletionOperator(
                    () -> remainingOperator.getRemainingNonHeartbeatEvents() == 0,
                    () ->
                        PipeDataNodeAgent.task()
                            .getPipeCompletionSnapshot(
                                source.getPipeName(), source.getCreationTime())));
    if (source.getRealtimeSourceForCompletion() != null) {
      completionOperator.registerDataRegionSource(source.getRealtimeSourceForCompletion());
    }
    if (Objects.nonNull(metricService)) {
      createMetrics(pipeID);
    }
  }

  public void register(
      final PipeRealtimeDataRegionSource source, final PipeDataRegionAssigner assigner) {
    final String pipeID = source.getPipeName() + "_" + source.getCreationTime();
    final PipeDataNodeCompletionOperator operator = completionOperatorMap.get(pipeID);
    if (operator != null) {
      operator.register(source, assigner);
    }
  }

  public void deregister(final IoTDBDataRegionSource source) {
    final String pipeID = source.getPipeName() + "_" + source.getCreationTime();
    final PipeDataNodeRemainingEventAndTimeOperator remainingOperator =
        remainingEventAndTimeOperatorMap.get(pipeID);
    if (remainingOperator != null) {
      remainingOperator.deregister(source);
    }

    final PipeDataNodeCompletionOperator operator = completionOperatorMap.get(pipeID);
    if (operator != null && source.getRealtimeSourceForCompletion() != null) {
      operator.deregisterDataRegionSource(source.getRealtimeSourceForCompletion());
    }
  }

  public void deregister(
      final PipeRealtimeDataRegionSource source, final PipeDataRegionAssigner assigner) {
    final PipeDataNodeCompletionOperator operator =
        completionOperatorMap.get(source.getPipeName() + "_" + source.getCreationTime());
    if (operator != null) {
      operator.deregister(source, assigner);
    }
  }

  public void markDataRegionCompleted(
      final String pipeName,
      final long creationTime,
      final int dataRegionId,
      final PipeTaskMeta pipeTaskMeta,
      final long assignerEpoch,
      final long generation,
      final long sourceId,
      final CommitterKey committerKey) {
    final PipeDataNodeCompletionOperator operator =
        completionOperatorMap.get(pipeName + "_" + creationTime);
    if (operator != null) {
      operator.markCompleted(
          dataRegionId, pipeTaskMeta, assignerEpoch, generation, sourceId, committerKey);
    }
  }

  public void markDataRegionCompletionInvalid(
      final String pipeName,
      final long creationTime,
      final int dataRegionId,
      final PipeTaskMeta pipeTaskMeta,
      final long sourceId) {
    final PipeDataNodeCompletionOperator operator =
        completionOperatorMap.get(pipeName + "_" + creationTime);
    if (operator != null) {
      operator.markInvalid(dataRegionId, pipeTaskMeta, sourceId);
    }
  }

  public synchronized void register(final IoTDBSchemaRegionSource source) {
    // The metric is global thus the regionId is omitted
    final String pipeID = generatePipeID(source.getPipeName(), source.getCreationTime());
    remainingEventAndTimeOperatorMap
        .computeIfAbsent(
            pipeID,
            k ->
                new PipeDataNodeRemainingEventAndTimeOperator(
                    source.getPipeName(), source.getCreationTime()))
        .register(source);
    if (Objects.nonNull(metricService)) {
      createMetrics(pipeID);
    }
  }

  public void increaseInsertNodeEventCount(final String pipeName, final long creationTime) {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        getOrCreateOperatorIfPipeAlive(pipeName, creationTime);
    if (Objects.nonNull(operator)) {
      operator.increaseInsertNodeEventCount();
    }
  }

  public void decreaseInsertNodeEventCount(
      final String pipeName, final long creationTime, final long transferTime) {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        remainingEventAndTimeOperatorMap.get(generatePipeID(pipeName, creationTime));
    if (Objects.isNull(operator)) {
      return;
    }

    operator.decreaseInsertNodeEventCount();

    if (transferTime > 0) {
      operator.getInsertNodeTransferTimer().update(transferTime, TimeUnit.NANOSECONDS);
    }
  }

  public void increaseDeletionEventCount(final String pipeName, final long creationTime) {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        getOrCreateOperatorIfPipeAlive(pipeName, creationTime);
    if (Objects.nonNull(operator)) {
      operator.increaseDeletionEventCount();
    }
  }

  public void decreaseDeletionEventCount(final String pipeName, final long creationTime) {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        remainingEventAndTimeOperatorMap.get(generatePipeID(pipeName, creationTime));
    if (Objects.nonNull(operator)) {
      operator.decreaseDeletionEventCount();
    }
  }

  public void updateInsertNodeTransferTimer(
      final String pipeName, final long creationTime, final long transferTime) {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        remainingEventAndTimeOperatorMap.get(generatePipeID(pipeName, creationTime));
    if (Objects.nonNull(operator) && transferTime > 0) {
      operator.getInsertNodeTransferTimer().update(transferTime, TimeUnit.NANOSECONDS);
    }
  }

  public void increaseRawTabletEventCount(final String pipeName, final long creationTime) {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        getOrCreateOperatorIfPipeAlive(pipeName, creationTime);
    if (Objects.nonNull(operator)) {
      operator.increaseRawTabletEventCount();
    }
  }

  public void decreaseRawTabletEventCount(final String pipeName, final long creationTime) {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        remainingEventAndTimeOperatorMap.get(generatePipeID(pipeName, creationTime));
    if (Objects.nonNull(operator)) {
      operator.decreaseRawTabletEventCount();
    }
  }

  public void increaseTsFileEventCount(final String pipeName, final long creationTime) {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        getOrCreateOperatorIfPipeAlive(pipeName, creationTime);
    if (Objects.nonNull(operator)) {
      operator.increaseTsFileEventCount();
    }
  }

  public void decreaseTsFileEventCount(
      final String pipeName, final long creationTime, final long transferTime) {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        remainingEventAndTimeOperatorMap.get(generatePipeID(pipeName, creationTime));
    if (Objects.isNull(operator)) {
      return;
    }

    operator.decreaseTsFileEventCount();

    if (transferTime > 0) {
      operator.getTsFileTransferTimer().update(transferTime, TimeUnit.NANOSECONDS);
    }
  }

  public void updateTsFileTransferTimer(
      final String pipeName, final long creationTime, final long transferTime) {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        remainingEventAndTimeOperatorMap.get(generatePipeID(pipeName, creationTime));
    if (Objects.nonNull(operator) && transferTime > 0) {
      operator.getTsFileTransferTimer().update(transferTime, TimeUnit.NANOSECONDS);
    }
  }

  public void increaseHeartbeatEventCount(final String pipeName, final long creationTime) {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        getOrCreateOperatorIfPipeAlive(pipeName, creationTime);
    if (Objects.nonNull(operator)) {
      operator.increaseHeartbeatEventCount();
    }
  }

  public void decreaseHeartbeatEventCount(final String pipeName, final long creationTime) {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        remainingEventAndTimeOperatorMap.get(generatePipeID(pipeName, creationTime));
    if (Objects.nonNull(operator)) {
      operator.decreaseHeartbeatEventCount();
    }
  }

  public void thawRate(final String pipeID) {
    if (!remainingEventAndTimeOperatorMap.containsKey(pipeID)) {
      // In dataNode, the "thawRate" may be called when there are no subtasks, and we call
      // "startPipe".
      // We thaw it later in "startPipeTask".
      return;
    }
    remainingEventAndTimeOperatorMap.get(pipeID).thawRate(true);
  }

  public void freezeRate(final String pipeID) {
    if (!remainingEventAndTimeOperatorMap.containsKey(pipeID)) {
      // In dataNode, the "freezeRate" may be called when there are no subtasks, and we call
      // "stopPipe" after calling "startPipe".
      // We do nothing because in that case the rate is not thawed initially
      return;
    }
    remainingEventAndTimeOperatorMap.get(pipeID).freezeRate(true);
  }

  public synchronized void deregister(final String pipeID) {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        remainingEventAndTimeOperatorMap.remove(pipeID);
    if (Objects.isNull(operator)) {
      LOGGER.warn(DataNodePipeMessages.FAILED_TO_DEREGISTER_PIPE_REMAINING_EVENT_AND, pipeID);
      completionOperatorMap.remove(pipeID);
      return;
    }
    if (Objects.nonNull(metricService)) {
      removeAutoGauge(operator);
    }
    completionOperatorMap.remove(pipeID);
  }

  public void markRegionCommit(final String pipeID, final boolean isDataRegion) {
    if (Objects.isNull(metricService)) {
      return;
    }
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        remainingEventAndTimeOperatorMap.get(pipeID);
    if (Objects.isNull(operator)) {
      LOGGER.warn(
          DataNodePipeMessages.FAILED_TO_MARK_PIPE_REGION_COMMIT_REMAININGEVENTANDTIMEOPERATOR,
          pipeID);
      return;
    }

    if (isDataRegion) {
      operator.markDataRegionCommit();
    } else {
      operator.markSchemaRegionCommit();
    }
  }

  public void markTsFileCollectInvocationCount(
      final String pipeID, final long collectInvocationCount) {
    if (Objects.isNull(metricService)) {
      return;
    }
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        remainingEventAndTimeOperatorMap.get(pipeID);
    if (Objects.isNull(operator)) {
      return;
    }

    operator.markTsFileCollectInvocationCount(collectInvocationCount);
  }

  //////////////////////////// Show pipes ////////////////////////////

  public Pair<Long, Double> getRemainingEventAndTime(
      final String pipeName, final long creationTime) {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        remainingEventAndTimeOperatorMap.get(generatePipeID(pipeName, creationTime));
    if (Objects.isNull(operator)) {
      return new Pair<>(0L, 0.0);
    }
    return new Pair<>(operator.getRemainingNonHeartbeatEvents(), operator.getRemainingTime());
  }

  //////////////////////////// singleton ////////////////////////////

  private static class PipeDataNodeSinglePipeMetricsHolder {

    private static final PipeDataNodeSinglePipeMetrics INSTANCE =
        new PipeDataNodeSinglePipeMetrics();

    private PipeDataNodeSinglePipeMetricsHolder() {
      // Empty constructor
    }
  }

  public static PipeDataNodeSinglePipeMetrics getInstance() {
    return PipeDataNodeSinglePipeMetricsHolder.INSTANCE;
  }

  private PipeDataNodeSinglePipeMetrics() {
    PipeEventCommitManager.getInstance().setCommitRateMarker(this::markRegionCommit);
  }
}
