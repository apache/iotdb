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

package org.apache.iotdb.db.pipe.agent.task;

import org.apache.iotdb.common.rpc.thrift.TPipeHeartbeatResp;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.concurrent.IoTThreadFactory;
import org.apache.iotdb.commons.concurrent.ThreadName;
import org.apache.iotdb.commons.concurrent.threadpool.WrappedThreadPoolExecutor;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.consensus.SchemaRegionId;
import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.MetaProgressIndex;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeException;
import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.agent.task.PipeTask;
import org.apache.iotdb.commons.pipe.agent.task.PipeTaskAgent;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStatus;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTemporaryMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTemporaryMetaInAgent;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeType;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.resource.log.PipeLogger;
import org.apache.iotdb.consensus.exception.ConsensusException;
import org.apache.iotdb.consensus.pipe.consensuspipe.ConsensusPipeName;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.consensus.SchemaRegionConsensusImpl;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.agent.task.builder.PipeDataNodeBuilder;
import org.apache.iotdb.db.pipe.agent.task.builder.PipeDataNodeTaskBuilder;
import org.apache.iotdb.db.pipe.metric.overview.PipeDataNodeSinglePipeMetrics;
import org.apache.iotdb.db.pipe.metric.overview.PipeTsFileToTabletsMetrics;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryManager;
import org.apache.iotdb.db.pipe.resource.tsfile.PipeTsFileResourceManager;
import org.apache.iotdb.db.pipe.source.dataregion.DataRegionListeningFilter;
import org.apache.iotdb.db.pipe.source.dataregion.IoTDBDataRegionSource;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.PipeRealtimeDataRegionSource;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.listener.PipeInsertionDataNodeListener;
import org.apache.iotdb.db.pipe.source.schemaregion.IoTDBSchemaRegionSource;
import org.apache.iotdb.db.pipe.source.schemaregion.SchemaRegionListeningFilter;
import org.apache.iotdb.db.pipe.source.schemaregion.SchemaRegionListeningQueue;
import org.apache.iotdb.db.protocol.client.ConfigNodeClient;
import org.apache.iotdb.db.protocol.client.ConfigNodeClientManager;
import org.apache.iotdb.db.protocol.client.ConfigNodeInfo;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.pipe.PipeOperateSchemaQueueNode;
import org.apache.iotdb.db.schemaengine.SchemaEngine;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.subscription.agent.SubscriptionAgent;
import org.apache.iotdb.mpp.rpc.thrift.TDataNodeHeartbeatResp;
import org.apache.iotdb.mpp.rpc.thrift.TPipeHeartbeatReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushPipeMetaRespExceptionMessage;
import org.apache.iotdb.pipe.api.PipeExtractor;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;

import com.google.common.collect.ImmutableMap;
import org.apache.thrift.TException;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_ENABLE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODE_QUERY_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODE_SNAPSHOT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_REALTIME_ENABLE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_REALTIME_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_HISTORY_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_MODE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_REALTIME_ENABLE_KEY;

public class PipeDataNodeTaskAgent extends PipeTaskAgent {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeDataNodeTaskAgent.class);

  protected static final IoTDBConfig CONFIG = IoTDBDescriptor.getInstance().getConfig();

  private final ExecutorService pipeExecutor =
      new WrappedThreadPoolExecutor(
          0,
          IoTDBDescriptor.getInstance().getConfig().getPipeTaskThreadCount(),
          0L,
          TimeUnit.SECONDS,
          new ArrayBlockingQueue<>(
              IoTDBDescriptor.getInstance().getConfig().getPipeTaskThreadCount()),
          new IoTThreadFactory(ThreadName.PIPE_PARALLEL_EXECUTION_POOL.getName()),
          ThreadName.PIPE_PARALLEL_EXECUTION_POOL.getName(),
          new ThreadPoolExecutor.CallerRunsPolicy());

  ////////////////////////// Pipe Task Management Entry //////////////////////////

  @Override
  protected boolean isShutdown() {
    return PipeDataNodeAgent.runtime().isShutdown();
  }

  @Override
  protected boolean isPipeDataInsertionEnabled(final PipeStaticMeta pipeStaticMeta) {
    return PipeDataNodeAgent.isPipeDataInsertionEnabled(pipeStaticMeta.getExtractorParameters());
  }

  @Override
  protected Map<Integer, PipeTask> buildPipeTasks(final PipeMeta pipeMetaFromConfigNode)
      throws IllegalPathException {
    return new PipeDataNodeBuilder(pipeMetaFromConfigNode).build();
  }

  ///////////////////////// Manage by regionGroupId /////////////////////////

  @Override
  protected void createPipeTask(
      final int consensusGroupId,
      final PipeStaticMeta pipeStaticMeta,
      final PipeTaskMeta pipeTaskMeta)
      throws IllegalPathException {
    if (pipeTaskMeta.getLeaderNodeId() == CONFIG.getDataNodeId()) {
      final PipeParameters sourceParameters = pipeStaticMeta.getExtractorParameters();
      final DataRegionId dataRegionId = new DataRegionId(consensusGroupId);
      final boolean needConstructDataRegionTask =
          StorageEngine.getInstance().getAllDataRegionIds().contains(dataRegionId)
              && DataRegionListeningFilter.shouldDataRegionBeListened(
                  sourceParameters, dataRegionId);
      final boolean needConstructSchemaRegionTask =
          SchemaEngine.getInstance()
                  .getAllSchemaRegionIds()
                  .contains(new SchemaRegionId(consensusGroupId))
              && !SchemaRegionListeningFilter.parseListeningPlanTypeSet(sourceParameters).isEmpty();

      // Advance the extractor parameters parsing logic to avoid creating un-relevant pipeTasks
      if (PipeRuntimeMeta.isSourceExternal(consensusGroupId)
          || needConstructDataRegionTask
          || needConstructSchemaRegionTask) {
        calculateMemoryUsage(
            pipeStaticMeta, Collections.singletonList(new Pair<>(consensusGroupId, pipeTaskMeta)));

        final PipeDataNodeTask pipeTask =
            new PipeDataNodeTaskBuilder(pipeStaticMeta, consensusGroupId, pipeTaskMeta).build();
        pipeTask.create();
        pipeTaskManager.addPipeTask(pipeStaticMeta, consensusGroupId, pipeTask);
      }
    }

    pipeMetaKeeper
        .getPipeMeta(pipeStaticMeta.getPipeName())
        .getRuntimeMeta()
        .getConsensusGroupId2TaskMetaMap()
        .put(consensusGroupId, pipeTaskMeta);
  }

  @Override
  public List<TPushPipeMetaRespExceptionMessage> handlePipeMetaChangesInternal(
      final List<PipeMeta> pipeMetaListFromCoordinator) {
    // Do nothing if the node is removing or removed
    if (isShutdown()) {
      return Collections.emptyList();
    }

    carryOverLocalProgressIndexForAlter(pipeMetaListFromCoordinator);

    final List<TPushPipeMetaRespExceptionMessage> exceptionMessages =
        super.handlePipeMetaChangesInternal(pipeMetaListFromCoordinator);

    try {
      final Set<Integer> validSchemaRegionIds =
          clearSchemaRegionListeningQueueIfNecessary(pipeMetaListFromCoordinator);
      closeSchemaRegionListeningQueueIfNecessary(validSchemaRegionIds, exceptionMessages);
    } catch (final Exception e) {
      LOGGER.warn(
          "Failed to clear/close the schema region listening queue, because {}. Will wait until success or the region's state machine is stopped.",
          e.getMessage());
      // Do not use null pipe name to retain the field "required" to be compatible with the lower
      // versions
      exceptionMessages.add(
          new TPushPipeMetaRespExceptionMessage("", e.getMessage(), System.currentTimeMillis()));
    }

    return exceptionMessages;
  }

  /**
   * Carry the committed progress of an old local task into an altered task when it is safe to do
   * so. The old task is dropped before the new task is created, therefore this must run before
   * {@link PipeTaskAgent#handlePipeMetaChangesInternal(List)} starts applying the metadata list.
   *
   * <p>We deliberately only carry progress when the old and new task stay on this DataNode and
   * their realtime-only modes are unchanged. Mode changes have explicit progress semantics in the
   * ConfigNode metadata (for example, realtime-only to historical resets to {@code
   * MinimumProgressIndex}), and leader changes must use the coordinator checkpoint because the old
   * task is not local to the new leader.
   */
  private void carryOverLocalProgressIndexForAlter(
      final List<PipeMeta> pipeMetaListFromCoordinator) {
    for (final PipeMeta droppedPipeMeta : pipeMetaListFromCoordinator) {
      if (droppedPipeMeta.getRuntimeMeta().getStatus().get() != PipeStatus.DROPPED) {
        continue;
      }

      final PipeStaticMeta oldStaticMeta = droppedPipeMeta.getStaticMeta();
      final PipeMeta localOldPipeMeta = pipeMetaKeeper.getPipeMeta(oldStaticMeta.getPipeName());
      if (localOldPipeMeta == null) {
        continue;
      }

      for (final PipeMeta updatedPipeMeta : pipeMetaListFromCoordinator) {
        if (updatedPipeMeta == droppedPipeMeta
            || updatedPipeMeta.getRuntimeMeta().getStatus().get() == PipeStatus.DROPPED
            || !oldStaticMeta.getPipeName().equals(updatedPipeMeta.getStaticMeta().getPipeName())) {
          continue;
        }

        carryOverLocalProgressIndexForAlter(
            oldStaticMeta,
            localOldPipeMeta,
            updatedPipeMeta,
            CONFIG.getDataNodeId(),
            (staticMeta, consensusGroupId) ->
                pipeTaskManager.getPipeTask(staticMeta, consensusGroupId) != null);
      }
    }
  }

  static void carryOverLocalProgressIndexForAlter(
      final PipeStaticMeta oldStaticMeta,
      final PipeMeta localOldPipeMeta,
      final PipeMeta updatedPipeMeta,
      final int localNodeId,
      final BiPredicate<PipeStaticMeta, Integer> localTaskExists) {
    final PipeStaticMeta updatedStaticMeta = updatedPipeMeta.getStaticMeta();

    // A mode change has an explicit cutover/reset meaning in ConfigNode. In particular, a
    // realtime-only -> historical alter must retain MinimumProgressIndex to scan old files.
    if (PipeTaskAgent.isRealtimeOnlyPipe(oldStaticMeta.getExtractorParameters())
        != PipeTaskAgent.isRealtimeOnlyPipe(updatedStaticMeta.getExtractorParameters())) {
      return;
    }

    final Map<Integer, PipeTaskMeta> localTaskMetaMap =
        localOldPipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap();
    final Map<Integer, PipeTaskMeta> updatedTaskMetaMap =
        updatedPipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap();

    for (final Map.Entry<Integer, PipeTaskMeta> entry : updatedTaskMetaMap.entrySet()) {
      final int consensusGroupId = entry.getKey();
      final PipeTaskMeta updatedTaskMeta = entry.getValue();
      final PipeTaskMeta localTaskMeta = localTaskMetaMap.get(consensusGroupId);

      // Only the old task's actual leader owns an authoritative local checkpoint. Requiring the
      // new task to stay on the same node also avoids losing the checkpoint during leader change.
      if (localTaskMeta == null
          || localTaskMeta.getLeaderNodeId() != localNodeId
          || updatedTaskMeta.getLeaderNodeId() != localNodeId
          || !localTaskExists.test(oldStaticMeta, consensusGroupId)) {
        continue;
      }

      updatedTaskMeta.updateProgressIndex(localTaskMeta.getProgressIndex());
    }
  }

  private Set<Integer> clearSchemaRegionListeningQueueIfNecessary(
      final List<PipeMeta> pipeMetaListFromCoordinator) throws IllegalPathException {
    final Map<Integer, Long> schemaRegionId2ListeningQueueNewFirstIndex = new HashMap<>();

    // Check each pipe
    for (final PipeMeta pipeMetaFromCoordinator : pipeMetaListFromCoordinator) {
      if (SchemaRegionListeningFilter.parseListeningPlanTypeSet(
              pipeMetaFromCoordinator.getStaticMeta().getExtractorParameters())
          .isEmpty()) {
        continue;
      }

      // Check each schema region in a pipe
      final Map<Integer, PipeTaskMeta> groupId2TaskMetaMap =
          pipeMetaFromCoordinator.getRuntimeMeta().getConsensusGroupId2TaskMetaMap();
      for (final SchemaRegionId regionId : SchemaEngine.getInstance().getAllSchemaRegionIds()) {
        final int id = regionId.getId();
        final PipeTaskMeta pipeTaskMeta = groupId2TaskMetaMap.get(id);
        if (pipeTaskMeta == null) {
          continue;
        }

        final ProgressIndex progressIndex = pipeTaskMeta.getProgressIndex();
        final Optional<MetaProgressIndex> metaProgressIndex =
            Objects.isNull(progressIndex)
                ? Optional.empty()
                : progressIndex.getProgressIndexByType(MetaProgressIndex.class);
        if (metaProgressIndex.isPresent()) {
          if (metaProgressIndex.get().getIndex() + 1
              < schemaRegionId2ListeningQueueNewFirstIndex.getOrDefault(id, Long.MAX_VALUE)) {
            schemaRegionId2ListeningQueueNewFirstIndex.put(
                id, metaProgressIndex.get().getIndex() + 1);
          }
        } else {
          // Do not clear "minimumProgressIndex"s related queues to avoid clearing
          // the queue when there are schema tasks just started and transferring
          schemaRegionId2ListeningQueueNewFirstIndex.put(id, 0L);
        }
      }
    }

    schemaRegionId2ListeningQueueNewFirstIndex.forEach(
        (schemaRegionId, listeningQueueNewFirstIndex) -> {
          final SchemaRegionListeningQueue listeningQueue =
              PipeDataNodeAgent.runtime()
                  .schemaListenerIfPresent(new SchemaRegionId(schemaRegionId));
          if (listeningQueue != null) {
            listeningQueue.removeBefore(listeningQueueNewFirstIndex);
          }
        });

    return schemaRegionId2ListeningQueueNewFirstIndex.keySet();
  }

  private void closeSchemaRegionListeningQueueIfNecessary(
      final Set<Integer> validSchemaRegionIds,
      final List<TPushPipeMetaRespExceptionMessage> exceptionMessages) {
    if (!exceptionMessages.isEmpty()) {
      return;
    }

    PipeDataNodeAgent.runtime().listeningSchemaRegionIds().stream()
        .filter(
            schemaRegionId ->
                !validSchemaRegionIds.contains(schemaRegionId.getId())
                    && PipeDataNodeAgent.runtime().isSchemaLeaderReady(schemaRegionId))
        .forEach(
            schemaRegionId -> {
              try {
                SchemaRegionConsensusImpl.getInstance()
                    .write(
                        schemaRegionId, new PipeOperateSchemaQueueNode(new PlanNodeId(""), false));
              } catch (final ConsensusException e) {
                throw new PipeException(
                    "Failed to close listening queue for SchemaRegion "
                        + schemaRegionId
                        + ", because "
                        + e.getMessage(),
                    e);
              }
            });
  }

  @Override
  protected void thawRate(final String pipeName, final long creationTime) {
    PipeDataNodeSinglePipeMetrics.getInstance().thawRate(pipeName + "_" + creationTime);
  }

  @Override
  protected void freezeRate(final String pipeName, final long creationTime) {
    PipeDataNodeSinglePipeMetrics.getInstance().freezeRate(pipeName + "_" + creationTime);
  }

  @Override
  protected boolean dropPipe(final String pipeName, final long creationTime) {
    final String pipeTsFileResourcePipeName =
        PipeTsFileResourceManager.getPipeTsFileResourcePipeName(pipeName, creationTime);
    PipeDataNodeResourceManager.tsfile().markPipeTsFileDirUnderDeletion(pipeTsFileResourcePipeName);

    if (!super.dropPipe(pipeName, creationTime)) {
      PipeDataNodeResourceManager.tsfile()
          .unmarkPipeTsFileDirUnderDeletion(pipeTsFileResourcePipeName);
      return false;
    }

    final String taskId = pipeName + "_" + creationTime;
    PipeTsFileToTabletsMetrics.getInstance().deregister(taskId);
    PipeDataNodeSinglePipeMetrics.getInstance().deregister(taskId);
    PipeDataNodeResourceManager.tsfile().cleanPipeTsFileDir(pipeTsFileResourcePipeName);

    return true;
  }

  @Override
  protected boolean dropPipe(final String pipeName) {
    // Get the pipe meta first because it is removed after super#dropPipe(pipeName)
    final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);
    final String pipeTsFileResourcePipeName =
        Objects.isNull(pipeMeta)
            ? null
            : PipeTsFileResourceManager.getPipeTsFileResourcePipeName(
                pipeName, pipeMeta.getStaticMeta().getCreationTime());
    if (Objects.nonNull(pipeTsFileResourcePipeName)) {
      PipeDataNodeResourceManager.tsfile()
          .markPipeTsFileDirUnderDeletion(pipeTsFileResourcePipeName);
    }

    // Record whether there are pipe tasks before dropping the pipe
    final boolean hasPipeTasks;
    if (Objects.nonNull(pipeMeta)) {
      final Map<Integer, PipeTask> pipeTaskMap =
          pipeTaskManager.getPipeTasks(pipeMeta.getStaticMeta());
      hasPipeTasks = Objects.nonNull(pipeTaskMap) && !pipeTaskMap.isEmpty();
    } else {
      hasPipeTasks = false;
    }

    if (!super.dropPipe(pipeName)) {
      if (Objects.nonNull(pipeTsFileResourcePipeName)) {
        PipeDataNodeResourceManager.tsfile()
            .unmarkPipeTsFileDirUnderDeletion(pipeTsFileResourcePipeName);
      }
      return false;
    }

    if (Objects.nonNull(pipeMeta)) {
      final long creationTime = pipeMeta.getStaticMeta().getCreationTime();
      final String taskId = pipeName + "_" + creationTime;
      PipeTsFileToTabletsMetrics.getInstance().deregister(taskId);
      PipeDataNodeSinglePipeMetrics.getInstance().deregister(taskId);
      PipeDataNodeResourceManager.tsfile().cleanPipeTsFileDir(pipeTsFileResourcePipeName);
      // When the pipe contains no pipe tasks, there is no corresponding prefetching queue for the
      // subscribed pipe, so the subscription needs to be manually marked as completed.
      if (!hasPipeTasks && PipeStaticMeta.isSubscriptionPipe(pipeName)) {
        final String topicName =
            pipeMeta
                .getStaticMeta()
                .getConnectorParameters()
                .getString(PipeSinkConstant.SINK_TOPIC_KEY);
        final String consumerGroupId =
            pipeMeta
                .getStaticMeta()
                .getConnectorParameters()
                .getString(PipeSinkConstant.SINK_CONSUMER_GROUP_KEY);
        SubscriptionAgent.broker().updateCompletedTopicNames(consumerGroupId, topicName);
      }
    }

    return true;
  }

  public void stopAllPipesWithCriticalExceptionAndTrackException(
      final PipeTaskMeta pipeTaskMeta, final PipeRuntimeException pipeRuntimeException) {
    super.stopAllPipesWithCriticalException(
        CONFIG.getDataNodeId(), pipeTaskMeta, pipeRuntimeException);
  }

  public void stopAllPipesWithCriticalExceptionAndTrackException(
      final String pipeName,
      final long creationTime,
      final PipeTaskMeta pipeTaskMeta,
      final PipeRuntimeException pipeRuntimeException) {
    super.stopAllPipesWithCriticalException(
        CONFIG.getDataNodeId(), pipeName, creationTime, pipeTaskMeta, pipeRuntimeException);
  }

  ///////////////////////// Heartbeat /////////////////////////

  public void collectPipeMetaList(final TDataNodeHeartbeatResp resp) throws TException {
    if (!tryReadLockWithTimeOutInMs(
        CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS() * 2L / 3)) {
      return;
    }
    try {
      collectPipeMetaListInternal(resp);
    } finally {
      releaseReadLock();
    }
  }

  private void collectPipeMetaListInternal(final TDataNodeHeartbeatResp resp) throws TException {
    // Do nothing if data node is removing or removed, or request does not need pipe meta list
    if (PipeDataNodeAgent.runtime().isShutdown()) {
      return;
    }
    final Optional<Logger> logger =
        PipeDataNodeResourceManager.log()
            .schedule(
                PipeDataNodeTaskAgent.class,
                PipeConfig.getInstance().getPipeMetaReportMaxLogNumPerRound(),
                PipeConfig.getInstance().getPipeMetaReportMaxLogIntervalRounds(),
                pipeMetaKeeper.getPipeMetaCount());

    final Set<Integer> dataRegionIds =
        StorageEngine.getInstance().getAllDataRegionIds().stream()
            .map(DataRegionId::getId)
            .collect(Collectors.toSet());

    final List<ByteBuffer> pipeMetaBinaryList = new ArrayList<>();
    final List<Boolean> pipeCompletedList = new ArrayList<>();
    final List<Long> pipeRemainingEventCountList = new ArrayList<>();
    final List<Double> pipeRemainingTimeList = new ArrayList<>();
    final List<Map<String, Long>> pipeRecentFailureList = new ArrayList<>();
    final List<Integer> pipeDegradedStatusList = new ArrayList<>();
    try {
      for (final PipeMeta pipeMeta : pipeMetaKeeper.getPipeMetaList()) {
        pipeMetaBinaryList.add(pipeMeta.serialize());

        final PipeStaticMeta staticMeta = pipeMeta.getStaticMeta();

        final Map<Integer, PipeTask> pipeTaskMap = pipeTaskManager.getPipeTasks(staticMeta);
        final boolean isAllDataRegionCompleted =
            pipeTaskMap == null
                || pipeTaskMap.entrySet().stream()
                    .filter(entry -> dataRegionIds.contains(entry.getKey()))
                    .allMatch(entry -> ((PipeDataNodeTask) entry.getValue()).isCompleted());
        final String sourceModeValue =
            pipeMeta
                .getStaticMeta()
                .getExtractorParameters()
                .getStringOrDefault(
                    Arrays.asList(EXTRACTOR_MODE_KEY, SOURCE_MODE_KEY),
                    EXTRACTOR_MODE_DEFAULT_VALUE);
        final boolean includeDataAndNeedDrop =
            DataRegionListeningFilter.parseInsertionDeletionListeningOptionPair(
                        pipeMeta.getStaticMeta().getExtractorParameters())
                    .getLeft()
                && (sourceModeValue.equalsIgnoreCase(EXTRACTOR_MODE_QUERY_VALUE)
                    || sourceModeValue.equalsIgnoreCase(EXTRACTOR_MODE_SNAPSHOT_VALUE));

        final boolean isCompleted = isAllDataRegionCompleted && includeDataAndNeedDrop;
        final Pair<Long, Double> remainingEventAndTime =
            PipeDataNodeSinglePipeMetrics.getInstance()
                .getRemainingEventAndTime(staticMeta.getPipeName(), staticMeta.getCreationTime());
        pipeCompletedList.add(isCompleted);
        pipeRemainingEventCountList.add(remainingEventAndTime.getLeft());
        pipeRemainingTimeList.add(remainingEventAndTime.getRight());
        pipeRecentFailureList.add(
            ((PipeTemporaryMetaInAgent) pipeMeta.getTemporaryMeta()).getRecentFailures());
        pipeDegradedStatusList.add(
            PipeTemporaryMeta.encodeTsFileEpochDegradedStatus(
                ((PipeTemporaryMetaInAgent) pipeMeta.getTemporaryMeta())
                    .getGlobalTsFileEpochDegraded()));

        logger.ifPresent(
            l ->
                PipeLogger.log(
                    l::info,
                    "Reporting pipe meta: %s, isCompleted: %s, remainingEventCount: %s",
                    pipeMeta.coreReportMessage(),
                    isCompleted,
                    remainingEventAndTime.getLeft()));
      }
      logger.ifPresent(
          l -> PipeLogger.log(l::info, "Reported %s pipe metas.", pipeMetaBinaryList.size()));
    } catch (final IOException | IllegalPathException e) {
      throw new TException(e);
    }
    resp.setPipeMetaList(pipeMetaBinaryList);
    resp.setPipeCompletedList(pipeCompletedList);
    resp.setPipeRemainingEventCountList(pipeRemainingEventCountList);
    resp.setPipeRemainingTimeList(pipeRemainingTimeList);
    resp.setPipeRecentFailureList(pipeRecentFailureList);
    resp.setPipeDegradedStatusList(pipeDegradedStatusList);
    PipeInsertionDataNodeListener.getInstance().listenToHeartbeat(true);
  }

  @Override
  protected void collectPipeMetaListInternal(
      final TPipeHeartbeatReq req, final TPipeHeartbeatResp resp) throws TException {
    // Do nothing if data node is removing or removed, or request does not need pipe meta list
    // If the heartbeatId == Long.MIN_VALUE then it's shutdown report and shall not be skipped
    if (PipeDataNodeAgent.runtime().isShutdown() && req.heartbeatId != Long.MIN_VALUE) {
      return;
    }
    final Optional<Logger> logger =
        PipeDataNodeResourceManager.log()
            .schedule(
                PipeDataNodeTaskAgent.class,
                PipeConfig.getInstance().getPipeMetaReportMaxLogNumPerRound(),
                PipeConfig.getInstance().getPipeMetaReportMaxLogIntervalRounds(),
                pipeMetaKeeper.getPipeMetaCount());
    LOGGER.debug("Received pipe heartbeat request {} from config node.", req.heartbeatId);

    final Set<Integer> dataRegionIds =
        StorageEngine.getInstance().getAllDataRegionIds().stream()
            .map(DataRegionId::getId)
            .collect(Collectors.toSet());

    final List<ByteBuffer> pipeMetaBinaryList = new ArrayList<>();
    final List<Boolean> pipeCompletedList = new ArrayList<>();
    final List<Long> pipeRemainingEventCountList = new ArrayList<>();
    final List<Double> pipeRemainingTimeList = new ArrayList<>();
    final List<Map<String, Long>> pipeRecentFailureList = new ArrayList<>();
    final List<Integer> pipeDegradedStatusList = new ArrayList<>();
    try {
      for (final PipeMeta pipeMeta : pipeMetaKeeper.getPipeMetaList()) {
        pipeMetaBinaryList.add(pipeMeta.serialize());

        final PipeStaticMeta staticMeta = pipeMeta.getStaticMeta();

        final Map<Integer, PipeTask> pipeTaskMap = pipeTaskManager.getPipeTasks(staticMeta);
        final boolean isAllDataRegionCompleted =
            pipeTaskMap == null
                || pipeTaskMap.entrySet().stream()
                    .filter(entry -> dataRegionIds.contains(entry.getKey()))
                    .allMatch(entry -> ((PipeDataNodeTask) entry.getValue()).isCompleted());
        final String extractorModeValue =
            pipeMeta
                .getStaticMeta()
                .getExtractorParameters()
                .getStringOrDefault(
                    Arrays.asList(EXTRACTOR_MODE_KEY, SOURCE_MODE_KEY),
                    EXTRACTOR_MODE_DEFAULT_VALUE);
        final boolean includeDataAndNeedDrop =
            DataRegionListeningFilter.parseInsertionDeletionListeningOptionPair(
                        pipeMeta.getStaticMeta().getExtractorParameters())
                    .getLeft()
                && (extractorModeValue.equalsIgnoreCase(EXTRACTOR_MODE_QUERY_VALUE)
                    || extractorModeValue.equalsIgnoreCase(EXTRACTOR_MODE_SNAPSHOT_VALUE));

        final boolean isCompleted = isAllDataRegionCompleted && includeDataAndNeedDrop;
        final Pair<Long, Double> remainingEventAndTime =
            PipeDataNodeSinglePipeMetrics.getInstance()
                .getRemainingEventAndTime(staticMeta.getPipeName(), staticMeta.getCreationTime());
        pipeCompletedList.add(isCompleted);
        pipeRemainingEventCountList.add(remainingEventAndTime.getLeft());
        pipeRemainingTimeList.add(remainingEventAndTime.getRight());
        pipeRecentFailureList.add(
            ((PipeTemporaryMetaInAgent) pipeMeta.getTemporaryMeta()).getRecentFailures());
        pipeDegradedStatusList.add(
            PipeTemporaryMeta.encodeTsFileEpochDegradedStatus(
                ((PipeTemporaryMetaInAgent) pipeMeta.getTemporaryMeta())
                    .getGlobalTsFileEpochDegraded()));

        logger.ifPresent(
            l ->
                PipeLogger.log(
                    l::info,
                    "Reporting pipe meta: %s, isCompleted: %s, remainingEventCount: %s",
                    pipeMeta.coreReportMessage(),
                    isCompleted,
                    remainingEventAndTime.getLeft()));
      }
      logger.ifPresent(
          l -> PipeLogger.log(l::info, "Reported %s pipe metas.", pipeMetaBinaryList.size()));
    } catch (final IOException | IllegalPathException e) {
      throw new TException(e);
    }
    resp.setPipeMetaList(pipeMetaBinaryList);
    resp.setPipeCompletedList(pipeCompletedList);
    resp.setPipeRemainingEventCountList(pipeRemainingEventCountList);
    resp.setPipeRemainingTimeList(pipeRemainingTimeList);
    resp.setPipeRecentFailureList(pipeRecentFailureList);
    resp.setPipeDegradedStatusList(pipeDegradedStatusList);
    PipeInsertionDataNodeListener.getInstance().listenToHeartbeat(true);
  }

  ///////////////////////// Terminate Logic /////////////////////////

  public void markCompleted(final String pipeName, final int regionId) {
    acquireWriteLock();
    try {
      if (pipeMetaKeeper.containsPipeMeta(pipeName)) {
        final PipeDataNodeTask pipeDataNodeTask =
            ((PipeDataNodeTask)
                pipeTaskManager.getPipeTask(
                    pipeMetaKeeper.getPipeMeta(pipeName).getStaticMeta(), regionId));
        if (Objects.nonNull(pipeDataNodeTask)) {
          pipeDataNodeTask.markCompleted();
        }
      }
    } finally {
      releaseWriteLock();
    }
  }

  ///////////////////////// Utils /////////////////////////

  public Set<Integer> getPipeTaskRegionIdSet(final String pipeName, final long creationTime) {
    final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);
    return pipeMeta == null || pipeMeta.getStaticMeta().getCreationTime() != creationTime
        ? Collections.emptySet()
        : pipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap().keySet();
  }

  /**
   * Returns current realtime DataRegion sources keyed by region ID. The left value is true only for
   * a supported, running, healthy Pipe whose expected DataRegion tasks are all present and ready. A
   * false value means completion is unproven; the map may be partial or empty and must not be
   * interpreted as completed. Runtime state is sampled under the task read lock.
   */
  public Pair<Boolean, Map<Integer, PipeRealtimeDataRegionSource>> getPipeCompletionSnapshot(
      final String pipeName, final long creationTime) {
    if (!tryReadLockWithTimeOutInMs(10)) {
      return new Pair<>(false, Collections.emptyMap());
    }

    try {
      final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);
      if (pipeMeta == null || pipeMeta.getStaticMeta().getCreationTime() != creationTime) {
        return new Pair<>(false, Collections.emptyMap());
      }

      final PipeStaticMeta staticMeta = pipeMeta.getStaticMeta();
      boolean supported =
          staticMeta.supportsCompletionMark()
              && pipeMeta.getRuntimeMeta().getStatus().get() == PipeStatus.RUNNING
              && pipeMeta.getRuntimeMeta().getNodeId2PipeRuntimeExceptionMap().isEmpty()
              && pipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap().values().stream()
                  .noneMatch(PipeTaskMeta::hasExceptionMessages);

      final Map<Integer, PipeRealtimeDataRegionSource> dataRegionId2Source = new HashMap<>();
      final Map<Integer, PipeTask> pipeTaskMap = pipeTaskManager.getPipeTasks(staticMeta);
      if (pipeTaskMap != null) {
        for (final Map.Entry<Integer, PipeTask> entry : pipeTaskMap.entrySet()) {
          if (!(entry.getValue() instanceof PipeDataNodeTask)) {
            supported = false;
            continue;
          }
          final PipeExtractor extractor = ((PipeDataNodeTask) entry.getValue()).getPipeExtractor();
          if (!(extractor instanceof IoTDBDataRegionSource)) {
            if (!(extractor instanceof IoTDBSchemaRegionSource)) {
              supported = false;
            }
            continue;
          }
          final IoTDBDataRegionSource dataRegionSource = (IoTDBDataRegionSource) extractor;
          final PipeRealtimeDataRegionSource realtimeSource =
              dataRegionSource.getRealtimeSourceForCompletion();
          if (realtimeSource == null) {
            supported = false;
          } else {
            dataRegionId2Source.put(entry.getKey(), realtimeSource);
          }
          if (!dataRegionSource.isReadyForCompletion()) {
            supported = false;
          }
        }
      }
      if (!dataRegionId2Source.keySet().equals(getExpectedDataRegionIds(pipeMeta))) {
        supported = false;
      }
      return new Pair<>(supported, dataRegionId2Source);
    } finally {
      releaseReadLock();
    }
  }

  private Set<Integer> getExpectedDataRegionIds(final PipeMeta pipeMeta) {
    final PipeStaticMeta staticMeta = pipeMeta.getStaticMeta();
    final PipeParameters sourceParameters = staticMeta.getExtractorParameters();
    final Set<Integer> localDataRegionIds =
        StorageEngine.getInstance().getAllDataRegionIds().stream()
            .map(DataRegionId::getId)
            .collect(Collectors.toSet());
    final Set<Integer> expectedDataRegionIds = new HashSet<>();
    for (final Map.Entry<Integer, PipeTaskMeta> entry :
        pipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap().entrySet()) {
      final int regionId = entry.getKey();
      if (entry.getValue().getLeaderNodeId() != CONFIG.getDataNodeId()
          || !localDataRegionIds.contains(regionId)) {
        continue;
      }
      try {
        if (DataRegionListeningFilter.shouldDataRegionBeListened(
            sourceParameters, new DataRegionId(regionId))) {
          expectedDataRegionIds.add(regionId);
        }
      } catch (final IllegalPathException e) {
        throw new PipeException(e.toString());
      }
    }
    return expectedDataRegionIds;
  }

  public boolean hasPipeReleaseRegionRelatedResource(final int consensusGroupId) {
    if (!tryReadLockWithTimeOut(10)) {
      LOGGER.warn(
          "Failed to check if pipe has release region related resource with consensus group id: {}.",
          consensusGroupId);
      return false;
    }

    try {
      return !pipeTaskManager.hasPipeTaskInConsensusGroup(consensusGroupId);
    } finally {
      releaseReadLock();
    }
  }

  public boolean isFullSync(final PipeParameters parameters) throws IllegalPathException {
    if (isSnapshotMode(parameters)) {
      return false;
    }

    final boolean isHistoryEnable =
        parameters.getBooleanOrDefault(
            Arrays.asList(EXTRACTOR_HISTORY_ENABLE_KEY, SOURCE_HISTORY_ENABLE_KEY),
            EXTRACTOR_HISTORY_ENABLE_DEFAULT_VALUE);
    final boolean isRealtimeEnable =
        parameters.getBooleanOrDefault(
            Arrays.asList(EXTRACTOR_REALTIME_ENABLE_KEY, SOURCE_REALTIME_ENABLE_KEY),
            EXTRACTOR_REALTIME_ENABLE_DEFAULT_VALUE);

    return isHistoryEnable
        && isRealtimeEnable
        && DataRegionListeningFilter.parseInsertionDeletionListeningOptionPair(parameters)
            .getLeft();
  }

  @Override
  public void runPipeTasks(
      final Collection<PipeTask> pipeTasks, final Consumer<PipeTask> runSingle) {
    final List<Future<?>> pipeFutures = new ArrayList<>(pipeTasks.size());
    Throwable failure = null;

    for (final PipeTask pipeTask : pipeTasks) {
      try {
        pipeFutures.add(pipeExecutor.submit(() -> runSingle.accept(pipeTask)));
      } catch (final RuntimeException | Error e) {
        failure = e;
        break;
      }
    }

    boolean interrupted = false;
    for (final Future<?> future : pipeFutures) {
      boolean completed = false;
      while (!completed) {
        try {
          future.get();
          completed = true;
        } catch (final ExecutionException e) {
          if (failure == null) {
            failure = e;
          } else if (failure != e) {
            failure.addSuppressed(e);
          }
          completed = true;
        } catch (final InterruptedException e) {
          if (failure == null) {
            failure = e;
          } else if (failure != e) {
            failure.addSuppressed(e);
          }
          interrupted = true;
        }
      }
    }

    if (interrupted) {
      Thread.currentThread().interrupt();
    }

    if (failure != null) {
      LOGGER.warn("Exception occurs when executing pipe task: ", failure);
      if (failure instanceof RuntimeException) {
        throw (RuntimeException) failure;
      }
      if (failure instanceof Error) {
        throw (Error) failure;
      }
      throw new PipeException(failure.toString());
    }
  }

  ///////////////////////// Shutdown Logic /////////////////////////

  public long getShutdownProgressPersistTimeoutInMs() {
    return Math.max(
        1_000L,
        (long) CommonDescriptor.getInstance().getConfig().getCnConnectionTimeoutInMS()
            + CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS());
  }

  public boolean persistAllProgressIndex(final long timeoutInMs) {
    final long normalizedTimeoutInMs = Math.max(1L, timeoutInMs);
    final FutureTask<Boolean> persistTask =
        new FutureTask<>(
            () -> {
              final int pipeCount = getPipeCount();
              final long collectStartTime = System.currentTimeMillis();
              final TPipeHeartbeatResp resp = new TPipeHeartbeatResp(new ArrayList<>());
              try {
                collectPipeMetaList(new TPipeHeartbeatReq(Long.MIN_VALUE), resp);
              } catch (final Exception e) {
                LOGGER.warn(
                    DataNodePipeMessages
                        .LOG_EXCEPTION_OCCURRED_WHILE_PERSISTING_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN_F9B6163D,
                    e);
                return false;
              }
              final int pipeMetaCount = resp.getPipeMetaList().size();
              final int pipeMetaSizeInBytes =
                  resp.getPipeMetaList().stream()
                      .filter(Objects::nonNull)
                      .mapToInt(ByteBuffer::remaining)
                      .sum();
              LOGGER.info(
                  DataNodePipeMessages
                      .LOG_COLLECTED_PIPE_METAS_FOR_SHUTDOWN_PROGRESS_PERSIST_LOCAL_PIPE_COUNT_ARG_COLLECTED_PIPE_META_COUNT_ARG_TOTAL_SERIALIZED_SIZE_ARG_BYTES_COST_ARG_MS_F997BA62,
                  pipeCount,
                  pipeMetaCount,
                  pipeMetaSizeInBytes,
                  System.currentTimeMillis() - collectStartTime);

              if (resp.getPipeMetaList().isEmpty()) {
                if (pipeCount != 0) {
                  LOGGER.info(
                      DataNodePipeMessages
                          .LOG_COLLECTED_EMPTY_PIPE_METAS_DURING_SHUTDOWN_WHILE_LOCAL_PIPE_COUNT_IS_ARG_C9FE57B4,
                      pipeCount);
                  return false;
                }
                return true;
              }

              LOGGER.info(
                  DataNodePipeMessages
                      .LOG_START_TO_PERSIST_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN_PIPE_COUNT_ARG_TIMEOUT_ARG_MS_A3FBC611,
                  pipeCount,
                  normalizedTimeoutInMs);
              return persistAllProgressIndexInternal(
                  resp, pipeCount, pipeMetaCount, pipeMetaSizeInBytes);
            });
    final Thread persistThread =
        new Thread(
            persistTask, ThreadName.PIPE_RUNTIME_META_SYNCER.getName() + "-Shutdown-Persist");
    persistThread.setDaemon(true);
    final long startNanos = System.nanoTime();
    persistThread.start();
    try {
      final boolean isConfirmed =
          persistTask.get(
              TimeUnit.MILLISECONDS.toNanos(normalizedTimeoutInMs)
                  - (System.nanoTime() - startNanos),
              TimeUnit.NANOSECONDS);
      if (!isConfirmed) {
        LOGGER.warn(
            DataNodePipeMessages
                .LOG_FAILED_TO_PERSIST_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN_COST_ARG_MS_6AECE3E1,
            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
      }
      return isConfirmed;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      LOGGER.info(
          DataNodePipeMessages
              .LOG_INTERRUPTED_WHILE_PERSISTING_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN_3C613C5A);
      return false;
    } catch (final TimeoutException e) {
      LOGGER.warn(
          DataNodePipeMessages
              .LOG_TIMED_OUT_WHILE_PERSISTING_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN_COST_ARG_MS_B0AF4E98,
          TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
      return false;
    } catch (final ExecutionException e) {
      LOGGER.warn(
          DataNodePipeMessages
              .LOG_EXCEPTION_OCCURRED_WHILE_PERSISTING_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN_F9B6163D,
          e.getCause());
      return false;
    }
  }

  public void persistAllProgressIndex() {
    persistAllProgressIndex(getShutdownProgressPersistTimeoutInMs());
  }

  private boolean persistAllProgressIndexInternal(
      final TPipeHeartbeatResp resp,
      final int pipeCount,
      final int pipeMetaCount,
      final int pipeMetaSizeInBytes) {
    try {
      try (final ConfigNodeClient configNodeClient =
          ConfigNodeClientManager.getInstance().borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
        LOGGER.info(
            "Start to push shutdown pipe meta heartbeat to ConfigNode, dataNodeId: {}, "
                + "local pipe count: {}, collected pipe meta count: {}, total serialized size: {} bytes.",
            IoTDBDescriptor.getInstance().getConfig().getDataNodeId(),
            pipeCount,
            pipeMetaCount,
            pipeMetaSizeInBytes);
        final long pushStartTime = System.currentTimeMillis();
        final TSStatus result =
            configNodeClient.pushHeartbeat(
                IoTDBDescriptor.getInstance().getConfig().getDataNodeId(), resp);
        final long pushCostTime = System.currentTimeMillis() - pushStartTime;
        if (TSStatusCode.SUCCESS_STATUS.getStatusCode() != result.getCode()) {
          LOGGER.warn("Failed to persist progress index to configNode, status: {}", result);
          LOGGER.warn(
              "Failed to push shutdown pipe meta heartbeat to ConfigNode, status: {}, cost {} ms.",
              result,
              pushCostTime);
          return false;
        } else {
          LOGGER.info(
              "Successfully pushed shutdown pipe meta heartbeat to ConfigNode, local pipe count: {}, "
                  + "collected pipe meta count: {}, total serialized size: {} bytes, cost {} ms.",
              pipeCount,
              pipeMetaCount,
              pipeMetaSizeInBytes,
              pushCostTime);
          LOGGER.info("Successfully persisted all pipe's info to configNode.");
          return true;
        }
      }
    } catch (final Exception e) {
      LOGGER.warn(
          "Exception occurred while persisting all pipe progress indexes during shutdown.", e);
      return false;
    }
  }

  ///////////////////////// Pipe Consensus /////////////////////////

  public ProgressIndex getPipeTaskProgressIndex(final String pipeName, final int consensusGroupId) {
    if (!tryReadLockWithTimeOut(10)) {
      throw new PipeException(
          String.format(
              "Failed to get pipe task progress index with pipe name: %s, consensus group id %s.",
              pipeName, consensusGroupId));
    }

    try {
      if (!pipeMetaKeeper.containsPipeMeta(pipeName)) {
        throw new PipeException("Pipe meta not found: " + pipeName);
      }

      return pipeMetaKeeper
          .getPipeMeta(pipeName)
          .getRuntimeMeta()
          .getConsensusGroupId2TaskMetaMap()
          .get(consensusGroupId)
          .getProgressIndex();
    } finally {
      releaseReadLock();
    }
  }

  public Map<ConsensusPipeName, PipeStatus> getAllConsensusPipe() {
    if (!tryReadLockWithTimeOut(10)) {
      throw new PipeException("Failed to get all consensus pipe.");
    }

    try {
      return StreamSupport.stream(pipeMetaKeeper.getPipeMetaList().spliterator(), false)
          .filter(pipeMeta -> PipeType.CONSENSUS.equals(pipeMeta.getStaticMeta().getPipeType()))
          .collect(
              ImmutableMap.toImmutableMap(
                  pipeMeta -> new ConsensusPipeName(pipeMeta.getStaticMeta().getPipeName()),
                  pipeMeta -> pipeMeta.getRuntimeMeta().getStatus().get()));
    } finally {
      releaseReadLock();
    }
  }

  @Override
  protected void calculateMemoryUsage(final PipeMeta pipeMetaFromCoordinator)
      throws IllegalPathException {
    final PipeStaticMeta staticMeta = pipeMetaFromCoordinator.getStaticMeta();
    if (!PipeConfig.getInstance().isPipeEnableMemoryCheck()
        || !isInnerSource(staticMeta.getExtractorParameters())
        || !PipeType.USER.equals(staticMeta.getPipeType())) {
      return;
    }

    calculateMemoryUsage(staticMeta, collectPipeTasksToBeCreated(pipeMetaFromCoordinator));
  }

  private void calculateMemoryUsage(
      final PipeStaticMeta staticMeta, final List<Pair<Integer, PipeTaskMeta>> pipeTasksToBeCreated)
      throws IllegalPathException {
    if (!PipeConfig.getInstance().isPipeEnableMemoryCheck()
        || !isInnerSource(staticMeta.getExtractorParameters())
        || !PipeType.USER.equals(staticMeta.getPipeType())) {
      return;
    }

    if (pipeTasksToBeCreated.isEmpty()) {
      calculateInsertNodeQueueMemory(staticMeta.getExtractorParameters(), 1);
      return;
    }

    final MemoryEstimation memoryEstimation =
        calculateIncrementalMemoryUsage(staticMeta, pipeTasksToBeCreated);
    calculateInsertNodeQueueMemory(
        staticMeta.getExtractorParameters(), memoryEstimation.dataRegionTaskCount);

    final long needMemory = memoryEstimation.nonFloatingMemoryInBytes;

    PipeMemoryManager pipeMemoryManager = PipeDataNodeResourceManager.memory();
    final long freeMemorySizeInBytes = pipeMemoryManager.getFreeMemorySizeInBytes();
    final long reservedMemorySizeInBytes =
        (long)
            (PipeMemoryManager.getTotalMemorySizeInBytes()
                * PipeConfig.getInstance().getReservedMemoryPercentage());
    if (freeMemorySizeInBytes < needMemory + reservedMemorySizeInBytes) {
      final String message =
          String.format(
              "%s Need memory: %d bytes, free memory: %d bytes, reserved memory: %d bytes, total memory: %d bytes",
              MESSAGE_PIPE_NOT_ENOUGH_MEMORY,
              needMemory,
              freeMemorySizeInBytes,
              reservedMemorySizeInBytes,
              PipeMemoryManager.getTotalMemorySizeInBytes());
      LOGGER.warn(message);
      throw new PipeException(message);
    }
  }

  private List<Pair<Integer, PipeTaskMeta>> collectPipeTasksToBeCreated(
      final PipeMeta pipeMetaFromCoordinator) throws IllegalPathException {
    final PipeStaticMeta pipeStaticMeta = pipeMetaFromCoordinator.getStaticMeta();
    final PipeParameters sourceParameters = pipeStaticMeta.getExtractorParameters();
    final Set<DataRegionId> dataRegionIds =
        new HashSet<>(StorageEngine.getInstance().getAllDataRegionIds());
    final Set<SchemaRegionId> schemaRegionIds =
        new HashSet<>(SchemaEngine.getInstance().getAllSchemaRegionIds());
    final List<Pair<Integer, PipeTaskMeta>> pipeTasksToBeCreated = new ArrayList<>();

    for (final Map.Entry<Integer, PipeTaskMeta> consensusGroupIdToPipeTaskMeta :
        pipeMetaFromCoordinator.getRuntimeMeta().getConsensusGroupId2TaskMetaMap().entrySet()) {
      final int consensusGroupId = consensusGroupIdToPipeTaskMeta.getKey();
      final PipeTaskMeta pipeTaskMeta = consensusGroupIdToPipeTaskMeta.getValue();
      if (pipeTaskMeta.getLeaderNodeId() != CONFIG.getDataNodeId()) {
        continue;
      }

      final boolean needConstructTask;
      if (isSourceExternal(sourceParameters)) {
        needConstructTask = true;
      } else {
        final DataRegionId dataRegionId = new DataRegionId(consensusGroupId);
        final boolean needConstructDataRegionTask =
            dataRegionIds.contains(dataRegionId)
                && DataRegionListeningFilter.shouldDataRegionBeListened(
                    sourceParameters, dataRegionId);
        final boolean needConstructSchemaRegionTask =
            schemaRegionIds.contains(new SchemaRegionId(consensusGroupId))
                && !SchemaRegionListeningFilter.parseListeningPlanTypeSet(sourceParameters)
                    .isEmpty();
        needConstructTask = needConstructDataRegionTask || needConstructSchemaRegionTask;
      }

      if (needConstructTask) {
        pipeTasksToBeCreated.add(new Pair<>(consensusGroupId, pipeTaskMeta));
      }
    }
    return pipeTasksToBeCreated;
  }

  private MemoryEstimation calculateIncrementalMemoryUsage(
      final PipeStaticMeta staticMeta,
      final List<Pair<Integer, PipeTaskMeta>> pipeTasksToBeCreated) {
    int dataRegionTaskCount = 0;

    for (final Pair<Integer, PipeTaskMeta> regionIdAndTaskMeta : pipeTasksToBeCreated) {
      if (isDataRegionTask(regionIdAndTaskMeta.getLeft())) {
        dataRegionTaskCount++;
      }
    }

    // TsFile parser, sink batch, and TsFile read buffer memory are allocated dynamically from
    // PipeMemoryManager only while they are active.
    final long needMemory =
        dataRegionTaskCount > 0 ? calculateAssignerMemory(staticMeta.getExtractorParameters()) : 0;
    return new MemoryEstimation(needMemory, dataRegionTaskCount);
  }

  private boolean isDataRegionTask(final int regionId) {
    return StorageEngine.getInstance().getAllDataRegionIds().contains(new DataRegionId(regionId))
        || PipeRuntimeMeta.isSourceExternal(regionId);
  }

  private static class MemoryEstimation {
    private final long nonFloatingMemoryInBytes;
    private final int dataRegionTaskCount;

    private MemoryEstimation(final long nonFloatingMemoryInBytes, final int dataRegionTaskCount) {
      this.nonFloatingMemoryInBytes = nonFloatingMemoryInBytes;
      this.dataRegionTaskCount = dataRegionTaskCount;
    }
  }

  private boolean isInnerSource(final PipeParameters sourceParameters) {
    final String pluginName =
        sourceParameters
            .getStringOrDefault(
                Arrays.asList(PipeSourceConstant.EXTRACTOR_KEY, PipeSourceConstant.SOURCE_KEY),
                BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName())
            .toLowerCase();

    return pluginName.equals(BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName())
        || pluginName.equals(BuiltinPipePlugin.IOTDB_SOURCE.getPipePluginName());
  }

  private boolean isSourceExternal(final PipeParameters sourceParameters) {
    return !BuiltinPipePlugin.BUILTIN_SOURCES.contains(
        sourceParameters
            .getStringOrDefault(
                Arrays.asList(PipeSourceConstant.EXTRACTOR_KEY, PipeSourceConstant.SOURCE_KEY),
                BuiltinPipePlugin.IOTDB_EXTRACTOR.getPipePluginName())
            .toLowerCase());
  }

  private void calculateInsertNodeQueueMemory(
      final PipeParameters sourceParameters, final int dataRegionTaskCount) {
    if (dataRegionTaskCount <= 0) {
      return;
    }

    // Realtime source is enabled by default, so we only need to check the source realtime
    if (!sourceParameters.getBooleanOrDefault(
        Arrays.asList(EXTRACTOR_REALTIME_ENABLE_KEY, SOURCE_REALTIME_ENABLE_KEY),
        EXTRACTOR_REALTIME_ENABLE_DEFAULT_VALUE)) {
      return;
    }

    // Snapshot/query sources do not retain InsertNode tablets.
    if (isSnapshotMode(sourceParameters)) {
      return;
    }

    // If the realtime mode is batch or file, we do not need to allocate memory
    final String realtimeMode =
        sourceParameters.getStringByKeys(
            PipeSourceConstant.EXTRACTOR_REALTIME_MODE_KEY,
            PipeSourceConstant.SOURCE_REALTIME_MODE_KEY);
    if (PipeSourceConstant.EXTRACTOR_REALTIME_MODE_BATCH_MODE_VALUE.equals(realtimeMode)
        || PipeSourceConstant.EXTRACTOR_REALTIME_MODE_FILE_VALUE.equals(realtimeMode)) {
      return;
    }

    // Hybrid sources share a pipe-wide floating-memory limit and downgrade to TsFiles when it is
    // reached. Charging a full queue for every region rejects an idle pipe as its region count
    // grows.
    // Only forced-log sources cannot downgrade and retain the per-region estimate.
    final long needFloatingMemory =
        PipeConfig.getInstance().getPipeInsertNodeQueueMemory()
            * (PipeSourceConstant.EXTRACTOR_REALTIME_MODE_FORCED_LOG_VALUE.equals(realtimeMode)
                ? dataRegionTaskCount
                : 1);
    final long allocatedMemorySizeInBytes = this.getAllFloatingMemoryUsageInByte();
    final long remainingMemory =
        PipeDataNodeResourceManager.memory().getTotalFloatingMemorySizeInBytes()
            - allocatedMemorySizeInBytes;
    if (remainingMemory < needFloatingMemory) {
      final String message =
          String.format(
              "%s Need Floating memory: %d bytes, free Floating memory: %d bytes",
              MESSAGE_PIPE_NOT_ENOUGH_MEMORY, needFloatingMemory, remainingMemory);
      LOGGER.warn(message);
      throw new PipeException(message);
    }
  }

  private long calculateAssignerMemory(final PipeParameters sourceParameters) {
    try {
      if (!PipeInsertionDataNodeListener.getInstance().isEmpty()
          || !DataRegionListeningFilter.parseInsertionDeletionListeningOptionPair(sourceParameters)
              .getLeft()) {
        return 0;
      }
      return PipeConfig.getInstance().getPipeSourceAssignerDisruptorRingBufferSize()
          * PipeConfig.getInstance().getPipeSourceAssignerDisruptorRingBufferEntrySizeInBytes()
          * Math.min(StorageEngine.getInstance().getDataRegionNumber(), 10);
    } catch (final IllegalPathException e) {
      return 0;
    }
  }
}
