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

import org.apache.iotdb.common.rpc.thrift.TPipeCompletedDataRegion;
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
import org.apache.iotdb.commons.i18n.PipeMessages;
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
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.pipe.resource.log.PipeLogger;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.subscription.config.SubscriptionConfig;
import org.apache.iotdb.consensus.exception.ConsensusException;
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

import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_ENABLE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_REALTIME_ENABLE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_REALTIME_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_HISTORY_ENABLE_KEY;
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
    return PipeDataNodeAgent.isPipeDataInsertionEnabled(pipeStaticMeta.getSourceParameters());
  }

  @Override
  protected Map<Integer, PipeTask> buildPipeTasks(final PipeMeta pipeMetaFromConfigNode)
      throws IllegalPathException {
    return pipeMetaFromConfigNode.getStaticMeta().isSourceExternal()
        ? new PipeDataNodeBuilder(pipeMetaFromConfigNode).buildTasksWithExternalSource()
        : new PipeDataNodeBuilder(pipeMetaFromConfigNode).buildTasksWithInternalSource();
  }

  ///////////////////////// Manage by regionGroupId /////////////////////////

  @Override
  protected void createPipeTask(
      final int consensusGroupId,
      final PipeStaticMeta pipeStaticMeta,
      final PipeTaskMeta pipeTaskMeta)
      throws IllegalPathException {
    if (pipeTaskMeta.getLeaderNodeId() == CONFIG.getDataNodeId()) {
      final PipeParameters sourceParameters = pipeStaticMeta.getSourceParameters();
      final DataRegionId dataRegionId = new DataRegionId(consensusGroupId);
      final boolean needConstructDataRegionTask =
          StorageEngine.getInstance().getAllDataRegionIds().contains(dataRegionId)
              && DataRegionListeningFilter.shouldDataRegionBeListened(
                  sourceParameters, dataRegionId, pipeStaticMeta.getPipeType());
      final boolean needConstructSchemaRegionTask =
          SchemaEngine.getInstance()
                  .getAllSchemaRegionIds()
                  .contains(new SchemaRegionId(consensusGroupId))
              && SchemaRegionListeningFilter.shouldSchemaRegionBeListened(
                  consensusGroupId, sourceParameters);

      // Advance the source parameters parsing logic to avoid creating un-relevant pipeTasks
      if (
      // For external source
      PipeRuntimeMeta.isSourceExternal(consensusGroupId)
          // For internal source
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
        .getPipeMeta(pipeStaticMeta)
        .getRuntimeMeta()
        .getConsensusGroupId2TaskMetaMap()
        .put(consensusGroupId, pipeTaskMeta);
  }

  /** Applies a partial metadata batch without dropping pipes omitted from the request. */
  public List<TPushPipeMetaRespExceptionMessage> handleMultiPipeMetaChanges(
      final List<PipeMeta> pipeMetaListFromCoordinator) {
    if (pipeMetaListFromCoordinator.isEmpty()) {
      return Collections.emptyList();
    }
    if (!tryWriteLockWithTimeOutInMs(
        CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS() * 2L / 3)) {
      return null;
    }
    final PipeTaskStartupWaitContext startupWaitContext = beginPipeTaskStartupWait();
    final List<TPushPipeMetaRespExceptionMessage> exceptionMessages;
    try {
      // Reconciliation and alter-progress reuse need one complete view under the same write lock.
      // Resolve replacements using the keeper's name/visibility identity, including new versions
      // of existing pipes. Preserve the incoming old-DROPPED/new pair used by alter procedures.
      final Set<PipeStaticMeta> replacedLocalMetas =
          pipeMetaListFromCoordinator.stream()
              .map(
                  meta -> {
                    final PipeStaticMeta staticMeta = meta.getStaticMeta();
                    final PipeStatus status = meta.getRuntimeMeta().getStatus().get();
                    if (status == PipeStatus.DROPPED) {
                      return pipeMetaKeeper.getPipeMeta(
                          staticMeta.getPipeName(), staticMeta.getCreationTime());
                    }
                    return status == PipeStatus.PRE_DELETE
                        ? null
                        : pipeMetaKeeper.getPipeMeta(staticMeta);
                  })
              .filter(Objects::nonNull)
              .map(PipeMeta::getStaticMeta)
              .collect(Collectors.toSet());
      final List<PipeMeta> fullPipeMetaList = new ArrayList<>(pipeMetaListFromCoordinator);
      for (final PipeMeta localMeta : pipeMetaKeeper.getPipeMetaList()) {
        if (!replacedLocalMetas.contains(localMeta.getStaticMeta())) {
          fullPipeMetaList.add(localMeta);
        }
      }
      exceptionMessages = handlePipeMetaChangesInternal(fullPipeMetaList);
    } finally {
      endPipeTaskStartupWait(startupWaitContext);
      releaseWriteLock();
    }
    return awaitFirstExecutionAfterMetaChanges(startupWaitContext, exceptionMessages);
  }

  @Override
  protected TPushPipeMetaRespExceptionMessage handleSinglePipeMetaChangesInternal(
      final PipeMeta pipeMetaFromCoordinator) {
    clearCompletedEmptySnapshotTasks(pipeMetaFromCoordinator);
    final TPushPipeMetaRespExceptionMessage exception =
        super.handleSinglePipeMetaChangesInternal(pipeMetaFromCoordinator);
    if (exception == null) {
      restoreCompletedEmptySnapshot(pipeMetaFromCoordinator);
    }
    return exception;
  }

  @Override
  public List<TPushPipeMetaRespExceptionMessage> handlePipeMetaChangesInternal(
      final List<PipeMeta> pipeMetaListFromCoordinator) {
    // Do nothing if the node is removing or removed
    if (isShutdown()) {
      return Collections.emptyList();
    }

    carryOverLocalProgressIndexForAlter(pipeMetaListFromCoordinator);
    pipeMetaListFromCoordinator.forEach(this::clearCompletedEmptySnapshotTasks);

    final List<TPushPipeMetaRespExceptionMessage> exceptionMessages =
        super.handlePipeMetaChangesInternal(pipeMetaListFromCoordinator);

    try {
      final Set<Integer> validSchemaRegionIds =
          clearSchemaRegionListeningQueueIfNecessary(pipeMetaListFromCoordinator);
      closeSchemaRegionListeningQueueIfNecessary(validSchemaRegionIds, exceptionMessages);
    } catch (final Exception e) {
      LOGGER.warn(DataNodePipeMessages.FAILED_TO_CLEAR_CLOSE_THE_SCHEMA_REGION, e.getMessage());
      // Do not use null pipe name to retain the field "required" to be compatible with the lower
      // versions
      exceptionMessages.add(
          new TPushPipeMetaRespExceptionMessage("", e.getMessage(), System.currentTimeMillis()));
    }

    for (final PipeMeta pipeMeta : pipeMetaListFromCoordinator) {
      final String pipeName = pipeMeta.getStaticMeta().getPipeName();
      if (exceptionMessages.stream().noneMatch(exception -> pipeName.equals(exception.pipeName))) {
        restoreCompletedEmptySnapshot(pipeMeta);
      }
    }

    return exceptionMessages;
  }

  private void clearCompletedEmptySnapshotTasks(final PipeMeta pipeMeta) {
    final PipeStaticMeta staticMeta = pipeMeta.getStaticMeta();
    if (PipeStaticMeta.isSubscriptionPipe(staticMeta.getPipeName())
        && staticMeta
            .getSourceParameters()
            .getBooleanOrDefault(SystemConstant.SUBSCRIPTION_EMPTY_SNAPSHOT_COMPLETED_KEY, false)) {
      // Region creation/leader changes may append tasks after this snapshot has completed. Those
      // tasks must never scan data that arrived after the original empty snapshot.
      pipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap().clear();
    }
  }

  private void restoreCompletedEmptySnapshot(final PipeMeta pipeMeta) {
    final PipeStaticMeta staticMeta = pipeMeta.getStaticMeta();
    if (isShutdown()
        || !SubscriptionConfig.getInstance().getSubscriptionEnabled()
        || !PipeDataNodeAgent.isSubscriptionFeatureEnabled()
        || pipeMeta.getRuntimeMeta().getStatus().get() != PipeStatus.RUNNING
        || !PipeStaticMeta.isSubscriptionPipe(staticMeta.getPipeName())
        || !staticMeta
            .getSourceParameters()
            .getBooleanOrDefault(SystemConstant.SUBSCRIPTION_EMPTY_SNAPSHOT_COMPLETED_KEY, false)) {
      return;
    }

    // This is a coordinator-wide completion decision, not the absence of local tasks. Reapply it
    // after both single-pipe updates and full metadata recovery so the snapshot terminates after a
    // DataNode restart.
    final String consumerGroupId =
        staticMeta.getSinkParameters().getString(PipeSinkConstant.SINK_CONSUMER_GROUP_KEY);
    SubscriptionAgent.broker().createPipeBrokerIfNotExist(consumerGroupId);
    SubscriptionAgent.broker()
        .updateCompletedTopicNames(
            consumerGroupId,
            staticMeta.getSinkParameters().getString(PipeSinkConstant.SINK_TOPIC_KEY));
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
      final PipeMeta localOldPipeMeta = pipeMetaKeeper.getPipeMeta(oldStaticMeta);
      if (localOldPipeMeta == null) {
        continue;
      }

      for (final PipeMeta updatedPipeMeta : pipeMetaListFromCoordinator) {
        if (updatedPipeMeta == droppedPipeMeta
            || updatedPipeMeta.getRuntimeMeta().getStatus().get() == PipeStatus.DROPPED
            || !oldStaticMeta.getPipeName().equals(updatedPipeMeta.getStaticMeta().getPipeName())
            || oldStaticMeta.visibleUnderTableModel()
                != updatedPipeMeta.getStaticMeta().visibleUnderTableModel()) {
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
    if (PipeTaskAgent.isRealtimeOnlyPipe(oldStaticMeta.getSourceParameters())
        != PipeTaskAgent.isRealtimeOnlyPipe(updatedStaticMeta.getSourceParameters())) {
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
              pipeMetaFromCoordinator.getStaticMeta().getSourceParameters())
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
                    String.format(
                        DataNodePipeMessages
                            .FAILED_TO_CLOSE_LISTENING_QUEUE_FOR_SCHEMAREGION_BECAUSE_FMT,
                        schemaRegionId,
                        e.getMessage()),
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
            pipeMeta.getStaticMeta().getSinkParameters().getString(PipeSinkConstant.SINK_TOPIC_KEY);
        final String consumerGroupId =
            pipeMeta
                .getStaticMeta()
                .getSinkParameters()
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

  // Published only while the metadata write lock protects an installed task set. The owner
  // still performs synchronous startup, rollback and error reporting on the original request.
  private volatile StartupView startupView;

  @Override
  protected void startPipe(
      final String pipeName, final long creationTime, final long firstExecutionDeadlineNanos) {
    final PipeMeta starting = pipeMetaKeeper.getPipeMeta(pipeName, creationTime);
    if (starting == null
        || starting.getRuntimeMeta().getStatus().get() != PipeStatus.STOPPED
        || starting.isTaskInstallationIncomplete()
        || pipeTaskManager.getPipeTasks(starting.getStaticMeta()) == null) {
      super.startPipe(pipeName, creationTime, firstExecutionDeadlineNanos);
      return;
    }
    final List<PipeMeta> installed = new ArrayList<>();
    pipeMetaKeeper.getPipeMetaList().forEach(installed::add);
    startupView = new StartupView(starting, installed);
    try {
      super.startPipe(pipeName, creationTime, firstExecutionDeadlineNanos);
    } finally {
      startupView = null;
    }
  }

  private static final class StartupView {
    private final PipeMeta starting;
    private final List<PipeMeta> installed;
    private final long started = System.nanoTime();

    private StartupView(final PipeMeta starting, final List<PipeMeta> installed) {
      this.starting = starting;
      this.installed = installed;
    }

    private boolean isHealthy() {
      // Do not acknowledge a wedged startup indefinitely. Beyond the bound use the ordinary
      // lock timeout and error path, not a new lifecycle transition.
      return System.nanoTime() - started < TimeUnit.MINUTES.toNanos(2)
          && installed.stream()
              .allMatch(
                  meta -> {
                    final PipeRuntimeMeta runtime = meta.getRuntimeMeta();
                    return !meta.isTaskInstallationIncomplete()
                        && !runtime.getIsStoppedByRuntimeException()
                        && runtime.getNodeId2PipeRuntimeExceptionMap().isEmpty()
                        && runtime.getConsensusGroupId2TaskMetaMap().values().stream()
                            .noneMatch(PipeTaskMeta::hasExceptionMessages);
                  });
    }

    private boolean sameRunningTasks(final PipeRuntimeMeta desired, final PipeRuntimeMeta actual) {
      if (desired.getStatus().get() != PipeStatus.RUNNING) {
        return desired.equals(actual);
      }
      // An existing task keeps its local progress on reconciliation. The coordinator checkpoint
      // can lag behind while the agent continues to process events during another pipe's startup.
      final Map<Integer, PipeTaskMeta> localTasks = actual.getConsensusGroupId2TaskMetaMap();
      final Map<Integer, PipeTaskMeta> targets = desired.getConsensusGroupId2TaskMetaMap();
      if (!targets.keySet().equals(localTasks.keySet())) {
        return false;
      }
      for (final Map.Entry<Integer, PipeTaskMeta> entry : targets.entrySet()) {
        final PipeTaskMeta local = localTasks.get(entry.getKey());
        final PipeTaskMeta target = entry.getValue();
        if (local.getLeaderNodeId() != target.getLeaderNodeId()
            || target.hasExceptionMessages()
            || !local.getProgressIndex().isEqualOrAfter(target.getProgressIndex())) {
          return false;
        }
      }
      return true;
    }

    private boolean matches(final List<PipeMeta> requested) {
      if (requested.size() != installed.size()) {
        return false;
      }
      final Map<PipeStaticMeta, PipeMeta> unmatched = new HashMap<>();
      for (final PipeMeta meta : installed) {
        if (PipeStaticMeta.isSubscriptionPipe(meta.getStaticMeta().getPipeName())
            || unmatched.put(meta.getStaticMeta(), meta) != null) {
          return false;
        }
      }
      for (final PipeMeta target : requested) {
        final PipeMeta local = unmatched.remove(target.getStaticMeta());
        if (local == null) {
          return false;
        }
        final PipeRuntimeMeta desired = target.getRuntimeMeta();
        final PipeRuntimeMeta actual = local.getRuntimeMeta();
        // The agent sets RUNNING only after start returns. Never change that status here or
        // acknowledge a stop, replacement, reassignment, exception clear or missing pipe.
        if (local == starting) {
          if (desired.getStatus().get() != PipeStatus.RUNNING
              || actual.getStatus().get() != PipeStatus.STOPPED
              || desired.getExceptionsClearTime() != actual.getExceptionsClearTime()
              || desired.getIsStoppedByRuntimeException()
              || !desired.getNodeId2PipeRuntimeExceptionMap().isEmpty()
              || !desired
                  .getConsensusGroupId2TaskMetaMap()
                  .equals(actual.getConsensusGroupId2TaskMetaMap())) {
            return false;
          }
        } else if (desired.getStatus().get() != actual.getStatus().get()
            || desired.getExceptionsClearTime() != actual.getExceptionsClearTime()
            || desired.getIsStoppedByRuntimeException()
            || !desired.getNodeId2PipeRuntimeExceptionMap().isEmpty()
            || !sameRunningTasks(desired, actual)) {
          return false;
        }
      }
      return unmatched.isEmpty() && isHealthy();
    }
  }

  @Override
  public List<TPushPipeMetaRespExceptionMessage> handlePipeMetaChanges(
      final List<PipeMeta> requested) {
    final StartupView view = startupView;
    if (view != null && !isShutdown() && view.matches(requested) && startupView == view) {
      return Collections.emptyList();
    }
    return super.handlePipeMetaChanges(requested);
  }

  // A heartbeat during startup is a liveness response, not a progress or completion report.
  // In particular, an empty completed-region entry would still be authoritative on the CN.
  private boolean isStartingNormally() {
    final StartupView view = startupView;
    return view != null && !isShutdown() && view.isHealthy() && startupView == view;
  }

  @Override
  public void collectPipeMetaList(final TPipeHeartbeatReq req, final TPipeHeartbeatResp resp)
      throws TException {
    if (req.heartbeatId != Long.MIN_VALUE && isStartingNormally()) {
      resp.setPipeMetaList(Collections.emptyList());
      return;
    }
    super.collectPipeMetaList(req, resp);
  }

  ///////////////////////// Heartbeat /////////////////////////

  public void collectPipeMetaList(final TDataNodeHeartbeatResp resp) throws TException {
    if (isStartingNormally()) {
      resp.setPipeMetaList(Collections.emptyList());
      return;
    }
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

    collectPipeMetaReport(logger).setTo(resp);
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
    LOGGER.debug(
        DataNodePipeMessages.RECEIVED_PIPE_HEARTBEAT_REQUEST_FROM_CONFIG_NODE, req.heartbeatId);

    collectPipeMetaReport(logger).setTo(resp);
    PipeInsertionDataNodeListener.getInstance().listenToHeartbeat(true);
  }

  private PipeMetaReport collectPipeMetaReport(final Optional<Logger> logger) throws TException {
    final PipeMetaReport report = new PipeMetaReport();
    try {
      for (final PipeMeta pipeMeta : pipeMetaKeeper.getPipeMetaList()) {
        report.pipeMetaBinaryList.add(pipeMeta.serialize());

        final PipeStaticMeta staticMeta = pipeMeta.getStaticMeta();

        final Map<Integer, PipeTask> pipeTaskMap = pipeTaskManager.getPipeTasks(staticMeta);
        final Set<Integer> expectedDataRegionIds = getExpectedDataRegionIds(pipeMeta);
        final List<Integer> completedDataRegionIds = new ArrayList<>();
        if (pipeTaskMap != null) {
          for (final Integer regionId : expectedDataRegionIds) {
            final PipeTask pipeTask = pipeTaskMap.get(regionId);
            if (pipeTask instanceof PipeDataNodeTask
                && ((PipeDataNodeTask) pipeTask).isCompleted()) {
              completedDataRegionIds.add(regionId);
            }
          }
        }
        report.pipeCompletedDataRegionList.add(
            new TPipeCompletedDataRegion(
                staticMeta.getPipeName(), staticMeta.getCreationTime(), completedDataRegionIds));
        final Pair<Long, Double> remainingEventAndTime =
            PipeDataNodeSinglePipeMetrics.getInstance()
                .getRemainingEventAndTime(staticMeta.getPipeName(), staticMeta.getCreationTime());
        report.pipeRemainingEventCountList.add(remainingEventAndTime.getLeft());
        report.pipeRemainingTimeList.add(remainingEventAndTime.getRight());
        report.pipeDegradedStatusList.add(
            PipeTemporaryMeta.encodeTsFileEpochDegradedStatus(
                ((PipeTemporaryMetaInAgent) pipeMeta.getTemporaryMeta())
                    .getGlobalTsFileEpochDegraded()));
        report.pipeRecentFailureList.add(
            ((PipeTemporaryMetaInAgent) pipeMeta.getTemporaryMeta()).getRecentFailures());
      }
      logger.ifPresent(
          l ->
              PipeLogger.log(
                  l::info,
                  DataNodePipeMessages.LOG_REPORTED_ARG_PIPE_METAS_12068FC6,
                  report.pipeMetaBinaryList.size()));
    } catch (final IOException e) {
      throw new TException(e);
    }
    return report;
  }

  // Returns the DataRegion ids that this DataNode is expected to transfer for the given pipe.
  // A region is included only when it is owned by this DataNode, is led by this DataNode according
  // to the pipe's runtime metadata, and is selected by the pipe's source parameters. This expected
  // set is used instead of the already-created PipeTask map so that a failed task initialization is
  // not silently treated as a completed region.
  Set<Integer> getExpectedDataRegionIds(final PipeMeta pipeMeta) {
    final PipeStaticMeta staticMeta = pipeMeta.getStaticMeta();
    final PipeParameters sourceParameters = staticMeta.getSourceParameters();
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
            sourceParameters, new DataRegionId(regionId), staticMeta.getPipeType())) {
          expectedDataRegionIds.add(regionId);
        }
      } catch (final IllegalPathException e) {
        throw new PipeException(e.toString());
      }
    }
    return expectedDataRegionIds;
  }

  private static class PipeMetaReport {
    private final List<ByteBuffer> pipeMetaBinaryList = new ArrayList<>();
    private final List<Long> pipeRemainingEventCountList = new ArrayList<>();
    private final List<Double> pipeRemainingTimeList = new ArrayList<>();
    private final List<Integer> pipeDegradedStatusList = new ArrayList<>();
    private final List<Map<String, Long>> pipeRecentFailureList = new ArrayList<>();
    private final List<TPipeCompletedDataRegion> pipeCompletedDataRegionList = new ArrayList<>();

    private void setTo(final TDataNodeHeartbeatResp resp) {
      resp.setPipeMetaList(pipeMetaBinaryList);
      resp.setPipeRemainingEventCountList(pipeRemainingEventCountList);
      resp.setPipeRemainingTimeList(pipeRemainingTimeList);
      resp.setPipeDegradedStatusList(pipeDegradedStatusList);
      resp.setPipeRecentFailureList(pipeRecentFailureList);
      resp.setPipeCompletedDataRegionList(pipeCompletedDataRegionList);
    }

    private void setTo(final TPipeHeartbeatResp resp) {
      resp.setPipeMetaList(pipeMetaBinaryList);
      resp.setPipeRemainingEventCountList(pipeRemainingEventCountList);
      resp.setPipeRemainingTimeList(pipeRemainingTimeList);
      resp.setPipeDegradedStatusList(pipeDegradedStatusList);
      resp.setPipeRecentFailureList(pipeRecentFailureList);
      resp.setPipeCompletedDataRegionList(pipeCompletedDataRegionList);
    }
  }

  ///////////////////////// Terminate Logic /////////////////////////

  public void markCompleted(final String pipeName, final int regionId) {
    markCompleted(pipeName, 0, regionId);
  }

  public void markCompleted(final String pipeName, final long creationTime, final int regionId) {
    acquireWriteLock();
    try {
      final PipeMeta pipeMeta =
          creationTime == 0
              ? pipeMetaKeeper.getPipeMeta(pipeName)
              : pipeMetaKeeper.getPipeMeta(pipeName, creationTime);
      if (pipeMeta != null) {
        final PipeDataNodeTask pipeDataNodeTask =
            ((PipeDataNodeTask) pipeTaskManager.getPipeTask(pipeMeta.getStaticMeta(), regionId));
        if (Objects.nonNull(pipeDataNodeTask)) {
          pipeDataNodeTask.markCompleted();
        }
      }
    } finally {
      releaseWriteLock();
    }
  }

  ///////////////////////// Utils /////////////////////////

  public String getPipeModel(final String pipeName, final long creationTime) {
    // Both models can use the same name. Try the indexed keys first, so allocating event blocks
    // does not scan every pipe's metadata.
    PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);
    if (pipeMeta != null && pipeMeta.getStaticMeta().getCreationTime() != creationTime) {
      pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName, true);
      if (pipeMeta == null || pipeMeta.getStaticMeta().getCreationTime() != creationTime) {
        pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName, creationTime);
      }
    }
    return pipeMeta == null
        ? null
        : pipeMeta
            .getStaticMeta()
            .getSourceParameters()
            .getStringOrDefault(
                SystemConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TREE_VALUE);
  }

  public Set<Integer> getPipeTaskRegionIdSet(final String pipeName, final long creationTime) {
    final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName, creationTime);
    return pipeMeta == null
        ? Collections.emptySet()
        : pipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap().keySet();
  }

  /**
   * Returns the DataRegion IDs expected to be transferred by this DataNode for the given pipe, or
   * {@link Optional#empty()} if the task read lock is currently contended and completion cannot be
   * proven yet. If the pipe metadata is absent (for example in unit tests without registered
   * metadata), returns an empty set.
   */
  public Optional<Set<Integer>> getExpectedDataRegionIds(
      final String pipeName, final long creationTime) {
    if (pipeName == null) {
      return Optional.of(Collections.emptySet());
    }
    if (!tryReadLockWithTimeOutInMs(10)) {
      return Optional.empty();
    }
    try {
      final PipeMeta pipeMeta =
          creationTime == 0
              ? pipeMetaKeeper.getPipeMeta(pipeName)
              : pipeMetaKeeper.getPipeMeta(pipeName, creationTime);
      return pipeMeta == null
          ? Optional.of(Collections.emptySet())
          : Optional.of(getExpectedDataRegionIds(pipeMeta));
    } finally {
      releaseReadLock();
    }
  }

  /**
   * Returns {@code true} if the given subscription pipe exists in {@link PipeStatus#RUNNING} state,
   * expects zero local DataRegions on this DataNode, and owns zero local {@link PipeTask}s (for
   * example, all DataRegions of the subscribed data reside on remote DataNodes).
   */
  public boolean isRunningSubscriptionPipeWithoutLocalTasks(
      final String pipeName, final boolean isTableModel) {
    if (!tryReadLockWithTimeOutInMs(10)) {
      return false;
    }
    try {
      final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName, isTableModel);
      if (Objects.isNull(pipeMeta)
          || pipeMeta.getRuntimeMeta().getStatus().get() != PipeStatus.RUNNING
          || pipeMeta.isTaskInstallationIncomplete()) {
        return false;
      }
      final Map<Integer, PipeTask> pipeTasks =
          pipeTaskManager.getPipeTasks(pipeMeta.getStaticMeta());
      return (Objects.isNull(pipeTasks) || pipeTasks.isEmpty())
          && getExpectedDataRegionIds(pipeMeta).isEmpty();
    } finally {
      releaseReadLock();
    }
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
      final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName, creationTime);
      if (pipeMeta == null) {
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

  public boolean hasPipeReleaseRegionRelatedResource(final int consensusGroupId) {
    if (!tryReadLockWithTimeOut(10)) {
      LOGGER.warn(DataNodePipeMessages.FAILED_TO_CHECK_IF_PIPE_HAS_RELEASE, consensusGroupId);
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
      LOGGER.warn(DataNodePipeMessages.EXCEPTION_OCCURS_WHEN_EXECUTING_PIPE_TASK, failure);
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
    final int pipeCount = getPipeCount();
    final long collectStartTime = System.currentTimeMillis();
    final TPipeHeartbeatResp resp = new TPipeHeartbeatResp(new ArrayList<>());
    try {
      collectPipeMetaList(new TPipeHeartbeatReq(Long.MIN_VALUE), resp);
    } catch (final Exception e) {
      LOGGER.warn(
          DataNodePipeMessages
              .EXCEPTION_OCCURRED_WHILE_PERSISTING_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN,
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
        DataNodePipeMessages.COLLECTED_PIPE_METAS_FOR_SHUTDOWN_PROGRESS_PERSIST,
        pipeCount,
        pipeMetaCount,
        pipeMetaSizeInBytes,
        System.currentTimeMillis() - collectStartTime);

    if (resp.getPipeMetaList().isEmpty()) {
      if (pipeCount != 0) {
        LOGGER.info(DataNodePipeMessages.COLLECTED_EMPTY_PIPE_METAS_DURING_SHUTDOWN, pipeCount);
        return false;
      }
      return true;
    }

    LOGGER.info(
        DataNodePipeMessages.START_TO_PERSIST_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN,
        pipeCount,
        normalizedTimeoutInMs);
    final FutureTask<Boolean> persistTask =
        new FutureTask<>(
            () ->
                persistAllProgressIndexInternal(
                    resp, pipeCount, pipeMetaCount, pipeMetaSizeInBytes));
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
            DataNodePipeMessages.FAILED_TO_PERSIST_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN,
            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
      }
      return isConfirmed;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      LOGGER.info(
          DataNodePipeMessages
              .INTERRUPTED_WHILE_PERSISTING_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN);
      return false;
    } catch (final TimeoutException e) {
      LOGGER.warn(
          DataNodePipeMessages.TIMED_OUT_WHILE_PERSISTING_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN,
          TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
      return false;
    } catch (final ExecutionException e) {
      LOGGER.warn(
          DataNodePipeMessages
              .EXCEPTION_OCCURRED_WHILE_PERSISTING_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN,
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
            DataNodePipeMessages.START_TO_PUSH_HEARTBEAT_SHUTDOWN_PIPE_META_TO_CONFIGNODE,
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
          LOGGER.warn(DataNodePipeMessages.FAILED_TO_PERSIST_PROGRESS_INDEX_TO_CONFIGNODE, result);
          LOGGER.warn(
              DataNodePipeMessages.FAILED_TO_PUSH_HEARTBEAT_SHUTDOWN_PIPE_META_TO_CONFIGNODE,
              result,
              pushCostTime);
          return false;
        } else {
          LOGGER.info(
              DataNodePipeMessages
                  .SUCCESSFULLY_FINISHED_PUSH_HEARTBEAT_SHUTDOWN_PIPE_META_TO_CONFIGNODE,
              pipeCount,
              pipeMetaCount,
              pipeMetaSizeInBytes,
              pushCostTime);
          LOGGER.info(DataNodePipeMessages.SUCCESSFULLY_PERSISTED_ALL_PIPE_S_INFO_TO);
          return true;
        }
      }
    } catch (final Exception e) {
      LOGGER.warn(
          DataNodePipeMessages
              .EXCEPTION_OCCURRED_WHILE_PERSISTING_ALL_PIPE_PROGRESS_INDEXES_DURING_SHUTDOWN,
          e);
      return false;
    }
  }

  ///////////////////////// Pipe Consensus /////////////////////////

  public ProgressIndex getPipeTaskProgressIndex(final String pipeName, final int consensusGroupId) {
    if (!tryReadLockWithTimeOut(10)) {
      throw new PipeException(
          String.format(
              DataNodePipeMessages
                  .PIPE_EXCEPTION_FAILED_TO_GET_PIPE_TASK_PROGRESS_INDEX_WITH_PIPE_NAME_S_CFE9DE7C,
              pipeName,
              consensusGroupId));
    }

    try {
      if (!pipeMetaKeeper.containsPipeMeta(pipeName)) {
        throw new PipeException(DataNodePipeMessages.PIPE_META_NOT_FOUND + pipeName);
      }

      final PipeTaskMeta pipeTaskMeta =
          pipeMetaKeeper
              .getPipeMeta(pipeName)
              .getRuntimeMeta()
              .getConsensusGroupId2TaskMetaMap()
              .get(consensusGroupId);
      if (pipeTaskMeta == null) {
        throw new PipeException(
            String.format(
                DataNodePipeMessages
                    .PIPE_EXCEPTION_FAILED_TO_GET_PIPE_TASK_PROGRESS_INDEX_WITH_PIPE_NAME_S_CFE9DE7C,
                pipeName,
                consensusGroupId));
      }
      return pipeTaskMeta.getProgressIndex();
    } finally {
      releaseReadLock();
    }
  }

  @Override
  protected void calculateMemoryUsage(final PipeMeta pipeMetaFromCoordinator)
      throws IllegalPathException {
    final PipeStaticMeta staticMeta = pipeMetaFromCoordinator.getStaticMeta();
    if (!PipeConfig.getInstance().isPipeEnableMemoryCheck()
        || !isInnerSource(staticMeta.getSourceParameters())
        || !PipeType.USER.equals(staticMeta.getPipeType())) {
      return;
    }

    calculateMemoryUsage(staticMeta, collectPipeTasksToBeCreated(pipeMetaFromCoordinator));
  }

  private void calculateMemoryUsage(
      final PipeStaticMeta staticMeta, final List<Pair<Integer, PipeTaskMeta>> pipeTasksToBeCreated)
      throws IllegalPathException {
    if (!PipeConfig.getInstance().isPipeEnableMemoryCheck()
        || !isInnerSource(staticMeta.getSourceParameters())
        || !PipeType.USER.equals(staticMeta.getPipeType())) {
      return;
    }

    if (pipeTasksToBeCreated.isEmpty()) {
      calculateInsertNodeQueueMemory(staticMeta.getSourceParameters(), 1);
      return;
    }

    final MemoryEstimation memoryEstimation =
        calculateIncrementalMemoryUsage(staticMeta, pipeTasksToBeCreated);
    calculateInsertNodeQueueMemory(
        staticMeta.getSourceParameters(), memoryEstimation.dataRegionTaskCount);

    final long needMemory = memoryEstimation.nonFloatingMemoryInBytes;

    PipeMemoryManager pipeMemoryManager = PipeDataNodeResourceManager.memory();
    final long freeMemorySizeInBytes = pipeMemoryManager.getFreeMemorySizeInBytes();
    final long reservedMemorySizeInBytes =
        (long)
            (PipeDataNodeResourceManager.memory().getTotalMemorySizeInBytes()
                * PipeConfig.getInstance().getReservedMemoryPercentage());
    if (freeMemorySizeInBytes < needMemory + reservedMemorySizeInBytes) {
      final String message =
          String.format(
              PipeMessages.NOT_ENOUGH_MEMORY_FOR_PIPE_FORMAT,
              needMemory,
              freeMemorySizeInBytes,
              reservedMemorySizeInBytes,
              PipeDataNodeResourceManager.memory().getTotalMemorySizeInBytes());
      LOGGER.warn(message);
      throw new PipeException(message);
    }
  }

  private List<Pair<Integer, PipeTaskMeta>> collectPipeTasksToBeCreated(
      final PipeMeta pipeMetaFromCoordinator) throws IllegalPathException {
    final PipeStaticMeta pipeStaticMeta = pipeMetaFromCoordinator.getStaticMeta();
    final PipeParameters sourceParameters = pipeStaticMeta.getSourceParameters();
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
      if (pipeStaticMeta.isSourceExternal()) {
        needConstructTask = true;
      } else {
        final DataRegionId dataRegionId = new DataRegionId(consensusGroupId);
        final boolean needConstructDataRegionTask =
            dataRegionIds.contains(dataRegionId)
                && DataRegionListeningFilter.shouldDataRegionBeListened(
                    sourceParameters, dataRegionId, pipeStaticMeta.getPipeType());
        final boolean needConstructSchemaRegionTask =
            schemaRegionIds.contains(new SchemaRegionId(consensusGroupId))
                && SchemaRegionListeningFilter.shouldSchemaRegionBeListened(
                    consensusGroupId, sourceParameters);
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

    // TsFile parser, sink batch, and TsFile read buffer memory are allocated dynamically
    // from PipeMemoryManager only while they are active.
    final long needMemory =
        dataRegionTaskCount > 0 ? calculateAssignerMemory(staticMeta.getSourceParameters()) : 0;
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

    // Snapshot/query and non-streaming sources do not retain InsertNode tablets.
    if (isSnapshotMode(sourceParameters)
        || !sourceParameters.getBooleanOrDefault(
            Arrays.asList(
                PipeSourceConstant.EXTRACTOR_MODE_STREAMING_KEY,
                PipeSourceConstant.SOURCE_MODE_STREAMING_KEY),
            PipeSourceConstant.EXTRACTOR_MODE_STREAMING_DEFAULT_VALUE)) {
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
              PipeMessages.NOT_ENOUGH_FLOATING_MEMORY_FOR_PIPE_FORMAT,
              needFloatingMemory,
              remainingMemory);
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
