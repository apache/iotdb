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

package org.apache.iotdb.confignode.procedure.impl.pipe.task;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TPipeHeartbeatResp;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.MinimumProgressIndex;
import org.apache.iotdb.commons.pipe.agent.plugin.PipePluginAgent;
import org.apache.iotdb.commons.pipe.agent.task.PipeTaskAgent;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStatus;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.schema.SchemaConstant;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.confignode.conf.ConfigNodeDescriptor;
import org.apache.iotdb.confignode.consensus.request.write.pipe.task.AlterPipePlanV2;
import org.apache.iotdb.confignode.manager.pipe.coordinator.PipeManager;
import org.apache.iotdb.confignode.manager.pipe.coordinator.runtime.heartbeat.PipeHeartbeat;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;
import org.apache.iotdb.confignode.procedure.impl.pipe.AbstractOperatePipeProcedureV2;
import org.apache.iotdb.confignode.procedure.impl.pipe.PipeTaskOperation;
import org.apache.iotdb.confignode.procedure.store.ProcedureType;
import org.apache.iotdb.confignode.rpc.thrift.TAlterPipeReq;
import org.apache.iotdb.consensus.exception.ConsensusException;
import org.apache.iotdb.mpp.rpc.thrift.TPushPipeMetaResp;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class AlterPipeProcedureV2 extends AbstractOperatePipeProcedureV2 {

  private static final Logger LOGGER = LoggerFactory.getLogger(AlterPipeProcedureV2.class);

  private TAlterPipeReq alterPipeRequest;

  private PipeStaticMeta currentPipeStaticMeta;
  private PipeStaticMeta updatedPipeStaticMeta;
  private PipeRuntimeMeta currentPipeRuntimeMeta;
  private PipeRuntimeMeta updatedPipeRuntimeMeta;

  private final ProcedureType procedureType;

  public AlterPipeProcedureV2(ProcedureType procedureType) {
    super();
    this.procedureType = procedureType;
  }

  public AlterPipeProcedureV2(TAlterPipeReq alterPipeRequest) throws PipeException {
    super();
    this.alterPipeRequest = alterPipeRequest;
    procedureType = ProcedureType.ALTER_PIPE_PROCEDURE_V3;
  }

  @TestOnly
  public AlterPipeProcedureV2(TAlterPipeReq alterPipeRequest, ProcedureType procedureType)
      throws PipeException {
    super();
    this.alterPipeRequest = alterPipeRequest;
    this.procedureType = procedureType;
  }

  @Override
  protected PipeTaskOperation getOperation() {
    return PipeTaskOperation.ALTER_PIPE;
  }

  @Override
  public boolean executeFromValidateTask(ConfigNodeProcedureEnv env) throws PipeException {
    LOGGER.info(
        "AlterPipeProcedureV2: executeFromValidateTask({})", alterPipeRequest.getPipeName());

    if (alterPipeRequest.isReplaceAllExtractorAttributes) {
      alterPipeRequest.setExtractorAttributes(
          PipePluginAgent.normalizeSourceParameters(
                  new PipeParameters(alterPipeRequest.getExtractorAttributes()))
              .getAttribute());
    }
    if (alterPipeRequest.isReplaceAllProcessorAttributes) {
      alterPipeRequest.setProcessorAttributes(
          PipePluginAgent.normalizeProcessorParameters(
                  new PipeParameters(alterPipeRequest.getProcessorAttributes()))
              .getAttribute());
    }
    if (alterPipeRequest.isReplaceAllConnectorAttributes) {
      alterPipeRequest.setConnectorAttributes(
          PipePluginAgent.normalizeSinkParameters(
                  new PipeParameters(alterPipeRequest.getConnectorAttributes()))
              .getAttribute());
    }

    // We should execute checkBeforeAlterPipe before checking the pipe plugin. This method will
    // update the alterPipeRequest based on the alterPipeRequest and existing pipe metadata.
    if (!pipeTaskInfo.get().checkAndUpdateRequestBeforeAlterPipe(alterPipeRequest)) {
      return false;
    }

    checkAndEnrichSourceAuthentication(env, alterPipeRequest.getExtractorAttributes());

    final PipeManager pipeManager = env.getConfigManager().getPipeManager();
    pipeManager
        .getPipePluginCoordinator()
        .getPipePluginInfo()
        .checkPipePluginExistence(
            alterPipeRequest.getExtractorAttributes(),
            alterPipeRequest.getProcessorAttributes(),
            alterPipeRequest.getConnectorAttributes());

    return true;
  }

  static void checkAndEnrichSourceAuthentication(
      final ConfigNodeProcedureEnv env, final Map<String, String> sourceAttributes) {
    if (sourceAttributes == null
        || new PipeParameters(sourceAttributes)
            .getBooleanOrDefault(SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY, false)) {
      return;
    }
    CreatePipeProcedureV2.checkAndEnrichSourceAuthentication(env, sourceAttributes);
  }

  @Override
  public void executeFromCalculateInfoForTask(ConfigNodeProcedureEnv env) {
    LOGGER.info(
        "AlterPipeProcedureV2: executeFromCalculateInfoForTask({})",
        alterPipeRequest.getPipeName());

    PipeMeta currentPipeMeta =
        pipeTaskInfo.get().getPipeMetaByPipeName(alterPipeRequest.getPipeName());
    currentPipeStaticMeta = currentPipeMeta.getStaticMeta();
    currentPipeRuntimeMeta = currentPipeMeta.getRuntimeMeta();

    final Map<Integer, PipeTaskMeta> currentConsensusGroupId2PipeTaskMeta =
        currentPipeRuntimeMeta.getConsensusGroupId2TaskMetaMap();

    // Deep copy reused attributes
    updatedPipeStaticMeta =
        new PipeStaticMeta(
            alterPipeRequest.getPipeName(),
            System.currentTimeMillis(),
            new HashMap<>(alterPipeRequest.getExtractorAttributes()),
            new HashMap<>(alterPipeRequest.getProcessorAttributes()),
            new HashMap<>(alterPipeRequest.getConnectorAttributes()));

    // The periodic heartbeat may not have reached ConfigNode immediately before this alter. Pull
    // the current leader checkpoints first so a leader migration does not make the replacement
    // task start from an older coordinator checkpoint.
    final Map<Integer, ProgressIndex> latestProgressIndexMap =
        PipeTaskAgent.isRealtimeOnlyPipe(currentPipeStaticMeta.getExtractorParameters())
                == PipeTaskAgent.isRealtimeOnlyPipe(updatedPipeStaticMeta.getExtractorParameters())
            ? collectLatestProgressIndexes(
                env, currentPipeStaticMeta, currentConsensusGroupId2PipeTaskMeta)
            : Collections.emptyMap();

    final ConcurrentMap<Integer, PipeTaskMeta> updatedConsensusGroupIdToTaskMetaMap =
        new ConcurrentHashMap<>();

    // data regions & schema regions
    env.getConfigManager()
        .getLoadManager()
        .getRegionLeaderMap()
        .forEach(
            (regionGroupId, regionLeaderNodeId) -> {
              final String databaseName =
                  env.getConfigManager().getPartitionManager().getRegionDatabase(regionGroupId);
              final PipeTaskMeta currentPipeTaskMeta =
                  currentConsensusGroupId2PipeTaskMeta.get(regionGroupId.getId());
              if (databaseName != null
                  && !databaseName.equals(SchemaConstant.SYSTEM_DATABASE)
                  && !databaseName.startsWith(SchemaConstant.SYSTEM_DATABASE + ".")
                  && currentPipeTaskMeta != null
                  && currentPipeTaskMeta.getLeaderNodeId() == regionLeaderNodeId
                  && !(PipeTaskAgent.isHistoryOnlyPipe(
                          currentPipeStaticMeta.getExtractorParameters())
                      && PipeTaskAgent.isHistoryOnlyPipe(
                          updatedPipeStaticMeta.getExtractorParameters())
                      && regionGroupId.getType() == TConsensusGroupType.DataRegion
                      && currentPipeTaskMeta.isNewlyAdded())) {
                // Pipe only collect user's data, filter metric database here.
                // If it is altered to "pure historical", then the regionIds are always new here,
                // then it will extract all existing data now, not existing data since the
                // original pipe was created
                // Similar for "pure realtime"
                final PipeTaskMeta updatedPipeTaskMeta =
                    new PipeTaskMeta(
                        PipeTaskAgent.isRealtimeOnlyPipe(
                                    currentPipeStaticMeta.getExtractorParameters())
                                && !PipeTaskAgent.isRealtimeOnlyPipe(
                                    updatedPipeStaticMeta.getExtractorParameters())
                            ? MinimumProgressIndex.INSTANCE
                            : currentPipeTaskMeta.getProgressIndex(),
                        PipeTaskMeta.isNewlyAdded(currentPipeTaskMeta.getLeaderNodeId())
                                && !(!PipeTaskAgent.isHistoryOnlyPipe(
                                        currentPipeStaticMeta.getExtractorParameters())
                                    && PipeTaskAgent.isHistoryOnlyPipe(
                                        updatedPipeStaticMeta.getExtractorParameters()))
                                && !(!PipeTaskAgent.isRealtimeOnlyPipe(
                                        currentPipeStaticMeta.getExtractorParameters())
                                    && PipeTaskAgent.isRealtimeOnlyPipe(
                                        updatedPipeStaticMeta.getExtractorParameters()))
                            ? PipeTaskMeta.getRevertedLeader(regionLeaderNodeId)
                            : regionLeaderNodeId);
                final ProgressIndex latestProgressIndex =
                    latestProgressIndexMap.get(regionGroupId.getId());
                if (latestProgressIndex != null) {
                  updatedPipeTaskMeta.updateProgressIndex(latestProgressIndex);
                }
                updatedConsensusGroupIdToTaskMetaMap.put(
                    regionGroupId.getId(), updatedPipeTaskMeta);
              }
            });

    final PipeTaskMeta configRegionTaskMeta =
        currentConsensusGroupId2PipeTaskMeta.get(Integer.MIN_VALUE);
    if (Objects.nonNull(configRegionTaskMeta)) {
      // config region
      updatedConsensusGroupIdToTaskMetaMap.put(
          // 0 is the consensus group id of the config region, but data region id and schema region
          // id also start from 0, so we use Integer.MIN_VALUE to represent the config region
          Integer.MIN_VALUE,
          new PipeTaskMeta(
              configRegionTaskMeta.getProgressIndex(),
              // The leader of the config region is the config node itself
              ConfigNodeDescriptor.getInstance().getConf().getConfigNodeId()));
    }

    updatedPipeRuntimeMeta = new PipeRuntimeMeta(updatedConsensusGroupIdToTaskMetaMap);

    // If the pipe's previous status was user stopped, then after the alter operation, the pipe's
    // status remains user stopped; otherwise, it becomes running.
    if (!pipeTaskInfo.get().isPipeStoppedByUser(alterPipeRequest.getPipeName())) {
      updatedPipeRuntimeMeta.getStatus().set(PipeStatus.RUNNING);
    }
  }

  private Map<Integer, ProgressIndex> collectLatestProgressIndexes(
      final ConfigNodeProcedureEnv env,
      final PipeStaticMeta pipeStaticMeta,
      final Map<Integer, PipeTaskMeta> taskMetaMap) {
    final Set<Integer> leaderNodeIds = new HashSet<>();
    final Set<Integer> registeredDataNodeIds =
        env.getConfigManager().getNodeManager().getRegisteredDataNodeLocations().keySet();
    taskMetaMap.forEach(
        (consensusGroupId, taskMeta) -> {
          // The ConfigRegion task is led by a ConfigNode, not by a DataNode.
          if (consensusGroupId != Integer.MIN_VALUE
              && registeredDataNodeIds.contains(taskMeta.getLeaderNodeId())) {
            leaderNodeIds.add(taskMeta.getLeaderNodeId());
          }
        });

    if (leaderNodeIds.isEmpty()) {
      return Collections.emptyMap();
    }

    final Map<Integer, TPipeHeartbeatResp> responseMap =
        env.collectPipeMetaFromDataNodes(leaderNodeIds);
    final Map<Integer, ProgressIndex> latestProgressIndexMap = new HashMap<>();
    responseMap.forEach(
        (dataNodeId, response) -> {
          if (response == null || !response.isSetPipeMetaList()) {
            return;
          }

          final PipeMeta pipeMetaFromDataNode =
              new PipeHeartbeat(response.getPipeMetaList(), null, null, null)
                  .getPipeMeta(pipeStaticMeta);
          if (pipeMetaFromDataNode == null) {
            return;
          }

          pipeMetaFromDataNode
              .getRuntimeMeta()
              .getConsensusGroupId2TaskMetaMap()
              .forEach(
                  (consensusGroupId, taskMetaFromDataNode) -> {
                    final PipeTaskMeta taskMetaFromCoordinator = taskMetaMap.get(consensusGroupId);
                    if (taskMetaFromCoordinator == null
                        || taskMetaFromCoordinator.getLeaderNodeId() != dataNodeId) {
                      return;
                    }
                    latestProgressIndexMap.merge(
                        consensusGroupId,
                        taskMetaFromDataNode.getProgressIndex(),
                        ProgressIndex::updateToMinimumEqualOrIsAfterProgressIndex);
                  });
        });
    return latestProgressIndexMap;
  }

  @Override
  public void executeFromWriteConfigNodeConsensus(ConfigNodeProcedureEnv env) throws PipeException {
    LOGGER.info(
        "AlterPipeProcedureV2: executeFromWriteConfigNodeConsensus({})",
        alterPipeRequest.getPipeName());

    TSStatus response;
    try {
      response =
          env.getConfigManager()
              .getConsensusManager()
              .write(new AlterPipePlanV2(updatedPipeStaticMeta, updatedPipeRuntimeMeta));
    } catch (ConsensusException e) {
      LOGGER.warn("Failed in the write API executing the consensus layer due to: ", e);
      response = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      response.setMessage(e.getMessage());
    }
    if (response.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      throw new PipeException(response.getMessage());
    }
  }

  @Override
  public void executeFromOperateOnDataNodes(ConfigNodeProcedureEnv env) throws IOException {
    final String pipeName = alterPipeRequest.getPipeName();
    LOGGER.info("AlterPipeProcedureV2: executeFromOperateOnDataNodes({})", pipeName);

    persistPendingPipeMetaExceptions(env);

    final Map<Integer, TPushPipeMetaResp> respMap =
        !PipeTaskAgent.isRealtimeOnlyPipe(currentPipeStaticMeta.getExtractorParameters())
                && PipeTaskAgent.isRealtimeOnlyPipe(updatedPipeStaticMeta.getExtractorParameters())
            ? pushSinglePipeMetaToDataNodes4Realtime(pipeName, env)
            : pushSinglePipeMetaToDataNodes(pipeName, env);
    if (pipeTaskInfo.get().recordDataNodePushPipeMetaExceptions(respMap, updatedPipeStaticMeta)) {
      writePipeMetaChangesToConfigNodeConsensus(env);
    }
    final String exceptionMessage = parsePushPipeMetaExceptionForPipe(pipeName, respMap);
    if (!exceptionMessage.isEmpty()) {
      LOGGER.warn(
          "Failed to alter pipe {}, details: {}, metadata will be synchronized later.",
          alterPipeRequest.getPipeName(),
          exceptionMessage);
    }
  }

  @Override
  public void rollbackFromValidateTask(ConfigNodeProcedureEnv env) {
    LOGGER.info(
        "AlterPipeProcedureV2: rollbackFromValidateTask({})", alterPipeRequest.getPipeName());
    // Do nothing
  }

  @Override
  public void rollbackFromCalculateInfoForTask(ConfigNodeProcedureEnv env) {
    LOGGER.info(
        "AlterPipeProcedureV2: rollbackFromCalculateInfoForTask({})",
        alterPipeRequest.getPipeName());
    // Do nothing
  }

  @Override
  public void rollbackFromWriteConfigNodeConsensus(ConfigNodeProcedureEnv env) {
    LOGGER.info(
        "AlterPipeProcedureV2: rollbackFromWriteConfigNodeConsensus({})",
        alterPipeRequest.getPipeName());
    TSStatus response;
    try {
      response =
          env.getConfigManager()
              .getConsensusManager()
              .write(new AlterPipePlanV2(currentPipeStaticMeta, currentPipeRuntimeMeta));
    } catch (ConsensusException e) {
      LOGGER.warn("Failed in the write API executing the consensus layer due to: ", e);
      response = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      response.setMessage(e.getMessage());
    }
    if (response.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      throw new PipeException(response.getMessage());
    }
  }

  @Override
  public void rollbackFromOperateOnDataNodes(ConfigNodeProcedureEnv env) throws IOException {
    LOGGER.info(
        "AlterPipeProcedureV2: rollbackFromOperateOnDataNodes({})", alterPipeRequest.getPipeName());

    // Push all pipe metas to datanode, may be time-consuming
    String exceptionMessage =
        parsePushPipeMetaExceptionForPipe(
            alterPipeRequest.getPipeName(), pushPipeMetaToDataNodes(env));
    if (!exceptionMessage.isEmpty()) {
      LOGGER.warn(
          "Failed to rollback alter pipe {}, details: {}, metadata will be synchronized later.",
          alterPipeRequest.getPipeName(),
          exceptionMessage);
    }
  }

  @Override
  public void serialize(DataOutputStream stream) throws IOException {
    stream.writeShort(procedureType.getTypeCode());
    super.serialize(stream);
    ReadWriteIOUtils.write(alterPipeRequest.getPipeName(), stream);
    ReadWriteIOUtils.write(alterPipeRequest.getProcessorAttributesSize(), stream);
    for (Map.Entry<String, String> entry : alterPipeRequest.getProcessorAttributes().entrySet()) {
      ReadWriteIOUtils.write(entry.getKey(), stream);
      ReadWriteIOUtils.write(entry.getValue(), stream);
    }
    ReadWriteIOUtils.write(alterPipeRequest.getConnectorAttributesSize(), stream);
    for (Map.Entry<String, String> entry : alterPipeRequest.getConnectorAttributes().entrySet()) {
      ReadWriteIOUtils.write(entry.getKey(), stream);
      ReadWriteIOUtils.write(entry.getValue(), stream);
    }
    ReadWriteIOUtils.write(alterPipeRequest.isReplaceAllProcessorAttributes, stream);
    ReadWriteIOUtils.write(alterPipeRequest.isReplaceAllConnectorAttributes, stream);
    if (currentPipeStaticMeta != null) {
      ReadWriteIOUtils.write(true, stream);
      currentPipeStaticMeta.serialize(stream);
    } else {
      ReadWriteIOUtils.write(false, stream);
    }
    if (updatedPipeStaticMeta != null) {
      ReadWriteIOUtils.write(true, stream);
      updatedPipeStaticMeta.serialize(stream);
    } else {
      ReadWriteIOUtils.write(false, stream);
    }
    if (currentPipeRuntimeMeta != null) {
      ReadWriteIOUtils.write(true, stream);
      currentPipeRuntimeMeta.serialize(stream);
    } else {
      ReadWriteIOUtils.write(false, stream);
    }
    if (updatedPipeRuntimeMeta != null) {
      ReadWriteIOUtils.write(true, stream);
      updatedPipeRuntimeMeta.serialize(stream);
    } else {
      ReadWriteIOUtils.write(false, stream);
    }

    if (procedureType.getTypeCode() == ProcedureType.ALTER_PIPE_PROCEDURE_V3.getTypeCode()) {
      ReadWriteIOUtils.write(alterPipeRequest.getExtractorAttributesSize(), stream);
      for (Map.Entry<String, String> entry : alterPipeRequest.getExtractorAttributes().entrySet()) {
        ReadWriteIOUtils.write(entry.getKey(), stream);
        ReadWriteIOUtils.write(entry.getValue(), stream);
      }
      ReadWriteIOUtils.write(alterPipeRequest.isReplaceAllExtractorAttributes, stream);
    }
  }

  @Override
  public void deserialize(ByteBuffer byteBuffer) {
    super.deserialize(byteBuffer);
    alterPipeRequest =
        new TAlterPipeReq()
            .setPipeName(ReadWriteIOUtils.readString(byteBuffer))
            .setExtractorAttributes(new HashMap<>())
            .setProcessorAttributes(new HashMap<>())
            .setConnectorAttributes(new HashMap<>());

    int size = ReadWriteIOUtils.readInt(byteBuffer);
    for (int i = 0; i < size; ++i) {
      alterPipeRequest
          .getProcessorAttributes()
          .put(ReadWriteIOUtils.readString(byteBuffer), ReadWriteIOUtils.readString(byteBuffer));
    }
    size = ReadWriteIOUtils.readInt(byteBuffer);
    for (int i = 0; i < size; ++i) {
      alterPipeRequest
          .getConnectorAttributes()
          .put(ReadWriteIOUtils.readString(byteBuffer), ReadWriteIOUtils.readString(byteBuffer));
    }
    alterPipeRequest.isReplaceAllProcessorAttributes = ReadWriteIOUtils.readBool(byteBuffer);
    alterPipeRequest.isReplaceAllConnectorAttributes = ReadWriteIOUtils.readBool(byteBuffer);
    if (ReadWriteIOUtils.readBool(byteBuffer)) {
      currentPipeStaticMeta = PipeStaticMeta.deserialize(byteBuffer);
    }
    if (ReadWriteIOUtils.readBool(byteBuffer)) {
      updatedPipeStaticMeta = PipeStaticMeta.deserialize(byteBuffer);
    }
    if (ReadWriteIOUtils.readBool(byteBuffer)) {
      currentPipeRuntimeMeta = PipeRuntimeMeta.deserialize(byteBuffer);
    }
    if (ReadWriteIOUtils.readBool(byteBuffer)) {
      updatedPipeRuntimeMeta = PipeRuntimeMeta.deserialize(byteBuffer);
    }
    if (procedureType.getTypeCode() == ProcedureType.ALTER_PIPE_PROCEDURE_V3.getTypeCode()) {
      size = ReadWriteIOUtils.readInt(byteBuffer);
      for (int i = 0; i < size; ++i) {
        alterPipeRequest
            .getExtractorAttributes()
            .put(ReadWriteIOUtils.readString(byteBuffer), ReadWriteIOUtils.readString(byteBuffer));
      }
      alterPipeRequest.isReplaceAllExtractorAttributes = ReadWriteIOUtils.readBool((byteBuffer));
    } else {
      alterPipeRequest.setExtractorAttributes(new HashMap<>());
      alterPipeRequest.isReplaceAllExtractorAttributes = false;
    }
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    AlterPipeProcedureV2 that = (AlterPipeProcedureV2) o;
    return this.alterPipeRequest.getPipeName().equals(that.alterPipeRequest.getPipeName())
        && this.alterPipeRequest
            .getExtractorAttributes()
            .toString()
            .equals(that.alterPipeRequest.getExtractorAttributes().toString())
        && this.alterPipeRequest
            .getProcessorAttributes()
            .toString()
            .equals(that.alterPipeRequest.getProcessorAttributes().toString())
        && this.alterPipeRequest
            .getConnectorAttributes()
            .toString()
            .equals(that.alterPipeRequest.getConnectorAttributes().toString());
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        alterPipeRequest.getPipeName(),
        alterPipeRequest.getExtractorAttributes(),
        alterPipeRequest.getProcessorAttributes(),
        alterPipeRequest.getConnectorAttributes());
  }
}
