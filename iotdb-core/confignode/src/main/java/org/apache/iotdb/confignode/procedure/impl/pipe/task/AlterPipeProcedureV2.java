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
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.schema.SchemaConstant;
import org.apache.iotdb.commons.schema.table.Audit;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.confignode.conf.ConfigNodeDescriptor;
import org.apache.iotdb.confignode.consensus.request.write.pipe.task.AlterPipePlanV2;
import org.apache.iotdb.confignode.i18n.ConfigNodeMessages;
import org.apache.iotdb.confignode.i18n.ProcedureMessages;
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
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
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
  public String getPipeName() {
    return alterPipeRequest.getPipeName();
  }

  @Override
  public boolean executeFromValidateTask(final ConfigNodeProcedureEnv env) throws PipeException {
    LOGGER.info(
        ProcedureMessages.ALTERPIPEPROCEDUREV2_EXECUTEFROMVALIDATETASK,
        alterPipeRequest.getPipeName());

    if (alterPipeRequest.isIfExistsCondition()
        && !pipeTaskInfo.get().isPipeExisted(getPipeName(), alterPipeRequest.isTableModel)) {
      return false;
    }

    if (alterPipeRequest.isReplaceAllExtractorAttributes) {
      alterPipeRequest.setExtractorAttributes(
          PipePluginAgent.normalizeSourceParameters(
                  new PipeParameters(alterPipeRequest.getExtractorAttributes()))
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
    final boolean checkSource =
        hasAnyAttributeAfterKeyNormalization(
            alterPipeRequest.getExtractorAttributes(),
            PipeSourceConstant.EXTRACTOR_IOTDB_USER_KEY,
            PipeSourceConstant.SOURCE_IOTDB_USER_KEY,
            PipeSourceConstant.EXTRACTOR_IOTDB_USERNAME_KEY,
            PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY,
            PipeSourceConstant.EXTRACTOR_IOTDB_PASSWORD_KEY,
            PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY);
    final boolean checkSink =
        hasAnyAttributeAfterKeyNormalization(
            alterPipeRequest.getConnectorAttributes(),
            PipeSinkConstant.CONNECTOR_IOTDB_USER_KEY,
            PipeSinkConstant.SINK_IOTDB_USER_KEY,
            PipeSinkConstant.CONNECTOR_IOTDB_USERNAME_KEY,
            PipeSinkConstant.SINK_IOTDB_USERNAME_KEY,
            PipeSinkConstant.CONNECTOR_IOTDB_PASSWORD_KEY,
            PipeSinkConstant.SINK_IOTDB_PASSWORD_KEY);

    pipeTaskInfo.get().checkAndUpdateRequestBeforeAlterPipe(alterPipeRequest);

    if (checkSource) {
      CreatePipeProcedureV2.checkAndEnrichSourceAuthentication(
          env, alterPipeRequest.getExtractorAttributes());
    }
    if (checkSink) {
      CreatePipeProcedureV2.checkAndEnrichSinkAuthentication(
          env, alterPipeRequest.getConnectorAttributes());
    }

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

  private static boolean hasAnyAttributeAfterKeyNormalization(
      final Map<String, String> attributes, final String... normalizedKeys) {
    if (attributes == null || attributes.isEmpty()) {
      return false;
    }
    for (final String attributeKey : attributes.keySet()) {
      if (attributeKey == null) {
        continue;
      }
      final String trimmedKey = attributeKey.trim();
      for (final String normalizedKey : normalizedKeys) {
        if (trimmedKey.equalsIgnoreCase(normalizedKey)
            || trimmedKey.equalsIgnoreCase(PipeParameters.KeyReducer.reduce(normalizedKey))) {
          return true;
        }
      }
    }
    return false;
  }

  @Override
  public void executeFromCalculateInfoForTask(final ConfigNodeProcedureEnv env) {
    LOGGER.info(
        ProcedureMessages.ALTERPIPEPROCEDUREV2_EXECUTEFROMCALCULATEINFOFORTASK,
        alterPipeRequest.getPipeName());

    final PipeMeta currentPipeMeta =
        pipeTaskInfo
            .get()
            .getPipeMetaByPipeName(alterPipeRequest.getPipeName(), alterPipeRequest.isTableModel);
    currentPipeStaticMeta = currentPipeMeta.getStaticMeta();
    currentPipeRuntimeMeta = currentPipeMeta.getRuntimeMeta();

    final Map<Integer, PipeTaskMeta> currentConsensusGroupId2PipeTaskMeta =
        currentPipeRuntimeMeta.getConsensusGroupId2TaskMetaMap();

    // Deep copy reused attributes
    updatedPipeStaticMeta =
        new PipeStaticMeta(
            alterPipeRequest.getPipeName(),
            pipeTaskInfo.get().generateUniqueCreationTime(alterPipeRequest.getPipeName()),
            new HashMap<>(alterPipeRequest.getExtractorAttributes()),
            new HashMap<>(alterPipeRequest.getProcessorAttributes()),
            new HashMap<>(alterPipeRequest.getConnectorAttributes()));

    // The periodic heartbeat may not have reached ConfigNode immediately before this alter. Pull
    // the current leader checkpoints first so a leader migration does not make the replacement
    // task start from an older coordinator checkpoint.
    final Map<Integer, ProgressIndex> latestProgressIndexMap =
        PipeTaskAgent.isRealtimeOnlyPipe(currentPipeStaticMeta.getSourceParameters())
                == PipeTaskAgent.isRealtimeOnlyPipe(updatedPipeStaticMeta.getSourceParameters())
            ? collectLatestProgressIndexes(
                env, currentPipeStaticMeta, currentConsensusGroupId2PipeTaskMeta)
            : Collections.emptyMap();

    final ConcurrentMap<Integer, PipeTaskMeta> updatedConsensusGroupIdToTaskMetaMap =
        new ConcurrentHashMap<>();
    if (currentPipeStaticMeta.isSourceExternal()) {
      currentConsensusGroupId2PipeTaskMeta.forEach(
          (taskId, pipeTaskMeta) -> {
            final PipeTaskMeta updatedPipeTaskMeta =
                new PipeTaskMeta(pipeTaskMeta.getProgressIndex(), pipeTaskMeta.getLeaderNodeId());
            final ProgressIndex latestProgressIndex = latestProgressIndexMap.get(taskId);
            if (latestProgressIndex != null) {
              updatedPipeTaskMeta.updateProgressIndex(latestProgressIndex);
            }
            updatedConsensusGroupIdToTaskMetaMap.put(taskId, updatedPipeTaskMeta);
          });
    } else {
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
                    && !databaseName.equals(SchemaConstant.AUDIT_DATABASE)
                    && !databaseName.startsWith(SchemaConstant.AUDIT_DATABASE + ".")
                    && !databaseName.equals(Audit.TABLE_MODEL_AUDIT_DATABASE)
                    && !databaseName.startsWith(Audit.TABLE_MODEL_AUDIT_DATABASE + ".")
                    && !Objects.isNull(currentPipeTaskMeta)
                    && !(PipeTaskAgent.isHistoryOnlyPipe(
                            currentPipeStaticMeta.getSourceParameters())
                        && PipeTaskAgent.isHistoryOnlyPipe(
                            updatedPipeStaticMeta.getSourceParameters())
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
                                      currentPipeStaticMeta.getSourceParameters())
                                  && !PipeTaskAgent.isRealtimeOnlyPipe(
                                      updatedPipeStaticMeta.getSourceParameters())
                              ? MinimumProgressIndex.INSTANCE
                              : currentPipeTaskMeta.getProgressIndex(),
                          PipeTaskMeta.isNewlyAdded(currentPipeTaskMeta.getLeaderNodeId())
                                  && !(!PipeTaskAgent.isHistoryOnlyPipe(
                                          currentPipeStaticMeta.getSourceParameters())
                                      && PipeTaskAgent.isHistoryOnlyPipe(
                                          updatedPipeStaticMeta.getSourceParameters()))
                                  && !(!PipeTaskAgent.isRealtimeOnlyPipe(
                                          currentPipeStaticMeta.getSourceParameters())
                                      && PipeTaskAgent.isRealtimeOnlyPipe(
                                          updatedPipeStaticMeta.getSourceParameters()))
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
            // 0 is the consensus group id of the config region, but data region id and schema
            // region id also start from 0, so we use Integer.MIN_VALUE to represent the config
            // region
            Integer.MIN_VALUE,
            new PipeTaskMeta(
                configRegionTaskMeta.getProgressIndex(),
                // The leader of the config region is the config node itself
                ConfigNodeDescriptor.getInstance().getConf().getConfigNodeId()));
      }
    }

    updatedPipeRuntimeMeta = new PipeRuntimeMeta(updatedConsensusGroupIdToTaskMetaMap);

    // If the pipe's previous status was user stopped, then after the alter operation, the pipe's
    // status remains user stopped; otherwise, it becomes running.
    if (!pipeTaskInfo
        .get()
        .isPipeStoppedByUser(alterPipeRequest.getPipeName(), alterPipeRequest.isTableModel)) {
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
              new PipeHeartbeat(response.getPipeMetaList(), null, null, null, null)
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
  public void executeFromWriteConfigNodeConsensus(final ConfigNodeProcedureEnv env)
      throws PipeException {
    LOGGER.info(
        ProcedureMessages.ALTERPIPEPROCEDUREV2_EXECUTEFROMWRITECONFIGNODECONSENSUS,
        alterPipeRequest.getPipeName());

    TSStatus response;
    try {
      response =
          env.getConfigManager()
              .getConsensusManager()
              .write(
                  new AlterPipePlanV2(
                      currentPipeStaticMeta, updatedPipeStaticMeta, updatedPipeRuntimeMeta));
    } catch (final ConsensusException e) {
      LOGGER.warn(ConfigNodeMessages.FAILED_IN_THE_WRITE_API_EXECUTING_THE_CONSENSUS_LAYER_DUE, e);
      response = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      response.setMessage(e.getMessage());
    }
    if (response.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      throw new PipeException(response.getMessage());
    }
    markPipeMetaPersisted();
  }

  @Override
  public void executeFromOperateOnDataNodes(final ConfigNodeProcedureEnv env) throws IOException {
    final String pipeName = alterPipeRequest.getPipeName();
    LOGGER.info(ProcedureMessages.ALTERPIPEPROCEDUREV2_EXECUTEFROMOPERATEONDATANODES, pipeName);

    persistPendingPipeMetaExceptions(env);

    final Map<Integer, TPushPipeMetaResp> respMap = pushAlteredPipeMetaToDataNodes(env);
    if (pipeTaskInfo.get().recordDataNodePushPipeMetaExceptions(respMap, updatedPipeStaticMeta)) {
      writePipeMetaChangesToConfigNodeConsensus(env);
    }
    final String exceptionMessage = parsePushPipeMetaExceptionForPipe(pipeName, respMap);
    if (!exceptionMessage.isEmpty()) {
      LOGGER.warn(
          ProcedureMessages.FAILED_TO_ALTER_PIPE_DETAILS_METADATA_WILL_BE_SYNCHRONIZED_LATER,
          alterPipeRequest.getPipeName(),
          exceptionMessage);
    }
  }

  private Map<Integer, TPushPipeMetaResp> pushAlteredPipeMetaToDataNodes(
      final ConfigNodeProcedureEnv env) throws IOException {
    final List<ByteBuffer> pipeMetaBinaryList = new ArrayList<>();

    final PipeMeta droppedCurrentPipeMeta =
        new PipeMeta(currentPipeStaticMeta, currentPipeRuntimeMeta).deepCopy4TaskAgent();
    droppedCurrentPipeMeta.getRuntimeMeta().getStatus().set(PipeStatus.DROPPED);
    pipeMetaBinaryList.add(
        copyAndFilterOutNonWorkingDataRegionPipeTasks(droppedCurrentPipeMeta).serialize());

    final PipeMeta updatedPipeMeta =
        pipeTaskInfo.get().getPipeMetaByPipeStaticMeta(updatedPipeStaticMeta);
    if (!PipeTaskAgent.isRealtimeOnlyPipe(currentPipeStaticMeta.getSourceParameters())
        && PipeTaskAgent.isRealtimeOnlyPipe(updatedPipeStaticMeta.getSourceParameters())
        && !updatedPipeMeta.getStaticMeta().isSourceExternal()) {
      updatedPipeMeta
          .getStaticMeta()
          .getSourceParameters()
          .addOrReplaceEquivalentAttributes(
              new PipeParameters(
                  Collections.singletonMap(
                      SystemConstant.RESTART_OR_NEWLY_ADDED_KEY, Boolean.FALSE.toString())));
    }
    pipeMetaBinaryList.add(
        copyAndFilterOutNonWorkingDataRegionPipeTasks(updatedPipeMeta).serialize());

    return env.pushMultiPipeMetaToDataNodes(pipeMetaBinaryList, this::setPendingDataNodeIds);
  }

  @Override
  public void rollbackFromValidateTask(final ConfigNodeProcedureEnv env) {
    LOGGER.info(
        ProcedureMessages.ALTERPIPEPROCEDUREV2_ROLLBACKFROMVALIDATETASK,
        alterPipeRequest.getPipeName());
    // Do nothing
  }

  @Override
  public void rollbackFromCalculateInfoForTask(final ConfigNodeProcedureEnv env) {
    LOGGER.info(
        ProcedureMessages.ALTERPIPEPROCEDUREV2_ROLLBACKFROMCALCULATEINFOFORTASK,
        alterPipeRequest.getPipeName());
    // Do nothing
  }

  @Override
  public void rollbackFromWriteConfigNodeConsensus(final ConfigNodeProcedureEnv env) {
    LOGGER.info(
        ProcedureMessages.ALTERPIPEPROCEDUREV2_ROLLBACKFROMWRITECONFIGNODECONSENSUS,
        alterPipeRequest.getPipeName());
    TSStatus response;
    try {
      response =
          env.getConfigManager()
              .getConsensusManager()
              .write(
                  new AlterPipePlanV2(
                      updatedPipeStaticMeta, currentPipeStaticMeta, currentPipeRuntimeMeta));
    } catch (final ConsensusException e) {
      LOGGER.warn(ConfigNodeMessages.FAILED_IN_THE_WRITE_API_EXECUTING_THE_CONSENSUS_LAYER_DUE, e);
      response = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      response.setMessage(e.getMessage());
    }
    if (response.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      throw new PipeException(response.getMessage());
    }
  }

  @Override
  public void rollbackFromOperateOnDataNodes(final ConfigNodeProcedureEnv env) throws IOException {
    LOGGER.info(
        ProcedureMessages.ALTERPIPEPROCEDUREV2_ROLLBACKFROMOPERATEONDATANODES,
        alterPipeRequest.getPipeName());

    // Push all pipe metas to datanode, may be time-consuming
    final String exceptionMessage =
        parsePushPipeMetaExceptionForPipe(
            alterPipeRequest.getPipeName(), pushPipeMetaToDataNodes(env));
    if (!exceptionMessage.isEmpty()) {
      LOGGER.warn(
          ProcedureMessages.FAILED_TO_ROLLBACK_ALTER_PIPE_DETAILS_METADATA_WILL_BE_SYNCHRONIZED,
          alterPipeRequest.getPipeName(),
          exceptionMessage);
    }
  }

  @Override
  public void serialize(final DataOutputStream stream) throws IOException {
    stream.writeShort(procedureType.getTypeCode());
    super.serialize(stream);
    ReadWriteIOUtils.write(alterPipeRequest.getPipeName(), stream);
    ReadWriteIOUtils.write(alterPipeRequest.getProcessorAttributesSize(), stream);
    for (final Map.Entry<String, String> entry :
        alterPipeRequest.getProcessorAttributes().entrySet()) {
      ReadWriteIOUtils.write(entry.getKey(), stream);
      ReadWriteIOUtils.write(entry.getValue(), stream);
    }
    ReadWriteIOUtils.write(alterPipeRequest.getConnectorAttributesSize(), stream);
    for (final Map.Entry<String, String> entry :
        alterPipeRequest.getConnectorAttributes().entrySet()) {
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
    ReadWriteIOUtils.write(alterPipeRequest.isTableModel, stream);
    serializeClientOperation(stream);
    if (isClientOperation()) {
      ReadWriteIOUtils.write(alterPipeRequest.isIfExistsCondition(), stream);
    }
  }

  @Override
  public void deserialize(final ByteBuffer byteBuffer) {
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
    alterPipeRequest.isTableModel =
        byteBuffer.hasRemaining() && ReadWriteIOUtils.readBool(byteBuffer);
    if (deserializeClientOperation(byteBuffer)) {
      alterPipeRequest.setIfExistsCondition(ReadWriteIOUtils.readBool(byteBuffer));
    }
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    AlterPipeProcedureV2 that = (AlterPipeProcedureV2) o;
    return this.alterPipeRequest.getPipeName().equals(that.alterPipeRequest.getPipeName())
        && this.alterPipeRequest.isTableModel == that.alterPipeRequest.isTableModel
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
        alterPipeRequest.isTableModel,
        alterPipeRequest.getExtractorAttributes(),
        alterPipeRequest.getProcessorAttributes(),
        alterPipeRequest.getConnectorAttributes());
  }
}
