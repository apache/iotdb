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

package org.apache.iotdb.confignode.manager.pipe.coordinator.task;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStatus;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.pipe.resource.log.PipeLogger;
import org.apache.iotdb.confignode.consensus.request.read.pipe.task.ShowPipePlanV2;
import org.apache.iotdb.confignode.consensus.response.pipe.task.PipeTableResp;
import org.apache.iotdb.confignode.i18n.ConfigNodeMessages;
import org.apache.iotdb.confignode.i18n.ManagerMessages;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.pipe.agent.PipeConfigNodeAgent;
import org.apache.iotdb.confignode.persistence.pipe.PipeTaskInfo;
import org.apache.iotdb.confignode.rpc.thrift.TAlterPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreatePipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TDropPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TGetAllPipeInfoResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeResp;
import org.apache.iotdb.confignode.rpc.thrift.TStartPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TStopPipeReq;
import org.apache.iotdb.consensus.exception.ConsensusException;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

public class PipeTaskCoordinator {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeTaskCoordinator.class);

  private final ConfigManager configManager;

  // NEVER EXPOSE THIS DIRECTLY TO THE OUTSIDE
  private final PipeTaskInfo pipeTaskInfo;

  private final PipeTaskCoordinatorLock pipeTaskCoordinatorLock;

  public PipeTaskCoordinator(ConfigManager configManager, PipeTaskInfo pipeTaskInfo) {
    this.configManager = configManager;
    this.pipeTaskInfo = pipeTaskInfo;
    this.pipeTaskCoordinatorLock = new PipeTaskCoordinatorLock();
  }

  /**
   * Lock the pipe task coordinator.
   *
   * @return the pipe task info holder, which can be used to get the pipe task info. The holder is
   *     null if the lock is not acquired.
   */
  public AtomicReference<PipeTaskInfo> tryLock() {
    return pipeTaskCoordinatorLock.tryLock() ? new AtomicReference<>(pipeTaskInfo) : null;
  }

  public AtomicReference<PipeTaskInfo> tryLockImmediately() {
    return pipeTaskCoordinatorLock.tryLockImmediately()
        ? new AtomicReference<>(pipeTaskInfo)
        : null;
  }

  /**
   * Lock the pipe task coordinator.
   *
   * @return the {@link PipeTaskInfo} holder, which can be used to get the {@link PipeTaskInfo}.
   *     Wait until lock is acquired
   */
  public AtomicReference<PipeTaskInfo> lock() {
    pipeTaskCoordinatorLock.lock();
    return new AtomicReference<>(pipeTaskInfo);
  }

  /**
   * Unlock the pipe task coordinator. Calling this method will clear the pipe task info holder,
   * which means that the holder will be null after calling this method.
   */
  public void unlock() {
    pipeTaskCoordinatorLock.unlock();
  }

  public boolean isLocked() {
    return pipeTaskCoordinatorLock.isLocked();
  }

  /** Caller should ensure that the method is called in the lock {@link #lock()}. */
  public TSStatus createPipe(TCreatePipeReq req) {
    if (!PipeConfigNodeAgent.isPipeDataInsertionEnabled(req.getExtractorAttributes())) {
      return pipeDataInsertionDisabledStatus();
    }

    final TSStatus status;
    if (req.getPipeName().startsWith(PipeStaticMeta.CONSENSUS_PIPE_PREFIX)) {
      status = configManager.getProcedureManager().createConsensusPipe(req);
    } else if (isDoubleLivingPipe(req)) {
      status = createDoubleLivingPipe(req);
    } else {
      status = configManager.getProcedureManager().createPipe(req);
    }
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      LOGGER.warn(ManagerMessages.FAILED_TO_CREATE_PIPE_RESULT_STATUS, req.getPipeName(), status);
    }
    return status;
  }

  private boolean isDoubleLivingPipe(final TCreatePipeReq req) {
    return PipeSourceConstant.isDoubleLiving(new PipeParameters(req.getExtractorAttributes()));
  }

  private TSStatus createDoubleLivingPipe(final TCreatePipeReq req) {
    final PipeParameters sourceParameters = new PipeParameters(req.getExtractorAttributes());
    final TSStatus validationStatus = validateDoubleLivingPipeParameters(sourceParameters);
    if (TSStatusCode.SUCCESS_STATUS.getStatusCode() != validationStatus.getCode()) {
      return validationStatus;
    }
    final String currentDialect =
        sourceParameters.getStringOrDefault(
            SystemConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TREE_VALUE);
    final String firstDialect =
        SystemConstant.SQL_DIALECT_TREE_VALUE.equals(currentDialect)
            ? SystemConstant.SQL_DIALECT_TREE_VALUE
            : SystemConstant.SQL_DIALECT_TABLE_VALUE;
    final String secondDialect =
        SystemConstant.SQL_DIALECT_TREE_VALUE.equals(firstDialect)
            ? SystemConstant.SQL_DIALECT_TABLE_VALUE
            : SystemConstant.SQL_DIALECT_TREE_VALUE;

    final TCreatePipeReq firstReq =
        cloneCreatePipeRequestWithDialect(req, sourceParameters, firstDialect);
    final TCreatePipeReq secondReq =
        cloneCreatePipeRequestWithDialect(req, sourceParameters, secondDialect);
    final boolean shouldCreateFirstPipe;
    final boolean shouldCreateSecondPipe;
    try {
      shouldCreateFirstPipe = pipeTaskInfo.checkBeforeCreatePipe(firstReq);
      shouldCreateSecondPipe = pipeTaskInfo.checkBeforeCreatePipe(secondReq);
    } catch (final Exception e) {
      return RpcUtils.getStatus(TSStatusCode.PIPE_ERROR, e.getMessage());
    }

    TSStatus firstStatus = RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    if (shouldCreateFirstPipe) {
      firstStatus = configManager.getProcedureManager().createPipe(firstReq);
      if (TSStatusCode.SUCCESS_STATUS.getStatusCode() != firstStatus.getCode()) {
        return firstStatus;
      }
    }
    if (!shouldCreateSecondPipe) {
      return firstStatus;
    }

    final TSStatus secondStatus = configManager.getProcedureManager().createPipe(secondReq);
    if (TSStatusCode.SUCCESS_STATUS.getStatusCode() == secondStatus.getCode()) {
      return secondStatus;
    }
    if (shouldCreateFirstPipe) {
      configManager
          .getProcedureManager()
          .dropPipe(
              firstReq.getPipeName(), SystemConstant.SQL_DIALECT_TABLE_VALUE.equals(firstDialect));
    }
    return secondStatus;
  }

  private TSStatus validateDoubleLivingPipeParameters(final PipeParameters sourceParameters) {
    return PipeSourceConstant.isForwardingPipeRequestsEnabled(sourceParameters)
        ? RpcUtils.getStatus(
            TSStatusCode.PIPE_ERROR,
            PipeMessages
                .EXCEPTION_FORWARDING_PIPE_REQUESTS_CAN_NOT_SPECIFIED_TRUE_DOUBLE_LIVING_ENABLED_B000E8A1)
        : RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  private TCreatePipeReq cloneCreatePipeRequestWithDialect(
      final TCreatePipeReq req, final PipeParameters sourceParameters, final String sqlDialect) {
    final Map<String, String> sourceAttributes = new HashMap<>(sourceParameters.getAttribute());
    PipeSourceConstant.removeDoubleLivingAttributes(sourceAttributes);
    PipeSourceConstant.disableForwardingPipeRequests(sourceAttributes);
    sourceAttributes.put(SystemConstant.SQL_DIALECT_KEY, sqlDialect);
    sourceAttributes.put(
        SystemConstant.PIPE_VISIBILITY_KEY, SystemConstant.PIPE_VISIBILITY_STRICT_VALUE);

    final TCreatePipeReq clonedReq =
        new TCreatePipeReq()
            .setPipeName(req.getPipeName())
            .setExtractorAttributes(sourceAttributes)
            .setProcessorAttributes(cloneAttributes(req.getProcessorAttributes()))
            .setConnectorAttributes(cloneAttributes(req.getConnectorAttributes()));
    if (req.isSetIfNotExistsCondition()) {
      clonedReq.setIfNotExistsCondition(req.isIfNotExistsCondition());
    }
    if (req.isSetNeedManuallyStart()) {
      clonedReq.setNeedManuallyStart(req.isNeedManuallyStart());
    }
    return clonedReq;
  }

  private Map<String, String> cloneAttributes(final Map<String, String> attributes) {
    return new HashMap<>(attributes == null ? Collections.emptyMap() : attributes);
  }

  /** Caller should ensure that the method is called in the lock {@link #lock()}. */
  public TSStatus alterPipe(TAlterPipeReq req) {
    final String pipeName = req.getPipeName();
    final boolean isSetIfExistsCondition =
        req.isSetIfExistsCondition() && req.isIfExistsCondition();
    final boolean isTableModel =
        resolveIsTableModel(pipeName, req.isSetIsTableModel(), req.isTableModel);
    if (pipeTaskInfo.isPipeBeingDropped(pipeName, isTableModel)) {
      return RpcUtils.getStatus(
          TSStatusCode.PIPE_ERROR,
          String.format(
              ConfigNodeMessages
                  .EXCEPTION_FAILED_TO_ALTER_PIPE_ARG_THE_PIPE_IS_BEING_DROPPED_919F1E2B,
              pipeName));
    }
    final PipeMeta currentPipeMeta = pipeTaskInfo.getPipeMetaByPipeName(pipeName, isTableModel);
    if (currentPipeMeta == null) {
      return isSetIfExistsCondition
          ? RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS)
          : RpcUtils.getStatus(
              TSStatusCode.PIPE_NOT_EXIST_ERROR,
              String.format(
                  ManagerMessages
                      .MESSAGE_FAILED_TO_ALTER_PIPE_ARG_FAILURES_ARG_DOES_NOT_EXIST_169BDB85,
                  pipeName,
                  pipeName));
    }
    if (!prepareSourceAuthenticationForAlter(
        currentPipeMeta.getStaticMeta().getSourceParameters(), req)) {
      return RpcUtils.getStatus(
          TSStatusCode.NO_PERMISSION,
          String.format(
              ManagerMessages
                  .MESSAGE_ONLY_THE_ADMINISTRATOR_OR_THE_SOURCE_USER_CAN_ALTER_PIPE_ARG_WITHOUT_NEW_SOURCE_CREDENTIALS_85878C74,
              pipeName));
    }
    if (!PipeConfigNodeAgent.isPipeDataInsertionEnabled(
        getUpdatedSourceParameters(req, currentPipeMeta))) {
      return pipeDataInsertionDisabledStatus();
    }
    req.setIsTableModel(isTableModel);
    final TSStatus status = configManager.getProcedureManager().alterPipe(req);
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      LOGGER.warn(ManagerMessages.FAILED_TO_ALTER_PIPE_RESULT_STATUS, req.getPipeName(), status);
    }
    return status;
  }

  static boolean prepareSourceAuthenticationForAlter(
      final PipeParameters currentSource, final TAlterPipeReq request) {
    if (request.isReplaceAllExtractorAttributes) {
      return true;
    }

    final Map<String, String> updates =
        new HashMap<>(
            request.getExtractorAttributes() == null
                ? Collections.emptyMap()
                : request.getExtractorAttributes());
    final boolean injectedUpdate =
        new PipeParameters(updates)
            .getBooleanOrDefault(SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY, false);
    if (!injectedUpdate
        && updates.keySet().stream().anyMatch(key -> "password".equals(sourceAttributeName(key)))) {
      // Explicit credentials are validated by the ALTER procedure after merging.
      return true;
    }

    final boolean injectedSource =
        currentSource.getBooleanOrDefault(SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY, false);
    if (injectedSource && !canKeepSourceIdentity(currentSource, request)) {
      return false;
    }

    // Leave the stored identity and password to PipeTaskInfo's merge. In particular, a
    // connector-only change must not turn the operator into the source user.
    if (injectedUpdate || injectedSource) {
      updates.keySet().removeIf(PipeTaskCoordinator::isSourceAuthenticationKey);
      updates.remove(SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY);
    }
    request.setExtractorAttributes(updates);
    return true;
  }

  private static boolean canKeepSourceIdentity(
      final PipeParameters currentSource, final TAlterPipeReq request) {
    if (request.isSetAlteringUserId()) {
      if (request.getAlteringUserId() == IoTDBConstant.SUPER_USER_ID) {
        return true;
      }
      final String sourceUserId =
          currentSource.getStringByKeys(
              PipeSourceConstant.EXTRACTOR_IOTDB_USER_ID, PipeSourceConstant.SOURCE_IOTDB_USER_ID);
      if (sourceUserId != null) {
        return sourceUserId.equals(String.valueOf(request.getAlteringUserId()));
      }
    }
    return request.isSetAlteringUserName()
        && request
            .getAlteringUserName()
            .equals(
                currentSource.getStringByKeys(
                    PipeSourceConstant.EXTRACTOR_IOTDB_USER_KEY,
                    PipeSourceConstant.SOURCE_IOTDB_USER_KEY,
                    PipeSourceConstant.EXTRACTOR_IOTDB_USERNAME_KEY,
                    PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY));
  }

  private static String sourceAttributeName(final String attributeKey) {
    if (attributeKey == null) {
      return "";
    }
    final String key = attributeKey.trim().toLowerCase(Locale.ROOT);
    for (String prefix : new String[] {"extractor.", "source."}) {
      if (key.startsWith(prefix)) {
        return key.substring(prefix.length());
      }
    }
    return key;
  }

  private static boolean isSourceAuthenticationKey(final String attributeKey) {
    final String key = sourceAttributeName(attributeKey);
    return key.equals("user")
        || key.equals("username")
        || key.equals("password")
        || key.equals("user-id")
        || key.equals("userid")
        || key.equals("cli-hostname");
  }

  /** Caller should ensure that the method is called in the lock {@link #lock()}. */
  private TSStatus startPipe(String pipeName) {
    return startPipe(pipeName, false);
  }

  private TSStatus startPipe(String pipeName, boolean isTableModel) {
    final TSStatus status;
    if (pipeName.startsWith(PipeStaticMeta.CONSENSUS_PIPE_PREFIX)) {
      status = configManager.getProcedureManager().startConsensusPipe(pipeName);
    } else {
      status = configManager.getProcedureManager().startPipe(pipeName, isTableModel);
    }
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      LOGGER.warn(ManagerMessages.FAILED_TO_START_PIPE_RESULT_STATUS, pipeName, status);
    }
    return status;
  }

  /** Caller should ensure that the method is called in the lock {@link #lock()}. */
  public TSStatus startPipe(TStartPipeReq req) {
    final String pipeName = req.getPipeName();
    final boolean isTableModel =
        resolveIsTableModel(pipeName, req.isSetIsTableModel(), req.isTableModel);
    if (pipeTaskInfo.isPipeBeingDropped(pipeName, isTableModel)) {
      return RpcUtils.getStatus(
          TSStatusCode.PIPE_ERROR,
          String.format(
              ConfigNodeMessages
                  .EXCEPTION_FAILED_TO_START_PIPE_ARG_THE_PIPE_IS_BEING_DROPPED_B41F4638,
              pipeName));
    }
    final PipeMeta pipeMeta = pipeTaskInfo.getPipeMetaByPipeName(pipeName, isTableModel);
    if (pipeMeta == null) {
      return RpcUtils.getStatus(
          TSStatusCode.PIPE_NOT_EXIST_ERROR,
          String.format(
              ManagerMessages.MESSAGE_FAILED_TO_START_PIPE_ARG_FAILURES_ARG_DOES_NOT_EXIST_F13A63EE,
              pipeName,
              pipeName));
    }
    if (!PipeConfigNodeAgent.isPipeDataInsertionEnabled(
        pipeMeta.getStaticMeta().getSourceParameters())) {
      return pipeDataInsertionDisabledStatus();
    }
    return startPipe(pipeName, isTableModel);
  }

  private PipeParameters getUpdatedSourceParameters(
      final TAlterPipeReq req, final PipeMeta currentPipeMeta) {
    if (req.isReplaceAllExtractorAttributes) {
      return new PipeParameters(
          req.getExtractorAttributes() == null
              ? Collections.emptyMap()
              : req.getExtractorAttributes());
    }

    final PipeParameters sourceParameters =
        new PipeParameters(
            new HashMap<>(currentPipeMeta.getStaticMeta().getSourceParameters().getAttribute()));
    if (req.getExtractorAttributes() != null && !req.getExtractorAttributes().isEmpty()) {
      sourceParameters.addOrReplaceEquivalentAttributes(
          new PipeParameters(req.getExtractorAttributes()));
    }
    return sourceParameters;
  }

  private TSStatus pipeDataInsertionDisabledStatus() {
    return RpcUtils.getStatus(
        TSStatusCode.UNSUPPORTED_OPERATION,
        PipeMessages
            .MESSAGE_PIPE_DATA_INSERTION_IS_DISABLED_WHEN_DATA_REGION_CONSENSUS_PROTOCOL_IS_RATIS_7D669ECC);
  }

  /** Caller should ensure that the method is called in the lock {@link #lock()}. */
  private TSStatus stopPipe(String pipeName) {
    return stopPipe(pipeName, false);
  }

  private TSStatus stopPipe(String pipeName, boolean isTableModel) {
    final TSStatus status;
    if (pipeName.startsWith(PipeStaticMeta.CONSENSUS_PIPE_PREFIX)) {
      status = configManager.getProcedureManager().stopConsensusPipe(pipeName);
    } else {
      status = configManager.getProcedureManager().stopPipe(pipeName, isTableModel);
    }
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      LOGGER.warn(ManagerMessages.FAILED_TO_STOP_PIPE_RESULT_STATUS, pipeName, status);
    }
    return status;
  }

  /** Caller should ensure that the method is called in the lock {@link #lock()}. */
  public TSStatus stopPipe(TStopPipeReq req) {
    final String pipeName = req.getPipeName();
    final boolean isTableModel =
        resolveIsTableModel(pipeName, req.isSetIsTableModel(), req.isTableModel);
    if (pipeTaskInfo.isPipeBeingDropped(pipeName, isTableModel)) {
      return RpcUtils.getStatus(
          TSStatusCode.PIPE_ERROR,
          String.format(
              ConfigNodeMessages
                  .EXCEPTION_FAILED_TO_STOP_PIPE_ARG_THE_PIPE_IS_BEING_DROPPED_37AFB22B,
              pipeName));
    }
    if (!pipeTaskInfo.isPipeExisted(pipeName, isTableModel)) {
      return RpcUtils.getStatus(
          TSStatusCode.PIPE_NOT_EXIST_ERROR,
          String.format(
              ManagerMessages.MESSAGE_FAILED_TO_STOP_PIPE_ARG_FAILURES_ARG_DOES_NOT_EXIST_8FB85886,
              pipeName,
              pipeName));
    }
    return stopPipe(pipeName, isTableModel);
  }

  /** Caller should ensure that the method is called in the lock {@link #lock()}. */
  public TSStatus dropPipe(TDropPipeReq req) {
    final String pipeName = req.getPipeName();
    final boolean isSetIfExistsCondition =
        req.isSetIfExistsCondition() && req.isIfExistsCondition();
    final boolean isTableModel =
        resolveIsTableModel(pipeName, req.isSetIsTableModel(), req.isTableModel);
    if (!pipeTaskInfo.isPipeExisted(pipeName, isTableModel)) {
      return isSetIfExistsCondition
          ? RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS)
          : RpcUtils.getStatus(
              TSStatusCode.PIPE_NOT_EXIST_ERROR,
              String.format(
                  ManagerMessages
                      .MESSAGE_FAILED_TO_DROP_PIPE_ARG_FAILURES_ARG_DOES_NOT_EXIST_19C2ECB1,
                  pipeName,
                  pipeName));
    }
    final TSStatus status;
    if (pipeName.startsWith(PipeStaticMeta.CONSENSUS_PIPE_PREFIX)) {
      status = configManager.getProcedureManager().dropConsensusPipe(pipeName);
    } else {
      status = configManager.getProcedureManager().dropPipe(pipeName, isTableModel);
    }
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      LOGGER.warn(ManagerMessages.FAILED_TO_DROP_PIPE_RESULT_STATUS, pipeName, status);
    }
    return status;
  }

  private boolean resolveIsTableModel(
      final String pipeName, final boolean isSetIsTableModel, final boolean isTableModel) {
    return isSetIsTableModel
        ? isTableModel
        : !pipeTaskInfo.isPipeExisted(pipeName, false)
            && pipeTaskInfo.isPipeExisted(pipeName, true);
  }

  public boolean resolveIsTableModel(final String pipeName) {
    return resolveIsTableModel(pipeName, false, false);
  }

  public TShowPipeResp showPipes(final TShowPipeReq req) {
    try {
      final PipeTableResp pipeTableResp =
          (PipeTableResp) configManager.getConsensusManager().read(new ShowPipePlanV2());
      return (req.isSetIsTableModel()
              ? pipeTableResp.filter(req.whereClause, req.pipeName, req.isTableModel, req.userName)
              : pipeTableResp.filter(req.whereClause, req.pipeName, req.userName))
          .convertToTShowPipeResp();
    } catch (final ConsensusException e) {
      PipeLogger.log(
          LOGGER::warn,
          e,
          ConfigNodeMessages.FAILED_IN_THE_READ_API_EXECUTING_THE_CONSENSUS_LAYER_DUE);
      final TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      return new PipeTableResp(res, Collections.emptyList()).convertToTShowPipeResp();
    }
  }

  public TGetAllPipeInfoResp getAllPipeInfo() {
    try {
      return ((PipeTableResp) configManager.getConsensusManager().read(new ShowPipePlanV2()))
          .convertToTGetAllPipeInfoResp();
    } catch (IOException | ConsensusException e) {
      PipeLogger.log(LOGGER::warn, e, ManagerMessages.FAILED_TO_GET_ALL_PIPE_INFO);
      return new TGetAllPipeInfoResp(
          new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode()).setMessage(e.getMessage()),
          Collections.emptyList());
    }
  }

  public boolean hasAnyPipe() {
    return !pipeTaskInfo.isEmpty();
  }

  public Map<String, PipeStatus> getConsensusPipeStatusMap() {
    return pipeTaskInfo.getConsensusPipeStatusMap();
  }

  public int getConsensusPipeCount() {
    return pipeTaskInfo.getConsensusPipeCount();
  }

  /** Caller should ensure that the method is called in the write lock of {@link #pipeTaskInfo}. */
  public void updateLastSyncedVersion() {
    pipeTaskInfo.updateLastSyncedVersion();
  }

  public boolean canSkipNextSync() {
    return pipeTaskInfo.canSkipNextSync();
  }

  //////////////////////////// APIs provided for metric framework ////////////////////////////

  public long runningPipeCount() {
    return pipeTaskInfo.runningPipeCount();
  }

  public long droppedPipeCount() {
    return pipeTaskInfo.droppedPipeCount();
  }

  public long userStoppedPipeCount() {
    return pipeTaskInfo.userStoppedPipeCount();
  }

  public long exceptionStoppedPipeCount() {
    return pipeTaskInfo.exceptionStoppedPipeCount();
  }
}
