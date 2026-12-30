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
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.confignode.consensus.request.read.pipe.task.ShowPipePlanV2;
import org.apache.iotdb.confignode.consensus.response.pipe.task.PipeTableResp;
import org.apache.iotdb.confignode.i18n.ConfigNodeMessages;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.pipe.agent.PipeConfigNodeAgent;
import org.apache.iotdb.confignode.persistence.pipe.PipeTaskInfo;
import org.apache.iotdb.confignode.rpc.thrift.TAlterPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreatePipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TDropPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TGetAllPipeInfoResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeResp;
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

    final TSStatus status = configManager.getProcedureManager().createPipe(req);
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      LOGGER.warn("Failed to create pipe {}. Result status: {}.", req.getPipeName(), status);
    }
    return status;
  }

  /** Caller should ensure that the method is called in the lock {@link #lock()}. */
  public TSStatus alterPipe(TAlterPipeReq req) {
    final String pipeName = req.getPipeName();
    if (pipeTaskInfo.isPipeBeingDropped(pipeName)) {
      return RpcUtils.getStatus(
          TSStatusCode.PIPE_ERROR,
          String.format("Failed to alter pipe %s, the pipe is being dropped", pipeName));
    }
    final PipeMeta currentPipeMeta = pipeTaskInfo.getPipeMetaByPipeName(pipeName);
    if (currentPipeMeta == null) {
      return req.isSetIfExistsCondition() && req.isIfExistsCondition()
          ? RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS)
          : RpcUtils.getStatus(
              TSStatusCode.PIPE_NOT_EXIST_ERROR,
              String.format(
                  ConfigNodeMessages
                      .MESSAGE_FAILED_TO_ALTER_PIPE_ARG_FAILURES_ARG_DOES_NOT_EXIST_169BDB85,
                  pipeName,
                  pipeName));
    }
    prepareSourceAuthenticationForAlter(
        currentPipeMeta.getStaticMeta().getExtractorParameters().getAttribute(), req);
    if (!PipeConfigNodeAgent.isPipeDataInsertionEnabled(
        getUpdatedSourceParameters(req, currentPipeMeta))) {
      return pipeDataInsertionDisabledStatus();
    }
    final TSStatus status = configManager.getProcedureManager().alterPipe(req);
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      LOGGER.warn("Failed to alter pipe {}. Result status: {}.", req.getPipeName(), status);
    }
    return status;
  }

  static void prepareSourceAuthenticationForAlter(
      final Map<String, String> currentSourceAttributes, final TAlterPipeReq request) {
    if (!request.isSetAlteringUserName()
        || !request.isSetAlteringUserId()
        || !request.isSetAlteringCliHostname()) {
      return;
    }

    final Map<String, String> updatedSourceAttributes =
        new HashMap<>(
            request.getExtractorAttributes() == null
                ? Collections.emptyMap()
                : request.getExtractorAttributes());
    final PipeParameters currentSourceParameters = new PipeParameters(currentSourceAttributes);
    final PipeParameters updatedSourceParameters = new PipeParameters(updatedSourceAttributes);
    final boolean isCurrentAuthenticationInjected =
        currentSourceParameters.getBooleanOrDefault(
            SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY, false);
    final boolean isUpdatedAuthenticationInjected =
        updatedSourceParameters.getBooleanOrDefault(
            SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY, false);
    final boolean hasUpdatedAuthenticationAttributes =
        updatedSourceParameters.hasAnyAttributes(
            PipeSourceConstant.EXTRACTOR_IOTDB_USER_KEY,
            PipeSourceConstant.SOURCE_IOTDB_USER_KEY,
            PipeSourceConstant.EXTRACTOR_IOTDB_USERNAME_KEY,
            PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY,
            PipeSourceConstant.EXTRACTOR_IOTDB_PASSWORD_KEY,
            PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY,
            PipeSourceConstant.EXTRACTOR_IOTDB_USER_ID,
            PipeSourceConstant.SOURCE_IOTDB_USER_ID,
            PipeSourceConstant.SOURCE_IOTDB_CLI_HOSTNAME);

    if (!request.isReplaceAllExtractorAttributes
        && !isCurrentAuthenticationInjected
        && isUpdatedAuthenticationInjected) {
      updatedSourceAttributes.keySet().removeIf(PipeTaskCoordinator::isSourceAuthenticationKey);
      updatedSourceAttributes.remove(SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY);
    } else if (isCurrentAuthenticationInjected
        && (isUpdatedAuthenticationInjected || !hasUpdatedAuthenticationAttributes)) {
      updatedSourceAttributes.put(
          PipeSourceConstant.SOURCE_IOTDB_USER_KEY, request.getAlteringUserName());
      updatedSourceAttributes.put(
          PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY, request.getAlteringUserName());
      updatedSourceAttributes.put(PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY, "");
      updatedSourceAttributes.put(
          PipeSourceConstant.SOURCE_IOTDB_USER_ID, String.valueOf(request.getAlteringUserId()));
      updatedSourceAttributes.put(
          PipeSourceConstant.SOURCE_IOTDB_CLI_HOSTNAME, request.getAlteringCliHostname());
      updatedSourceAttributes.put(
          SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY, Boolean.TRUE.toString());
    }

    request.setExtractorAttributes(updatedSourceAttributes);
  }

  private static boolean isSourceAuthenticationKey(final String attributeKey) {
    if (attributeKey == null) {
      return false;
    }
    String key = attributeKey.trim().toLowerCase(Locale.ROOT);
    for (String prefix : new String[] {"extractor.", "source."}) {
      if (key.startsWith(prefix)) {
        key = key.substring(prefix.length());
        break;
      }
    }
    return key.equals("user")
        || key.equals("username")
        || key.equals("password")
        || key.equals("user-id")
        || key.equals("userid")
        || key.equals("cli-hostname");
  }

  /** Caller should ensure that the method is called in the lock {@link #lock()}. */
  public TSStatus startPipe(String pipeName) {
    if (pipeTaskInfo.isPipeBeingDropped(pipeName)) {
      return RpcUtils.getStatus(
          TSStatusCode.PIPE_ERROR,
          String.format("Failed to start pipe %s, the pipe is being dropped", pipeName));
    }
    final PipeMeta pipeMeta = pipeTaskInfo.getPipeMetaByPipeName(pipeName);
    if (pipeMeta == null) {
      return RpcUtils.getStatus(
          TSStatusCode.PIPE_ERROR,
          String.format(
              ConfigNodeMessages
                  .MESSAGE_FAILED_TO_START_PIPE_ARG_FAILURES_ARG_DOES_NOT_EXIST_F13A63EE,
              pipeName,
              pipeName));
    }
    if (!PipeConfigNodeAgent.isPipeDataInsertionEnabled(
        pipeMeta.getStaticMeta().getExtractorParameters())) {
      return pipeDataInsertionDisabledStatus();
    }
    final TSStatus status = configManager.getProcedureManager().startPipe(pipeName);
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      LOGGER.warn("Failed to start pipe {}. Result status: {}.", pipeName, status);
    }
    return status;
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
            new HashMap<>(currentPipeMeta.getStaticMeta().getExtractorParameters().getAttribute()));
    if (req.getExtractorAttributes() != null && !req.getExtractorAttributes().isEmpty()) {
      sourceParameters.addOrReplaceEquivalentAttributes(
          new PipeParameters(req.getExtractorAttributes()));
    }
    return sourceParameters;
  }

  private TSStatus pipeDataInsertionDisabledStatus() {
    return RpcUtils.getStatus(
        TSStatusCode.UNSUPPORTED_OPERATION,
        ConfigNodeMessages
            .MESSAGE_PIPE_DATA_INSERTION_IS_DISABLED_WHEN_DATA_REGION_CONSENSUS_PROTOCOL_IS_RATIS_7D669ECC);
  }

  /** Caller should ensure that the method is called in the lock {@link #lock()}. */
  public TSStatus stopPipe(String pipeName) {
    if (pipeTaskInfo.isPipeBeingDropped(pipeName)) {
      return RpcUtils.getStatus(
          TSStatusCode.PIPE_ERROR,
          String.format("Failed to stop pipe %s, the pipe is being dropped", pipeName));
    }
    final TSStatus status = configManager.getProcedureManager().stopPipe(pipeName);
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      LOGGER.warn("Failed to stop pipe {}. Result status: {}.", pipeName, status);
    }
    return status;
  }

  /** Caller should ensure that the method is called in the lock {@link #lock()}. */
  public TSStatus dropPipe(TDropPipeReq req) {
    final String pipeName = req.getPipeName();
    final boolean isPipeExistedBeforeDrop = pipeTaskInfo.isPipeExisted(pipeName);
    final TSStatus status = configManager.getProcedureManager().dropPipe(pipeName);
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      LOGGER.warn("Failed to drop pipe {}. Result status: {}.", pipeName, status);
    }

    final boolean isSetIfExistsCondition =
        req.isSetIfExistsCondition() && req.isIfExistsCondition();
    // If the `IF EXISTS` condition is not set and the pipe does not exist before the delete
    // operation, return an error status indicating that the pipe does not exist.
    return isPipeExistedBeforeDrop || isSetIfExistsCondition
        ? status
        : RpcUtils.getStatus(
            TSStatusCode.PIPE_NOT_EXIST_ERROR,
            String.format(
                "Failed to drop pipe %s. Failures: %s does not exist.", pipeName, pipeName));
  }

  public TShowPipeResp showPipes(TShowPipeReq req) {
    try {
      return ((PipeTableResp) configManager.getConsensusManager().read(new ShowPipePlanV2()))
          .filter(req.whereClause, req.pipeName)
          .convertToTShowPipeResp();
    } catch (ConsensusException e) {
      LOGGER.warn("Failed in the read API executing the consensus layer due to: ", e);
      TSStatus res = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
      res.setMessage(e.getMessage());
      return new PipeTableResp(res, Collections.emptyList()).convertToTShowPipeResp();
    }
  }

  public TGetAllPipeInfoResp getAllPipeInfo() {
    try {
      return ((PipeTableResp) configManager.getConsensusManager().read(new ShowPipePlanV2()))
          .convertToTGetAllPipeInfoResp();
    } catch (IOException | ConsensusException e) {
      LOGGER.warn("Failed to get all pipe info.", e);
      return new TGetAllPipeInfoResp(
          new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode()).setMessage(e.getMessage()),
          Collections.emptyList());
    }
  }

  public boolean hasAnyPipe() {
    return !pipeTaskInfo.isEmpty();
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
