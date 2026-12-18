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

package org.apache.iotdb.confignode.manager.pipe.coordinator.runtime.heartbeat;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeCriticalException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeException;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStatus;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTemporaryMetaInCoordinator;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.confignode.i18n.ConfigNodeMessages;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.ProcedureManager;
import org.apache.iotdb.confignode.manager.pipe.coordinator.task.PipeTaskCoordinator;
import org.apache.iotdb.confignode.manager.pipe.resource.PipeConfigNodeResourceManager;
import org.apache.iotdb.confignode.persistence.pipe.PipeTaskInfo;
import org.apache.iotdb.confignode.procedure.impl.pipe.runtime.PipeHandleMetaChangeProcedure;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

public class PipeHeartbeatParser {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeHeartbeatParser.class);

  private static final long SHUTDOWN_HEARTBEAT_PERSIST_TIMEOUT_IN_MS = 4_000;
  private static final long SHUTDOWN_HEARTBEAT_LOCK_RETRY_INTERVAL_MS = 100;

  private final ConfigManager configManager;

  private long heartbeatCounter;
  private int registeredNodeNumber;

  private final AtomicBoolean needWriteConsensusOnConfigNodes;
  private final AtomicBoolean needPushPipeMetaToDataNodes;

  PipeHeartbeatParser(final ConfigManager configManager) {
    this.configManager = configManager;

    heartbeatCounter = 0;
    registeredNodeNumber = getExpectedHeartbeatNodeCount();

    needWriteConsensusOnConfigNodes = new AtomicBoolean(false);
    needPushPipeMetaToDataNodes = new AtomicBoolean(false);
  }

  synchronized void parseHeartbeat(final int nodeId, final PipeHeartbeat pipeHeartbeat) {
    final boolean shouldSubmitMetaChange = isHeartbeatRoundComplete();
    if (!pipeHeartbeat.isEmpty()
        || (shouldSubmitMetaChange
            && (needWriteConsensusOnConfigNodes.get() || needPushPipeMetaToDataNodes.get()))) {
      getProcedureSubmitter()
          .submit(
              () -> {
                processHeartbeat(nodeId, pipeHeartbeat, shouldSubmitMetaChange, null);
              });
    }
  }

  public TSStatus parseShutdownHeartbeat(
      final int nodeId, final Supplier<PipeHeartbeat> heartbeatSupplier) {
    final long deadlineNanos =
        System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(SHUTDOWN_HEARTBEAT_PERSIST_TIMEOUT_IN_MS);
    try {
      final Future<PipeHandleMetaChangeProcedure> submission =
          submitShutdownHeartbeat(nodeId, heartbeatSupplier);
      // Keep the queued heartbeat alive even if the RPC can no longer acknowledge it.
      final PipeHandleMetaChangeProcedure procedure =
          submission.get(deadlineNanos - System.nanoTime(), TimeUnit.NANOSECONDS);
      if (deadlineNanos - System.nanoTime() <= 0) {
        return RpcUtils.getStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT);
      }
      return procedure == null
          ? RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS)
          : configManager
              .getProcedureManager()
              .waitForPipeHandleMetaChange(procedure, deadlineNanos);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return RpcUtils.getStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT);
    } catch (final TimeoutException e) {
      return RpcUtils.getStatus(TSStatusCode.INTERNAL_REQUEST_TIME_OUT);
    } catch (final ExecutionException e) {
      return RpcUtils.getStatus(TSStatusCode.PIPE_ERROR, e.getCause().toString());
    } catch (final RuntimeException e) {
      logShutdownHeartbeatFailure(nodeId, e);
      return RpcUtils.getStatus(TSStatusCode.PIPE_ERROR, e.toString());
    }
  }

  private synchronized Future<PipeHandleMetaChangeProcedure> submitShutdownHeartbeat(
      final int nodeId, final Supplier<PipeHeartbeat> heartbeatSupplier) {
    isHeartbeatRoundComplete();
    final CompletableFuture<PipeHandleMetaChangeProcedure> submission = new CompletableFuture<>();
    getProcedureSubmitter()
        .execute(() -> processShutdownHeartbeat(nodeId, heartbeatSupplier, submission));
    return submission;
  }

  private void processShutdownHeartbeat(
      final int nodeId,
      final Supplier<PipeHeartbeat> heartbeatSupplier,
      final CompletableFuture<PipeHandleMetaChangeProcedure> submission) {
    try {
      processHeartbeat(nodeId, heartbeatSupplier.get(), true, submission);
    } catch (final RuntimeException | Error e) {
      logShutdownHeartbeatFailure(nodeId, e);
      submission.completeExceptionally(e);
    }
  }

  private boolean isHeartbeatRoundComplete() {
    if (++heartbeatCounter % registeredNodeNumber != 0) {
      return false;
    }
    // The expected reporter set may be changed, update it at the end of the current round.
    registeredNodeNumber = getExpectedHeartbeatNodeCount();
    return true;
  }

  private ExecutorService getProcedureSubmitter() {
    return configManager.getPipeManager().getPipeRuntimeCoordinator().getProcedureSubmitter();
  }

  private void logShutdownHeartbeatFailure(final int nodeId, final Throwable cause) {
    LOGGER.warn(
        ConfigNodeMessages
            .LOG_FAILED_TO_PARSE_SHUTDOWN_PROGRESS_HEARTBEAT_FROM_DATANODE_ARG_3E30F09E,
        nodeId,
        cause);
  }

  private void processHeartbeat(
      final int nodeId,
      final PipeHeartbeat pipeHeartbeat,
      final boolean shouldSubmitMetaChange,
      final CompletableFuture<PipeHandleMetaChangeProcedure> shutdownSubmission) {
    final boolean isShutdownReport = shutdownSubmission != null;
    final PipeTaskCoordinator pipeTaskCoordinator =
        configManager.getPipeManager().getPipeTaskCoordinator();
    final AtomicReference<PipeTaskInfo> pipeTaskInfo =
        isShutdownReport ? pipeTaskCoordinator.tryLockImmediately() : pipeTaskCoordinator.tryLock();
    if (pipeTaskInfo == null) {
      if (isShutdownReport) {
        // Yield the shared submitter. Retry the decoded report even if its RPC has timed out.
        CompletableFuture.delayedExecutor(
                SHUTDOWN_HEARTBEAT_LOCK_RETRY_INTERVAL_MS,
                TimeUnit.MILLISECONDS,
                getProcedureSubmitter())
            .execute(
                () -> processShutdownHeartbeat(nodeId, () -> pipeHeartbeat, shutdownSubmission));
        return;
      }
      LOGGER.warn(
          ConfigNodeMessages
              .LOG_FAILED_TO_ACQUIRE_LOCK_WHEN_PARSEHEARTBEAT_FROM_NODE_ID_ARG_F15A0EE9,
          nodeId);
      return;
    }

    final PipeHandleMetaChangeProcedure procedure;
    try {
      procedure =
          parseAndSubmitMetaChange(
              pipeTaskInfo, nodeId, pipeHeartbeat, shouldSubmitMetaChange, isShutdownReport);
    } finally {
      pipeTaskCoordinator.unlock();
    }
    if (isShutdownReport) {
      shutdownSubmission.complete(procedure);
    }
  }

  private PipeHandleMetaChangeProcedure parseAndSubmitMetaChange(
      final AtomicReference<PipeTaskInfo> pipeTaskInfo,
      final int nodeId,
      final PipeHeartbeat pipeHeartbeat,
      final boolean shouldSubmitMetaChange,
      final boolean isShutdownReport) {
    if (!pipeHeartbeat.isEmpty()) {
      parseHeartbeatAndSaveMetaChangeLocally(pipeTaskInfo, nodeId, pipeHeartbeat);
    }

    // A previous heartbeat may have advanced the in-memory progress before its write completed.
    final boolean needWriteConsensus =
        needWriteConsensusOnConfigNodes.get() || (isShutdownReport && !pipeHeartbeat.isEmpty());
    final boolean needPushPipeMeta = needPushPipeMetaToDataNodes.get();
    if (!shouldSubmitMetaChange || (!needWriteConsensus && !needPushPipeMeta)) {
      return null;
    }

    final ProcedureManager procedureManager = configManager.getProcedureManager();
    final PipeHandleMetaChangeProcedure procedure;
    if (isShutdownReport) {
      procedure = procedureManager.submitPipeHandleMetaChange(needWriteConsensus, needPushPipeMeta);
    } else if (procedureManager.pipeHandleMetaChange(needWriteConsensus, needPushPipeMeta)) {
      procedure = null;
    } else {
      return null;
    }

    needWriteConsensusOnConfigNodes.set(false);
    needPushPipeMetaToDataNodes.set(false);
    return procedure;
  }

  private int getExpectedHeartbeatNodeCount() {
    final int expectedNodeCount =
        configManager.getNodeManager().getRegisteredDataNodeCount()
            + (PipeConfig.getInstance().isSeperatedPipeHeartbeatEnabled() ? 1 : 0);
    if (expectedNodeCount <= 0) {
      LOGGER.warn("Expected pipe heartbeat node count is {}, fallback to 1.", expectedNodeCount);
      return 1;
    }
    return expectedNodeCount;
  }

  private void parseHeartbeatAndSaveMetaChangeLocally(
      final AtomicReference<PipeTaskInfo> pipeTaskInfo,
      final int nodeId,
      final PipeHeartbeat pipeHeartbeat) {
    for (final PipeMeta pipeMetaFromCoordinator : pipeTaskInfo.get().getPipeMetaList()) {
      if (PipeStatus.PRE_DELETE.equals(
          pipeMetaFromCoordinator.getRuntimeMeta().getStatus().get())) {
        continue;
      }

      final PipeStaticMeta staticMeta = pipeMetaFromCoordinator.getStaticMeta();
      final PipeMeta pipeMetaFromAgent = pipeHeartbeat.getPipeMeta(staticMeta);
      if (pipeMetaFromAgent == null) {
        LOGGER.info(
            "PipeRuntimeCoordinator meets error in updating pipeMetaKeeper, "
                + "pipeMetaFromAgent is null, pipeMetaFromCoordinator: {}",
            pipeMetaFromCoordinator);
        continue;
      }

      final PipeTemporaryMetaInCoordinator temporaryMeta =
          (PipeTemporaryMetaInCoordinator) pipeMetaFromCoordinator.getTemporaryMeta();

      // Remove completed pipes
      final Boolean isPipeCompletedFromAgent = pipeHeartbeat.isCompleted(staticMeta);
      if (Boolean.TRUE.equals(isPipeCompletedFromAgent)) {

        temporaryMeta.markDataNodeCompleted(nodeId);
        LOGGER.info(
            "Detected historical pipe completion report from DataNode {} for pipe {}. remainingEventCount: {}, remainingTime: {}, completedDataNodes: {}",
            nodeId,
            staticMeta.getPipeName(),
            pipeHeartbeat.getRemainingEventCount(staticMeta),
            pipeHeartbeat.getRemainingTime(staticMeta),
            temporaryMeta.getCompletedDataNodeIds());

        final Set<Integer> uncompletedDataNodeIds =
            configManager.getNodeManager().getRegisteredDataNodeLocations().keySet();
        uncompletedDataNodeIds.removeAll(temporaryMeta.getCompletedDataNodeIds());
        if (uncompletedDataNodeIds.isEmpty()) {
          LOGGER.info(
              "All DataNodes reported historical pipe {} completed. globalRemainingEventCount: {}, globalRemainingTime: {}, staticMeta: {}",
              staticMeta.getPipeName(),
              temporaryMeta.getGlobalRemainingEvents(),
              temporaryMeta.getGlobalRemainingTime(),
              staticMeta);
          pipeTaskInfo.get().removePipeMeta(staticMeta.getPipeName());
          LOGGER.info(
              "Detected completion of pipe {}, static meta: {}, remove it.",
              staticMeta.getPipeName(),
              staticMeta);
          needWriteConsensusOnConfigNodes.set(true);
          needPushPipeMetaToDataNodes.set(true);
          continue;
        }
      }

      // Record statistics
      temporaryMeta.setRemainingEvent(nodeId, pipeHeartbeat.getRemainingEventCount(staticMeta));
      temporaryMeta.setRemainingTime(nodeId, pipeHeartbeat.getRemainingTime(staticMeta));
      temporaryMeta.setRecentFailures(nodeId, pipeHeartbeat.getRecentFailures(staticMeta));
      temporaryMeta.setDegraded(nodeId, pipeHeartbeat.getDegraded(staticMeta));

      final Map<Integer, PipeTaskMeta> pipeTaskMetaMapFromCoordinator =
          pipeMetaFromCoordinator.getRuntimeMeta().getConsensusGroupId2TaskMetaMap();
      final Map<Integer, PipeTaskMeta> pipeTaskMetaMapFromAgent =
          pipeMetaFromAgent.getRuntimeMeta().getConsensusGroupId2TaskMetaMap();
      for (final Map.Entry<Integer, PipeTaskMeta> runtimeMetaFromCoordinator :
          pipeTaskMetaMapFromCoordinator.entrySet()) {
        if (runtimeMetaFromCoordinator.getValue().getLeaderNodeId() != nodeId) {
          continue;
        }

        final PipeTaskMeta runtimeMetaFromAgent =
            pipeTaskMetaMapFromAgent.get(runtimeMetaFromCoordinator.getKey());
        if (runtimeMetaFromAgent == null) {
          LOGGER.debug(
              "No corresponding Pipe is running in the reported DataRegion. runtimeMetaFromAgent is null, runtimeMetaFromCoordinator: {}",
              runtimeMetaFromCoordinator);
          continue;
        }

        // Update progress index
        final ProgressIndex coordinatorProgressIndex =
            runtimeMetaFromCoordinator.getValue().getProgressIndex();
        final ProgressIndex agentProgressIndex = runtimeMetaFromAgent.getProgressIndex();
        if (!coordinatorProgressIndex.isEqualOrAfter(agentProgressIndex)) {
          final ProgressIndex updatedProgressIndex =
              runtimeMetaFromCoordinator.getValue().updateProgressIndex(agentProgressIndex);
          PipeConfigNodeResourceManager.log()
              .schedule(
                  PipeHeartbeatParser.class,
                  PipeConfig.getInstance().getPipeMetaReportMaxLogNumPerRound(),
                  PipeConfig.getInstance().getPipeMetaReportMaxLogIntervalRounds(),
                  pipeHeartbeat.getPipeMetaSize())
              .ifPresent(
                  l ->
                      l.info(
                          "Updated progress index for (pipe name: {}, consensus group id: {}) ... "
                              + "Progress index on coordinator: {}, progress index from agent: {}, updated progressIndex: {}",
                          pipeMetaFromCoordinator.getStaticMeta().getPipeName(),
                          runtimeMetaFromCoordinator.getKey(),
                          coordinatorProgressIndex,
                          agentProgressIndex,
                          updatedProgressIndex));

          needWriteConsensusOnConfigNodes.set(true);
        }

        // Update runtime exception
        final PipeTaskMeta pipeTaskMetaFromCoordinator = runtimeMetaFromCoordinator.getValue();
        final PipeRuntimeMeta pipeRuntimeMeta = pipeMetaFromCoordinator.getRuntimeMeta();
        pipeTaskMetaFromCoordinator.clearExceptionMessages();
        for (final PipeRuntimeException exception : runtimeMetaFromAgent.getExceptionMessages()) {
          if (exception.getTimeStamp() <= pipeRuntimeMeta.getExceptionsClearTime()) {
            needPushPipeMetaToDataNodes.set(true);
            continue;
          }

          pipeTaskMetaFromCoordinator.trackExceptionMessage(exception);

          if (exception instanceof PipeRuntimeCriticalException) {
            final String pipeName = pipeMetaFromCoordinator.getStaticMeta().getPipeName();
            if (!pipeRuntimeMeta.getStatus().get().equals(PipeStatus.STOPPED)) {
              pipeRuntimeMeta.getStatus().set(PipeStatus.STOPPED);
              pipeRuntimeMeta.setIsStoppedByRuntimeException(true);

              needWriteConsensusOnConfigNodes.set(true);
              needPushPipeMetaToDataNodes.set(false);

              LOGGER.warn(
                  "Detect PipeRuntimeCriticalException {} from agent, stop pipe {}.",
                  exception,
                  pipeName);
            }
          }
        }
      }
    }
  }
}
