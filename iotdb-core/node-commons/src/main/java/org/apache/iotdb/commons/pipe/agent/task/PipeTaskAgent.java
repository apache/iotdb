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

package org.apache.iotdb.commons.pipe.agent.task;

import org.apache.iotdb.common.rpc.thrift.TPipeHeartbeatResp;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeCriticalException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeSinkCriticalException;
import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMetaKeeper;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStatus;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTemporaryMetaInAgent;
import org.apache.iotdb.commons.pipe.agent.task.progress.CommitterKey;
import org.apache.iotdb.commons.pipe.agent.task.progress.PipeEventCommitManager;
import org.apache.iotdb.commons.pipe.agent.task.subtask.PipeSubtask;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.resource.PipeResourceFailureType;
import org.apache.iotdb.commons.pipe.resource.log.PipeLogger;
import org.apache.iotdb.commons.pipe.sink.limiter.PipeEndPointRateLimiter;
import org.apache.iotdb.commons.pipe.sink.limiter.PipeProcessorOutputRateLimiter;
import org.apache.iotdb.commons.pipe.sink.protocol.IoTDBSink;
import org.apache.iotdb.commons.subscription.config.SubscriptionConfig;
import org.apache.iotdb.mpp.rpc.thrift.TPipeHeartbeatReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushPipeMetaRespExceptionMessage;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.apache.thrift.TException;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_ENABLE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODE_QUERY_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODE_SNAPSHOT_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODE_SNAPSHOT_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODE_SNAPSHOT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_REALTIME_ENABLE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_REALTIME_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_HISTORY_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_MODE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_MODE_SNAPSHOT_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_REALTIME_ENABLE_KEY;

/**
 * State transition diagram of a pipe task:
 *
 * <p><code>
 * |----------------|                     |---------| --> stop  pipe --> |---------|                   |---------|
 * | initial status | --> create pipe --> | RUNNING |                    | STOPPED | --> drop pipe --> | DROPPED |
 * |----------------|                     |---------| <-- start pipe <-- |---------|                   |---------|
 *                                             |                                                            |
 *                                             | ----------------------> drop pipe -----------------------> |
 * </code>
 *
 * <p>Other transitions are not allowed, will be ignored when received in the {@link PipeTaskAgent}.
 */
public abstract class PipeTaskAgent {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeTaskAgent.class);

  protected final PipeMetaKeeper pipeMetaKeeper;
  protected final PipeTaskManager pipeTaskManager;
  private volatile PipeTaskStartupWaitContext pipeTaskStartupWaitContext;
  private final Map<String, AtomicLong> pipeNameWithCreationTime2FloatingMemoryUsageInByteMap;
  private final Map<String, Set<Long>> pipeName2CreationTimeSetMap;

  protected PipeTaskAgent() {
    pipeMetaKeeper = new PipeMetaKeeper();
    pipeTaskManager = new PipeTaskManager();
    pipeNameWithCreationTime2FloatingMemoryUsageInByteMap = new ConcurrentHashMap<>();
    pipeName2CreationTimeSetMap = new ConcurrentHashMap<>();

    // Help PipeEndPointRateLimiter to check if the pipe is still alive
    PipeEndPointRateLimiter.setTaskAgent(this);
    PipeEventCommitManager.getInstance().setTaskAgent(this);
  }

  ////////////////////////// PipeMeta Lock Control //////////////////////////

  protected void acquireReadLock() {
    pipeMetaKeeper.acquireReadLock();
  }

  protected boolean tryReadLockWithTimeOut(final long timeOutInSeconds) {
    try {
      return pipeMetaKeeper.tryReadLock(timeOutInSeconds);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      LOGGER.warn(PipeMessages.INTERRUPTED_ACQUIRING_READ_LOCK, e);
      return false;
    }
  }

  protected boolean tryReadLockWithTimeOutInMs(final long timeOutInMs) {
    return tryReadLockWithTimeOut(convertMsToCeilSeconds(timeOutInMs));
  }

  protected void releaseReadLock() {
    pipeMetaKeeper.releaseReadLock();
  }

  protected void acquireWriteLock() {
    pipeMetaKeeper.acquireWriteLock();
  }

  protected boolean tryWriteLockWithTimeOut(final long timeOutInSeconds) {
    try {
      return pipeMetaKeeper.tryWriteLock(timeOutInSeconds);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      LOGGER.warn(PipeMessages.INTERRUPTED_ACQUIRING_WRITE_LOCK, e);
      return false;
    }
  }

  protected boolean tryWriteLockWithTimeOutInMs(final long timeOutInMs) {
    return tryWriteLockWithTimeOut(convertMsToCeilSeconds(timeOutInMs));
  }

  protected final PipeTaskStartupWaitContext beginPipeTaskStartupWait() {
    final PipeTaskStartupWaitContext context =
        new PipeTaskStartupWaitContext(PipeSubtask.getFirstExecutionDeadlineNanos());
    pipeTaskStartupWaitContext = context;
    return context;
  }

  protected final void endPipeTaskStartupWait(final PipeTaskStartupWaitContext context) {
    if (pipeTaskStartupWaitContext == context) {
      pipeTaskStartupWaitContext = null;
    }
  }

  protected final List<TPushPipeMetaRespExceptionMessage> awaitFirstExecutionAfterMetaChanges(
      final PipeTaskStartupWaitContext context,
      final List<TPushPipeMetaRespExceptionMessage> exceptionMessages) {
    return awaitFirstExecutionAfterMetaChanges(
        context.startedPipeTasks(), exceptionMessages, getPipeMetaFirstExecutionDeadlineNanos());
  }

  private long getPipeMetaFirstExecutionDeadlineNanos() {
    final long maximumWaitTimeInMs =
        Math.max(
            1L,
            TimeUnit.SECONDS.toMillis(
                    PipeConfig.getInstance().getPipeHeartbeatIntervalSecondsForCollectingPipeMeta())
                / 6);
    final long waitTimeInMs =
        Math.min(PipeSubtask.getFirstExecutionTimeoutInMs(), maximumWaitTimeInMs);
    return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitTimeInMs);
  }

  private long getFirstExecutionDeadlineNanos() {
    final PipeTaskStartupWaitContext context = pipeTaskStartupWaitContext;
    return context == null
        ? PipeSubtask.getFirstExecutionDeadlineNanos()
        : context.firstExecutionDeadlineNanos();
  }

  protected void releaseWriteLock() {
    pipeMetaKeeper.releaseWriteLock();
  }

  private long convertMsToCeilSeconds(final long timeOutInMs) {
    return Math.max(1L, (Math.max(0L, timeOutInMs) + 999L) / 1000L);
  }

  ////////////////////////// Pipe Task Management Entry //////////////////////////

  public TPushPipeMetaRespExceptionMessage handleSinglePipeMetaChanges(
      final PipeMeta pipeMetaFromCoordinator) {
    final String pipeName = pipeMetaFromCoordinator.getStaticMeta().getPipeName();
    if (!tryWriteLockWithTimeOutInMs(
        CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS() * 2L / 3)) {
      return new TPushPipeMetaRespExceptionMessage(
          pipeName,
          String.format(
              PipeMessages
                  .MESSAGE_TIMED_OUT_TO_WAIT_FOR_THE_PIPE_TASK_AGENT_WRITE_LOCK_WHEN_HANDLING_SINGLE_PIPE_META_CHANGES_FOR_PIPE_ARG_BB90A99C,
              pipeName),
          System.currentTimeMillis());
    }
    final PipeTaskStartupWaitContext startupWaitContext = beginPipeTaskStartupWait();
    final TPushPipeMetaRespExceptionMessage exceptionMessage;
    try {
      exceptionMessage = handleSinglePipeMetaChangesInternal(pipeMetaFromCoordinator);
    } finally {
      endPipeTaskStartupWait(startupWaitContext);
      releaseWriteLock();
    }
    final List<TPushPipeMetaRespExceptionMessage> exceptionMessages =
        awaitFirstExecutionAfterMetaChanges(
            startupWaitContext,
            exceptionMessage == null ? Collections.emptyList() : List.of(exceptionMessage));
    return exceptionMessages.isEmpty() ? null : exceptionMessages.get(0);
  }

  protected TPushPipeMetaRespExceptionMessage handleSinglePipeMetaChangesInternal(
      final PipeMeta pipeMetaFromCoordinator) {
    return handleSinglePipeMetaChangesInternal(
        pipeMetaFromCoordinator, getFirstExecutionDeadlineNanos());
  }

  private TPushPipeMetaRespExceptionMessage handleSinglePipeMetaChangesInternal(
      final PipeMeta pipeMetaFromCoordinator, final long firstExecutionDeadlineNanos) {
    // Do nothing if node is removing or removed
    if (isShutdown()) {
      return null;
    }

    try {
      executeSinglePipeMetaChanges(pipeMetaFromCoordinator, firstExecutionDeadlineNanos);
      return null;
    } catch (final Exception e) {
      final String pipeName = pipeMetaFromCoordinator.getStaticMeta().getPipeName();
      final String errorMessage =
          String.format(
              PipeMessages.FAILED_TO_HANDLE_SINGLE_PIPE_META_CHANGES_FORMAT,
              pipeName,
              e.getMessage());
      LOGGER.warn(PipeMessages.FAILED_TO_HANDLE_SINGLE_PIPE_META_CHANGES, pipeName, e);
      final TPushPipeMetaRespExceptionMessage exceptionMessage =
          new TPushPipeMetaRespExceptionMessage(pipeName, errorMessage, System.currentTimeMillis());
      exceptionMessage.setCreationTime(pipeMetaFromCoordinator.getStaticMeta().getCreationTime());
      return exceptionMessage;
    }
  }

  protected abstract boolean isShutdown();

  protected boolean isPipeDataInsertionEnabled(final PipeStaticMeta pipeStaticMeta) {
    return true;
  }

  private void executeSinglePipeMetaChanges(
      final PipeMeta metaFromCoordinator, final long firstExecutionDeadlineNanos)
      throws IllegalPathException {
    final String pipeName = metaFromCoordinator.getStaticMeta().getPipeName();
    final long creationTime = metaFromCoordinator.getStaticMeta().getCreationTime();

    // Do nothing with the subscription pipe if disable subscription
    if (PipeStaticMeta.isSubscriptionPipe(pipeName)
        && !SubscriptionConfig.getInstance().getSubscriptionEnabled()) {
      return;
    }

    // PRE_DELETE is a coordinator-only marker. The drop procedure will push DROPPED explicitly
    // after the marker is persisted, so task agents should retain their current runtime state here.
    if (metaFromCoordinator.getRuntimeMeta().getStatus().get() == PipeStatus.PRE_DELETE) {
      return;
    }

    if (metaFromCoordinator.getRuntimeMeta().getStatus().get() == PipeStatus.DROPPED) {
      dropPipe(pipeName, creationTime);
      return;
    }

    if (!isPipeDataInsertionEnabled(metaFromCoordinator.getStaticMeta())) {
      final PipeMeta metaInAgent = pipeMetaKeeper.getPipeMeta(metaFromCoordinator.getStaticMeta());
      if (metaInAgent != null) {
        dropPipe(pipeName, metaInAgent.getStaticMeta().getCreationTime());
      }
      return;
    }

    final PipeMeta metaInAgent = pipeMetaKeeper.getPipeMeta(metaFromCoordinator.getStaticMeta());

    // If pipe meta does not exist on local agent, create a new pipe
    if (metaInAgent == null) {
      if (createPipe(metaFromCoordinator)) {
        // If the status recorded in coordinator is RUNNING, start the pipe
        startPipe(pipeName, creationTime, firstExecutionDeadlineNanos);
      }
      // If the status recorded in coordinator is STOPPED or DROPPED, do nothing
      return;
    }

    // If pipe meta exists on local agent, check if it has changed
    final PipeStaticMeta staticMetaInAgent = metaInAgent.getStaticMeta();
    final PipeStaticMeta staticMetaFromCoordinator = metaFromCoordinator.getStaticMeta();

    // First check if pipe static meta has changed, if so, drop the pipe and create a new one
    if (!staticMetaInAgent.equals(staticMetaFromCoordinator)) {
      dropPipe(pipeName, staticMetaInAgent.getCreationTime());
      if (createPipe(metaFromCoordinator)) {
        startPipe(
            pipeName,
            metaFromCoordinator.getStaticMeta().getCreationTime(),
            firstExecutionDeadlineNanos);
      }
      // If the status is STOPPED or DROPPED, do nothing
      return;
    }

    // Then check if pipe runtime meta has changed, if so, update the pipe
    final PipeRuntimeMeta runtimeMetaInAgent = metaInAgent.getRuntimeMeta();
    final PipeRuntimeMeta runtimeMetaFromCoordinator = metaFromCoordinator.getRuntimeMeta();
    try {
      executeSinglePipeRuntimeMetaChanges(
          staticMetaFromCoordinator,
          runtimeMetaFromCoordinator,
          runtimeMetaInAgent,
          firstExecutionDeadlineNanos);
    } finally {
      // Partial sync can replay the local meta itself, which lacks any rolled-back assignments.
      if (metaFromCoordinator != metaInAgent && PipeStaticMeta.isSubscriptionPipe(pipeName)) {
        metaInAgent.setTaskInstallationIncomplete(
            !runtimeMetaInAgent
                .getConsensusGroupId2TaskMetaMap()
                .keySet()
                .containsAll(
                    runtimeMetaFromCoordinator.getConsensusGroupId2TaskMetaMap().keySet()));
      }
    }
  }

  private void executeSinglePipeRuntimeMetaChanges(
      /* @NotNull */ final PipeStaticMeta pipeStaticMeta,
      /* @NotNull */ final PipeRuntimeMeta runtimeMetaFromCoordinator,
      /* @NotNull */ final PipeRuntimeMeta runtimeMetaInAgent,
      final long firstExecutionDeadlineNanos)
      throws IllegalPathException {
    // 1. Handle region group leader changed first
    final Map<Integer, PipeTaskMeta> consensusGroupIdToTaskMetaMapFromCoordinator =
        runtimeMetaFromCoordinator.getConsensusGroupId2TaskMetaMap();
    final Map<Integer, PipeTaskMeta> consensusGroupIdToTaskMetaMapInAgent =
        runtimeMetaInAgent.getConsensusGroupId2TaskMetaMap();

    // 1.1 Iterate over all consensus group ids in coordinator's pipe runtime meta, decide if we
    // need to drop and create a new task for each consensus group id
    for (final Map.Entry<Integer, PipeTaskMeta> entryFromCoordinator :
        consensusGroupIdToTaskMetaMapFromCoordinator.entrySet()) {
      final int consensusGroupIdFromCoordinator = entryFromCoordinator.getKey();

      final PipeTaskMeta taskMetaFromCoordinator = entryFromCoordinator.getValue();
      final PipeTaskMeta taskMetaInAgent =
          consensusGroupIdToTaskMetaMapInAgent.get(consensusGroupIdFromCoordinator);

      // If task meta does not exist on local agent, create a new task
      if (taskMetaInAgent == null) {
        createPipeTask(consensusGroupIdFromCoordinator, pipeStaticMeta, taskMetaFromCoordinator);
        // We keep the new created task's status consistent with the status recorded in local
        // agent's pipe runtime meta. please note that the status recorded in local agent's pipe
        // runtime meta is not reliable, but we will have a check later to make sure the status is
        // correct.
        if (runtimeMetaInAgent.getStatus().get() == PipeStatus.RUNNING) {
          startPipeTask(
              consensusGroupIdFromCoordinator, pipeStaticMeta, firstExecutionDeadlineNanos);
        }
        continue;
      }

      // If task meta exists on local agent, check if it has changed
      final int nodeIdFromCoordinator = taskMetaFromCoordinator.getLeaderNodeId();
      final int nodeIdInAgent = taskMetaInAgent.getLeaderNodeId();

      if (nodeIdFromCoordinator != nodeIdInAgent) {
        dropPipeTask(consensusGroupIdFromCoordinator, pipeStaticMeta);
        createPipeTask(consensusGroupIdFromCoordinator, pipeStaticMeta, taskMetaFromCoordinator);
        // We keep the new created task's status consistent with the status recorded in local
        // agent's pipe runtime meta. please note that the status recorded in local agent's pipe
        // runtime meta is not reliable, but we will have a check later to make sure the status is
        // correct.
        if (runtimeMetaInAgent.getStatus().get() == PipeStatus.RUNNING) {
          startPipeTask(
              consensusGroupIdFromCoordinator, pipeStaticMeta, firstExecutionDeadlineNanos);
        }
      }
    }

    // 1.2 Iterate over all consensus group ids on local agent's pipe runtime meta, decide if we
    // need to drop any task. we do not need to create any new task here because we have already
    // done that in 1.1.
    for (final Map.Entry<Integer, PipeTaskMeta> entryInAgent :
        consensusGroupIdToTaskMetaMapInAgent.entrySet()) {
      final int consensusGroupIdInAgent = entryInAgent.getKey();
      final PipeTaskMeta taskMetaFromCoordinator =
          consensusGroupIdToTaskMetaMapFromCoordinator.get(consensusGroupIdInAgent);
      if (taskMetaFromCoordinator == null) {
        dropPipeTask(consensusGroupIdInAgent, pipeStaticMeta);
      }
    }

    syncRuntimeExceptionClearTime(runtimeMetaFromCoordinator, runtimeMetaInAgent);

    // 2. Handle pipe runtime meta status changes
    final PipeStatus statusFromCoordinator = runtimeMetaFromCoordinator.getStatus().get();
    final PipeStatus statusInAgent = runtimeMetaInAgent.getStatus().get();
    if (statusFromCoordinator == statusInAgent) {
      return;
    }

    switch (statusFromCoordinator) {
      case RUNNING:
        if (Objects.requireNonNull(statusInAgent) == PipeStatus.STOPPED) {
          startPipe(
              pipeStaticMeta.getPipeName(),
              pipeStaticMeta.getCreationTime(),
              firstExecutionDeadlineNanos);
        } else {
          throw new IllegalStateException(
              String.format(
                  PipeMessages.UNKNOWN_PIPE_STATUS, statusInAgent, pipeStaticMeta.getPipeName()));
        }
        break;
      case STOPPED:
        if (Objects.requireNonNull(statusInAgent) == PipeStatus.RUNNING) {
          // Only freeze rate for user stopped pipes
          // Freeze first to get better results in calculation
          freezeRate(pipeStaticMeta.getPipeName(), pipeStaticMeta.getCreationTime());
          stopPipe(pipeStaticMeta.getPipeName(), pipeStaticMeta.getCreationTime());
        } else {
          throw new IllegalStateException(
              String.format(
                  PipeMessages.UNKNOWN_PIPE_STATUS, statusInAgent, pipeStaticMeta.getPipeName()));
        }
        break;
      case DROPPED:
        // This should not happen, but we still handle it here
        dropPipe(pipeStaticMeta.getPipeName(), pipeStaticMeta.getCreationTime());
        break;
      default:
        throw new IllegalStateException(
            String.format(
                PipeMessages.UNKNOWN_PIPE_STATUS,
                statusFromCoordinator,
                pipeStaticMeta.getPipeName()));
    }
  }

  private void syncRuntimeExceptionClearTime(
      final PipeRuntimeMeta runtimeMetaFromCoordinator, final PipeRuntimeMeta runtimeMetaInAgent) {
    runtimeMetaInAgent.setExceptionsClearTime(runtimeMetaFromCoordinator.getExceptionsClearTime());
    runtimeMetaInAgent.clearExceptionMessagesBefore(runtimeMetaInAgent.getExceptionsClearTime());
  }

  protected abstract void thawRate(final String pipeName, final long creationTime);

  protected abstract void freezeRate(final String pipeName, final long creationTime);

  public TPushPipeMetaRespExceptionMessage handleDropPipe(final String pipeName) {
    if (!tryWriteLockWithTimeOutInMs(
        CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS() * 2L / 3)) {
      return new TPushPipeMetaRespExceptionMessage(
          pipeName,
          String.format(
              PipeMessages
                  .MESSAGE_TIMED_OUT_TO_WAIT_FOR_THE_PIPE_TASK_AGENT_WRITE_LOCK_WHEN_DROPPING_PIPE_ARG_53CC5A3B,
              pipeName),
          System.currentTimeMillis());
    }
    try {
      return handleDropPipeInternal(pipeName);
    } finally {
      releaseWriteLock();
    }
  }

  protected TPushPipeMetaRespExceptionMessage handleDropPipeInternal(final String pipeName) {
    // Do nothing if node is removing or removed
    if (isShutdown()) {
      return null;
    }

    try {
      dropPipe(pipeName);
      return null;
    } catch (final Exception e) {
      final String errorMessage =
          String.format(PipeMessages.FAILED_TO_DROP_PIPE_FORMAT, pipeName, e.getMessage());
      LOGGER.warn(PipeMessages.FAILED_TO_DROP_PIPE, pipeName, e);
      return new TPushPipeMetaRespExceptionMessage(
          pipeName, errorMessage, System.currentTimeMillis());
    }
  }

  public List<TPushPipeMetaRespExceptionMessage> handlePipeMetaChanges(
      final List<PipeMeta> pipeMetaListFromCoordinator) {
    if (!tryWriteLockWithTimeOutInMs(
        CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS() * 2L / 3)) {
      return null;
    }
    final PipeTaskStartupWaitContext startupWaitContext = beginPipeTaskStartupWait();
    final List<TPushPipeMetaRespExceptionMessage> exceptionMessages;
    try {
      exceptionMessages = handlePipeMetaChangesInternal(pipeMetaListFromCoordinator);
    } finally {
      endPipeTaskStartupWait(startupWaitContext);
      releaseWriteLock();
    }
    return awaitFirstExecutionAfterMetaChanges(startupWaitContext, exceptionMessages);
  }

  protected List<TPushPipeMetaRespExceptionMessage> handlePipeMetaChangesInternal(
      final List<PipeMeta> pipeMetaListFromCoordinator) {
    return handlePipeMetaChangesInternal(
        pipeMetaListFromCoordinator, getFirstExecutionDeadlineNanos());
  }

  private List<TPushPipeMetaRespExceptionMessage> handlePipeMetaChangesInternal(
      final List<PipeMeta> pipeMetaListFromCoordinator, final long firstExecutionDeadlineNanos) {
    // Do nothing if the node is removing or removed
    if (isShutdown()) {
      return Collections.emptyList();
    }

    final List<TPushPipeMetaRespExceptionMessage> exceptionMessages = new ArrayList<>();
    final List<PipeMeta> copyPipeMetaListFromCoordinator =
        new LinkedList<>(pipeMetaListFromCoordinator);

    while (!copyPipeMetaListFromCoordinator.isEmpty()) {
      // Iterate through pipe meta list from coordinator, check if pipe meta exists on local agent
      // or has changed
      exceptionMessages.clear();
      Iterator<PipeMeta> pipeMetas = copyPipeMetaListFromCoordinator.iterator();
      int successfulPipeCount = 0;
      while (pipeMetas.hasNext()) {
        PipeMeta metaFromCoordinator = pipeMetas.next();
        try {
          executeSinglePipeMetaChanges(metaFromCoordinator, firstExecutionDeadlineNanos);
          pipeMetas.remove();
          successfulPipeCount++;
        } catch (final Exception | Error e) {
          // To ensure that all Pipes cannot be started due to an Error in a certain pipeline, you
          // need to capture the Error. The reason for the Error may be a class loading failure. For
          // example, plugin A depends on plugin B, but because plugin B is not loaded, plugin A
          // cannot be loaded, so we need to ignore the Error of the loading process.
          final String pipeName = metaFromCoordinator.getStaticMeta().getPipeName();
          final String errorMessage =
              String.format(
                  PipeMessages.FAILED_TO_HANDLE_PIPE_META_CHANGES_FORMAT, pipeName, e.getMessage());
          PipeLogger.log(
              LOGGER::warn, e, PipeMessages.FAILED_TO_HANDLE_PIPE_META_CHANGES_LOG, pipeName);
          final TPushPipeMetaRespExceptionMessage exceptionMessage =
              new TPushPipeMetaRespExceptionMessage(
                  pipeName, errorMessage, System.currentTimeMillis());
          exceptionMessage.setCreationTime(metaFromCoordinator.getStaticMeta().getCreationTime());
          exceptionMessages.add(exceptionMessage);
        }
      }
      // If the number of successful changes to pipe meta is 0, it means that the failure has
      // nothing to do with the loading order, so we can exit.
      if (successfulPipeCount == 0) {
        break;
      }
    }

    // Check if there are pipes on local agent that do not exist on coordinator, if so, drop them
    final Set<PipeStaticMeta> pipeStaticMetasFromCoordinator =
        pipeMetaListFromCoordinator.stream()
            .map(PipeMeta::getStaticMeta)
            .collect(Collectors.toSet());
    for (final PipeMeta metaInAgent : pipeMetaKeeper.getPipeMetaList()) {
      final String pipeName = metaInAgent.getStaticMeta().getPipeName();

      try {
        if (!pipeStaticMetasFromCoordinator.contains(metaInAgent.getStaticMeta())) {
          dropPipe(
              metaInAgent.getStaticMeta().getPipeName(),
              metaInAgent.getStaticMeta().getCreationTime());
        }
      } catch (final Exception e) {
        // Report the exception message for CN to sense the failure of meta sync
        final String errorMessage =
            String.format(
                PipeMessages.FAILED_TO_HANDLE_PIPE_META_CHANGES_FORMAT, pipeName, e.getMessage());
        PipeLogger.log(
            LOGGER::warn, e, PipeMessages.FAILED_TO_HANDLE_PIPE_META_CHANGES_LOG, pipeName);
        final TPushPipeMetaRespExceptionMessage exceptionMessage =
            new TPushPipeMetaRespExceptionMessage(
                pipeName, errorMessage, System.currentTimeMillis());
        exceptionMessage.setCreationTime(metaInAgent.getStaticMeta().getCreationTime());
        exceptionMessages.add(exceptionMessage);
      }
    }

    return exceptionMessages;
  }

  public void dropAllPipeTasks() {
    if (!tryWriteLockWithTimeOut(
        TimeUnit.MILLISECONDS.toSeconds(PipeConfig.getInstance().getPipeMaxWaitFinishTime()))) {
      LOGGER.info(PipeMessages.FAILED_TO_ACQUIRE_LOCK_DROPPING_ALL);
      return;
    }
    try {
      dropAllPipeTasksInternal();
    } finally {
      releaseWriteLock();
    }
  }

  private void dropAllPipeTasksInternal() {
    for (final PipeMeta pipeMeta : pipeMetaKeeper.getPipeMetaList()) {
      try {
        dropPipe(
            pipeMeta.getStaticMeta().getPipeName(), pipeMeta.getStaticMeta().getCreationTime());
      } catch (final Exception e) {
        LOGGER.warn(
            PipeMessages.FAILED_TO_DROP_PIPE_WITH_CREATION_TIME,
            pipeMeta.getStaticMeta().getPipeName(),
            pipeMeta.getStaticMeta().getCreationTime(),
            e);
      }
    }
  }

  ////////////////////////// Manage by Pipe Name //////////////////////////

  /**
   * Create a new pipe. If the pipe already exists, do nothing and return {@code false}. Otherwise,
   * create the pipe and return {@code true}.
   *
   * @param pipeMetaFromCoordinator {@link PipeMeta} from coordinator
   * @return {@code true} if the pipe is created successfully and should be started, {@code false}
   *     if the pipe already exists or is created but should not be started
   * @throws IllegalStateException if the status is illegal
   */
  protected boolean createPipe(final PipeMeta pipeMetaFromCoordinator) throws IllegalPathException {
    final String pipeName = pipeMetaFromCoordinator.getStaticMeta().getPipeName();
    final long creationTime = pipeMetaFromCoordinator.getStaticMeta().getCreationTime();

    calculateMemoryUsage(pipeMetaFromCoordinator);

    final PipeMeta existedPipeMeta =
        pipeMetaKeeper.getOverlappedPipeMeta(pipeMetaFromCoordinator.getStaticMeta());
    if (existedPipeMeta != null) {
      if (!checkBeforeCreatePipe(existedPipeMeta, pipeName, creationTime)) {
        return false;
      }

      // Drop the pipe if
      // 1. The pipe with the same name but with different creation time has been created before
      // 2. The pipe with the same name and the same creation time has been dropped before, but the
      //  pipe task meta has not been cleaned up
      dropPipe(pipeName, existedPipeMeta.getStaticMeta().getCreationTime());
    }

    // Create pipe tasks
    final Map<Integer, PipeTask> pipeTasks = buildPipeTasks(pipeMetaFromCoordinator);

    // Trigger create() method for each pipe task by parallel stream
    final long startTime = System.currentTimeMillis();
    runPipeTasks(pipeTasks.values(), PipeTask::create);
    LOGGER.info(
        PipeMessages.CREATE_ALL_PIPE_TASKS, pipeName, System.currentTimeMillis() - startTime);

    pipeTaskManager.addPipeTasks(pipeMetaFromCoordinator.getStaticMeta(), pipeTasks);

    // No matter the pipe status from coordinator is RUNNING or STOPPED, we always set the status
    // of pipe meta to STOPPED when it is created. The STOPPED status should always be the initial
    // status of a pipe, which makes the status transition logic simpler.
    final AtomicReference<PipeStatus> pipeStatusFromCoordinator =
        pipeMetaFromCoordinator.getRuntimeMeta().getStatus();
    final boolean needToStartPipe = pipeStatusFromCoordinator.get() == PipeStatus.RUNNING;
    pipeStatusFromCoordinator.set(PipeStatus.STOPPED);

    pipeMetaKeeper.addPipeMeta(pipeMetaFromCoordinator);

    pipeMetaFromCoordinator
        .getRuntimeMeta()
        .clearExceptionMessagesBefore(
            pipeMetaFromCoordinator.getRuntimeMeta().getExceptionsClearTime());

    // If the pipe status from coordinator is RUNNING, we will start the pipe later.
    return needToStartPipe;
  }

  protected void calculateMemoryUsage(final PipeMeta pipeMetaFromCoordinator)
      throws IllegalPathException {
    calculateMemoryUsage(
        pipeMetaFromCoordinator.getStaticMeta(),
        pipeMetaFromCoordinator.getStaticMeta().getSourceParameters(),
        pipeMetaFromCoordinator.getStaticMeta().getProcessorParameters(),
        pipeMetaFromCoordinator.getStaticMeta().getSinkParameters());
  }

  protected void calculateMemoryUsage(
      final PipeStaticMeta staticMeta,
      final PipeParameters extractorParameters,
      final PipeParameters processorParameters,
      final PipeParameters connectorParameters) {
    // do nothing
  }

  protected abstract Map<Integer, PipeTask> buildPipeTasks(final PipeMeta pipeMetaFromCoordinator)
      throws IllegalPathException;

  /**
   * @return {@code true} if a pipe has indeed been dropped, otherwise {@code false}.
   */
  protected boolean dropPipe(final String pipeName, final long creationTime) {
    final PipeMeta existedPipeMeta = pipeMetaKeeper.getPipeMeta(pipeName, creationTime);

    if (!checkBeforeDropPipe(existedPipeMeta, pipeName, creationTime)) {
      return false;
    }

    // Mark pipe meta as dropped first. This will help us detect if the pipe meta has been dropped
    // but the pipe task meta has not been cleaned up (in case of failure when executing
    // dropPipeTaskByConsensusGroup).
    existedPipeMeta.getRuntimeMeta().getStatus().set(PipeStatus.DROPPED);

    // Drop pipe tasks
    final Map<Integer, PipeTask> pipeTasks =
        pipeTaskManager.removePipeTasks(existedPipeMeta.getStaticMeta());
    if (pipeTasks == null) {
      IoTDBSink.clearPipeRateLimiter(pipeName, creationTime);
      PipeProcessorOutputRateLimiter.clear(pipeName, creationTime);
      LOGGER.info(PipeMessages.PIPE_ALREADY_DROPPED_OR_NOT_CREATED_SKIP, pipeName, creationTime);
      return false;
    }

    // Stop all tasks before discarding receiver runtime sessions. A single pipe task may be
    // dropped when its region leader changes, while the other tasks of the same pipe are still
    // running. Receiver runtime sessions can only be discarded after the whole pipe is stopped.
    final long startTime = System.currentTimeMillis();
    try {
      runPipeTasks(pipeTasks.values(), PipeTask::stop);
      runPipeTasks(
          pipeTasks.values(),
          pipeTask -> pipeTask.discardReceiverRuntimeSessions(pipeName, creationTime));
      runPipeTasks(pipeTasks.values(), PipeTask::drop);
    } catch (final RuntimeException | Error e) {
      if (Thread.currentThread().isInterrupted()) {
        pipeTaskManager.addPipeTasks(existedPipeMeta.getStaticMeta(), pipeTasks);
      }
      throw e;
    } finally {
      IoTDBSink.clearPipeRateLimiter(pipeName, creationTime);
      PipeProcessorOutputRateLimiter.clear(pipeName, creationTime);
    }
    LOGGER.info(PipeMessages.DROP_ALL_PIPE_TASKS, pipeName, System.currentTimeMillis() - startTime);

    // Remove pipe meta from pipe meta keeper
    pipeMetaKeeper.removePipeMeta(existedPipeMeta.getStaticMeta());
    cleanupFloatingMemoryUsageCounterIfNecessary(pipeName, creationTime);
    clearPipeEventCommitState(pipeName, creationTime);

    return true;
  }

  /**
   * @return {@code true} if a pipe has indeed been dropped, otherwise {@code false}.
   */
  protected boolean dropPipe(final String pipeName) {
    final PipeMeta existedPipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);

    if (!checkBeforeDropPipe(existedPipeMeta, pipeName)) {
      return false;
    }

    // Mark pipe meta as dropped first. This will help us detect if the pipe meta has been dropped
    // but the pipe task meta has not been cleaned up (in case of failure when executing
    // dropPipeTaskByConsensusGroup).
    existedPipeMeta.getRuntimeMeta().getStatus().set(PipeStatus.DROPPED);

    // Drop pipe tasks
    final Map<Integer, PipeTask> pipeTasks =
        pipeTaskManager.removePipeTasks(existedPipeMeta.getStaticMeta());
    if (pipeTasks == null) {
      IoTDBSink.clearPipeRateLimiter(pipeName, existedPipeMeta.getStaticMeta().getCreationTime());
      PipeProcessorOutputRateLimiter.clear(
          pipeName, existedPipeMeta.getStaticMeta().getCreationTime());
      LOGGER.info(PipeMessages.PIPE_ALREADY_DROPPED_SKIP_NO_CREATION_TIME, pipeName);
      return false;
    }

    // Stop all tasks before discarding receiver runtime sessions. A single pipe task may be
    // dropped when its region leader changes, while the other tasks of the same pipe are still
    // running. Receiver runtime sessions can only be discarded after the whole pipe is stopped.
    final long startTime = System.currentTimeMillis();
    try {
      runPipeTasks(pipeTasks.values(), PipeTask::stop);
      runPipeTasks(
          pipeTasks.values(),
          pipeTask ->
              pipeTask.discardReceiverRuntimeSessions(
                  pipeName, existedPipeMeta.getStaticMeta().getCreationTime()));
      runPipeTasks(pipeTasks.values(), PipeTask::drop);
    } catch (final RuntimeException | Error e) {
      if (Thread.currentThread().isInterrupted()) {
        pipeTaskManager.addPipeTasks(existedPipeMeta.getStaticMeta(), pipeTasks);
      }
      throw e;
    } finally {
      IoTDBSink.clearPipeRateLimiter(pipeName, existedPipeMeta.getStaticMeta().getCreationTime());
      PipeProcessorOutputRateLimiter.clear(
          pipeName, existedPipeMeta.getStaticMeta().getCreationTime());
    }
    LOGGER.info(PipeMessages.DROP_ALL_PIPE_TASKS, pipeName, System.currentTimeMillis() - startTime);

    // Remove pipe meta from pipe meta keeper
    pipeMetaKeeper.removePipeMeta(existedPipeMeta.getStaticMeta());
    cleanupFloatingMemoryUsageCounterIfNecessary(
        pipeName, existedPipeMeta.getStaticMeta().getCreationTime());
    clearPipeEventCommitState(pipeName, existedPipeMeta.getStaticMeta().getCreationTime());

    return true;
  }

  protected void startPipe(final String pipeName, final long creationTime) {
    startPipe(pipeName, creationTime, PipeSubtask.getFirstExecutionDeadlineNanos());
  }

  private void startPipe(
      final String pipeName, final long creationTime, final long firstExecutionDeadlineNanos) {
    final PipeMeta existedPipeMeta = pipeMetaKeeper.getPipeMeta(pipeName, creationTime);

    if (!checkBeforeStartPipe(existedPipeMeta, pipeName, creationTime)) {
      return;
    }

    // Get pipe tasks
    final Map<Integer, PipeTask> pipeTasks =
        pipeTaskManager.getPipeTasks(existedPipeMeta.getStaticMeta());
    if (pipeTasks == null) {
      LOGGER.info(PipeMessages.PIPE_ALREADY_DROPPED_SKIP_STARTING, pipeName, creationTime);
      return;
    }

    final List<PipeTask> tasksToStart = new ArrayList<>(pipeTasks.size());
    final Map<PipeTask, Integer> taskToRegionId = new IdentityHashMap<>();
    pipeTasks.forEach(
        (regionId, pipeTask) -> {
          tasksToStart.add(pipeTask);
          taskToRegionId.put(pipeTask, regionId);
        });

    // Trigger start() method for each pipe task by parallel stream
    final long startTime = System.currentTimeMillis();
    runPipeTasks(
        tasksToStart, pipeTask -> pipeTask.registerReceiverRuntimeSessions(pipeName, creationTime));
    try {
      runPipeTasks(
          tasksToStart,
          pipeTask -> {
            pipeTask.start();
            final Integer regionId = taskToRegionId.get(pipeTask);
            if (regionId != null) {
              awaitFirstExecutionOrDefer(
                  regionId, existedPipeMeta.getStaticMeta(), pipeTask, firstExecutionDeadlineNanos);
            }
          });
    } catch (final RuntimeException | Error e) {
      for (final PipeTask pipeTask : tasksToStart) {
        final Integer regionId = taskToRegionId.get(pipeTask);
        if (regionId != null) {
          rollbackPipeTask(regionId, existedPipeMeta.getStaticMeta(), e);
        }
      }
      throw e;
    }
    LOGGER.info(
        PipeMessages.START_ALL_PIPE_TASKS, pipeName, System.currentTimeMillis() - startTime);

    // Set pipe meta status to RUNNING
    existedPipeMeta.getRuntimeMeta().getStatus().set(PipeStatus.RUNNING);
    // Clear exception messages if started successfully
    existedPipeMeta
        .getRuntimeMeta()
        .getConsensusGroupId2TaskMetaMap()
        .values()
        .forEach(PipeTaskMeta::clearExceptionMessages);

    thawRate(pipeName, creationTime);
  }

  private void stopPipe(final String pipeName, final long creationTime) {
    final PipeMeta existedPipeMeta = pipeMetaKeeper.getPipeMeta(pipeName, creationTime);

    if (!checkBeforeStopPipe(existedPipeMeta, pipeName, creationTime)) {
      return;
    }

    // Get pipe tasks
    final Map<Integer, PipeTask> pipeTasks =
        pipeTaskManager.getPipeTasks(existedPipeMeta.getStaticMeta());
    if (pipeTasks == null) {
      LOGGER.info(PipeMessages.PIPE_ALREADY_DROPPED_SKIP_STOPPING, pipeName, creationTime);
      return;
    }

    // Trigger stop() method for each pipe task by parallel stream
    final long startTime = System.currentTimeMillis();
    runPipeTasks(pipeTasks.values(), PipeTask::stop);
    runPipeTasks(
        pipeTasks.values(),
        pipeTask -> pipeTask.discardReceiverRuntimeSessions(pipeName, creationTime));
    LOGGER.info(PipeMessages.STOP_ALL_PIPE_TASKS, pipeName, System.currentTimeMillis() - startTime);

    // Set pipe meta status to STOPPED
    existedPipeMeta.getRuntimeMeta().getStatus().set(PipeStatus.STOPPED);
  }

  ////////////////////////// Checker //////////////////////////

  /**
   * Check if we need to create {@link PipeTask}s.
   *
   * @return {@code true} if need to create {@link PipeTask}s, {@code false} if no need to create.
   * @throws IllegalStateException if current {@link PipeStatus} is illegal.
   */
  protected boolean checkBeforeCreatePipe(
      final PipeMeta existedPipeMeta, final String pipeName, final long creationTime)
      throws IllegalStateException {
    // Verify that Pipe is disabled if TSFile encryption is enabled
    if (!Objects.equals(TSFileDescriptor.getInstance().getConfig().getEncryptType(), "UNENCRYPTED")
        && !Objects.equals(
            TSFileDescriptor.getInstance().getConfig().getEncryptType(),
            "org.apache.tsfile.encrypt.UNENCRYPTED")) {
      throw new PipeException(String.format(PipeMessages.CREATE_PIPE_FAILED_ENCRYPTION, pipeName));
    }

    if (existedPipeMeta.getStaticMeta().getCreationTime() == creationTime) {
      final PipeStatus status = existedPipeMeta.getRuntimeMeta().getStatus().get();
      switch (status) {
        case STOPPED:
        case RUNNING:
          if (LOGGER.isInfoEnabled()) {
            LOGGER.info(PipeMessages.PIPE_ALREADY_CREATED, pipeName, creationTime, status.name());
          }
          return false;
        case DROPPED:
          if (LOGGER.isInfoEnabled()) {
            LOGGER.info(
                PipeMessages.PIPE_ALREADY_DROPPED_RECREATING,
                pipeName,
                creationTime,
                status.name());
          }
          // Need to drop the pipe and recreate it
          return true;
        default:
          throw new IllegalStateException(
              PipeMessages.UNEXPECTED_PIPE_STATUS
                  + existedPipeMeta.getRuntimeMeta().getStatus().get().name());
      }
    }

    return true;
  }

  /**
   * Check if we need to actually start the {@link PipeTask}s.
   *
   * @return {@code true} if need to start the {@link PipeTask}s, {@code false} if no need to start.
   * @throws IllegalStateException if current {@link PipeStatus} is illegal.
   */
  protected boolean checkBeforeStartPipe(
      final PipeMeta existedPipeMeta, final String pipeName, final long creationTime)
      throws IllegalStateException {
    if (existedPipeMeta == null) {
      LOGGER.info(PipeMessages.PIPE_ALREADY_DROPPED_SKIP_STARTING, pipeName, creationTime);
      return false;
    }

    if (existedPipeMeta.getStaticMeta().getCreationTime() != creationTime) {
      LOGGER.info(
          PipeMessages.PIPE_CREATION_TIME_MISMATCH_STARTING,
          pipeName,
          existedPipeMeta.getStaticMeta().getCreationTime(),
          creationTime);
      return false;
    }

    final PipeStatus status = existedPipeMeta.getRuntimeMeta().getStatus().get();
    switch (status) {
      case STOPPED:
        // Only need to start the pipe tasks when current status is STOPPED.
        if (LOGGER.isInfoEnabled()) {
          LOGGER.info(
              PipeMessages.PIPE_STARTED_CURRENT_STATUS, pipeName, creationTime, status.name());
        }
        return true;
      case RUNNING:
        if (LOGGER.isInfoEnabled()) {
          LOGGER.info(PipeMessages.PIPE_ALREADY_STARTED, pipeName, creationTime, status.name());
        }
        return false;
      case DROPPED:
        if (LOGGER.isInfoEnabled()) {
          LOGGER.info(
              PipeMessages.PIPE_ALREADY_DROPPED_SKIP_STARTING_STATUS,
              pipeName,
              creationTime,
              status.name());
        }
        return false;
      default:
        throw new IllegalStateException(
            PipeMessages.UNEXPECTED_PIPE_STATUS
                + existedPipeMeta.getRuntimeMeta().getStatus().get().name());
    }
  }

  /**
   * Check if we need to actually stop the {@link PipeTask}s.
   *
   * @return {@code true} if need to stop the {@link PipeTask}s, {@code false} if no need to stop.
   * @throws IllegalStateException if current {@link PipeStatus} is illegal.
   */
  protected boolean checkBeforeStopPipe(
      final PipeMeta existedPipeMeta, final String pipeName, final long creationTime)
      throws IllegalStateException {
    if (existedPipeMeta == null) {
      LOGGER.info(PipeMessages.PIPE_ALREADY_DROPPED_SKIP_STOPPING, pipeName, creationTime);
      return false;
    }

    if (existedPipeMeta.getStaticMeta().getCreationTime() != creationTime) {
      LOGGER.info(
          PipeMessages.PIPE_CREATION_TIME_MISMATCH_STOPPING,
          pipeName,
          existedPipeMeta.getStaticMeta().getCreationTime(),
          creationTime);
      return false;
    }

    final PipeStatus status = existedPipeMeta.getRuntimeMeta().getStatus().get();
    switch (status) {
      case STOPPED:
        if (LOGGER.isInfoEnabled()) {
          LOGGER.info(PipeMessages.PIPE_ALREADY_STOPPED, pipeName, creationTime, status.name());
        }
        return false;
      case RUNNING:
        // Only need to start the pipe tasks when current status is RUNNING.
        if (LOGGER.isInfoEnabled()) {
          LOGGER.info(PipeMessages.PIPE_RUNNING_STOPPING, pipeName, creationTime, status.name());
        }
        return true;
      case DROPPED:
        if (LOGGER.isInfoEnabled()) {
          LOGGER.info(
              PipeMessages.PIPE_ALREADY_DROPPED_SKIP_STOPPING_STATUS,
              pipeName,
              creationTime,
              status.name());
        }
        return false;
      default:
        throw new IllegalStateException(PipeMessages.UNEXPECTED_PIPE_STATUS + status.name());
    }
  }

  /**
   * Check if we need to drop {@link PipeTask}s.
   *
   * @return {@code true} if need to drop {@link PipeTask}s, {@code false} if no need to drop.
   */
  protected boolean checkBeforeDropPipe(
      final PipeMeta existedPipeMeta, final String pipeName, final long creationTime) {
    if (existedPipeMeta == null) {
      LOGGER.info(PipeMessages.PIPE_ALREADY_DROPPED_OR_NOT_CREATED_SKIP, pipeName, creationTime);
      return false;
    }

    if (existedPipeMeta.getStaticMeta().getCreationTime() != creationTime) {
      LOGGER.info(
          PipeMessages.PIPE_CREATION_TIME_MISMATCH_DROPPING,
          pipeName,
          existedPipeMeta.getStaticMeta().getCreationTime(),
          creationTime);
      return false;
    }

    return true;
  }

  /**
   * Check if we need to drop {@link PipeTask}s.
   *
   * @return {@code true} if need to drop {@link PipeTask}s, {@code false} if no need to drop.
   */
  protected boolean checkBeforeDropPipe(final PipeMeta existedPipeMeta, final String pipeName) {
    if (existedPipeMeta == null) {
      LOGGER.info(PipeMessages.PIPE_ALREADY_DROPPED_SKIP_NO_CREATION_TIME, pipeName);
      return false;
    }

    return true;
  }

  ///////////////////////// Manage by consensusGroupId /////////////////////////

  protected abstract void createPipeTask(
      final int consensusGroupId,
      final PipeStaticMeta pipeStaticMeta,
      final PipeTaskMeta pipeTaskMeta)
      throws IllegalPathException;

  private void dropPipeTask(final int consensusGroupId, final PipeStaticMeta pipeStaticMeta) {
    pipeMetaKeeper
        .getPipeMeta(pipeStaticMeta)
        .getRuntimeMeta()
        .getConsensusGroupId2TaskMetaMap()
        .remove(consensusGroupId);
    final PipeTask pipeTask = pipeTaskManager.removePipeTask(pipeStaticMeta, consensusGroupId);
    if (pipeTask != null) {
      pipeTask.drop();
    }
  }

  private void startPipeTask(
      final int consensusGroupId,
      final PipeStaticMeta pipeStaticMeta,
      final long firstExecutionDeadlineNanos) {
    final PipeTask pipeTask = pipeTaskManager.getPipeTask(pipeStaticMeta, consensusGroupId);
    if (pipeTask == null) {
      return;
    }

    try {
      pipeTask.start();
      awaitFirstExecutionOrDefer(
          consensusGroupId, pipeStaticMeta, pipeTask, firstExecutionDeadlineNanos);
    } catch (final RuntimeException | Error e) {
      LOGGER.error(
          PipeMessages
              .LOG_FAILED_TO_START_THE_TASK_OF_CONSENSUS_GROUP_ARG_FOR_PIPE_ARG_THE_TASK_IS_DROPPED_AND_WILL_BE_RECREATED_BY_THE_FOLLOWING_META_SYNC_7594577C,
          consensusGroupId,
          pipeStaticMeta.getPipeName(),
          e);

      // A created task is never started again by the following meta sync. Drop it and remove its
      // task meta so that the meta sync creates and starts the task again instead of keeping it
      // "RUNNING" but dead until the node restarts.
      rollbackPipeTask(consensusGroupId, pipeStaticMeta, e);
      throw e;
    }

    thawRate(pipeStaticMeta.getPipeName(), pipeStaticMeta.getCreationTime());
  }

  private void awaitFirstExecutionOrDefer(
      final int consensusGroupId,
      final PipeStaticMeta pipeStaticMeta,
      final PipeTask pipeTask,
      final long firstExecutionDeadlineNanos) {
    final StartedPipeTask startedPipeTask =
        new StartedPipeTask(consensusGroupId, pipeStaticMeta, pipeTask);
    final PipeTaskStartupWaitContext startupWaitContext = pipeTaskStartupWaitContext;
    if (startupWaitContext == null) {
      pipeTask.awaitFirstExecutionUntil(firstExecutionDeadlineNanos);
    } else {
      startupWaitContext.startedPipeTasks().add(startedPipeTask);
    }
  }

  private List<TPushPipeMetaRespExceptionMessage> awaitFirstExecutionAfterMetaChanges(
      final ConcurrentLinkedQueue<StartedPipeTask> startedPipeTasks,
      final List<TPushPipeMetaRespExceptionMessage> exceptionMessages,
      final long firstExecutionDeadlineNanos) {
    if (startedPipeTasks.isEmpty()) {
      return exceptionMessages == null ? Collections.emptyList() : exceptionMessages;
    }

    final List<PipeTask> pipeTasks = new ArrayList<>(startedPipeTasks.size());
    final Map<PipeTask, ConcurrentLinkedQueue<StartedPipeTask>> pipeTask2StartedTasksMap =
        new IdentityHashMap<>();
    for (final StartedPipeTask startedPipeTask : startedPipeTasks) {
      pipeTasks.add(startedPipeTask.pipeTask());
      pipeTask2StartedTasksMap
          .computeIfAbsent(startedPipeTask.pipeTask(), ignored -> new ConcurrentLinkedQueue<>())
          .add(startedPipeTask);
    }

    final ConcurrentLinkedQueue<TPushPipeMetaRespExceptionMessage> waitExceptionMessages =
        new ConcurrentLinkedQueue<>();
    final ConcurrentLinkedQueue<FailedPipeTaskStartupWait> failedPipeTaskStartupWaits =
        new ConcurrentLinkedQueue<>();
    runPipeTasks(
        pipeTasks,
        pipeTask -> {
          final StartedPipeTask startedPipeTask = pipeTask2StartedTasksMap.get(pipeTask).poll();
          if (pipeTaskManager.getPipeTask(
                  startedPipeTask.pipeStaticMeta(), startedPipeTask.consensusGroupId())
              != pipeTask) {
            return;
          }
          try {
            pipeTask.awaitFirstExecutionUntil(firstExecutionDeadlineNanos);
          } catch (final RuntimeException | Error e) {
            failedPipeTaskStartupWaits.add(new FailedPipeTaskStartupWait(startedPipeTask, e));
          }
        });

    for (final FailedPipeTaskStartupWait failedWait : failedPipeTaskStartupWaits) {
      final StartedPipeTask startedPipeTask = failedWait.startedPipeTask();
      if (rollbackPipeTaskAfterMetaChange(startedPipeTask, failedWait.failure())) {
        final TPushPipeMetaRespExceptionMessage exceptionMessage =
            new TPushPipeMetaRespExceptionMessage(
                startedPipeTask.pipeStaticMeta().getPipeName(),
                Objects.toString(
                    failedWait.failure().getMessage(), failedWait.failure().toString()),
                System.currentTimeMillis());
        exceptionMessage.setCreationTime(startedPipeTask.pipeStaticMeta().getCreationTime());
        waitExceptionMessages.add(exceptionMessage);
      }
    }

    final List<TPushPipeMetaRespExceptionMessage> result =
        exceptionMessages == null ? new ArrayList<>() : new ArrayList<>(exceptionMessages);
    result.addAll(waitExceptionMessages);
    return result;
  }

  private boolean rollbackPipeTaskAfterMetaChange(
      final StartedPipeTask startedPipeTask, final Throwable failure) {
    acquireWriteLock();
    try {
      if (pipeTaskManager.getPipeTask(
              startedPipeTask.pipeStaticMeta(), startedPipeTask.consensusGroupId())
          != startedPipeTask.pipeTask()) {
        return false;
      }
      rollbackPipeTask(
          startedPipeTask.consensusGroupId(), startedPipeTask.pipeStaticMeta(), failure);
      return true;
    } finally {
      releaseWriteLock();
    }
  }

  private record StartedPipeTask(
      int consensusGroupId, PipeStaticMeta pipeStaticMeta, PipeTask pipeTask) {}

  private record FailedPipeTaskStartupWait(StartedPipeTask startedPipeTask, Throwable failure) {}

  protected static class PipeTaskStartupWaitContext {

    private final long firstExecutionDeadlineNanos;
    private final ConcurrentLinkedQueue<StartedPipeTask> startedPipeTasks =
        new ConcurrentLinkedQueue<>();

    private PipeTaskStartupWaitContext(final long firstExecutionDeadlineNanos) {
      this.firstExecutionDeadlineNanos = firstExecutionDeadlineNanos;
    }

    private long firstExecutionDeadlineNanos() {
      return firstExecutionDeadlineNanos;
    }

    private ConcurrentLinkedQueue<StartedPipeTask> startedPipeTasks() {
      return startedPipeTasks;
    }
  }

  protected void rollbackPipeTask(
      final int consensusGroupId, final PipeStaticMeta pipeStaticMeta, final Throwable failure) {
    try {
      dropPipeTask(consensusGroupId, pipeStaticMeta);
    } catch (final RuntimeException | Error e) {
      if (e != failure) {
        failure.addSuppressed(e);
      }
      LOGGER.warn(
          PipeMessages
              .LOG_FAILED_TO_DROP_THE_TASK_OF_CONSENSUS_GROUP_ARG_FOR_PIPE_ARG_AFTER_IT_FAILED_TO_START_394297EC,
          consensusGroupId,
          pipeStaticMeta.getPipeName(),
          e);
    }
  }

  /**
   * Using try lock method to prevent deadlock when stopping all pipes with critical exceptions and
   * {@link PipeTaskAgent#handlePipeMetaChanges(List)}} concurrently.
   */
  protected void stopAllPipesWithCriticalException(
      final int currentNodeId,
      final PipeTaskMeta pipeTaskMeta,
      final PipeRuntimeException pipeRuntimeException) {
    stopAllPipesWithCriticalException(
        currentNodeId, null, Long.MIN_VALUE, pipeTaskMeta, pipeRuntimeException);
  }

  /**
   * Stops the pipe that owns a critical exception and, for sink failures, its other region tasks.
   * The pipe identity is passed separately because the task meta in an event may be a serialized
   * copy rather than the object currently held by the task agent.
   */
  protected void stopAllPipesWithCriticalException(
      final int currentNodeId,
      final String pipeName,
      final long creationTime,
      final PipeTaskMeta pipeTaskMeta,
      final PipeRuntimeException pipeRuntimeException) {
    // To avoid deadlock, we use a new thread to stop all pipes.
    CompletableFuture.runAsync(
        () -> {
          try {
            int retryCount = 0;
            while (true) {
              if (tryWriteLockWithTimeOut(5)) {
                try {
                  final PipeMeta failedPipeMeta =
                      findPipeMeta(pipeName, creationTime, pipeTaskMeta);
                  final PipeTaskMeta localFailedPipeTaskMeta =
                      findLocalPipeTaskMeta(failedPipeMeta, pipeTaskMeta, currentNodeId);

                  // An explicit pipe identity is authoritative. If it is stale, do not fall back
                  // to the supplied task meta because identical task metadata is valid in another
                  // pipe.
                  if (pipeName != null && failedPipeMeta == null) {
                    return;
                  }

                  if (failedPipeMeta != null
                      && failedPipeMeta.getRuntimeMeta().getStatus().get() == PipeStatus.RUNNING) {
                    failedPipeMeta.getRuntimeMeta().setIsStoppedByRuntimeException(true);
                  }

                  if (failedPipeMeta == null) {
                    // Keep the legacy behavior for callers that only provide a task meta. When
                    // the object is detached and cannot be mapped to a unique local pipe, there
                    // is no safe pipe to stop.
                    if (pipeTaskMeta != null) {
                      pipeTaskMeta.trackExceptionMessage(pipeRuntimeException);
                    }
                  } else if (localFailedPipeTaskMeta != null) {
                    localFailedPipeTaskMeta.trackExceptionMessage(pipeRuntimeException);
                  }

                  stopAllPipesWithCriticalExceptionInternal(
                      currentNodeId, failedPipeMeta, pipeRuntimeException);
                  if (failedPipeMeta != null) {
                    // stopPipe intentionally returns without changing the runtime status if its
                    // task map was concurrently removed. The identified pipe still has to stop.
                    stopPipeWithRuntimeException(failedPipeMeta);
                  }
                  LOGGER.info(PipeMessages.STOPPED_ALL_PIPES_WITH_CRITICAL_EXCEPTION);
                  return;
                } finally {
                  releaseWriteLock();
                }
              } else {
                Thread.sleep(1000);
                LOGGER.warn(PipeMessages.FAILED_TO_STOP_ALL_PIPES_RETRY, ++retryCount);
              }
            }
          } catch (final InterruptedException e) {
            LOGGER.error(PipeMessages.INTERRUPTED_STOPPING_ALL_PIPES, e.getMessage(), e);
            Thread.currentThread().interrupt();
          } catch (final Exception e) {
            LOGGER.error(PipeMessages.FAILED_TO_STOP_ALL_PIPES, e.getMessage(), e);
          }
        });
  }

  private void stopAllPipesWithCriticalExceptionInternal(
      final int currentNodeId,
      final PipeMeta failedPipeMeta,
      final PipeRuntimeException pipeRuntimeException) {
    // 1. A sink subtask is shared only by regions of one pipe. Locate that pipe through its
    // explicit identity, then propagate the exception only inside that pipe.
    if (pipeRuntimeException instanceof PipeRuntimeSinkCriticalException) {
      if (failedPipeMeta != null) {
        final PipeRuntimeMeta runtimeMeta = failedPipeMeta.getRuntimeMeta();
        final PipeStaticMeta staticMeta = failedPipeMeta.getStaticMeta();
        boolean hasLocalTask = false;
        for (final PipeTaskMeta pipeTaskMeta :
            runtimeMeta.getConsensusGroupId2TaskMetaMap().values()) {
          if (pipeTaskMeta.getLeaderNodeId() == currentNodeId
              && !pipeTaskMeta.containsExceptionMessage(pipeRuntimeException)) {
            hasLocalTask = true;
            pipeTaskMeta.trackExceptionMessage(pipeRuntimeException);
            PipeLogger.log(
                LOGGER::warn,
                PipeMessages.PIPE_STOPPED_CRITICAL_EXCEPTION,
                staticMeta.getPipeName(),
                staticMeta.getCreationTime(),
                pipeRuntimeException.getTimeStamp(),
                staticMeta.getSinkParameters());
          }
        }

        if (!hasLocalTask) {
          // The pipe may have no local region task when the sink callback races with task
          // removal. The explicit pipe identity still lets us stop only this pipe.
          stopPipeWithRuntimeException(failedPipeMeta);
        }
      }
    }

    // 2. stop all pipes that have critical exceptions.
    pipeMetaKeeper
        .getPipeMetaList()
        .forEach(
            pipeMeta -> {
              final PipeStaticMeta staticMeta = pipeMeta.getStaticMeta();
              final PipeRuntimeMeta runtimeMeta = pipeMeta.getRuntimeMeta();

              if (runtimeMeta.getStatus().get() == PipeStatus.RUNNING) {
                runtimeMeta
                    .getConsensusGroupId2TaskMetaMap()
                    .values()
                    .forEach(
                        pipeTaskMeta -> {
                          for (final PipeRuntimeException e : pipeTaskMeta.getExceptionMessages()) {
                            if (e instanceof PipeRuntimeCriticalException) {
                              stopPipe(staticMeta.getPipeName(), staticMeta.getCreationTime());
                              PipeLogger.log(
                                  LOGGER::warn,
                                  PipeMessages.PIPE_WAS_STOPPED_CRITICAL_EXCEPTION,
                                  staticMeta.getPipeName(),
                                  staticMeta.getCreationTime(),
                                  e.getTimeStamp());
                              return;
                            }
                          }
                        });
              }
            });
  }

  private void stopPipeWithRuntimeException(final PipeMeta pipeMeta) {
    final PipeRuntimeMeta runtimeMeta = pipeMeta.getRuntimeMeta();
    if (runtimeMeta.getStatus().get() != PipeStatus.RUNNING) {
      return;
    }

    runtimeMeta.setIsStoppedByRuntimeException(true);
    final PipeStaticMeta staticMeta = pipeMeta.getStaticMeta();
    try {
      stopPipe(staticMeta.getPipeName(), staticMeta.getCreationTime());
    } finally {
      // stopPipe intentionally does nothing when its task map has already been removed. Keep the
      // runtime state consistent with the exception in that race.
      if (runtimeMeta.getStatus().get() == PipeStatus.RUNNING) {
        runtimeMeta.getStatus().set(PipeStatus.STOPPED);
      }
    }
  }

  private PipeMeta findPipeMeta(
      final String pipeName, final long creationTime, final PipeTaskMeta pipeTaskMeta) {
    if (pipeName != null) {
      // An explicitly supplied identity is authoritative. Never fall back to task-meta content
      // matching with a different pipe, since identical task metadata is valid across pipes.
      return pipeMetaKeeper.getPipeMeta(pipeName, creationTime);
    }

    for (final PipeMeta pipeMeta : pipeMetaKeeper.getPipeMetaList()) {
      if (pipeTaskMeta != null
          && pipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap().values().stream()
              .anyMatch(taskMeta -> taskMeta == pipeTaskMeta)) {
        return pipeMeta;
      }
    }

    // A task meta may have been deserialized before it reaches this agent. Only use content
    // matching when it identifies one pipe uniquely; identical progress/leader metadata is valid
    // for multiple pipes and must not be used to cross their boundaries.
    PipeMeta matchedPipeMeta = null;
    if (pipeTaskMeta != null) {
      for (final PipeMeta pipeMeta : pipeMetaKeeper.getPipeMetaList()) {
        if (pipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap().values().stream()
            .anyMatch(pipeTaskMeta::equals)) {
          if (matchedPipeMeta != null) {
            return null;
          }
          matchedPipeMeta = pipeMeta;
        }
      }
    }
    return matchedPipeMeta;
  }

  private PipeTaskMeta findLocalPipeTaskMeta(
      final PipeMeta pipeMeta, final PipeTaskMeta pipeTaskMeta, final int currentNodeId) {
    if (pipeMeta == null || pipeTaskMeta == null) {
      return null;
    }

    final Collection<PipeTaskMeta> taskMetas =
        pipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap().values();

    // Object identity is the normal in-process path and is the most precise match.
    for (final PipeTaskMeta localTaskMeta : taskMetas) {
      if (localTaskMeta == pipeTaskMeta) {
        return localTaskMeta;
      }
    }

    // Prefer a unique local leader when matching a detached task meta. This avoids recording a
    // processor failure on a task owned by another DataNode.
    PipeTaskMeta matchedLocalLeaderTaskMeta = null;
    for (final PipeTaskMeta localTaskMeta : taskMetas) {
      if (localTaskMeta.getLeaderNodeId() == currentNodeId && localTaskMeta.equals(pipeTaskMeta)) {
        if (matchedLocalLeaderTaskMeta != null) {
          matchedLocalLeaderTaskMeta = null;
          break;
        }
        matchedLocalLeaderTaskMeta = localTaskMeta;
      }
    }
    if (matchedLocalLeaderTaskMeta != null) {
      return matchedLocalLeaderTaskMeta;
    }

    // Fall back to a unique content match if the leader metadata is stale or unavailable.
    PipeTaskMeta matchedTaskMeta = null;
    for (final PipeTaskMeta localTaskMeta : taskMetas) {
      if (localTaskMeta.equals(pipeTaskMeta)) {
        if (matchedTaskMeta != null) {
          return null;
        }
        matchedTaskMeta = localTaskMeta;
      }
    }
    return matchedTaskMeta;
  }

  public void collectPipeMetaList(final TPipeHeartbeatReq req, final TPipeHeartbeatResp resp)
      throws TException {
    if (!tryReadLockWithTimeOutInMs(
        CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS() * 2L / 3)) {
      return;
    }
    try {
      collectPipeMetaListInternal(req, resp);
    } finally {
      releaseReadLock();
    }
  }

  protected abstract void collectPipeMetaListInternal(
      final TPipeHeartbeatReq req, final TPipeHeartbeatResp resp) throws TException;

  public abstract void runPipeTasks(
      final Collection<PipeTask> pipeTasks, final Consumer<PipeTask> runSingle);

  public static boolean isHistoryOnlyPipe(final PipeParameters parameters) {
    return isSnapshotMode(parameters)
        || !parameters.getBooleanOrDefault(
            Arrays.asList(EXTRACTOR_REALTIME_ENABLE_KEY, SOURCE_REALTIME_ENABLE_KEY),
            EXTRACTOR_REALTIME_ENABLE_DEFAULT_VALUE);
  }

  public static boolean isRealtimeOnlyPipe(final PipeParameters parameters) {
    return !isSnapshotMode(parameters)
        && !parameters.getBooleanOrDefault(
            Arrays.asList(EXTRACTOR_HISTORY_ENABLE_KEY, SOURCE_HISTORY_ENABLE_KEY),
            EXTRACTOR_HISTORY_ENABLE_DEFAULT_VALUE);
  }

  public static boolean isSnapshotMode(final PipeParameters parameters) {
    final boolean isSnapshotMode;
    if (parameters.hasAnyAttributes(EXTRACTOR_MODE_SNAPSHOT_KEY, SOURCE_MODE_SNAPSHOT_KEY)) {
      isSnapshotMode =
          parameters.getBooleanOrDefault(
              Arrays.asList(EXTRACTOR_MODE_SNAPSHOT_KEY, SOURCE_MODE_SNAPSHOT_KEY),
              EXTRACTOR_MODE_SNAPSHOT_DEFAULT_VALUE);
    } else {
      final String sourceModeValue =
          parameters.getStringOrDefault(
              Arrays.asList(EXTRACTOR_MODE_KEY, SOURCE_MODE_KEY), EXTRACTOR_MODE_DEFAULT_VALUE);
      isSnapshotMode =
          sourceModeValue.equalsIgnoreCase(EXTRACTOR_MODE_SNAPSHOT_VALUE)
              || sourceModeValue.equalsIgnoreCase(EXTRACTOR_MODE_QUERY_VALUE);
    }
    return isSnapshotMode;
  }

  ///////////////////////// Maintain meta info /////////////////////////

  private static String generatePipeNameWithCreationTime(
      final String pipeName, final long creationTime) {
    return pipeName + "_" + creationTime;
  }

  private AtomicLong cleanupFloatingMemoryUsageCounterIfUnused(
      final String pipeName, final long creationTime, final AtomicLong counter) {
    if (counter.get() != 0) {
      return counter;
    }

    // A missing counter also reports zero; a later acquisition recreates it without scanning all
    // pipe metadata on the event-release path.
    pipeName2CreationTimeSetMap.computeIfPresent(
        pipeName,
        (key, creationTimes) -> {
          creationTimes.remove(creationTime);
          return creationTimes.isEmpty() ? null : creationTimes;
        });
    return null;
  }

  private void cleanupFloatingMemoryUsageCounterIfNecessary(
      final String pipeName, final long creationTime) {
    pipeNameWithCreationTime2FloatingMemoryUsageInByteMap.computeIfPresent(
        generatePipeNameWithCreationTime(pipeName, creationTime),
        (key, counter) ->
            cleanupFloatingMemoryUsageCounterIfUnused(pipeName, creationTime, counter));
  }

  private void clearPipeEventCommitState(final String pipeName, final long creationTime) {
    PipeEventCommitManager.getInstance().clear(pipeName, creationTime);
  }

  public long getPipeCreationTime(final String pipeName) {
    final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);
    return pipeMeta == null ? 0 : pipeMeta.getStaticMeta().getCreationTime();
  }

  public boolean isPipeExisted(final String pipeName, final long creationTime) {
    return pipeMetaKeeper.getPipeMeta(pipeName, creationTime) != null;
  }

  public boolean isPipeAlive(final String pipeName, final long creationTime) {
    final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName, creationTime);
    return pipeMeta != null && pipeMeta.getRuntimeMeta().getStatus().get() != PipeStatus.DROPPED;
  }

  public String getPipeNameWithCreationTime(final String pipeName, final long creationTime) {
    final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName, creationTime);
    return pipeMeta == null
        ? generatePipeNameWithCreationTime(pipeName, creationTime)
        : ((PipeTemporaryMetaInAgent) pipeMeta.getTemporaryMeta()).getPipeNameWithCreationTime();
  }

  public CommitterKey getCommitterKey(
      final String pipeName, final long creationTime, final int regionId, final int restartTime) {
    final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName, creationTime);
    return pipeMeta == null
        ? new CommitterKey(pipeName, creationTime, regionId, restartTime)
        : ((PipeTemporaryMetaInAgent) pipeMeta.getTemporaryMeta())
            .getCommitterKey(pipeName, creationTime, regionId, restartTime);
  }

  public long getAllFloatingMemoryUsageInByte() {
    return pipeNameWithCreationTime2FloatingMemoryUsageInByteMap.values().stream()
        .mapToLong(AtomicLong::get)
        .sum();
  }

  public long getFloatingMemoryUsageInByte(final String pipeName) {
    final Set<Long> creationTimes = pipeName2CreationTimeSetMap.get(pipeName);
    if (Objects.isNull(creationTimes)) {
      return 0;
    }

    return creationTimes.stream()
        .map(creationTime -> generatePipeNameWithCreationTime(pipeName, creationTime))
        .map(pipeNameWithCreationTime2FloatingMemoryUsageInByteMap::get)
        .filter(Objects::nonNull)
        .mapToLong(AtomicLong::get)
        .sum();
  }

  public long getFloatingMemoryUsageInByte(final String pipeName, final long creationTime) {
    final AtomicLong counter =
        pipeNameWithCreationTime2FloatingMemoryUsageInByteMap.get(
            generatePipeNameWithCreationTime(pipeName, creationTime));
    return Objects.isNull(counter) ? 0 : counter.get();
  }

  public void addFloatingMemoryUsageInByte(
      final String pipeName, final long creationTime, final long sizeInByte) {
    // Late events still own memory after drop and must be paired with their eventual release.
    pipeNameWithCreationTime2FloatingMemoryUsageInByteMap.compute(
        generatePipeNameWithCreationTime(pipeName, creationTime),
        (key, counter) -> {
          final AtomicLong updatedCounter = Objects.isNull(counter) ? new AtomicLong(0) : counter;
          updatedCounter.addAndGet(sizeInByte);
          pipeName2CreationTimeSetMap.compute(
              pipeName,
              (name, creationTimes) -> {
                final Set<Long> updatedCreationTimes =
                    Objects.isNull(creationTimes) ? ConcurrentHashMap.newKeySet() : creationTimes;
                updatedCreationTimes.add(creationTime);
                return updatedCreationTimes;
              });
          return updatedCounter;
        });
  }

  public void decreaseFloatingMemoryUsageInByte(
      final String pipeName, final long creationTime, final long sizeInByte) {
    pipeNameWithCreationTime2FloatingMemoryUsageInByteMap.computeIfPresent(
        generatePipeNameWithCreationTime(pipeName, creationTime),
        (key, counter) -> {
          counter.addAndGet(-sizeInByte);
          return cleanupFloatingMemoryUsageCounterIfUnused(pipeName, creationTime, counter);
        });
  }

  public void recordPipeResourceFailure(
      final String pipeName, final long creationTime, final PipeResourceFailureType failureType) {
    final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName, creationTime);
    // To avoid recording a failure for the stale pipe before alter
    if (Objects.nonNull(pipeMeta) && pipeMeta.getStaticMeta().getCreationTime() == creationTime) {
      ((PipeTemporaryMetaInAgent) pipeMeta.getTemporaryMeta()).recordResourceFailure(failureType);
    }
  }

  public void setPipeTsFileEpochDegraded(
      final String pipeName,
      final long creationTime,
      final int regionId,
      final boolean isDegraded) {
    final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);
    // To avoid stale pipe before alter
    if (Objects.nonNull(pipeMeta) && pipeMeta.getStaticMeta().getCreationTime() == creationTime) {
      ((PipeTemporaryMetaInAgent) pipeMeta.getTemporaryMeta())
          .setTsFileEpochDegraded(regionId, isDegraded);
    }
  }

  public void clearPipeTsFileEpochDegraded(
      final String pipeName, final long creationTime, final int regionId) {
    final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);
    // To avoid stale pipe before alter
    if (Objects.nonNull(pipeMeta) && pipeMeta.getStaticMeta().getCreationTime() == creationTime) {
      ((PipeTemporaryMetaInAgent) pipeMeta.getTemporaryMeta()).clearTsFileEpochDegraded(regionId);
    }
  }

  public int getPipeCount() {
    return pipeMetaKeeper.getPipeMetaCount();
  }
}
