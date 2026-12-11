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
import org.apache.iotdb.commons.i18n.UtilMessages;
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
import org.apache.iotdb.commons.pipe.sink.protocol.IoTDBSink;
import org.apache.iotdb.commons.subscription.config.SubscriptionConfig;
import org.apache.iotdb.mpp.rpc.thrift.TPipeHeartbeatReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushPipeMetaRespExceptionMessage;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;

import org.apache.thrift.TException;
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
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODE_SNAPSHOT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_REALTIME_ENABLE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_REALTIME_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_HISTORY_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_MODE_KEY;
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

  public static final String MESSAGE_PIPE_NOT_ENOUGH_MEMORY = "Not enough memory for pipe.";
  protected static final String MESSAGE_UNKNOWN_PIPE_STATUS = "Unknown pipe status %s for pipe %s";
  protected static final String MESSAGE_UNEXPECTED_PIPE_STATUS = "Unexpected pipe status %s: ";

  protected final PipeMetaKeeper pipeMetaKeeper;
  protected final PipeTaskManager pipeTaskManager;
  private volatile ConcurrentLinkedQueue<StartedPipeTask> pipeTasksToAwaitFirstExecution;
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
      LOGGER.warn("Interruption during requiring pipeMetaKeeper read lock.", e);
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
      LOGGER.warn("Interruption during requiring pipeMetaKeeper write lock.", e);
      return false;
    }
  }

  protected boolean tryWriteLockWithTimeOutInMs(final long timeOutInMs) {
    return tryWriteLockWithTimeOut(convertMsToCeilSeconds(timeOutInMs));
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
              "Timed out to wait for the pipe task agent write lock when handling single pipe meta changes for pipe %s.",
              pipeName),
          System.currentTimeMillis());
    }
    final ConcurrentLinkedQueue<StartedPipeTask> startedPipeTasks = new ConcurrentLinkedQueue<>();
    pipeTasksToAwaitFirstExecution = startedPipeTasks;
    final TPushPipeMetaRespExceptionMessage exceptionMessage;
    try {
      exceptionMessage = handleSinglePipeMetaChangesInternal(pipeMetaFromCoordinator);
    } finally {
      pipeTasksToAwaitFirstExecution = null;
      releaseWriteLock();
    }
    final List<TPushPipeMetaRespExceptionMessage> waitExceptionMessages =
        awaitFirstExecutionAfterMetaChanges(startedPipeTasks, new ArrayList<>());
    return exceptionMessage != null
        ? exceptionMessage
        : waitExceptionMessages.isEmpty() ? null : waitExceptionMessages.get(0);
  }

  protected TPushPipeMetaRespExceptionMessage handleSinglePipeMetaChangesInternal(
      final PipeMeta pipeMetaFromCoordinator) {
    // Do nothing if node is removing or removed
    if (isShutdown()) {
      return null;
    }

    try {
      executeSinglePipeMetaChanges(pipeMetaFromCoordinator);
      return null;
    } catch (final Exception e) {
      final String pipeName = pipeMetaFromCoordinator.getStaticMeta().getPipeName();
      final String errorMessage =
          String.format(
              "Failed to handle single pipe meta changes for %s, because %s",
              pipeName, e.getMessage());
      LOGGER.warn("Failed to handle single pipe meta changes for {}", pipeName, e);
      return new TPushPipeMetaRespExceptionMessage(
          pipeName, errorMessage, System.currentTimeMillis());
    }
  }

  protected abstract boolean isShutdown();

  protected boolean isPipeDataInsertionEnabled(final PipeStaticMeta pipeStaticMeta) {
    return true;
  }

  private void executeSinglePipeMetaChanges(final PipeMeta metaFromCoordinator)
      throws IllegalPathException {
    final String pipeName = metaFromCoordinator.getStaticMeta().getPipeName();

    // Do nothing with the subscription pipe if disable subscription
    if (PipeStaticMeta.isSubscriptionPipe(pipeName)
        && !SubscriptionConfig.getInstance().getSubscriptionEnabled()) {
      return;
    }

    // PRE_DELETE is a coordinator-only marker. The drop procedure pushes DROPPED explicitly after
    // persisting the marker, so task agents should retain their current runtime state here.
    if (metaFromCoordinator.getRuntimeMeta().getStatus().get() == PipeStatus.PRE_DELETE) {
      return;
    }

    if (!isPipeDataInsertionEnabled(metaFromCoordinator.getStaticMeta())) {
      final PipeMeta metaInAgent = pipeMetaKeeper.getPipeMeta(pipeName);
      if (metaInAgent != null) {
        dropPipe(pipeName, metaInAgent.getStaticMeta().getCreationTime());
      }
      return;
    }

    final PipeMeta metaInAgent = pipeMetaKeeper.getPipeMeta(pipeName);

    // If pipe meta does not exist on local agent, create a new pipe
    if (metaInAgent == null) {
      if (createPipe(metaFromCoordinator)) {
        // If the status recorded in coordinator is RUNNING, start the pipe
        startPipe(pipeName, metaFromCoordinator.getStaticMeta().getCreationTime());
      }
      // If the status recorded in coordinator is STOPPED or DROPPED, do nothing
      return;
    }

    // If pipe meta exists on local agent, check if it has changed
    final PipeStaticMeta staticMetaInAgent = metaInAgent.getStaticMeta();
    final PipeStaticMeta staticMetaFromCoordinator = metaFromCoordinator.getStaticMeta();

    // First check if pipe static meta has changed, if so, drop the pipe and create a new one
    if (!staticMetaInAgent.equals(staticMetaFromCoordinator)) {
      dropPipe(pipeName);
      if (createPipe(metaFromCoordinator)) {
        startPipe(pipeName, metaFromCoordinator.getStaticMeta().getCreationTime());
      }
      // If the status is STOPPED or DROPPED, do nothing
      return;
    }

    // Then check if pipe runtime meta has changed, if so, update the pipe
    final PipeRuntimeMeta runtimeMetaInAgent = metaInAgent.getRuntimeMeta();
    final PipeRuntimeMeta runtimeMetaFromCoordinator = metaFromCoordinator.getRuntimeMeta();
    executeSinglePipeRuntimeMetaChanges(
        staticMetaFromCoordinator, runtimeMetaFromCoordinator, runtimeMetaInAgent);
  }

  private void executeSinglePipeRuntimeMetaChanges(
      /* @NotNull */ final PipeStaticMeta pipeStaticMeta,
      /* @NotNull */ final PipeRuntimeMeta runtimeMetaFromCoordinator,
      /* @NotNull */ final PipeRuntimeMeta runtimeMetaInAgent)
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
          startPipeTask(consensusGroupIdFromCoordinator, pipeStaticMeta);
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
          startPipeTask(consensusGroupIdFromCoordinator, pipeStaticMeta);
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
          startPipe(pipeStaticMeta.getPipeName(), pipeStaticMeta.getCreationTime());
        } else {
          throw new IllegalStateException(
              String.format(
                  MESSAGE_UNKNOWN_PIPE_STATUS, statusInAgent, pipeStaticMeta.getPipeName()));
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
                  MESSAGE_UNKNOWN_PIPE_STATUS, statusInAgent, pipeStaticMeta.getPipeName()));
        }
        break;
      case DROPPED:
        // This should not happen, but we still handle it here
        dropPipe(pipeStaticMeta.getPipeName(), pipeStaticMeta.getCreationTime());
        break;
      default:
        throw new IllegalStateException(
            String.format(
                MESSAGE_UNKNOWN_PIPE_STATUS, statusFromCoordinator, pipeStaticMeta.getPipeName()));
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
              "Timed out to wait for the pipe task agent write lock when dropping pipe %s.",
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
          String.format("Failed to drop pipe %s, because %s", pipeName, e.getMessage());
      LOGGER.warn("Failed to drop pipe {}", pipeName, e);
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
    final ConcurrentLinkedQueue<StartedPipeTask> startedPipeTasks = new ConcurrentLinkedQueue<>();
    pipeTasksToAwaitFirstExecution = startedPipeTasks;
    final List<TPushPipeMetaRespExceptionMessage> exceptionMessages;
    try {
      exceptionMessages = handlePipeMetaChangesInternal(pipeMetaListFromCoordinator);
    } finally {
      pipeTasksToAwaitFirstExecution = null;
      releaseWriteLock();
    }
    return awaitFirstExecutionAfterMetaChanges(startedPipeTasks, exceptionMessages);
  }

  private List<TPushPipeMetaRespExceptionMessage> awaitFirstExecutionAfterMetaChanges(
      final ConcurrentLinkedQueue<StartedPipeTask> startedPipeTasks,
      final List<TPushPipeMetaRespExceptionMessage> exceptionMessages) {
    if (startedPipeTasks.isEmpty()) {
      return exceptionMessages;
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
    final long firstExecutionDeadlineNanos = getPipeMetaFirstExecutionDeadlineNanos();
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
        waitExceptionMessages.add(
            new TPushPipeMetaRespExceptionMessage(
                startedPipeTask.pipeStaticMeta().getPipeName(),
                Objects.toString(
                    failedWait.failure().getMessage(), failedWait.failure().toString()),
                System.currentTimeMillis()));
      }
    }

    final List<TPushPipeMetaRespExceptionMessage> result =
        exceptionMessages == null ? new ArrayList<>() : exceptionMessages;
    result.addAll(waitExceptionMessages);
    return result;
  }

  private long getPipeMetaFirstExecutionDeadlineNanos() {
    final long maximumWaitTimeInMs =
        Math.max(
            1L,
            TimeUnit.SECONDS.toMillis(
                    CommonDescriptor.getInstance()
                        .getConfig()
                        .getPipeHeartbeatIntervalSecondsForCollectingPipeMeta())
                / 6);
    final long waitTimeInMs =
        Math.min(PipeSubtask.getFirstExecutionTimeoutInMs(), maximumWaitTimeInMs);
    return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitTimeInMs);
  }

  protected List<TPushPipeMetaRespExceptionMessage> handlePipeMetaChangesInternal(
      final List<PipeMeta> pipeMetaListFromCoordinator) {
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
          executeSinglePipeMetaChanges(metaFromCoordinator);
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
                  "Failed to handle pipe meta changes for %s, because %s",
                  pipeName, e.getMessage());
          PipeLogger.log(LOGGER::warn, e, "Failed to handle pipe meta changes for %s", pipeName);
          exceptionMessages.add(
              new TPushPipeMetaRespExceptionMessage(
                  pipeName, errorMessage, System.currentTimeMillis()));
        }
      }
      // If the number of successful changes to pipe meta is 0, it means that the failure has
      // nothing to do with the loading order, so we can exit.
      if (successfulPipeCount == 0) {
        break;
      }
    }

    // Check if there are pipes on local agent that do not exist on coordinator, if so, drop them
    final Set<String> pipeNamesFromCoordinator =
        pipeMetaListFromCoordinator.stream()
            .map(meta -> meta.getStaticMeta().getPipeName())
            .collect(Collectors.toSet());
    for (final PipeMeta metaInAgent : pipeMetaKeeper.getPipeMetaList()) {
      final String pipeName = metaInAgent.getStaticMeta().getPipeName();

      try {
        if (!pipeNamesFromCoordinator.contains(pipeName)) {
          dropPipe(metaInAgent.getStaticMeta().getPipeName());
        }
      } catch (final Exception e) {
        // Report the exception message for CN to sense the failure of meta sync
        final String errorMessage =
            String.format(
                "Failed to handle pipe meta changes for %s, because %s", pipeName, e.getMessage());
        PipeLogger.log(LOGGER::warn, e, "Failed to handle pipe meta changes for %s", pipeName);
        exceptionMessages.add(
            new TPushPipeMetaRespExceptionMessage(
                pipeName, errorMessage, System.currentTimeMillis()));
      }
    }

    return exceptionMessages;
  }

  public void dropAllPipeTasks() {
    if (!tryWriteLockWithTimeOut(
        TimeUnit.MILLISECONDS.toSeconds(PipeConfig.getInstance().getPipeMaxWaitFinishTime()))) {
      LOGGER.info("Failed to acquire lock when dropping all pipe tasks, will skip dropping");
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
            "Failed to drop pipe {} with creation time {}",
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
  private boolean createPipe(final PipeMeta pipeMetaFromCoordinator) throws IllegalPathException {
    final String pipeName = pipeMetaFromCoordinator.getStaticMeta().getPipeName();
    final long creationTime = pipeMetaFromCoordinator.getStaticMeta().getCreationTime();

    calculateMemoryUsage(pipeMetaFromCoordinator);

    final PipeMeta existedPipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);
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
        "Create all pipe tasks on Pipe {} successfully within {} ms",
        pipeName,
        System.currentTimeMillis() - startTime);

    pipeTaskManager.addPipeTasks(pipeMetaFromCoordinator.getStaticMeta(), pipeTasks);

    // No matter the pipe status from coordinator is RUNNING or STOPPED, we always set the status
    // of pipe meta to STOPPED when it is created. The STOPPED status should always be the initial
    // status of a pipe, which makes the status transition logic simpler.
    final AtomicReference<PipeStatus> pipeStatusFromCoordinator =
        pipeMetaFromCoordinator.getRuntimeMeta().getStatus();
    final boolean needToStartPipe = pipeStatusFromCoordinator.get() == PipeStatus.RUNNING;
    pipeStatusFromCoordinator.set(PipeStatus.STOPPED);

    pipeMetaKeeper.addPipeMeta(pipeName, pipeMetaFromCoordinator);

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
        pipeMetaFromCoordinator.getStaticMeta().getExtractorParameters(),
        pipeMetaFromCoordinator.getStaticMeta().getProcessorParameters(),
        pipeMetaFromCoordinator.getStaticMeta().getConnectorParameters());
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
    final PipeMeta existedPipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);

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
      LOGGER.info(
          "Pipe {} (creation time = {}) has already been dropped or has not been created. "
              + "Skip dropping.",
          pipeName,
          creationTime);
      return false;
    }

    // Trigger drop() method for each pipe task by parallel stream
    final long startTime = System.currentTimeMillis();
    try {
      runPipeTasks(pipeTasks.values(), PipeTask::drop);
    } finally {
      IoTDBSink.clearPipeRateLimiter(pipeName, creationTime);
    }
    LOGGER.info(
        "Drop all pipe tasks on Pipe {} successfully within {} ms",
        pipeName,
        System.currentTimeMillis() - startTime);

    // Remove pipe meta from pipe meta keeper
    pipeMetaKeeper.removePipeMeta(pipeName);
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
      LOGGER.info(
          "Pipe {} has already been dropped or has not been created. Skip dropping.", pipeName);
      return false;
    }

    // Trigger drop() method for each pipe task by parallel stream
    final long startTime = System.currentTimeMillis();
    try {
      runPipeTasks(pipeTasks.values(), PipeTask::drop);
    } finally {
      IoTDBSink.clearPipeRateLimiter(pipeName, existedPipeMeta.getStaticMeta().getCreationTime());
    }
    LOGGER.info(
        "Drop all pipe tasks on Pipe {} successfully within {} ms",
        pipeName,
        System.currentTimeMillis() - startTime);

    // Remove pipe meta from pipe meta keeper
    pipeMetaKeeper.removePipeMeta(pipeName);
    cleanupFloatingMemoryUsageCounterIfNecessary(
        pipeName, existedPipeMeta.getStaticMeta().getCreationTime());
    clearPipeEventCommitState(pipeName, existedPipeMeta.getStaticMeta().getCreationTime());

    return true;
  }

  protected void startPipe(final String pipeName, final long creationTime) {
    final PipeMeta existedPipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);

    if (!checkBeforeStartPipe(existedPipeMeta, pipeName, creationTime)) {
      return;
    }

    // Get pipe tasks
    final Map<Integer, PipeTask> pipeTasks =
        pipeTaskManager.getPipeTasks(existedPipeMeta.getStaticMeta());
    if (pipeTasks == null) {
      LOGGER.info(
          "Pipe {} (creation time = {}) has already been dropped or has not been created. "
              + "Skip starting.",
          pipeName,
          creationTime);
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
    try {
      runPipeTasks(
          tasksToStart,
          pipeTask -> {
            pipeTask.start();
            final Integer regionId = taskToRegionId.get(pipeTask);
            if (regionId != null) {
              awaitFirstExecutionOrDefer(regionId, existedPipeMeta.getStaticMeta(), pipeTask);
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
        "Start all pipe tasks on Pipe {} successfully within {} ms",
        pipeName,
        System.currentTimeMillis() - startTime);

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
    final PipeMeta existedPipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);

    if (!checkBeforeStopPipe(existedPipeMeta, pipeName, creationTime)) {
      return;
    }

    // Get pipe tasks
    final Map<Integer, PipeTask> pipeTasks =
        pipeTaskManager.getPipeTasks(existedPipeMeta.getStaticMeta());
    if (pipeTasks == null) {
      LOGGER.info(
          "Pipe {} (creation time = {}) has already been dropped or has not been created. "
              + "Skip stopping.",
          pipeName,
          creationTime);
      return;
    }

    // Trigger stop() method for each pipe task by parallel stream
    final long startTime = System.currentTimeMillis();
    runPipeTasks(pipeTasks.values(), PipeTask::stop);
    LOGGER.info(
        "Stop all pipe tasks on Pipe {} successfully within {} ms",
        pipeName,
        System.currentTimeMillis() - startTime);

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
    if (existedPipeMeta.getStaticMeta().getCreationTime() == creationTime) {
      final PipeStatus status = existedPipeMeta.getRuntimeMeta().getStatus().get();
      switch (status) {
        case STOPPED:
        case RUNNING:
          if (LOGGER.isInfoEnabled()) {
            LOGGER.info(
                "Pipe {} (creation time = {}) has already been created. "
                    + "Current status = {}. Skip creating.",
                pipeName,
                creationTime,
                status.name());
          }
          return false;
        case DROPPED:
          if (LOGGER.isInfoEnabled()) {
            LOGGER.info(
                "Pipe {} (creation time = {}) has already been dropped, "
                    + "but the pipe task meta has not been cleaned up. "
                    + "Current status = {}. Try dropping the pipe and recreating it.",
                pipeName,
                creationTime,
                status.name());
          }
          // Need to drop the pipe and recreate it
          return true;
        default:
          throw new IllegalStateException(
              MESSAGE_UNEXPECTED_PIPE_STATUS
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
      LOGGER.info(
          "Pipe {} (creation time = {}) has already been dropped or has not been created. "
              + "Skip starting.",
          pipeName,
          creationTime);
      return false;
    }

    if (existedPipeMeta.getStaticMeta().getCreationTime() != creationTime) {
      LOGGER.info(
          "Pipe {} (creation time = {}) has been created but does not match "
              + "the creation time ({}) in startPipe request. Skip starting.",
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
              "Pipe {} (creation time = {}) has been created. Current status = {}. Starting.",
              pipeName,
              creationTime,
              status.name());
        }
        return true;
      case RUNNING:
        if (LOGGER.isInfoEnabled()) {
          LOGGER.info(
              "Pipe {} (creation time = {}) has already been started. Current status = {}. "
                  + "Skip starting.",
              pipeName,
              creationTime,
              status.name());
        }
        return false;
      case DROPPED:
        if (LOGGER.isInfoEnabled()) {
          LOGGER.info(
              "Pipe {} (creation time = {}) has already been dropped. Current status = {}. "
                  + "Skip starting.",
              pipeName,
              creationTime,
              status.name());
        }
        return false;
      default:
        throw new IllegalStateException(
            MESSAGE_UNEXPECTED_PIPE_STATUS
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
      LOGGER.info(
          "Pipe {} (creation time = {}) has already been dropped or has not been created. "
              + "Skip stopping.",
          pipeName,
          creationTime);
      return false;
    }

    if (existedPipeMeta.getStaticMeta().getCreationTime() != creationTime) {
      LOGGER.info(
          "Pipe {} (creation time = {}) has been created but does not match "
              + "the creation time ({}) in stopPipe request. Skip stopping.",
          pipeName,
          existedPipeMeta.getStaticMeta().getCreationTime(),
          creationTime);
      return false;
    }

    final PipeStatus status = existedPipeMeta.getRuntimeMeta().getStatus().get();
    switch (status) {
      case STOPPED:
        if (LOGGER.isInfoEnabled()) {
          LOGGER.info(
              "Pipe {} (creation time = {}) has already been stopped. Current status = {}. "
                  + "Skip stopping.",
              pipeName,
              creationTime,
              status.name());
        }
        return false;
      case RUNNING:
        // Only need to start the pipe tasks when current status is RUNNING.
        if (LOGGER.isInfoEnabled()) {
          LOGGER.info(
              "Pipe {} (creation time = {}) has been started. Current status = {}. Stopping.",
              pipeName,
              creationTime,
              status.name());
        }
        return true;
      case DROPPED:
        if (LOGGER.isInfoEnabled()) {
          LOGGER.info(
              "Pipe {} (creation time = {}) has already been dropped. Current status = {}. "
                  + "Skip stopping.",
              pipeName,
              creationTime,
              status.name());
        }
        return false;
      default:
        throw new IllegalStateException(MESSAGE_UNEXPECTED_PIPE_STATUS + status.name());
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
      LOGGER.info(
          "Pipe {} (creation time = {}) has already been dropped or has not been created. "
              + "Skip dropping.",
          pipeName,
          creationTime);
      return false;
    }

    if (existedPipeMeta.getStaticMeta().getCreationTime() != creationTime) {
      LOGGER.info(
          "Pipe {} (creation time = {}) has been created but does not match "
              + "the creation time ({}) in dropPipe request. Skip dropping.",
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
      LOGGER.info(
          "Pipe {} has already been dropped or has not been created. Skip dropping.", pipeName);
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
        .getPipeMeta(pipeStaticMeta.getPipeName())
        .getRuntimeMeta()
        .getConsensusGroupId2TaskMetaMap()
        .remove(consensusGroupId);
    final PipeTask pipeTask = pipeTaskManager.removePipeTask(pipeStaticMeta, consensusGroupId);
    if (pipeTask != null) {
      pipeTask.drop();
    }
  }

  private void startPipeTask(final int consensusGroupId, final PipeStaticMeta pipeStaticMeta) {
    final PipeTask pipeTask = pipeTaskManager.getPipeTask(pipeStaticMeta, consensusGroupId);
    if (pipeTask == null) {
      return;
    }

    try {
      pipeTask.start();
      awaitFirstExecutionOrDefer(consensusGroupId, pipeStaticMeta, pipeTask);
    } catch (final RuntimeException | Error e) {
      LOGGER.error(
          UtilMessages
              .LOG_FAILED_TO_START_THE_TASK_OF_CONSENSUS_GROUP_ARG_FOR_PIPE_ARG_THE_TASK_IS_DROPPED_AND_WILL_BE_RECREATED_BY_THE_FOLLOWING_META_SYNC_7594577C,
          consensusGroupId,
          pipeStaticMeta.getPipeName(),
          e);

      rollbackPipeTask(consensusGroupId, pipeStaticMeta, e);
      throw e;
    }

    thawRate(pipeStaticMeta.getPipeName(), pipeStaticMeta.getCreationTime());
  }

  private void awaitFirstExecutionOrDefer(
      final int consensusGroupId, final PipeStaticMeta pipeStaticMeta, final PipeTask pipeTask) {
    final StartedPipeTask startedPipeTask =
        new StartedPipeTask(consensusGroupId, pipeStaticMeta, pipeTask);
    final ConcurrentLinkedQueue<StartedPipeTask> pendingTasks = pipeTasksToAwaitFirstExecution;
    if (pendingTasks == null) {
      pipeTask.awaitFirstExecution();
    } else {
      pendingTasks.add(startedPipeTask);
    }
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

  private void rollbackPipeTask(
      final int consensusGroupId, final PipeStaticMeta pipeStaticMeta, final Throwable failure) {
    try {
      dropPipeTask(consensusGroupId, pipeStaticMeta);
    } catch (final RuntimeException | Error e) {
      if (e != failure) {
        failure.addSuppressed(e);
      }
      LOGGER.warn(
          UtilMessages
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
   * Stops the pipe associated with a critical exception. The explicit pipe identity is important
   * for events whose task meta was deserialized and is therefore not the same object as the local
   * task meta.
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

                  // An explicit identity is authoritative. A stale callback must not be mapped to
                  // another pipe merely because its serialized task metadata happens to match.
                  if (pipeName != null && failedPipeMeta == null) {
                    return;
                  }

                  final PipeTaskMeta localFailedPipeTaskMeta =
                      findLocalPipeTaskMeta(failedPipeMeta, pipeTaskMeta, currentNodeId);
                  if (failedPipeMeta == null) {
                    // Preserve the legacy behavior for a caller that supplied only a task meta.
                    // If it is detached and ambiguous, it is deliberately not attached to any
                    // local pipe.
                    if (pipeTaskMeta != null) {
                      pipeTaskMeta.trackExceptionMessage(pipeRuntimeException);
                    }
                  } else if (localFailedPipeTaskMeta != null) {
                    localFailedPipeTaskMeta.trackExceptionMessage(pipeRuntimeException);
                  }

                  if (failedPipeMeta != null
                      && failedPipeMeta.getRuntimeMeta().getStatus().get() == PipeStatus.RUNNING) {
                    failedPipeMeta.getRuntimeMeta().setIsStoppedByRuntimeException(true);
                  }

                  stopAllPipesWithCriticalExceptionInternal(
                      currentNodeId, failedPipeMeta, pipeRuntimeException);
                  if (failedPipeMeta != null) {
                    // stopPipe() can race with task removal and return without changing the
                    // runtime status. The identified pipe still needs to be marked stopped.
                    stopPipeWithRuntimeException(failedPipeMeta);
                  }
                  LOGGER.info("Stopped all pipes with critical exception.");
                  return;
                } finally {
                  releaseWriteLock();
                }
              } else {
                Thread.sleep(1000);
                LOGGER.warn(
                    "Failed to stop all pipes with critical exception, retry count: {}.",
                    ++retryCount);
              }
            }
          } catch (final InterruptedException e) {
            LOGGER.error(
                "Interrupted when trying to stop all pipes with critical exception, exception message: {}",
                e.getMessage(),
                e);
            Thread.currentThread().interrupt();
          } catch (final Exception e) {
            LOGGER.error(
                "Failed to stop all pipes with critical exception, exception message: {}",
                e.getMessage(),
                e);
          }
        });
  }

  private void stopAllPipesWithCriticalExceptionInternal(
      final int currentNodeId,
      final PipeMeta failedPipeMeta,
      final PipeRuntimeException pipeRuntimeException) {
    // A sink subtask is shared only by regions belonging to one pipe. Propagate its exception only
    // to the other local leader tasks of that same pipe.
    if (pipeRuntimeException instanceof PipeRuntimeSinkCriticalException
        && failedPipeMeta != null) {
      final PipeStaticMeta staticMeta = failedPipeMeta.getStaticMeta();
      for (final PipeTaskMeta pipeTaskMeta :
          failedPipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap().values()) {
        if (pipeTaskMeta.getLeaderNodeId() == currentNodeId
            && !pipeTaskMeta.containsExceptionMessage(pipeRuntimeException)) {
          pipeTaskMeta.trackExceptionMessage(pipeRuntimeException);
          PipeLogger.log(
              LOGGER::warn,
              "Pipe %s (creation time = %s) will be stopped because of critical exception "
                  + "(occurred time %s) in connector %s.",
              staticMeta.getPipeName(),
              staticMeta.getCreationTime(),
              pipeRuntimeException.getTimeStamp(),
              staticMeta.getConnectorParameters());
        }
      }
    }

    // Stop every pipe that already has a critical exception. Sink exceptions added above are
    // intentionally visible only inside failedPipeMeta.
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
                                  "Pipe %s (creation time = %s) was stopped because of critical exception "
                                      + "(occurred time %s).",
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
      // stopPipe() can find no local task map during a drop race. Keep the runtime metadata
      // consistent with the critical exception in that case.
      if (runtimeMeta.getStatus().get() == PipeStatus.RUNNING) {
        runtimeMeta.getStatus().set(PipeStatus.STOPPED);
      }
    }
  }

  private PipeMeta findPipeMeta(
      final String pipeName, final long creationTime, final PipeTaskMeta pipeTaskMeta) {
    if (pipeName != null) {
      final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);
      return pipeMeta != null && pipeMeta.getStaticMeta().getCreationTime() == creationTime
          ? pipeMeta
          : null;
    }

    // Object identity is the precise in-process path.
    for (final PipeMeta pipeMeta : pipeMetaKeeper.getPipeMetaList()) {
      if (pipeTaskMeta != null
          && pipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap().values().stream()
              .anyMatch(taskMeta -> taskMeta == pipeTaskMeta)) {
        return pipeMeta;
      }
    }

    // A serialized task meta is safe only when it identifies one pipe uniquely. Equal task metas
    // can legitimately occur in multiple pipes, so ambiguous matches are rejected.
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
    for (final PipeTaskMeta localTaskMeta : taskMetas) {
      if (localTaskMeta == pipeTaskMeta) {
        return localTaskMeta;
      }
    }

    PipeTaskMeta matchedLocalLeaderTaskMeta = null;
    for (final PipeTaskMeta localTaskMeta : taskMetas) {
      if (localTaskMeta.getLeaderNodeId() == currentNodeId && localTaskMeta.equals(pipeTaskMeta)) {
        if (matchedLocalLeaderTaskMeta != null) {
          return null;
        }
        matchedLocalLeaderTaskMeta = localTaskMeta;
      }
    }
    if (matchedLocalLeaderTaskMeta != null) {
      return matchedLocalLeaderTaskMeta;
    }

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
    final String sourceModeValue =
        parameters.getStringOrDefault(
            Arrays.asList(EXTRACTOR_MODE_KEY, SOURCE_MODE_KEY), EXTRACTOR_MODE_DEFAULT_VALUE);
    isSnapshotMode =
        sourceModeValue.equalsIgnoreCase(EXTRACTOR_MODE_SNAPSHOT_VALUE)
            || sourceModeValue.equalsIgnoreCase(EXTRACTOR_MODE_QUERY_VALUE);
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

  public boolean isPipeAlive(final String pipeName, final long creationTime) {
    final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);
    return pipeMeta != null
        && pipeMeta.getStaticMeta().getCreationTime() == creationTime
        && pipeMeta.getRuntimeMeta().getStatus().get() != PipeStatus.DROPPED;
  }

  public String getPipeNameWithCreationTime(final String pipeName, final long creationTime) {
    final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);
    return pipeMeta == null
        ? generatePipeNameWithCreationTime(pipeName, creationTime)
        : ((PipeTemporaryMetaInAgent) pipeMeta.getTemporaryMeta()).getPipeNameWithCreationTime();
  }

  public CommitterKey getCommitterKey(
      final String pipeName, final long creationTime, final int regionId, final int restartTime) {
    final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);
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
    final PipeMeta pipeMeta = pipeMetaKeeper.getPipeMeta(pipeName);
    // Avoid recording a failure for a stale pipe before alter.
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
