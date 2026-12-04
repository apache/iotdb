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

package org.apache.iotdb.db.pipe.agent.task.subtask.sink;

import org.apache.iotdb.commons.concurrent.IoTDBDaemonThreadFactory;
import org.apache.iotdb.commons.concurrent.ThreadName;
import org.apache.iotdb.commons.concurrent.threadpool.WrappedThreadPoolExecutor;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeSinkNonReportTimeConfigurableException;
import org.apache.iotdb.commons.pipe.agent.task.connection.UnboundedBlockingPendingQueue;
import org.apache.iotdb.commons.pipe.agent.task.progress.CommitterKey;
import org.apache.iotdb.commons.pipe.agent.task.subtask.PipeAbstractSinkSubtask;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.event.EnrichedEvent;
import org.apache.iotdb.commons.pipe.resource.PipeResourceFailureType;
import org.apache.iotdb.commons.pipe.sink.protocol.IoTDBSink;
import org.apache.iotdb.commons.pipe.sink.protocol.PipeConnectorWithEventDiscard;
import org.apache.iotdb.commons.pipe.sink.protocol.PipeSinkWithSchedulingDelay;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeType;
import org.apache.iotdb.commons.utils.ErrorHandlingCommonUtils;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.event.UserDefinedEnrichedEvent;
import org.apache.iotdb.db.pipe.event.common.heartbeat.PipeHeartbeatEvent;
import org.apache.iotdb.db.pipe.event.common.schema.PipeSchemaRegionWritePlanEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeInsertNodeTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.metric.schema.PipeSchemaRegionSinkMetrics;
import org.apache.iotdb.db.pipe.metric.sink.PipeDataRegionSinkMetrics;
import org.apache.iotdb.db.pipe.sink.protocol.airgap.IoTDBDataRegionAirGapSink;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.IoTDBDataRegionAsyncSink;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.sync.IoTDBDataRegionSyncSink;
import org.apache.iotdb.metrics.type.Histogram;
import org.apache.iotdb.pipe.api.PipeConnector;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;
import org.apache.iotdb.pipe.api.event.dml.insertion.TsFileInsertionEvent;
import org.apache.iotdb.pipe.api.exception.PipeConnectionException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

public class PipeSinkSubtask extends PipeAbstractSinkSubtask {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeSinkSubtask.class);
  static final int MAX_CLEANUP_THREAD_COUNT = 16;
  private static final ThreadPoolExecutor CLEANUP_EXECUTOR = createCleanupExecutor();
  public static final String SINK_METRIC_NAME = "sink";
  public static final String METRIC_TAG_NO_PIPE = "none";
  public static final String METRIC_TAG_SHARED_REGION = "shared";
  private static final AtomicLong NEXT_DISPLAY_ID = new AtomicLong();

  // For input
  protected final UnboundedBlockingPendingQueue<Event> inputPendingQueue;

  // Keep configuration identity separate from the fixed name used by monitoring metrics.
  private final String pipeName;
  private final String attributeSortedString;
  private final String attributeDisplayString;
  private final String metricName;
  private final Integer metricRegionId;
  private final long displayId;
  private final int sinkIndex;
  private final boolean isExternalSink;

  // Now parallel connectors run the same time, thus the heartbeat events are not sure
  // to trigger the general event transfer function, causing potentially such as
  // the random delay of the batch transmission. Therefore, here we inject cron events
  // when no event can be pulled.
  public static final PipeHeartbeatEvent CRON_HEARTBEAT_EVENT = new PipeHeartbeatEvent(-1, false);
  private final ReentrantLock outputPipeSinkOperationLock = new ReentrantLock();
  private final Queue<CommitterKey> pendingDiscardCommitterKeys = new ConcurrentLinkedQueue<>();
  private final Queue<ReceiverRuntimeSessionDisposal> pendingReceiverRuntimeSessionDisposals =
      new ConcurrentLinkedQueue<>();
  private final Set<ReceiverRuntimeSessionDisposal> queuedReceiverRuntimeSessionDisposals =
      ConcurrentHashMap.newKeySet();
  private final AtomicBoolean receiverRuntimeSessionCleanupScheduled = new AtomicBoolean();
  private final AtomicBoolean outputPipeSinkCloseScheduled = new AtomicBoolean();

  private static ThreadPoolExecutor createCleanupExecutor() {
    final String poolName = ThreadName.PIPE_SINK_SUBTASK_CLEANUP_POOL.getName();
    final ThreadPoolExecutor executor =
        new WrappedThreadPoolExecutor(
            MAX_CLEANUP_THREAD_COUNT,
            MAX_CLEANUP_THREAD_COUNT,
            60L,
            TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(),
            new IoTDBDaemonThreadFactory(poolName),
            poolName);
    executor.allowCoreThreadTimeOut(true);
    return executor;
  }

  static void executeCleanupTask(final Runnable cleanupTask) {
    CLEANUP_EXECUTOR.execute(cleanupTask);
  }

  public PipeSinkSubtask(
      final String taskID,
      final long creationTime,
      final String attributeSortedString,
      final int sinkIndex,
      final UnboundedBlockingPendingQueue<Event> inputPendingQueue,
      final PipeConnector outputPipeConnector) {
    this(
        null,
        taskID,
        creationTime,
        attributeSortedString,
        SINK_METRIC_NAME,
        sinkIndex,
        inputPendingQueue,
        outputPipeConnector,
        true);
  }

  public PipeSinkSubtask(
      final String pipeName,
      final String taskID,
      final long creationTime,
      final String attributeSortedString,
      final int sinkIndex,
      final UnboundedBlockingPendingQueue<Event> inputPendingQueue,
      final PipeConnector outputPipeConnector) {
    this(
        pipeName,
        taskID,
        creationTime,
        attributeSortedString,
        SINK_METRIC_NAME,
        sinkIndex,
        inputPendingQueue,
        outputPipeConnector,
        true);
  }

  public PipeSinkSubtask(
      final String taskID,
      final long creationTime,
      final String attributeSortedString,
      final String attributeDisplayString,
      final int sinkIndex,
      final UnboundedBlockingPendingQueue<Event> inputPendingQueue,
      final PipeConnector outputPipeConnector) {
    this(
        null,
        taskID,
        creationTime,
        attributeSortedString,
        attributeDisplayString,
        sinkIndex,
        inputPendingQueue,
        outputPipeConnector,
        true);
  }

  public PipeSinkSubtask(
      final String pipeName,
      final String taskID,
      final long creationTime,
      final String attributeSortedString,
      final String attributeDisplayString,
      final int sinkIndex,
      final UnboundedBlockingPendingQueue<Event> inputPendingQueue,
      final PipeConnector outputPipeConnector) {
    this(
        pipeName,
        taskID,
        creationTime,
        attributeSortedString,
        attributeDisplayString,
        sinkIndex,
        inputPendingQueue,
        outputPipeConnector,
        true);
  }

  public PipeSinkSubtask(
      final String pipeName,
      final String taskID,
      final long creationTime,
      final String attributeSortedString,
      final String attributeDisplayString,
      final int sinkIndex,
      final UnboundedBlockingPendingQueue<Event> inputPendingQueue,
      final PipeConnector outputPipeConnector,
      final boolean isExternalSink) {
    this(
        pipeName,
        taskID,
        creationTime,
        attributeSortedString,
        attributeDisplayString,
        SINK_METRIC_NAME,
        sinkIndex,
        inputPendingQueue,
        outputPipeConnector,
        isExternalSink);
  }

  protected PipeSinkSubtask(
      final String pipeName,
      final String taskID,
      final long creationTime,
      final String attributeSortedString,
      final String attributeDisplayString,
      final String metricName,
      final int sinkIndex,
      final UnboundedBlockingPendingQueue<Event> inputPendingQueue,
      final PipeConnector outputPipeConnector,
      final boolean isExternalSink) {
    this(
        pipeName,
        taskID,
        creationTime,
        attributeSortedString,
        attributeDisplayString,
        metricName,
        null,
        sinkIndex,
        inputPendingQueue,
        outputPipeConnector,
        isExternalSink);
  }

  protected PipeSinkSubtask(
      final String pipeName,
      final String taskID,
      final long creationTime,
      final String attributeSortedString,
      final String attributeDisplayString,
      final String metricName,
      final Integer metricRegionId,
      final int sinkIndex,
      final UnboundedBlockingPendingQueue<Event> inputPendingQueue,
      final PipeConnector outputPipeConnector,
      final boolean isExternalSink) {
    super(taskID, creationTime, outputPipeConnector);
    this.pipeName = pipeName;
    this.attributeSortedString = attributeSortedString;
    this.attributeDisplayString = attributeDisplayString;
    this.metricName = metricName;
    this.metricRegionId = metricRegionId;
    this.displayId = NEXT_DISPLAY_ID.getAndIncrement();
    this.sinkIndex = sinkIndex;
    this.isExternalSink = isExternalSink;
    this.inputPendingQueue = inputPendingQueue;

    if (!attributeSortedString.startsWith("schema_")) {
      PipeDataRegionSinkMetrics.getInstance().register(this);
    } else {
      PipeSchemaRegionSinkMetrics.getInstance().register(this);
    }
  }

  @Override
  protected boolean executeOnce() {
    if (isClosed.get()) {
      return false;
    }

    final Event event =
        lastEvent != null
            ? lastEvent
            : UserDefinedEnrichedEvent.maybeOf(inputPendingQueue.waitedPoll());
    // Record this event for retrying on connection failure or other exceptions
    setLastEvent(event);
    if (event instanceof EnrichedEvent && ((EnrichedEvent) event).isReleased()) {
      lastEvent = null;
      return true;
    }

    try {
      if (Objects.isNull(event)) {
        if (shouldStopSubmittingSelf.get()) {
          return false;
        }
        transferHeartbeatEvent(CRON_HEARTBEAT_EVENT);
        return false;
      }

      if (event instanceof TabletInsertionEvent) {
        final TabletInsertionEvent tabletEvent = (TabletInsertionEvent) event;
        if (executeOutputPipeSinkOperation(() -> outputPipeSink.transfer(tabletEvent))) {
          PipeDataRegionSinkMetrics.getInstance()
              .markTabletEvent(taskID, getTabletPointCount(tabletEvent));
        }
      } else if (event instanceof TsFileInsertionEvent) {
        final TsFileInsertionEvent tsFileEvent = (TsFileInsertionEvent) event;
        if (executeOutputPipeSinkOperation(() -> outputPipeSink.transfer(tsFileEvent))) {
          PipeDataRegionSinkMetrics.getInstance()
              .markTsFileEvent(taskID, tsFileEvent.getTsFile().length());
        }
      } else if (event instanceof PipeSchemaRegionWritePlanEvent) {
        if (executeOutputPipeSinkOperation(() -> outputPipeSink.transfer(event))
            && ((PipeSchemaRegionWritePlanEvent) event).getPlanNode().getType()
                != PlanNodeType.DELETE_DATA) {
          // Only plan nodes in schema region will be marked, delete data node is currently not
          // taken into account
          PipeSchemaRegionSinkMetrics.getInstance().markSchemaEvent(taskID);
        }
      } else if (event instanceof PipeHeartbeatEvent) {
        transferHeartbeatEvent((PipeHeartbeatEvent) event);
      } else {
        executeOutputPipeSinkOperation(
            () ->
                outputPipeSink.transfer(
                    event instanceof UserDefinedEnrichedEvent
                        ? ((UserDefinedEnrichedEvent) event).getUserDefinedEvent()
                        : event));
      }

      decreaseReferenceCountAndReleaseLastEvent(event, true);
      sleepInterval = PipeConfig.getInstance().getPipeSinkSubtaskSleepIntervalInitMs();
    } catch (final Exception e) {
      handleException(event, e);
    }

    return true;
  }

  private OptionalLong getTabletPointCount(final TabletInsertionEvent event) {
    try {
      if (event instanceof PipeRawTabletInsertionEvent) {
        return OptionalLong.of(((PipeRawTabletInsertionEvent) event).count());
      }
      if (event instanceof PipeInsertNodeTabletInsertionEvent) {
        return OptionalLong.of(((PipeInsertNodeTabletInsertionEvent) event).count());
      }
    } catch (final Exception e) {
      LOGGER.warn(
          DataNodePipeMessages
              .LOG_FAILED_TO_COUNT_POINTS_IN_PIPE_TABLET_INSERTION_EVENT_FOR_SINK_TASK_ARG_0A849C35,
          taskID,
          e);
    }
    return OptionalLong.empty();
  }

  @Override
  protected long peekSchedulingDelayInMs() {
    if (!(outputPipeSink instanceof PipeSinkWithSchedulingDelay)) {
      return 0;
    }

    outputPipeSinkOperationLock.lock();
    try {
      discardPendingEventsOfPipeUnderLock();
      return isClosed.get()
          ? 0
          : ((PipeSinkWithSchedulingDelay) outputPipeSink).peekSchedulingDelayMs();
    } finally {
      outputPipeSinkOperationLock.unlock();
    }
  }

  @Override
  protected long consumeSchedulingDelayInMs() {
    if (!(outputPipeSink instanceof PipeSinkWithSchedulingDelay)) {
      return 0;
    }

    final long remainingSchedulingDelayMs;
    outputPipeSinkOperationLock.lock();
    try {
      discardPendingEventsOfPipeUnderLock();
      remainingSchedulingDelayMs =
          isClosed.get()
              ? 0
              : ((PipeSinkWithSchedulingDelay) outputPipeSink).consumeSchedulingDelayMs();
    } finally {
      outputPipeSinkOperationLock.unlock();
    }
    if (remainingSchedulingDelayMs <= 0) {
      return 0;
    }

    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(
          DataNodePipeMessages.PIPE_SINK_SUBTASK_DELAYED_TO_AVOID_FREQUENT_HANDSHAKES,
          getDisplayTaskID(),
          remainingSchedulingDelayMs);
    }

    return remainingSchedulingDelayMs;
  }

  private void transferHeartbeatEvent(final PipeHeartbeatEvent event) {
    // DO NOT call heartbeat or transfer after closed, or will cause connection leak
    if (isClosed.get()) {
      return;
    }

    try {
      if (!executeOutputPipeSinkOperation(
          () -> {
            outputPipeSink.heartbeat();
            outputPipeSink.transfer(event);
          })) {
        return;
      }
    } catch (final PipeRuntimeSinkNonReportTimeConfigurableException e) {
      throw e;
    } catch (final Exception e) {
      throw new PipeConnectionException(
          String.format(
              DataNodePipeMessages
                  .EXCEPTION_PIPECONNECTOR_ARG_ID_ARG_HEARTBEAT_FAILED_OR_ENCOUNTERED_FAILURE_WHEN_TRANSFERRING_GENERIC_EVENT_FAILURE_ARG_679A4A49,
              outputPipeSink.getClass().getName(),
              getDisplayTaskID(),
              e.getMessage()),
          e);
    }

    event.onTransferred();
    PipeDataRegionSinkMetrics.getInstance().markPipeHeartbeatEvent(taskID);
  }

  @Override
  protected boolean handshakeOutputPipeSink() throws Exception {
    return executeOutputPipeSinkOperation(() -> outputPipeSink.handshake());
  }

  private boolean executeOutputPipeSinkOperation(final OutputPipeSinkOperation operation)
      throws Exception {
    outputPipeSinkOperationLock.lock();
    try {
      discardPendingEventsOfPipeUnderLock();
      if (isClosed.get()) {
        return false;
      }

      operation.execute();
      discardPendingEventsOfPipeUnderLock();
      return true;
    } finally {
      outputPipeSinkOperationLock.unlock();
    }
  }

  private void discardPendingEventsOfPipeUnderLock() {
    if (!(outputPipeSink instanceof PipeConnectorWithEventDiscard)) {
      pendingDiscardCommitterKeys.clear();
      return;
    }

    CommitterKey committerKey;
    while ((committerKey = pendingDiscardCommitterKeys.poll()) != null) {
      try {
        ((PipeConnectorWithEventDiscard) outputPipeSink).discardEventsOfPipe(committerKey);
      } catch (final Exception e) {
        LOGGER.warn(
            DataNodePipeMessages.FAILED_TO_DISCARD_EVENTS_OF_PIPE_IN_CONNECTOR_SUBTASK,
            committerKey.getPipeName(),
            getDisplayTaskID(),
            e);
      }
    }
  }

  @FunctionalInterface
  private interface OutputPipeSinkOperation {

    void execute() throws Exception;
  }

  @Override
  public void close() {
    if (!attributeSortedString.startsWith("schema_")) {
      PipeDataRegionSinkMetrics.getInstance().deregister(taskID);
    } else {
      PipeSchemaRegionSinkMetrics.getInstance().deregister(taskID);
    }

    isClosed.set(true);
    try {
      final long startTime = System.currentTimeMillis();
      if (closeOutputPipeSink()) {
        LOGGER.info(
            DataNodePipeMessages.PIPE_CONNECTOR_SUBTASK_WAS_CLOSED_WITHIN_MS,
            getDisplayTaskID(),
            outputPipeSink,
            System.currentTimeMillis() - startTime);
      }
    } catch (final Exception e) {
      LOGGER.info(
          DataNodePipeMessages.EXCEPTION_OCCURRED_WHEN_CLOSING_PIPE_CONNECTOR_SUBTASK,
          getDisplayTaskID(),
          ErrorHandlingCommonUtils.getRootCause(e).getMessage(),
          e);
    } finally {
      inputPendingQueue.discardAllEvents();

      // Should be called after outputPipeConnector.close()
      super.close();
    }
  }

  private boolean closeOutputPipeSink() throws Exception {
    if (!outputPipeSinkCloseScheduled.compareAndSet(false, true)) {
      return false;
    }

    if (!outputPipeSinkOperationLock.tryLock()) {
      scheduleOutputPipeSinkClose();
      return false;
    }

    if (receiverRuntimeSessionCleanupScheduled.get()
        || !pendingReceiverRuntimeSessionDisposals.isEmpty()) {
      outputPipeSinkOperationLock.unlock();
      scheduleOutputPipeSinkClose();
      return false;
    }

    if (!isExternalSink) {
      try {
        discardPendingReceiverRuntimeSessionDisposalsUnderLock();
        discardPendingEventsOfPipeUnderLock();
        outputPipeSink.close();
      } finally {
        outputPipeSinkOperationLock.unlock();
      }
      return true;
    }

    final AtomicBoolean closeStarted = new AtomicBoolean(false);
    final FutureTask<Void> closeTask =
        new FutureTask<>(
            () -> {
              outputPipeSinkOperationLock.lock();
              try {
                discardPendingReceiverRuntimeSessionDisposalsUnderLock();
                discardPendingEventsOfPipeUnderLock();
                closeStarted.set(true);
                outputPipeSink.close();
              } finally {
                outputPipeSinkOperationLock.unlock();
              }
              return null;
            });
    outputPipeSinkOperationLock.unlock();
    executeCleanupTask(closeTask);

    final long timeoutInMs =
        Math.max(
            1L, CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS() * 2L / 3);
    try {
      closeTask.get(timeoutInMs, TimeUnit.MILLISECONDS);
    } catch (final InterruptedException e) {
      if (closeStarted.get()) {
        closeTask.cancel(true);
      }
      Thread.currentThread().interrupt();
      throw e;
    } catch (final ExecutionException e) {
      rethrowCloseTaskException(e);
    } catch (final TimeoutException e) {
      if (closeTask.isDone()) {
        try {
          closeTask.get();
        } catch (final InterruptedException interruptedException) {
          if (closeStarted.get()) {
            closeTask.cancel(true);
          }
          Thread.currentThread().interrupt();
          throw interruptedException;
        } catch (final ExecutionException executionException) {
          rethrowCloseTaskException(executionException);
        }
      } else {
        if (closeStarted.get()) {
          closeTask.cancel(true);
        }
        LOGGER.warn(
            DataNodePipeMessages.PIPE_SINK_SUBTASK_CLOSE_TIMED_OUT,
            timeoutInMs,
            getDisplayTaskID(),
            closeStarted.get()
                ? DataNodePipeMessages.PIPE_SINK_SUBTASK_CLOSE_OPERATION_STILL_RUNNING
                : DataNodePipeMessages
                    .PIPE_SINK_SUBTASK_CLOSE_OPERATION_WILL_RUN_AFTER_CURRENT_CONNECTOR_OPERATION);
        return false;
      }
    }
    try {
      closeTask.get();
    } catch (final InterruptedException e) {
      if (closeStarted.get()) {
        closeTask.cancel(true);
      }
      Thread.currentThread().interrupt();
      throw e;
    } catch (final ExecutionException e) {
      rethrowCloseTaskException(e);
    }
    return true;
  }

  private static void rethrowCloseTaskException(final ExecutionException exception)
      throws Exception {
    final Throwable cause = exception.getCause();
    if (cause instanceof Exception) {
      throw (Exception) cause;
    }
    if (cause instanceof Error) {
      throw (Error) cause;
    }
    throw new RuntimeException(cause);
  }

  private void scheduleOutputPipeSinkClose() {
    executeCleanupTask(
        () -> {
          outputPipeSinkOperationLock.lock();
          try {
            closeOutputPipeSinkUnderLock();
          } catch (final Exception e) {
            logOutputPipeSinkCloseFailure(e);
          } finally {
            outputPipeSinkOperationLock.unlock();
          }
        });
  }

  private void closeOutputPipeSinkUnderLock() throws Exception {
    discardPendingReceiverRuntimeSessionDisposalsUnderLock();
    discardPendingEventsOfPipeUnderLock();
    outputPipeSink.close();
  }

  private void logOutputPipeSinkCloseFailure(final Exception exception) {
    LOGGER.info(
        DataNodePipeMessages.EXCEPTION_OCCURRED_WHEN_CLOSING_PIPE_CONNECTOR_SUBTASK,
        getDisplayTaskID(),
        ErrorHandlingCommonUtils.getRootCause(exception).getMessage(),
        exception);
  }

  /**
   * When a pipe is dropped, the connector maybe reused and will not be closed. So we just discard
   * its queued events in the output pipe connector.
   */
  public void discardEventsOfPipe(final CommitterKey committerKey) {
    // Try to remove the events as much as possible
    inputPendingQueue.discardEventsOfPipe(committerKey);

    try {
      increaseHighPriorityTaskCount();

      // synchronized to use the lastEvent & lastExceptionEvent
      synchronized (this) {
        // Here we discard the last event, and re-submit the pipe task to avoid that the pipe task
        // has stopped submission but will not be stopped by critical exceptions, because when it
        // acquires lock, the pipe is already dropped, thus it will do nothing. Note that since we
        // use a new thread to stop all the pipes, we will not encounter deadlock here. Or else we
        // will.
        if (lastEvent instanceof EnrichedEvent
            && isEventFromPipe((EnrichedEvent) lastEvent, committerKey)) {
          // Do not clear the last event's reference counts because it may be on transferring
          lastEvent = null;
          // Submit self to avoid that the lastEvent has been retried "max times" times and has
          // stopped executing.
          // 1. If the last event is still on execution, or submitted by the previous "onSuccess" or
          //    "onFailure", the "submitSelf" causes nothing.
          // 2. If the last event is waiting the instance lock to call "onSuccess", then the
          //    callback method will skip this turn of submission.
          // 3. If the last event is waiting to call "onFailure", then it will be ignored because
          //    the last event has been set to null.
          // 4. If the last event has called "onFailure" and caused the subtask to stop submission,
          //    it's submitted here and the "report" will wait for the "drop pipe" lock to stop all
          //    the pipes with critical exceptions. As illustrated above, the "report" will do
          //    nothing.
          submitSelf();
        }

        // We only clear the lastEvent's reference counts when it's already on failure. Namely, we
        // clear the lastExceptionEvent. It's safe to potentially clear it twice because we have the
        // "nonnull" detection.
        if (lastExceptionEvent instanceof EnrichedEvent
            && isEventFromPipe((EnrichedEvent) lastExceptionEvent, committerKey)) {
          clearReferenceCountAndReleaseLastExceptionEvent();
        }
      }
    } finally {
      decreaseHighPriorityTaskCount();
    }

    discardOutputPipeSinkEventsOfPipe(committerKey);
  }

  private void discardOutputPipeSinkEventsOfPipe(final CommitterKey committerKey) {
    if (!(outputPipeSink instanceof PipeConnectorWithEventDiscard)) {
      return;
    }

    pendingDiscardCommitterKeys.offer(committerKey);
    if (!outputPipeSinkOperationLock.tryLock()) {
      return;
    }
    try {
      discardPendingEventsOfPipeUnderLock();
    } finally {
      outputPipeSinkOperationLock.unlock();
    }
  }

  public void discardReceiverRuntimeSessions() {
    if (outputPipeSink instanceof IoTDBSink) {
      ((IoTDBSink) outputPipeSink).discardReceiverRuntimeSessions();
    }
  }

  public void discardReceiverRuntimeSessions(final String pipeName, final long creationTime) {
    if (outputPipeSink instanceof IoTDBSink) {
      final ReceiverRuntimeSessionDisposal disposal =
          new ReceiverRuntimeSessionDisposal(pipeName, creationTime);
      if (queuedReceiverRuntimeSessionDisposals.add(disposal)) {
        pendingReceiverRuntimeSessionDisposals.offer(disposal);
      }
      schedulePendingReceiverRuntimeSessionDisposals();
    }
  }

  private void schedulePendingReceiverRuntimeSessionDisposals() {
    if (!receiverRuntimeSessionCleanupScheduled.compareAndSet(false, true)) {
      return;
    }

    executeCleanupTask(this::runPendingReceiverRuntimeSessionDisposals);
  }

  private void runPendingReceiverRuntimeSessionDisposals() {
    while (true) {
      try {
        outputPipeSinkOperationLock.lock();
        try {
          discardPendingReceiverRuntimeSessionDisposalsUnderLock();
        } finally {
          outputPipeSinkOperationLock.unlock();
        }
      } finally {
        receiverRuntimeSessionCleanupScheduled.set(false);
      }
      if (pendingReceiverRuntimeSessionDisposals.isEmpty()
          || !receiverRuntimeSessionCleanupScheduled.compareAndSet(false, true)) {
        return;
      }
    }
  }

  private void discardPendingReceiverRuntimeSessionDisposalsUnderLock() {
    ReceiverRuntimeSessionDisposal disposal;
    while ((disposal = pendingReceiverRuntimeSessionDisposals.poll()) != null) {
      try {
        ((IoTDBSink) outputPipeSink)
            .discardReceiverRuntimeSessions(disposal.pipeName(), disposal.creationTime());
      } catch (final RuntimeException e) {
        LOGGER.warn(
            DataNodePipeMessages
                .LOG_FAILED_TO_DISCARD_RECEIVER_RUNTIME_SESSIONS_OF_PIPE_ARG_IN_CONNECTOR_SUBTASK_ARG_7C172003,
            disposal.pipeName(),
            getDisplayTaskID(),
            e);
      } finally {
        queuedReceiverRuntimeSessionDisposals.remove(disposal);
      }
    }
  }

  public void registerReceiverRuntimeSessions(final String pipeName, final long creationTime) {
    if (outputPipeSink instanceof IoTDBSink) {
      outputPipeSinkOperationLock.lock();
      try {
        discardPendingReceiverRuntimeSessionDisposalsUnderLock();
        ((IoTDBSink) outputPipeSink).registerReceiverRuntimeSessions(pipeName, creationTime);
      } finally {
        outputPipeSinkOperationLock.unlock();
      }
    }
  }

  private static boolean isEventFromPipe(
      final EnrichedEvent event, final CommitterKey committerKey) {
    return committerKey.getPipeName().equals(event.getPipeName())
        && committerKey.getCreationTime() == event.getCreationTime()
        && committerKey.getRegionId() == event.getRegionId()
        && (committerKey.getRestartTimes() < 0 || committerKey.equals(event.getCommitterKey()));
  }

  private record ReceiverRuntimeSessionDisposal(String pipeName, long creationTime) {}

  //////////////////////////// APIs provided for metric framework ////////////////////////////

  public String getPipeName() {
    return pipeName;
  }

  public String getAttributeSortedString() {
    return attributeSortedString;
  }

  public String getAttributeDisplayString() {
    return attributeDisplayString;
  }

  public String getMetricName() {
    return metricName;
  }

  public Integer getMetricRegionId() {
    return metricRegionId;
  }

  public int getSinkIndex() {
    return sinkIndex;
  }

  public int getTsFileInsertionEventCount() {
    return inputPendingQueue.getTsFileInsertionEventCount()
        + (lastEvent instanceof TsFileInsertionEvent ? 1 : 0);
  }

  public int getTabletInsertionEventCount() {
    return inputPendingQueue.getTabletInsertionEventCount()
        + (lastEvent instanceof TabletInsertionEvent ? 1 : 0);
  }

  public int getPipeHeartbeatEventCount() {
    return inputPendingQueue.getPipeHeartbeatEventCount()
        + (lastEvent instanceof PipeHeartbeatEvent ? 1 : 0);
  }

  public int getAsyncSinkRetryEventQueueSize() {
    return outputPipeSink instanceof IoTDBDataRegionAsyncSink
        ? ((IoTDBDataRegionAsyncSink) outputPipeSink).getRetryEventQueueSize()
        : 0;
  }

  public int getPendingHandlersSize() {
    return outputPipeSink instanceof IoTDBDataRegionAsyncSink
        ? ((IoTDBDataRegionAsyncSink) outputPipeSink).getPendingHandlersSize()
        : 0;
  }

  public int getBatchSize() {
    if (outputPipeSink instanceof IoTDBDataRegionAsyncSink) {
      return ((IoTDBDataRegionAsyncSink) outputPipeSink).getBatchSize();
    }
    if (outputPipeSink instanceof IoTDBDataRegionSyncSink) {
      return ((IoTDBDataRegionSyncSink) outputPipeSink).getBatchSize();
    }
    if (outputPipeSink instanceof IoTDBDataRegionAirGapSink) {
      return ((IoTDBDataRegionAirGapSink) outputPipeSink).getBatchSize();
    }
    return 0;
  }

  public double getTotalUncompressedSize() {
    return outputPipeSink instanceof IoTDBSink
        ? ((IoTDBSink) outputPipeSink).getTotalUncompressedSize()
        : 0;
  }

  public double getTotalCompressedSize() {
    return outputPipeSink instanceof IoTDBSink
        ? ((IoTDBSink) outputPipeSink).getTotalCompressedSize()
        : 0;
  }

  public void setTabletBatchSizeHistogram(Histogram tabletBatchSizeHistogram) {
    if (outputPipeSink instanceof IoTDBSink) {
      ((IoTDBSink) outputPipeSink).setTabletBatchSizeHistogram(tabletBatchSizeHistogram);
    }
  }

  public void setSchemaBatchSizeHistogram(Histogram schemaBatchSizeHistogram) {
    if (outputPipeSink instanceof IoTDBSink) {
      ((IoTDBSink) outputPipeSink).setSchemaBatchSizeHistogram(schemaBatchSizeHistogram);
    }
  }

  public void setTsFileBatchSizeHistogram(Histogram tsFileBatchSizeHistogram) {
    if (outputPipeSink instanceof IoTDBSink) {
      ((IoTDBSink) outputPipeSink).setTsFileBatchSizeHistogram(tsFileBatchSizeHistogram);
    }
  }

  public void setTabletBatchTimeIntervalHistogram(Histogram tabletBatchTimeIntervalHistogram) {
    if (outputPipeSink instanceof IoTDBSink) {
      ((IoTDBSink) outputPipeSink)
          .setTabletBatchTimeIntervalHistogram(tabletBatchTimeIntervalHistogram);
    }
  }

  public void setSchemaBatchTimeIntervalHistogram(Histogram schemaBatchTimeIntervalHistogram) {
    if (outputPipeSink instanceof IoTDBSink) {
      ((IoTDBSink) outputPipeSink)
          .setSchemaBatchTimeIntervalHistogram(schemaBatchTimeIntervalHistogram);
    }
  }

  public void setTsFileBatchTimeIntervalHistogram(Histogram tsFileBatchTimeIntervalHistogram) {
    if (outputPipeSink instanceof IoTDBSink) {
      ((IoTDBSink) outputPipeSink)
          .setTsFileBatchTimeIntervalHistogram(tsFileBatchTimeIntervalHistogram);
    }
  }

  public void setEventSizeHistogram(Histogram eventSizeHistogram) {
    if (outputPipeSink instanceof IoTDBSink) {
      ((IoTDBSink) outputPipeSink).setBatchEventSizeHistogram(eventSizeHistogram);
    }
  }

  //////////////////////////// Error report ////////////////////////////

  @Override
  protected String getRootCause(final Throwable throwable) {
    return ErrorHandlingCommonUtils.getRootCause(throwable).toString();
  }

  @Override
  protected void report(final EnrichedEvent event, final PipeRuntimeException exception) {
    lastExceptionTime = Long.MAX_VALUE;
    PipeDataNodeAgent.runtime().report(event, exception);
  }

  @Override
  protected void reportResourceFailure(
      final EnrichedEvent event, final PipeResourceFailureType failureType) {
    PipeDataNodeAgent.task()
        .recordPipeResourceFailure(event.getPipeName(), event.getCreationTime(), failureType);
  }

  @Override
  public String getDisplayTaskID() {
    final String displayName = pipeName == null ? metricName : pipeName;
    final String region = metricRegionId == null ? "" : "_region_" + metricRegionId;
    return generateDisplayTaskID(displayName + region + "_" + displayId, creationTime, sinkIndex);
  }

  static String generateDisplayTaskID(
      final String attributeDisplayString, final long creationTime, final int sinkIndex) {
    return String.format("%s_%s_%s", attributeDisplayString, creationTime, sinkIndex);
  }
}
