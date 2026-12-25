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
import org.apache.iotdb.commons.utils.ErrorHandlingCommonUtils;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.event.UserDefinedEnrichedEvent;
import org.apache.iotdb.db.pipe.event.common.heartbeat.PipeHeartbeatEvent;
import org.apache.iotdb.db.pipe.event.common.schema.PipeSchemaRegionWritePlanEvent;
import org.apache.iotdb.db.pipe.metric.schema.PipeSchemaRegionSinkMetrics;
import org.apache.iotdb.db.pipe.metric.sink.PipeDataRegionSinkMetrics;
import org.apache.iotdb.db.pipe.sink.protocol.airgap.IoTDBDataRegionAirGapSink;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.IoTDBDataRegionAsyncSink;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.sync.IoTDBDataRegionSyncSink;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.PlanNodeType;
import org.apache.iotdb.metrics.type.Histogram;
import org.apache.iotdb.pipe.api.PipeConnector;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;
import org.apache.iotdb.pipe.api.event.dml.insertion.TsFileInsertionEvent;
import org.apache.iotdb.pipe.api.exception.PipeConnectionException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.Queue;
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

  private final String pipeName;
  private final String attributeSortedString;
  private final String attributeDisplayString;
  private final String metricName;
  private final Integer metricRegionId;
  private final long displayId;
  private final int connectorIndex;
  private final boolean isExternalSink;

  // Now parallel connectors run the same time, thus the heartbeat events are not sure
  // to trigger the general event transfer function, causing potentially such as
  // the random delay of the batch transmission. Therefore, here we inject cron events
  // when no event can be pulled.
  public static final PipeHeartbeatEvent CRON_HEARTBEAT_EVENT =
      new PipeHeartbeatEvent("cron", false);
  private final ReentrantLock outputPipeConnectorOperationLock = new ReentrantLock();
  private final Queue<CommitterKey> pendingDiscardCommitterKeys = new ConcurrentLinkedQueue<>();
  private final AtomicBoolean outputPipeConnectorCloseScheduled = new AtomicBoolean();
  private final AtomicBoolean outputPipeConnectorCloseStarted = new AtomicBoolean();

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
      final int connectorIndex,
      final UnboundedBlockingPendingQueue<Event> inputPendingQueue,
      final PipeConnector outputPipeConnector) {
    this(
        null,
        taskID,
        creationTime,
        attributeSortedString,
        SINK_METRIC_NAME,
        SINK_METRIC_NAME,
        null,
        connectorIndex,
        inputPendingQueue,
        outputPipeConnector,
        true);
  }

  public PipeSinkSubtask(
      final String pipeName,
      final String taskID,
      final long creationTime,
      final String attributeSortedString,
      final int connectorIndex,
      final UnboundedBlockingPendingQueue<Event> inputPendingQueue,
      final PipeConnector outputPipeConnector) {
    this(
        pipeName,
        taskID,
        creationTime,
        attributeSortedString,
        SINK_METRIC_NAME,
        SINK_METRIC_NAME,
        null,
        connectorIndex,
        inputPendingQueue,
        outputPipeConnector,
        true);
  }

  public PipeSinkSubtask(
      final String taskID,
      final long creationTime,
      final String attributeSortedString,
      final String attributeDisplayString,
      final int connectorIndex,
      final UnboundedBlockingPendingQueue<Event> inputPendingQueue,
      final PipeConnector outputPipeConnector) {
    this(
        null,
        taskID,
        creationTime,
        attributeSortedString,
        attributeDisplayString,
        SINK_METRIC_NAME,
        null,
        connectorIndex,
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
      final int connectorIndex,
      final UnboundedBlockingPendingQueue<Event> inputPendingQueue,
      final PipeConnector outputPipeConnector) {
    this(
        pipeName,
        taskID,
        creationTime,
        attributeSortedString,
        attributeDisplayString,
        SINK_METRIC_NAME,
        null,
        connectorIndex,
        inputPendingQueue,
        outputPipeConnector,
        true);
  }

  public PipeSinkSubtask(
      final String pipeName,
      final String taskID,
      final long creationTime,
      final String attributeSortedString,
      final int connectorIndex,
      final UnboundedBlockingPendingQueue<Event> inputPendingQueue,
      final PipeConnector outputPipeConnector,
      final boolean isExternalSink) {
    this(
        pipeName,
        taskID,
        creationTime,
        attributeSortedString,
        SINK_METRIC_NAME,
        SINK_METRIC_NAME,
        null,
        connectorIndex,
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
      final int connectorIndex,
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
    this.connectorIndex = connectorIndex;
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
        transferHeartbeatEvent(CRON_HEARTBEAT_EVENT);
        return false;
      }

      if (event instanceof TabletInsertionEvent) {
        if (executeOutputPipeConnectorOperation(
            () -> outputPipeConnector.transfer((TabletInsertionEvent) event))) {
          PipeDataRegionSinkMetrics.getInstance().markTabletEvent(taskID);
        }
      } else if (event instanceof TsFileInsertionEvent) {
        if (executeOutputPipeConnectorOperation(
            () -> outputPipeConnector.transfer((TsFileInsertionEvent) event))) {
          PipeDataRegionSinkMetrics.getInstance().markTsFileEvent(taskID);
        }
      } else if (event instanceof PipeSchemaRegionWritePlanEvent) {
        if (executeOutputPipeConnectorOperation(() -> outputPipeConnector.transfer(event))
            && ((PipeSchemaRegionWritePlanEvent) event).getPlanNode().getType()
                != PlanNodeType.DELETE_DATA) {
          // Only plan nodes in schema region will be marked, delete data node is currently not
          // taken into account
          PipeSchemaRegionSinkMetrics.getInstance().markSchemaEvent(taskID);
        }
      } else if (event instanceof PipeHeartbeatEvent) {
        transferHeartbeatEvent((PipeHeartbeatEvent) event);
      } else {
        executeOutputPipeConnectorOperation(
            () ->
                outputPipeConnector.transfer(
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

  private void transferHeartbeatEvent(final PipeHeartbeatEvent event) {
    // DO NOT call heartbeat or transfer after closed, or will cause connection leak
    if (isClosed.get()) {
      return;
    }

    try {
      if (!executeOutputPipeConnectorOperation(
          () -> {
            outputPipeConnector.heartbeat();
            outputPipeConnector.transfer(event);
          })) {
        return;
      }
    } catch (final PipeRuntimeSinkNonReportTimeConfigurableException e) {
      throw e;
    } catch (final Exception e) {
      throw new PipeConnectionException(
          "PipeConnector: "
              + outputPipeConnector.getClass().getName()
              + "(id: "
              + getDisplayTaskID()
              + ")"
              + " heartbeat failed, or encountered failure when transferring generic event. Failure: "
              + e.getMessage(),
          e);
    }

    event.onTransferred();
    PipeDataRegionSinkMetrics.getInstance().markPipeHeartbeatEvent(taskID);
  }

  @Override
  protected boolean handshakeOutputPipeConnector() throws Exception {
    return executeOutputPipeConnectorOperation(() -> outputPipeConnector.handshake());
  }

  private boolean executeOutputPipeConnectorOperation(final OutputPipeConnectorOperation operation)
      throws Exception {
    outputPipeConnectorOperationLock.lock();
    try {
      if (isClosed.get()) {
        return false;
      }
      discardPendingEventsOfPipeUnderLock();
      if (isClosed.get()) {
        return false;
      }

      operation.execute();
      if (!isClosed.get()) {
        discardPendingEventsOfPipeUnderLock();
      }
      return true;
    } finally {
      unlockOutputPipeConnectorOperationLock();
    }
  }

  private void unlockOutputPipeConnectorOperationLock() {
    if (closeOutputPipeConnectorIfNeededUnderLock()) {
      return;
    }

    outputPipeConnectorOperationLock.unlock();
    if (isClosed.get() && outputPipeConnectorOperationLock.tryLock()) {
      if (!closeOutputPipeConnectorIfNeededUnderLock()) {
        outputPipeConnectorOperationLock.unlock();
      }
    }
  }

  private boolean closeOutputPipeConnectorIfNeededUnderLock() {
    if (!isClosed.get()
        || outputPipeConnectorCloseStarted.get()
        || outputPipeConnectorCloseScheduled.get()) {
      return false;
    }

    if (isExternalSink) {
      scheduleExternalOutputPipeConnectorClose();
    } else {
      try {
        closeOutputPipeConnectorAndReleaseLastEvent();
      } catch (final Exception e) {
        logOutputPipeConnectorCloseFailure(e);
      }
    }
    return true;
  }

  private void discardPendingEventsOfPipeUnderLock() {
    if (!(outputPipeConnector instanceof PipeConnectorWithEventDiscard)) {
      pendingDiscardCommitterKeys.clear();
      return;
    }

    CommitterKey committerKey;
    while ((committerKey = pendingDiscardCommitterKeys.poll()) != null) {
      try {
        ((PipeConnectorWithEventDiscard) outputPipeConnector).discardEventsOfPipe(committerKey);
      } catch (final Exception e) {
        LOGGER.warn(
            "Failed to discard events of pipe {} in connector subtask {}.",
            committerKey.getPipeName(),
            getDisplayTaskID(),
            e);
      }
    }
  }

  @FunctionalInterface
  private interface OutputPipeConnectorOperation {

    void execute() throws Exception;
  }

  @Override
  public void close() {
    if (!isClosed.compareAndSet(false, true)) {
      return;
    }

    if (!attributeSortedString.startsWith("schema_")) {
      PipeDataRegionSinkMetrics.getInstance().deregister(taskID);
    } else {
      PipeSchemaRegionSinkMetrics.getInstance().deregister(taskID);
    }

    if (!isExternalSink && outputPipeConnector instanceof IoTDBSink) {
      try {
        ((IoTDBSink) outputPipeConnector).abortTransfers();
      } catch (final Exception e) {
        logOutputPipeConnectorCloseFailure(e);
      }
    }

    try {
      final long startTime = System.currentTimeMillis();
      if (closeOutputPipeConnector()) {
        LOGGER.info(
            "Pipe: connector subtask {} ({}) was closed within {} ms",
            getDisplayTaskID(),
            outputPipeConnector,
            System.currentTimeMillis() - startTime);
      }
    } catch (final Exception e) {
      LOGGER.info(
          "Exception occurred when closing pipe connector subtask {}, root cause: {}",
          getDisplayTaskID(),
          ErrorHandlingCommonUtils.getRootCause(e).getMessage(),
          e);
    } finally {
      inputPendingQueue.discardAllEvents();
    }
  }

  private boolean closeOutputPipeConnector() throws Exception {
    if (!outputPipeConnectorOperationLock.tryLock()) {
      return false;
    }

    if (outputPipeConnectorCloseStarted.get() || outputPipeConnectorCloseScheduled.get()) {
      outputPipeConnectorOperationLock.unlock();
      return false;
    }

    discardPendingEventsOfPipeUnderLock();

    if (!isExternalSink) {
      closeOutputPipeConnectorAndReleaseLastEvent();
      return true;
    }

    final FutureTask<Void> closeTask =
        new FutureTask<>(
            () -> {
              closeExternalOutputPipeConnectorAndReleaseLastEvent();
              return null;
            });
    outputPipeConnectorCloseScheduled.set(true);
    outputPipeConnectorOperationLock.unlock();
    executeCleanupTask(closeTask);

    final long timeoutInMs =
        Math.max(
            1L, CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS() * 2L / 3);
    try {
      closeTask.get(timeoutInMs, TimeUnit.MILLISECONDS);
    } catch (final InterruptedException e) {
      if (outputPipeConnectorCloseStarted.get()) {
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
          if (outputPipeConnectorCloseStarted.get()) {
            closeTask.cancel(true);
          }
          Thread.currentThread().interrupt();
          throw interruptedException;
        } catch (final ExecutionException executionException) {
          rethrowCloseTaskException(executionException);
        }
      } else {
        if (outputPipeConnectorCloseStarted.get()) {
          closeTask.cancel(true);
        }
        LOGGER.warn(
            DataNodePipeMessages.PIPE_SINK_SUBTASK_CLOSE_TIMED_OUT,
            timeoutInMs,
            getDisplayTaskID(),
            outputPipeConnectorCloseStarted.get()
                ? DataNodePipeMessages.PIPE_SINK_SUBTASK_CLOSE_OPERATION_STILL_RUNNING
                : DataNodePipeMessages
                    .PIPE_SINK_SUBTASK_CLOSE_OPERATION_WILL_RUN_AFTER_CURRENT_CONNECTOR_OPERATION);
        return false;
      }
    }
    try {
      closeTask.get();
    } catch (final InterruptedException e) {
      if (outputPipeConnectorCloseStarted.get()) {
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

  private void scheduleExternalOutputPipeConnectorClose() {
    discardPendingEventsOfPipeUnderLock();
    if (!outputPipeConnectorCloseScheduled.compareAndSet(false, true)) {
      outputPipeConnectorOperationLock.unlock();
      return;
    }
    outputPipeConnectorOperationLock.unlock();
    executeCleanupTask(
        () -> {
          try {
            closeExternalOutputPipeConnectorAndReleaseLastEvent();
          } catch (final Exception e) {
            logOutputPipeConnectorCloseFailure(e);
          }
        });
  }

  private void closeOutputPipeConnectorAndReleaseLastEvent() throws Exception {
    try {
      discardPendingEventsOfPipeUnderLock();
      outputPipeConnectorCloseStarted.set(true);
      outputPipeConnector.close();
    } finally {
      outputPipeConnectorOperationLock.unlock();
      super.close();
    }
  }

  private void closeExternalOutputPipeConnectorAndReleaseLastEvent() throws Exception {
    if (!outputPipeConnectorCloseStarted.compareAndSet(false, true)) {
      return;
    }
    outputPipeConnectorCloseScheduled.set(false);
    try {
      outputPipeConnector.close();
    } finally {
      super.close();
    }
  }

  private void logOutputPipeConnectorCloseFailure(final Exception exception) {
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

    discardOutputPipeConnectorEventsOfPipe(committerKey);
  }

  private void discardOutputPipeConnectorEventsOfPipe(final CommitterKey committerKey) {
    if (!(outputPipeConnector instanceof PipeConnectorWithEventDiscard)) {
      return;
    }

    pendingDiscardCommitterKeys.offer(committerKey);
    if (!outputPipeConnectorOperationLock.tryLock()) {
      return;
    }
    if (isClosed.get()
        || outputPipeConnectorCloseScheduled.get()
        || outputPipeConnectorCloseStarted.get()) {
      unlockOutputPipeConnectorOperationLock();
      return;
    }
    try {
      discardPendingEventsOfPipeUnderLock();
    } finally {
      unlockOutputPipeConnectorOperationLock();
    }
  }

  private static boolean isEventFromPipe(
      final EnrichedEvent event, final CommitterKey committerKey) {
    return committerKey.getPipeName().equals(event.getPipeName())
        && committerKey.getCreationTime() == event.getCreationTime()
        && committerKey.getRegionId() == event.getRegionId()
        && (committerKey.getRestartTimes() < 0 || committerKey.equals(event.getCommitterKey()));
  }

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

  public int getConnectorIndex() {
    return connectorIndex;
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

  public int getAsyncConnectorRetryEventQueueSize() {
    return outputPipeConnector instanceof IoTDBDataRegionAsyncSink
        ? ((IoTDBDataRegionAsyncSink) outputPipeConnector).getRetryEventQueueSize()
        : 0;
  }

  public int getPendingHandlersSize() {
    return outputPipeConnector instanceof IoTDBDataRegionAsyncSink
        ? ((IoTDBDataRegionAsyncSink) outputPipeConnector).getPendingHandlersSize()
        : 0;
  }

  public int getBatchSize() {
    if (outputPipeConnector instanceof IoTDBDataRegionAsyncSink) {
      return ((IoTDBDataRegionAsyncSink) outputPipeConnector).getBatchSize();
    }
    if (outputPipeConnector instanceof IoTDBDataRegionSyncSink) {
      return ((IoTDBDataRegionSyncSink) outputPipeConnector).getBatchSize();
    }
    if (outputPipeConnector instanceof IoTDBDataRegionAirGapSink) {
      return ((IoTDBDataRegionAirGapSink) outputPipeConnector).getBatchSize();
    }
    return 0;
  }

  public double getTotalUncompressedSize() {
    return outputPipeConnector instanceof IoTDBSink
        ? ((IoTDBSink) outputPipeConnector).getTotalUncompressedSize()
        : 0;
  }

  public double getTotalCompressedSize() {
    return outputPipeConnector instanceof IoTDBSink
        ? ((IoTDBSink) outputPipeConnector).getTotalCompressedSize()
        : 0;
  }

  public void setTabletBatchSizeHistogram(Histogram tabletBatchSizeHistogram) {
    if (outputPipeConnector instanceof IoTDBSink) {
      ((IoTDBSink) outputPipeConnector).setTabletBatchSizeHistogram(tabletBatchSizeHistogram);
    }
  }

  public void setSchemaBatchSizeHistogram(Histogram schemaBatchSizeHistogram) {
    if (outputPipeConnector instanceof IoTDBSink) {
      ((IoTDBSink) outputPipeConnector).setSchemaBatchSizeHistogram(schemaBatchSizeHistogram);
    }
  }

  public void setTsFileBatchSizeHistogram(Histogram tsFileBatchSizeHistogram) {
    if (outputPipeConnector instanceof IoTDBSink) {
      ((IoTDBSink) outputPipeConnector).setTsFileBatchSizeHistogram(tsFileBatchSizeHistogram);
    }
  }

  public void setTabletBatchTimeIntervalHistogram(Histogram tabletBatchTimeIntervalHistogram) {
    if (outputPipeConnector instanceof IoTDBSink) {
      ((IoTDBSink) outputPipeConnector)
          .setTabletBatchTimeIntervalHistogram(tabletBatchTimeIntervalHistogram);
    }
  }

  public void setSchemaBatchTimeIntervalHistogram(Histogram schemaBatchTimeIntervalHistogram) {
    if (outputPipeConnector instanceof IoTDBSink) {
      ((IoTDBSink) outputPipeConnector)
          .setSchemaBatchTimeIntervalHistogram(schemaBatchTimeIntervalHistogram);
    }
  }

  public void setTsFileBatchTimeIntervalHistogram(Histogram tsFileBatchTimeIntervalHistogram) {
    if (outputPipeConnector instanceof IoTDBSink) {
      ((IoTDBSink) outputPipeConnector)
          .setTsFileBatchTimeIntervalHistogram(tsFileBatchTimeIntervalHistogram);
    }
  }

  public void setEventSizeHistogram(Histogram eventSizeHistogram) {
    if (outputPipeConnector instanceof IoTDBSink) {
      ((IoTDBSink) outputPipeConnector).setBatchEventSizeHistogram(eventSizeHistogram);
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
    return generateDisplayTaskID(
        displayName + region + "_" + displayId, creationTime, connectorIndex);
  }

  static String generateDisplayTaskID(
      final String attributeDisplayString, final long creationTime, final int connectorIndex) {
    return String.format("%s_%s_%s", attributeDisplayString, creationTime, connectorIndex);
  }
}
