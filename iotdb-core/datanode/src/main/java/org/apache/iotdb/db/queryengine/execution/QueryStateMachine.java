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

package org.apache.iotdb.db.queryengine.execution;

import org.apache.iotdb.calc.execution.StateMachine;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.utils.RegexUtils;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.plan.execution.QueryExecution;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.apache.iotdb.commons.utils.ErrorHandlingCommonUtils.getRootCause;
import static org.apache.iotdb.db.queryengine.execution.QueryState.ABORTED;
import static org.apache.iotdb.db.queryengine.execution.QueryState.CANCELED;
import static org.apache.iotdb.db.queryengine.execution.QueryState.DISPATCHING;
import static org.apache.iotdb.db.queryengine.execution.QueryState.FAILED;
import static org.apache.iotdb.db.queryengine.execution.QueryState.FINISHED;
import static org.apache.iotdb.db.queryengine.execution.QueryState.PENDING_RETRY;
import static org.apache.iotdb.db.queryengine.execution.QueryState.PLANNED;
import static org.apache.iotdb.db.queryengine.execution.QueryState.QUEUED;
import static org.apache.iotdb.db.queryengine.execution.QueryState.RUNNING;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;

/**
 * State machine for a {@link QueryExecution}. It stores the states for the {@link QueryExecution}.
 * Others can register listeners when the state changes of the {@link QueryExecution}.
 */
public class QueryStateMachine {
  private final StateMachine<QueryState> queryState;

  private final AtomicReference<Throwable> failureException = new AtomicReference<>();
  private final AtomicReference<FailureStatus> failureStatus = new AtomicReference<>();

  // Statuses of the successful fragment instances that carry a response payload; attached to the
  // final status as subStatus so each fragment instance keeps its own payload boundary
  private final AtomicReference<List<TSStatus>> successStatusesWithData = new AtomicReference<>();

  public QueryStateMachine(QueryId queryId, ExecutorService executor) {
    this.queryState =
        new StateMachine<>(
            queryId.toString(), executor, QUEUED, QueryState.TERMINAL_INSTANCE_STATES);
  }

  public void addStateChangeListener(
      StateMachine.StateChangeListener<QueryState> stateChangeListener) {
    queryState.addStateChangeListener(stateChangeListener);
  }

  public ListenableFuture<QueryState> getStateChange(QueryState currentState) {
    return queryState.getStateChange(currentState);
  }

  public QueryState getState() {
    return queryState.get();
  }

  public void transitionToQueued() {
    queryState.set(QUEUED);
    failureException.set(null);
    failureStatus.set(null);
    successStatusesWithData.set(null);
  }

  public void transitionToPlanned() {
    queryState.setIf(PLANNED, currentState -> currentState == QUEUED);
  }

  public void transitionToDispatching() {
    queryState.setIf(DISPATCHING, currentState -> currentState == PLANNED);
  }

  public void transitionToPendingRetry(TSStatus failureStatus) {
    recordFailureStatus(failureStatus, false);
    queryState.setIf(PENDING_RETRY, currentState -> currentState == DISPATCHING);
  }

  public void transitionToRunning() {
    // if we can skipExecute in QueryExecution.start(), we will directly change from QUEUED to
    // RUNNING
    queryState.setIf(
        RUNNING, currentState -> currentState == DISPATCHING || currentState == QUEUED);
  }

  public void transitionToFinished() {
    transitionToDoneState(FINISHED);
  }

  public void transitionToCanceled() {
    transitionToDoneState(CANCELED);
  }

  public boolean transitionToCanceled(Throwable throwable, TSStatus failureStatus) {
    recordFailureStatus(failureStatus, false);
    this.failureException.compareAndSet(null, throwable);
    return transitionToDoneState(CANCELED);
  }

  public void transitionToAborted() {
    transitionToDoneState(ABORTED);
  }

  public void transitionToFailed() {
    transitionToDoneState(FAILED);
  }

  public void transitionToFailed(Throwable throwable) {
    this.failureException.compareAndSet(null, throwable);
    transitionToDoneState(FAILED);
  }

  public void transitionToFailed(TSStatus failureStatus) {
    transitionToFailed(failureStatus, false);
  }

  public void transitionToFailed(TSStatus failureStatus, boolean failureCausedByInterruption) {
    recordFailureStatus(failureStatus, failureCausedByInterruption);
    transitionToDoneState(FAILED);
  }

  private void recordFailureStatus(TSStatus status, boolean failureCausedByInterruption) {
    if (status != null) {
      // Publish the status and its origin together. A later interruption must not reclassify
      // the first recorded failure.
      failureStatus.compareAndSet(null, new FailureStatus(status, failureCausedByInterruption));
    }
  }

  /** Only the exact recorded status carries the interruption provenance stored with it. */
  public boolean isFailureCausedByInterruption(TSStatus status) {
    FailureStatus failure = failureStatus.get();
    if (failure == null || failure.status != status || !failure.failureCausedByInterruption) {
      return false;
    }
    // Statuses and exceptions can be recorded independently. Keep an unrelated exception
    // visible even if a subsequent dispatch interruption supplied the status.
    Throwable throwable = failureException.get();
    return throwable == null || getRootCause(throwable) instanceof InterruptedException;
  }

  public void recordSuccessStatuses(final List<TSStatus> successStatuses) {
    if (successStatuses == null || successStatuses.isEmpty()) {
      return;
    }
    final List<TSStatus> statusesWithData = new ArrayList<>();
    for (final TSStatus status : successStatuses) {
      if (status != null && status.isSetResponseData()) {
        final byte[] data = status.getResponseData();
        if (data != null && data.length > 0) {
          statusesWithData.add(status);
        }
      }
    }
    if (!statusesWithData.isEmpty()) {
      successStatusesWithData.set(statusesWithData);
    }
  }

  public List<TSStatus> getSuccessStatusesWithData() {
    return successStatusesWithData.get();
  }

  private boolean transitionToDoneState(QueryState doneState) {
    requireNonNull(doneState, DataNodeQueryMessages.EXCEPTION_DONESTATE_IS_NULL_D88F77E5);
    checkArgument(
        doneState.isDone(),
        DataNodeQueryMessages.EXCEPTION_DONESTATE_ARG_IS_NOT_A_DONE_STATE_8724C618,
        doneState);

    return queryState.setIf(doneState, currentState -> !currentState.isDone());
  }

  public String getFailureMessage() {
    Throwable throwable = failureException.get();
    if (throwable != null) {
      return throwable.getMessage();
    }
    return DataNodeQueryMessages.EXCEPTION_NO_DETAILED_FAILURE_REASON_IN_QUERYSTATEMACHINE_6CE1C60A;
  }

  public Throwable getFailureException() {
    Throwable throwable = failureException.get();
    if (throwable == null) {
      TSStatus status = getFailureStatus();
      return status == null ? null : new IoTDBException(status);
    } else {
      return throwable;
    }
  }

  public TSStatus getFailureStatus() {
    FailureStatus status = failureStatus.get();
    if (status != null) {
      return status.status;
    } else {
      Throwable throwable = failureException.get();
      if (throwable != null) {
        Throwable t = getRootCause(throwable);
        if (t instanceof IoTDBRuntimeException) {
          return RpcUtils.getStatus(((IoTDBRuntimeException) t).getErrorCode(), t.getMessage());
        } else if (t instanceof IoTDBException) {
          return RpcUtils.getStatus(((IoTDBException) t).getErrorCode(), t.getMessage());
        } else if (RegexUtils.isPatternAccessThresholdExceeded(t)) {
          return RpcUtils.getStatus(TSStatusCode.SEMANTIC_ERROR, t.getMessage());
        }
      }
      status = failureStatus.get();
      return status == null ? null : status.status;
    }
  }

  private static class FailureStatus {
    private final TSStatus status;
    private final boolean failureCausedByInterruption;

    private FailureStatus(TSStatus status, boolean failureCausedByInterruption) {
      this.status = status;
      this.failureCausedByInterruption = failureCausedByInterruption;
    }
  }
}
