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

package org.apache.iotdb.db.queryengine.plan.scheduler;

import org.apache.iotdb.common.rpc.thrift.TSStatus;

import java.util.Collections;
import java.util.List;

public class FragInstanceDispatchResult {
  private boolean successful;

  private TSStatus failureStatus;

  private final boolean failureCausedByInterruption;

  // Statuses of the successful fragment instances
  private final List<TSStatus> successStatuses;

  public FragInstanceDispatchResult(boolean successful) {
    this(successful, Collections.emptyList());
  }

  public FragInstanceDispatchResult(boolean successful, List<TSStatus> successStatuses) {
    this.successful = successful;
    this.failureCausedByInterruption = false;
    this.successStatuses = successStatuses == null ? Collections.emptyList() : successStatuses;
  }

  public FragInstanceDispatchResult(TSStatus failureStatus) {
    this(failureStatus, false);
  }

  public FragInstanceDispatchResult(TSStatus failureStatus, boolean failureCausedByInterruption) {
    this.successful = false;
    this.failureStatus = failureStatus;
    this.failureCausedByInterruption = failureCausedByInterruption;
    this.successStatuses = Collections.emptyList();
  }

  public boolean isSuccessful() {
    return successful;
  }

  public TSStatus getFailureStatus() {
    return failureStatus;
  }

  public boolean isFailureCausedByInterruption() {
    return failureCausedByInterruption;
  }

  public List<TSStatus> getSuccessStatuses() {
    return successStatuses;
  }
}
