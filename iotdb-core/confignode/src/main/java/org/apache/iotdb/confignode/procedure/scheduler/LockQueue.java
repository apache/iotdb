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

package org.apache.iotdb.confignode.procedure.scheduler;

import org.apache.iotdb.confignode.procedure.Procedure;

import java.util.ArrayDeque;

/** Lock Queue for procedure of the same type */
public class LockQueue {
  private final ArrayDeque<WaitingProcedure> deque = new ArrayDeque<>();

  private record WaitingProcedure(Procedure<?> procedure, ProcedureScheduler scheduler) {}

  private volatile Procedure<?> lockOwnerProcedure = null;

  public boolean tryLock(Procedure<?> procedure) {
    if (lockOwnerProcedure == null) {
      lockOwnerProcedure = procedure;
      return true;
    }
    return procedure.getProcId() == lockOwnerProcedure.getProcId();
  }

  public boolean releaseLock(Procedure<?> procedure) {
    if (lockOwnerProcedure == null || lockOwnerProcedure.getProcId() != procedure.getProcId()) {
      return false;
    }
    lockOwnerProcedure = null;
    return true;
  }

  public Procedure<?> getLockOwnerProcedure() {
    return lockOwnerProcedure;
  }

  public void waitProcedure(Procedure<?> procedure, ProcedureScheduler procedureScheduler) {
    if (lockOwnerProcedure == null) {
      procedureScheduler.addFront(procedure);
      return;
    }
    if (deque.stream()
        .anyMatch(waiting -> waiting.procedure().getProcId() == procedure.getProcId())) {
      return;
    }
    deque.addLast(new WaitingProcedure(procedure, procedureScheduler));
  }

  public int wakeWaitingProcedures() {
    int count = deque.size();
    while (!deque.isEmpty()) {
      final WaitingProcedure waiting = deque.removeFirst();
      waiting.scheduler().addFront(waiting.procedure());
    }
    return count;
  }
}
