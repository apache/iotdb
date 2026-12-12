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

import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.execution.QueryStateMachine;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceInfo;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceManager;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceState;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;
import org.apache.iotdb.rpc.TSStatusCode;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Event-driven {@link IFragInstanceStateTracker} for single-node standalone deployments where every
 * {@link FragmentInstance} executes in the local {@link FragmentInstanceManager}. IoTDB Edge
 * (running ConfigNode and DataNode in one JVM) is a special form of standalone deployment.
 *
 * <p>Instead of scheduling a 500ms periodic polling task like {@link FixedRateFragInsStateTracker},
 * this tracker attaches terminal-state listeners directly to local fragment state machines.
 */
public class StandaloneFragInsStateTracker implements IFragInstanceStateTracker {

  private final QueryStateMachine stateMachine;
  private final List<FragmentInstance> instances;
  private final FragmentInstanceManager fragmentInstanceManager;
  private final Set<FragmentInstanceId> unfinishedInstances = ConcurrentHashMap.newKeySet();
  private final int totalRootInstances;
  private final AtomicInteger remainingRootInstances;
  private volatile boolean aborted;

  public StandaloneFragInsStateTracker(
      QueryStateMachine stateMachine, List<FragmentInstance> instances) {
    this(stateMachine, instances, FragmentInstanceManager.getInstance());
  }

  public StandaloneFragInsStateTracker(
      QueryStateMachine stateMachine,
      List<FragmentInstance> instances,
      FragmentInstanceManager fragmentInstanceManager) {
    this.stateMachine = stateMachine;
    this.instances = instances;
    this.fragmentInstanceManager = fragmentInstanceManager;
    int rootCount = 0;
    for (FragmentInstance instance : instances) {
      unfinishedInstances.add(instance.getId());
      if (instance.isRoot()) {
        rootCount++;
      }
    }
    this.totalRootInstances = rootCount;
    this.remainingRootInstances = new AtomicInteger(rootCount);
  }

  @Override
  public synchronized void start() {
    if (aborted) {
      return;
    }
    for (FragmentInstance instance : instances) {
      if (aborted) {
        return;
      }
      FragmentInstanceContext context =
          fragmentInstanceManager.getInstanceContext(instance.getId());
      if (context == null) {
        if (!aborted) {
          transitionToMissingInstanceFailure(instance.getId());
        }
        return;
      }
      context
          .getStateMachine()
          .addFinalStateChangeListener(doneState -> onInstanceDone(instance, context, doneState));
    }
  }

  private void onInstanceDone(
      FragmentInstance instance, FragmentInstanceContext context, FragmentInstanceState doneState) {
    if (!unfinishedInstances.remove(instance.getId()) || aborted) {
      return;
    }
    if (doneState == FragmentInstanceState.NO_SUCH_INSTANCE) {
      transitionToMissingInstanceFailure(instance.getId());
    } else if (doneState.isFailed()) {
      FragmentInstanceInfo instanceInfo = context.getInstanceInfo();
      if (instanceInfo.getErrorCode().isPresent()) {
        stateMachine.transitionToFailed(
            new IoTDBException(
                instanceInfo.getErrorCode().get().getMessage(),
                instanceInfo.getErrorCode().get().getCode()));
      } else if (instanceInfo.getFailureInfoList() == null
          || instanceInfo.getFailureInfoList().isEmpty()) {
        stateMachine.transitionToFailed(
            new RuntimeException(
                String.format(
                    DataNodeQueryMessages.QUERY_EXCEPTION_FRAGMENTINSTANCE_S_IS_FAILED_S_566B0005,
                    instance.getId(),
                    instanceInfo.getMessage())));
      } else {
        stateMachine.transitionToFailed(instanceInfo.getFailureInfoList().get(0).toException());
      }
    } else if (doneState == FragmentInstanceState.FINISHED
        && totalRootInstances > 0
        && instance.isRoot()
        && remainingRootInstances.decrementAndGet() == 0) {
      stateMachine.transitionToFinished();
    }
  }

  private void transitionToMissingInstanceFailure(FragmentInstanceId instanceId) {
    stateMachine.transitionToFailed(
        new IoTDBException(
            String.format(
                DataNodeQueryMessages
                    .QUERY_EXCEPTION_FRAGMENTINSTANCE_S_IS_FAILED_S_MAY_BE_CAUSED_BY_DN_RESTARTING_45D7D52A,
                instanceId,
                ""),
            TSStatusCode.CANNOT_FETCH_FI_STATE.getStatusCode(),
            true));
  }

  @Override
  public List<FragmentInstanceId> filterUnFinishedFIs(List<FragmentInstanceId> instanceIds) {
    List<FragmentInstanceId> res = new ArrayList<>();
    if (instanceIds == null) {
      return res;
    }
    for (FragmentInstanceId fragmentInstanceId : instanceIds) {
      if (unfinishedInstances.contains(fragmentInstanceId)) {
        res.add(fragmentInstanceId);
      }
    }
    return res;
  }

  @Override
  public synchronized void abort() {
    aborted = true;
  }
}
