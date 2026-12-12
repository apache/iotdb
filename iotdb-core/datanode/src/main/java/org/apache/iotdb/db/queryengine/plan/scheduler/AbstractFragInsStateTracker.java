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

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.client.sync.SyncDataNodeInternalServiceClient;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.execution.QueryStateMachine;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceFailureInfo;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceInfo;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceManager;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceState;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;
import org.apache.iotdb.mpp.rpc.thrift.TFetchFragmentInstanceInfoReq;
import org.apache.iotdb.mpp.rpc.thrift.TFragmentInstanceId;
import org.apache.iotdb.mpp.rpc.thrift.TFragmentInstanceInfoResp;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.thrift.TException;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;

import static org.apache.iotdb.db.i18n.DataNodeQueryMessages.QUERY_EXCEPTION_FRAGMENTINSTANCE_S_IS_FAILED_S_566B0005;
import static org.apache.iotdb.db.i18n.DataNodeQueryMessages.QUERY_EXCEPTION_FRAGMENTINSTANCE_S_IS_FAILED_S_MAY_BE_CAUSED_BY_DN_RESTARTING_45D7D52A;

public abstract class AbstractFragInsStateTracker implements IFragInstanceStateTracker {

  private static final String MISSING_INSTANCE_MESSAGE_TEMPLATE =
      QUERY_EXCEPTION_FRAGMENTINSTANCE_S_IS_FAILED_S_MAY_BE_CAUSED_BY_DN_RESTARTING_45D7D52A;

  protected QueryStateMachine stateMachine;
  protected ScheduledExecutorService scheduledExecutor;
  protected List<FragmentInstance> instances;
  protected final String localhostIpAddr;
  protected final int localhostInternalPort;

  private final IClientManager<TEndPoint, SyncDataNodeInternalServiceClient>
      internalServiceClientManager;

  protected AbstractFragInsStateTracker(
      QueryStateMachine stateMachine, List<FragmentInstance> instances) {
    this(stateMachine, null, instances, null);
  }

  protected AbstractFragInsStateTracker(
      QueryStateMachine stateMachine,
      ScheduledExecutorService scheduledExecutor,
      List<FragmentInstance> instances,
      IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> internalServiceClientManager) {
    this.stateMachine = stateMachine;
    this.scheduledExecutor = scheduledExecutor;
    this.instances = instances;
    this.internalServiceClientManager = internalServiceClientManager;
    this.localhostIpAddr = IoTDBDescriptor.getInstance().getConfig().getInternalAddress();
    this.localhostInternalPort = IoTDBDescriptor.getInstance().getConfig().getInternalPort();
  }

  protected boolean transitionToFailedIfNeeded(
      FragmentInstanceId instanceId, FragmentInstanceInfo instanceInfo) {
    // no such instance may be caused by DN restarting
    if (instanceInfo.getState() == FragmentInstanceState.NO_SUCH_INSTANCE) {
      String message =
          String.format(MISSING_INSTANCE_MESSAGE_TEMPLATE, instanceId, instanceInfo.getMessage());
      stateMachine.transitionToFailed(
          new IoTDBException(message, TSStatusCode.CANNOT_FETCH_FI_STATE.getStatusCode(), true));
      return true;
    }
    if (instanceInfo.getState().isFailed()) {
      if (instanceInfo.getErrorCode().isPresent()) {
        stateMachine.transitionToFailed(
            new IoTDBException(
                instanceInfo.getErrorCode().get().getMessage(),
                instanceInfo.getErrorCode().get().getCode()));
      } else if (instanceInfo.getFailureInfoList() == null
          || instanceInfo.getFailureInfoList().isEmpty()) {
        String message =
            String.format(
                QUERY_EXCEPTION_FRAGMENTINSTANCE_S_IS_FAILED_S_566B0005,
                instanceId,
                instanceInfo.getMessage());
        stateMachine.transitionToFailed(new RuntimeException(message));
      } else {
        stateMachine.transitionToFailed(instanceInfo.getFailureInfoList().get(0).toException());
      }
      return true;
    }
    return false;
  }

  protected FragmentInstanceInfo fetchInstanceInfo(FragmentInstance instance)
      throws ClientManagerException, TException {
    TEndPoint endPoint = instance.getHostDataNode().internalEndPoint;
    if (isInstanceRunningLocally(endPoint)) {
      FragmentInstanceInfo info =
          FragmentInstanceManager.getInstance().getInstanceInfo(instance.getId());
      if (info != null) {
        return info;
      } else {
        return new FragmentInstanceInfo(FragmentInstanceState.NO_SUCH_INSTANCE);
      }
    } else {
      try (SyncDataNodeInternalServiceClient client =
          internalServiceClientManager.borrowClient(endPoint)) {
        TFragmentInstanceInfoResp resp =
            client.fetchFragmentInstanceInfo(new TFetchFragmentInstanceInfoReq(getTId(instance)));
        String failedMessage = "";
        if (resp.getFailedMessages() != null) {
          failedMessage = String.join(";", resp.getFailedMessages());
        }
        List<FragmentInstanceFailureInfo> failureInfoList = new ArrayList<>();
        if (resp.getFailureInfoList() != null) {
          for (ByteBuffer buffer : resp.getFailureInfoList()) {
            failureInfoList.add(FragmentInstanceFailureInfo.deserialize(buffer));
          }
        }
        return new FragmentInstanceInfo(
            FragmentInstanceState.valueOf(resp.getState()),
            resp.getEndTime(),
            failedMessage,
            failureInfoList,
            resp.getErrorCode());
      }
    }
  }

  private boolean isInstanceRunningLocally(TEndPoint endPoint) {
    return this.localhostIpAddr.equals(endPoint.getIp()) && localhostInternalPort == endPoint.port;
  }

  private TFragmentInstanceId getTId(FragmentInstance instance) {
    return new TFragmentInstanceId(
        instance.getId().getQueryId().getId(),
        instance.getId().getFragmentId().getId(),
        instance.getId().getInstanceId());
  }
}
