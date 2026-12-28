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

package org.apache.iotdb.db.protocol.client.dn;

import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.async.AsyncDataNodeInternalServiceClient;
import org.apache.iotdb.commons.client.request.AsyncRequestContext;
import org.apache.iotdb.commons.client.request.AsyncRequestRPCHandler;
import org.apache.iotdb.commons.client.request.DataNodeInternalServiceRequestManager;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.mpp.rpc.thrift.TAttributeUpdateReq;
import org.apache.iotdb.rpc.TSStatusCode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.TimeUnit;

public class DnToDnInternalServiceAsyncRequestManager
    extends DataNodeInternalServiceRequestManager<DnToDnRequestType> {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(DnToDnInternalServiceAsyncRequestManager.class);

  private DnToDnInternalServiceAsyncRequestManager() {
    super(IoTDBDescriptor.getInstance().getConfig().getSelectorNumOfClientManager());
  }

  @Override
  protected void initActionMapBuilder() {
    actionMapBuilder.put(
        DnToDnRequestType.TEST_CONNECTION,
        (req, client, handler) -> client.testConnectionEmptyRPC((AsyncTSStatusRPCHandler) handler));
    actionMapBuilder.put(
        DnToDnRequestType.UPDATE_ATTRIBUTE,
        (req, client, handler) ->
            client.updateAttribute((TAttributeUpdateReq) req, (AsyncTSStatusRPCHandler) handler));
  }

  @Override
  protected AsyncRequestRPCHandler<?, DnToDnRequestType, TDataNodeLocation> buildHandler(
      final AsyncRequestContext<?, ?, DnToDnRequestType, TDataNodeLocation> requestContext,
      final int requestId,
      final TDataNodeLocation targetNode) {
    return DataNodeAsyncRequestRPCHandler.createAsyncRPCHandler(
        requestContext, requestId, targetNode);
  }

  /** Check one internal endpoint without retrying or changing the cluster topology. */
  public boolean testConnection(TDataNodeLocation target, long timeoutMs) {
    if (timeoutMs <= 0 || Thread.currentThread().isInterrupted()) {
      return false;
    }
    int id = target.getDataNodeId();
    AsyncRequestContext<Object, TSStatus, DnToDnRequestType, TDataNodeLocation> context =
        new AsyncRequestContext<>(DnToDnRequestType.TEST_CONNECTION, Map.of(id, target));
    context.resetCountDownLatch();
    // Use a single attempt and include the time spent obtaining the client in the wait budget.
    long start = System.nanoTime();
    sendAsyncRequest(context, id, target, 0, timeoutMs);
    try {
      long remaining = TimeUnit.MILLISECONDS.toNanos(timeoutMs) - (System.nanoTime() - start);
      if (!context.getCountDownLatch().await(remaining, TimeUnit.NANOSECONDS)) {
        return false;
      }
      TSStatus status = context.getResponseMap().get(id);
      return status != null && status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  @Override
  protected void adjustClientTimeoutIfNecessary(
      DnToDnRequestType type, AsyncDataNodeInternalServiceClient client, Long timeoutInMs) {
    if (type == DnToDnRequestType.TEST_CONNECTION
        && timeoutInMs != null
        && timeoutInMs > 0
        && (client.getTimeout() <= 0 || timeoutInMs < client.getTimeout())) {
      client.setTimeoutTemporarily(timeoutInMs);
    }
  }

  @Override
  protected void restoreClientTimeoutIfNecessary(AsyncDataNodeInternalServiceClient client) {
    if (client.originalTimeout != -1) {
      client.recoverTimeout();
    }
  }

  private static class ClientPoolHolder {

    private static final DnToDnInternalServiceAsyncRequestManager INSTANCE =
        new DnToDnInternalServiceAsyncRequestManager();

    private ClientPoolHolder() {
      // Empty constructor
    }
  }

  public static DnToDnInternalServiceAsyncRequestManager getInstance() {
    return ClientPoolHolder.INSTANCE;
  }
}
