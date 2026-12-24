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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.commons.pipe.sink.client;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.audit.UserEntity;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferHandshakeV1Req;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferHandshakeV2Req;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_LOAD_BALANCE_ROUND_ROBIN_STRATEGY;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class IoTDBSyncClientManagerTest {

  @Test
  public void testAbortTransfersContinuesWhenClientAbortFails() {
    final TEndPoint firstEndPoint = new TEndPoint("127.0.0.1", 6667);
    final TEndPoint secondEndPoint = new TEndPoint("127.0.0.1", 6668);
    final TestIoTDBSyncClientManager manager =
        new TestIoTDBSyncClientManager(List.of(firstEndPoint, secondEndPoint));
    final IoTDBSyncClient failingClient = mock(IoTDBSyncClient.class);
    final IoTDBSyncClient otherClient = mock(IoTDBSyncClient.class);
    manager.endPoint2ClientAndStatus.get(firstEndPoint).setLeft(failingClient);
    manager.endPoint2ClientAndStatus.get(secondEndPoint).setLeft(otherClient);
    doThrow(new IllegalStateException("abort failed")).when(failingClient).abortTransfer();

    manager.abortTransfers();

    verify(failingClient).abortTransfer();
    verify(otherClient).abortTransfer();
  }

  @Test
  public void testReceiverRuntimeCleanupSkipsUnhealthyEndpointsAndBoundsTimeout() throws Exception {
    final TEndPoint healthyEndPoint = new TEndPoint("127.0.0.1", 6667);
    final TEndPoint unhealthyEndPoint = new TEndPoint("127.0.0.1", 6668);
    final TestIoTDBSyncClientManager manager =
        new TestIoTDBSyncClientManager(List.of(healthyEndPoint, unhealthyEndPoint));
    final IoTDBSyncClient healthyClient = mock(IoTDBSyncClient.class);
    final IoTDBSyncClient unhealthyClient = mock(IoTDBSyncClient.class);
    manager.endPoint2ClientAndStatus.get(healthyEndPoint).setLeft(healthyClient);
    manager.endPoint2ClientAndStatus.get(healthyEndPoint).setRight(true);
    manager.endPoint2ClientAndStatus.get(unhealthyEndPoint).setLeft(unhealthyClient);
    manager.endPoint2ClientAndStatus.get(unhealthyEndPoint).setRight(false);
    manager.cleanupClient = mock(IoTDBSyncClient.class);
    when(manager.cleanupClient.pipeTransfer(any(TPipeTransferReq.class)))
        .thenReturn(
            new TPipeTransferResp()
                .setStatus(new TSStatus().setCode(TSStatusCode.SUCCESS_STATUS.getStatusCode())));

    manager.discardReceiverRuntimeSessions("pipe", 1L);

    Assert.assertEquals(healthyEndPoint, manager.openedEndPoint);
    Assert.assertTrue(manager.connectionTimeoutMs > 0);
    Assert.assertTrue(manager.connectionTimeoutMs <= 1_000);
    verify(manager.cleanupClient).setTimeout(manager.connectionTimeoutMs);
    verify(manager.cleanupClient).pipeTransfer(any(TPipeTransferReq.class));
    verify(unhealthyClient, never()).pipeTransfer(any(TPipeTransferReq.class));
  }

  private static class TestIoTDBSyncClientManager extends IoTDBSyncClientManager {

    private IoTDBSyncClient cleanupClient;
    private TEndPoint openedEndPoint;
    private int connectionTimeoutMs;

    private TestIoTDBSyncClientManager(final List<TEndPoint> endPoints) {
      super(
          endPoints,
          false,
          null,
          null,
          null,
          null,
          false,
          CONNECTOR_LOAD_BALANCE_ROUND_ROBIN_STRATEGY,
          new UserEntity(1L, "user", "localhost"),
          "password",
          false,
          "SYNC",
          false,
          false,
          false);
    }

    @Override
    protected PipeTransferHandshakeV1Req buildHandshakeV1Req() throws IOException {
      return null;
    }

    @Override
    protected PipeTransferHandshakeV2Req buildHandshakeV2Req(final Map<String, String> params)
        throws IOException {
      return null;
    }

    @Override
    protected String getClusterId() {
      return "cluster";
    }

    @Override
    protected IoTDBSyncClient openClient(final TEndPoint endPoint, final int connectionTimeoutMs) {
      openedEndPoint = endPoint;
      this.connectionTimeoutMs = connectionTimeoutMs;
      return cleanupClient;
    }
  }

  @Test
  public void testCloseClearsClientReferences() {
    final TEndPoint endPoint = new TEndPoint("127.0.0.1", 6667);
    final TestIoTDBSyncClientManager manager = new TestIoTDBSyncClientManager(List.of(endPoint));
    manager.endPoint2ClientAndStatus.get(endPoint).setLeft(mock(IoTDBSyncClient.class));

    manager.close();

    Assert.assertTrue(manager.endPoint2ClientAndStatus.isEmpty());
  }
}
