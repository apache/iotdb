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

package org.apache.iotdb.confignode.client.sync;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.sync.SyncDataNodeInternalServiceClient;
import org.apache.iotdb.confignode.i18n.ConfigNodeMessages;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;

import java.lang.reflect.Field;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class CnToDnSyncRequestTypeExtensionTest {

  @Test
  public void testExtensionRequestIsDispatchedThroughBorrowedClient() throws Exception {
    SyncDataNodeClientPool clientPool = SyncDataNodeClientPool.getInstance();
    Field clientManagerField = SyncDataNodeClientPool.class.getDeclaredField("clientManager");
    clientManagerField.setAccessible(true);
    Object originalClientManager = clientManagerField.get(clientPool);
    @SuppressWarnings("unchecked")
    IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> clientManager =
        mock(IClientManager.class);
    SyncDataNodeInternalServiceClient client = mock(SyncDataNodeInternalServiceClient.class);
    TEndPoint endPoint = new TEndPoint("127.0.0.1", 10730);
    when(clientManager.borrowClient(endPoint)).thenReturn(client);
    Object request = new Object();
    Object response = new Object();
    AtomicInteger invocations = new AtomicInteger();
    CnToDnSyncRequestTypeExtension requestType =
        new CnToDnSyncRequestTypeExtension(
            "TEST_EXTENSION",
            (req, borrowedClient) -> {
              invocations.incrementAndGet();
              assertSame(request, req);
              assertSame(client, borrowedClient);
              return response;
            });

    try {
      clientManagerField.set(clientPool, clientManager);

      Object actual =
          clientPool.sendSyncRequestToDataNodeWithGivenRetry(endPoint, request, requestType, 2);

      assertSame(response, actual);
      assertEquals(1, invocations.get());
      verify(clientManager).borrowClient(endPoint);
      verify(client).close();
    } finally {
      clientManagerField.set(clientPool, originalClientManager);
    }
  }

  @Test
  public void testExtensionRequestFailureReturnsRetryErrorStatus() throws Exception {
    SyncDataNodeClientPool clientPool = SyncDataNodeClientPool.getInstance();
    Field clientManagerField = SyncDataNodeClientPool.class.getDeclaredField("clientManager");
    clientManagerField.setAccessible(true);
    Object originalClientManager = clientManagerField.get(clientPool);
    @SuppressWarnings("unchecked")
    IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> clientManager =
        mock(IClientManager.class);
    SyncDataNodeInternalServiceClient client = mock(SyncDataNodeInternalServiceClient.class);
    TEndPoint endPoint = new TEndPoint("127.0.0.1", 10730);
    when(clientManager.borrowClient(endPoint)).thenReturn(client);
    CnToDnSyncRequestTypeExtension requestType =
        new CnToDnSyncRequestTypeExtension(
            "FAILING_EXTENSION",
            (req, borrowedClient) -> {
              throw new IllegalStateException("boom");
            });

    try {
      clientManagerField.set(clientPool, clientManager);

      Object actual =
          clientPool.sendSyncRequestToDataNodeWithGivenRetry(
              endPoint, new Object(), requestType, 1);

      assertEquals(TSStatus.class, actual.getClass());
      TSStatus status = (TSStatus) actual;
      assertEquals(TSStatusCode.INTERNAL_REQUEST_RETRY_ERROR.getStatusCode(), status.getCode());
      assertEquals(ConfigNodeMessages.ALL_RETRY_FAILED_DUE_TO + "boom", status.getMessage());
      assertEquals("FAILING_EXTENSION", requestType.toString());
    } finally {
      clientManagerField.set(clientPool, originalClientManager);
    }
  }

  @Test
  public void testExtensionRequestTypeRejectsNullFields() {
    assertThrows(
        NullPointerException.class,
        () -> new CnToDnSyncRequestTypeExtension(null, (req, client) -> null));
    assertThrows(
        NullPointerException.class, () -> new CnToDnSyncRequestTypeExtension("TEST", null));
  }
}
