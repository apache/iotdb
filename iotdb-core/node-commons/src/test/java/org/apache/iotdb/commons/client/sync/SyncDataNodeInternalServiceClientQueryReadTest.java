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

package org.apache.iotdb.commons.client.sync;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.mpp.rpc.thrift.TPinQueryReadReq;
import org.apache.iotdb.mpp.rpc.thrift.TPinQueryReadResp;
import org.apache.iotdb.mpp.rpc.thrift.TUnpinQueryReadReq;
import org.apache.iotdb.mpp.rpc.thrift.TUnpinQueryReadResp;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;
import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

public class SyncDataNodeInternalServiceClientQueryReadTest {

  private static final TConsensusGroupId REGION_ID =
      new TConsensusGroupId(TConsensusGroupType.DataRegion, 1);

  @Test
  public void testPinQueryReadBuildsRequestAndRestoresTimeout() throws Exception {
    SyncDataNodeInternalServiceClient client = mockClientWithTimeouts();
    List<Integer> timeoutChanges = recordTimeoutChanges(client, 100);
    TSStatus expected = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    doAnswer(invocation -> new TPinQueryReadResp(expected))
        .when(client)
        .pinQueryRead(any(TPinQueryReadReq.class));

    TSStatus actual = client.pinQueryRead(REGION_ID, "pin-1", 1500L, 5000L);

    assertEquals(expected, actual);
    ArgumentCaptor<TPinQueryReadReq> requestCaptor =
        ArgumentCaptor.forClass(TPinQueryReadReq.class);
    verify(client).pinQueryRead(requestCaptor.capture());
    TPinQueryReadReq request = requestCaptor.getValue();
    assertEquals(REGION_ID, request.getRegionId());
    assertEquals("pin-1", request.getPinId());
    assertEquals(1500L, request.getWaitMs());
    assertEquals(5000L, request.getTtlMs());
    assertEquals(Arrays.asList(2500, 100), timeoutChanges);
  }

  @Test
  public void testRenewQueryReadUsesRenewWaitMarker() throws Exception {
    SyncDataNodeInternalServiceClient client = mockClientWithTimeouts();
    List<Integer> timeoutChanges = recordTimeoutChanges(client, 100);
    TSStatus expected = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    java.util.concurrent.atomic.AtomicReference<TPinQueryReadReq> capturedRequest =
        new java.util.concurrent.atomic.AtomicReference<>();
    doAnswer(
            invocation -> {
              capturedRequest.set(invocation.getArgument(0));
              return new TPinQueryReadResp(expected);
            })
        .when(client)
        .pinQueryRead(any(TPinQueryReadReq.class));

    TSStatus actual = client.renewQueryRead(REGION_ID, "pin-1", 5000L);

    assertEquals(expected, actual);
    assertEquals(
        SyncDataNodeInternalServiceClient.RENEW_QUERY_READ_PIN, capturedRequest.get().getWaitMs());
    assertEquals(5000L, capturedRequest.get().getTtlMs());
    assertEquals(Arrays.asList(1000, 100), timeoutChanges);
  }

  @Test
  public void testUnpinQueryReadBuildsRequest() throws Exception {
    SyncDataNodeInternalServiceClient client = mockClientWithTimeouts();
    TSStatus expected = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    doAnswer(invocation -> new TUnpinQueryReadResp(expected))
        .when(client)
        .unpinQueryRead(any(TUnpinQueryReadReq.class));

    TSStatus actual = client.unpinQueryRead(REGION_ID, "pin-1");

    assertEquals(expected, actual);
    ArgumentCaptor<TUnpinQueryReadReq> requestCaptor =
        ArgumentCaptor.forClass(TUnpinQueryReadReq.class);
    verify(client).unpinQueryRead(requestCaptor.capture());
    assertEquals(REGION_ID, requestCaptor.getValue().getRegionId());
    assertEquals("pin-1", requestCaptor.getValue().getPinId());
  }

  @Test
  public void testLargeWaitUsesMaximumTimeout() throws Exception {
    SyncDataNodeInternalServiceClient client = mockClientWithTimeouts();
    List<Integer> timeoutChanges = recordTimeoutChanges(client, 100);
    doAnswer(invocation -> new TPinQueryReadResp(new TSStatus(0)))
        .when(client)
        .pinQueryRead(any(TPinQueryReadReq.class));

    client.pinQueryRead(REGION_ID, "pin-1", (long) Integer.MAX_VALUE - 1000L, 5000L);

    assertEquals(Arrays.asList(Integer.MAX_VALUE, 100), timeoutChanges);
  }

  private static SyncDataNodeInternalServiceClient mockClientWithTimeouts() throws Exception {
    SyncDataNodeInternalServiceClient client =
        mock(SyncDataNodeInternalServiceClient.class, CALLS_REAL_METHODS);
    doAnswer(invocation -> null).when(client).setTimeout(anyInt());
    return client;
  }

  private static List<Integer> recordTimeoutChanges(
      SyncDataNodeInternalServiceClient client, int initialTimeout) throws Exception {
    List<Integer> timeouts = new ArrayList<>();
    doReturn(initialTimeout).when(client).getTimeout();
    doAnswer(
            invocation -> {
              timeouts.add(invocation.getArgument(0));
              return null;
            })
        .when(client)
        .setTimeout(anyInt());
    return timeouts;
  }
}
