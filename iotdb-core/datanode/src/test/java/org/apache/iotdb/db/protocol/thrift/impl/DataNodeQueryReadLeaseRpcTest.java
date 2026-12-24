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

package org.apache.iotdb.db.protocol.thrift.impl;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.commons.client.sync.SyncDataNodeInternalServiceClient;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.service.DataNode.DataNodeContext;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.IQueryReadLeaseHandler;
import org.apache.iotdb.db.storageengine.dataregion.QueryReadLeaseHandlers;
import org.apache.iotdb.mpp.rpc.thrift.TPinQueryReadReq;
import org.apache.iotdb.mpp.rpc.thrift.TPinQueryReadResp;
import org.apache.iotdb.mpp.rpc.thrift.TUnpinQueryReadReq;
import org.apache.iotdb.mpp.rpc.thrift.TUnpinQueryReadResp;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.lang.reflect.Field;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

public class DataNodeQueryReadLeaseRpcTest {

  private static final int REGION_ID = 1;
  private static final int MISSING_REGION_ID = 2;
  private static final String PIN_ID = "pin-1";

  private static int previousDataNodeId;

  private DataNodeInternalRPCServiceImpl service;
  private DataRegion region;
  private IQueryReadLeaseHandler handler;

  @BeforeClass
  public static void setUpBeforeClass() {
    previousDataNodeId = IoTDBDescriptor.getInstance().getConfig().getDataNodeId();
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(0);
  }

  @AfterClass
  public static void tearDownAfterClass() {
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(previousDataNodeId);
  }

  @Before
  public void setUp() throws Exception {
    QueryReadLeaseHandlers.clearHandler();
    service = new DataNodeInternalRPCServiceImpl(mock(DataNodeContext.class));
    StorageEngine storageEngine = mock(StorageEngine.class);
    Field storageEngineField =
        DataNodeInternalRPCServiceImpl.class.getDeclaredField("storageEngine");
    storageEngineField.setAccessible(true);
    storageEngineField.set(service, storageEngine);
    region = mock(DataRegion.class);
    when(storageEngine.getDataRegion(new DataRegionId(REGION_ID))).thenReturn(region);
    handler = mock(IQueryReadLeaseHandler.class);
  }

  @After
  public void tearDown() {
    QueryReadLeaseHandlers.clearHandler();
  }

  @Test
  public void testPinRejectsInvalidRequest() {
    assertStatus(
        TSStatusCode.REGION_NOT_EXIST, service.pinQueryRead((TPinQueryReadReq) null).getStatus());

    TPinQueryReadReq schemaRegionRequest = pinRequest();
    schemaRegionRequest.setRegionId(
        new TConsensusGroupId(TConsensusGroupType.SchemaRegion, REGION_ID));
    assertStatus(
        TSStatusCode.REGION_NOT_EXIST, service.pinQueryRead(schemaRegionRequest).getStatus());

    TPinQueryReadReq emptyPin = pinRequest();
    emptyPin.setPinId("");
    assertStatus(TSStatusCode.ILLEGAL_PARAMETER, service.pinQueryRead(emptyPin).getStatus());

    TPinQueryReadReq waitTooSmall = pinRequest();
    waitTooSmall.setWaitMs(SyncDataNodeInternalServiceClient.RENEW_QUERY_READ_PIN - 1);
    assertStatus(TSStatusCode.ILLEGAL_PARAMETER, service.pinQueryRead(waitTooSmall).getStatus());

    TPinQueryReadReq zeroTtl = pinRequest();
    zeroTtl.setTtlMs(0);
    assertStatus(TSStatusCode.ILLEGAL_PARAMETER, service.pinQueryRead(zeroTtl).getStatus());
  }

  @Test
  public void testUnpinRejectsInvalidRequest() {
    assertStatus(
        TSStatusCode.REGION_NOT_EXIST,
        service.unpinQueryRead((TUnpinQueryReadReq) null).getStatus());

    TUnpinQueryReadReq schemaRegionRequest = unpinRequest();
    schemaRegionRequest.setRegionId(
        new TConsensusGroupId(TConsensusGroupType.SchemaRegion, REGION_ID));
    assertStatus(
        TSStatusCode.REGION_NOT_EXIST, service.unpinQueryRead(schemaRegionRequest).getStatus());

    TUnpinQueryReadReq emptyPin = unpinRequest();
    emptyPin.setPinId("");
    assertStatus(TSStatusCode.ILLEGAL_PARAMETER, service.unpinQueryRead(emptyPin).getStatus());
  }

  @Test
  public void testPinAndUnpinFailWhenLeaseHandlerIsNotEnabled() {
    TPinQueryReadResp pinResponse = service.pinQueryRead(pinRequest());
    assertStatus(TSStatusCode.UNSUPPORTED_OPERATION, pinResponse.getStatus());
    assertEquals(
        DataNodeQueryMessages.EXCEPTION_QUERY_READ_LEASE_IS_NOT_ENABLED_ON_THIS_DATANODE_39385D6D,
        pinResponse.getStatus().getMessage());

    TUnpinQueryReadResp unpinResponse = service.unpinQueryRead(unpinRequest());
    assertStatus(TSStatusCode.UNSUPPORTED_OPERATION, unpinResponse.getStatus());
    assertEquals(
        DataNodeQueryMessages.EXCEPTION_QUERY_READ_LEASE_IS_NOT_ENABLED_ON_THIS_DATANODE_39385D6D,
        unpinResponse.getStatus().getMessage());
    verifyNoMoreInteractions(region);
  }

  @Test
  public void testRegisteredHandlerHandlesValidatedRequests() {
    when(handler.tryPin(region, PIN_ID, 50L, 1000L)).thenReturn(true);
    QueryReadLeaseHandlers.registerHandler(handler);
    IllegalStateException duplicate =
        assertThrows(
            IllegalStateException.class, () -> QueryReadLeaseHandlers.registerHandler(handler));
    assertEquals(
        DataNodeQueryMessages.EXCEPTION_QUERY_READ_LEASE_HANDLER_IS_ALREADY_REGISTERED_74A744D8,
        duplicate.getMessage());

    TPinQueryReadResp pinResponse = service.pinQueryRead(pinRequest());
    assertStatus(TSStatusCode.SUCCESS_STATUS, pinResponse.getStatus());
    verify(handler).tryPin(region, PIN_ID, 50L, 1000L);

    TUnpinQueryReadResp unpinResponse = service.unpinQueryRead(unpinRequest());
    assertStatus(TSStatusCode.SUCCESS_STATUS, unpinResponse.getStatus());
    verify(handler).unpin(region, PIN_ID);
  }

  @Test
  public void testRenewAndTimeoutResponses() {
    when(handler.renew(region, PIN_ID, 1000L)).thenReturn(false);
    QueryReadLeaseHandlers.registerHandler(handler);

    TPinQueryReadReq renewRequest = pinRequest();
    renewRequest.setWaitMs(SyncDataNodeInternalServiceClient.RENEW_QUERY_READ_PIN);
    TPinQueryReadResp renewResponse = service.pinQueryRead(renewRequest);
    assertStatus(TSStatusCode.QUERY_TIMEOUT, renewResponse.getStatus());
    assertEquals(
        String.format(
            DataNodeQueryMessages
                .EXCEPTION_QUERY_READ_LEASE_TIMED_OUT_FOR_REGION_ARG_WITH_PIN_ARG_3C03684B,
            REGION_ID,
            PIN_ID),
        renewResponse.getStatus().getMessage());
    verify(handler).renew(region, PIN_ID, 1000L);

    when(handler.tryPin(region, PIN_ID, 0L, 1000L)).thenReturn(false);
    TPinQueryReadReq timeoutRequest = pinRequest();
    timeoutRequest.setWaitMs(0L);
    TPinQueryReadResp timeoutResponse = service.pinQueryRead(timeoutRequest);
    assertStatus(TSStatusCode.QUERY_TIMEOUT, timeoutResponse.getStatus());
    assertEquals(
        String.format(
            DataNodeQueryMessages
                .EXCEPTION_QUERY_READ_LEASE_TIMED_OUT_FOR_REGION_ARG_WITH_PIN_ARG_3C03684B,
            REGION_ID,
            PIN_ID),
        timeoutResponse.getStatus().getMessage());
  }

  @Test
  public void testMissingRegionReturnsRegionNotExist() {
    QueryReadLeaseHandlers.registerHandler(handler);

    TPinQueryReadReq pinRequest = pinRequest();
    pinRequest.setRegionId(
        new TConsensusGroupId(TConsensusGroupType.DataRegion, MISSING_REGION_ID));
    assertStatus(TSStatusCode.REGION_NOT_EXIST, service.pinQueryRead(pinRequest).getStatus());

    TUnpinQueryReadReq unpinRequest = unpinRequest();
    unpinRequest.setRegionId(
        new TConsensusGroupId(TConsensusGroupType.DataRegion, MISSING_REGION_ID));
    assertStatus(TSStatusCode.REGION_NOT_EXIST, service.unpinQueryRead(unpinRequest).getStatus());

    verifyNoMoreInteractions(handler);
  }

  private static TPinQueryReadReq pinRequest() {
    return new TPinQueryReadReq()
        .setRegionId(new TConsensusGroupId(TConsensusGroupType.DataRegion, REGION_ID))
        .setPinId(PIN_ID)
        .setWaitMs(50L)
        .setTtlMs(1000L);
  }

  private static TUnpinQueryReadReq unpinRequest() {
    return new TUnpinQueryReadReq()
        .setRegionId(new TConsensusGroupId(TConsensusGroupType.DataRegion, REGION_ID))
        .setPinId(PIN_ID);
  }

  private static void assertStatus(
      TSStatusCode expected, org.apache.iotdb.common.rpc.thrift.TSStatus actual) {
    assertEquals(expected.getStatusCode(), actual.getCode());
  }
}
