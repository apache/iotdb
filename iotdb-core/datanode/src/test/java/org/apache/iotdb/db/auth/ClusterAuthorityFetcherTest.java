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

package org.apache.iotdb.db.auth;

import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.confignode.rpc.thrift.TPermissionInfoResp;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;

public class ClusterAuthorityFetcherTest {

  @Test
  public void testSuccessfulResponseReturnsPartialDeniedIndexes() {
    final TPermissionInfoResp response =
        new TPermissionInfoResp()
            .setStatus(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS))
            .setFailPos(Arrays.asList(0, 2));

    Assert.assertEquals(
        Arrays.asList(0, 2), ClusterAuthorityFetcher.getDeniedPathIndexes(response, 3));
  }

  @Test
  public void testPermissionDenialReturnsAllDeniedIndexes() {
    final TPermissionInfoResp response =
        new TPermissionInfoResp()
            .setStatus(RpcUtils.getStatus(TSStatusCode.NO_PERMISSION))
            .setFailPos(Collections.emptyList());

    Assert.assertEquals(
        Arrays.asList(0, 1, 2), ClusterAuthorityFetcher.getDeniedPathIndexes(response, 3));
  }

  @Test
  public void testPermissionLookupFailureIsPropagated() {
    final TPermissionInfoResp response =
        new TPermissionInfoResp()
            .setStatus(RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR));

    Assert.assertThrows(
        IoTDBRuntimeException.class,
        () -> ClusterAuthorityFetcher.getDeniedPathIndexes(response, 2));
  }

  @Test
  public void testSuccessfulResponseReturnsDeniedIndexes() {
    final TPermissionInfoResp response =
        new TPermissionInfoResp()
            .setStatus(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS))
            .setFailPos(Collections.emptyList());

    Assert.assertEquals(
        Collections.emptyList(), ClusterAuthorityFetcher.getDeniedPathIndexes(response, 2));
  }

  @Test
  public void testMissingResponseStatusIsPropagated() {
    Assert.assertThrows(
        IoTDBRuntimeException.class,
        () -> ClusterAuthorityFetcher.getDeniedPathIndexes(new TPermissionInfoResp(), 2));
  }
}
