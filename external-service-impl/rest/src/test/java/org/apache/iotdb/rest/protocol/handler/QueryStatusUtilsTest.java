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

package org.apache.iotdb.rest.protocol.handler;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;

public class QueryStatusUtilsTest {

  @Test
  public void testSuccessAndRedirectionDoNotFailCleanup() {
    assertNull(
        QueryStatusUtils.getFailureForCleanup(
            new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode())));
    assertNull(
        QueryStatusUtils.getFailureForCleanup(
            new TSStatus(TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode())));
  }

  @Test
  public void testCleanupRetainsOriginalFailureStatus() {
    TSStatus status =
        new TSStatus(TSStatusCode.QUERY_PROCESS_ERROR.getStatusCode()).setMessage("query failed");
    IoTDBException failure = QueryStatusUtils.getFailureForCleanup(status);
    assertSame(status, failure.getStatus());
    assertEquals(status.getCode(), failure.getErrorCode());
    assertEquals(status.getMessage(), failure.getMessage());
  }

  @Test
  public void testFailureWithoutMessageStillFailsCleanup() {
    TSStatus status = new TSStatus(TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());
    assertSame(status, QueryStatusUtils.getFailureForCleanup(status).getStatus());
  }
}
