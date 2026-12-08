/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.rest.protocol.filter;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.rest.protocol.model.ExecutionStatus;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;

import jakarta.ws.rs.core.Response;

import static org.junit.Assert.assertEquals;

public class AuthorizationFilterTest {

  @Test
  public void testUnavailableBackendReturnsServiceUnavailable() {
    final TSStatus status =
        new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode())
            .setMessage("ConfigNode unavailable");

    try (final Response response = AuthorizationFilter.loginFailureResponse(status)) {
      final ExecutionStatus body = (ExecutionStatus) response.getEntity();
      assertEquals(Response.Status.SERVICE_UNAVAILABLE.getStatusCode(), response.getStatus());
      assertEquals(Integer.valueOf(status.getCode()), body.getCode());
      assertEquals(status.getMessage(), body.getMessage());
    }
  }

  @Test
  public void testMissingUserReturnsGenericUnauthorizedResponse() {
    final TSStatus status = new TSStatus(TSStatusCode.USER_NOT_EXIST.getStatusCode());

    try (final Response response = AuthorizationFilter.loginFailureResponse(status)) {
      final ExecutionStatus body = (ExecutionStatus) response.getEntity();
      assertEquals(Response.Status.UNAUTHORIZED.getStatusCode(), response.getStatus());
      assertEquals(
          Integer.valueOf(TSStatusCode.WRONG_LOGIN_PASSWORD.getStatusCode()), body.getCode());
    }
  }
}
