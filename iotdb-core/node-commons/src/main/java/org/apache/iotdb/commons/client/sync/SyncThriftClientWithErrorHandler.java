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

import org.apache.iotdb.commons.client.ThriftClient;
import org.apache.iotdb.commons.i18n.ClientMessages;

import org.apache.thrift.TException;

/** Handles failures at the Thrift wire boundary, before a partial frame can be reused. */
public final class SyncThriftClientWithErrorHandler {
  private SyncThriftClientWithErrorHandler() {}

  @FunctionalInterface
  public interface ThriftCall {
    void execute() throws TException;
  }

  public static void executeThriftCall(ThriftClient client, String method, ThriftCall call)
      throws TException {
    try {
      call.execute();
    } catch (TException | RuntimeException cause) {
      // Keep the original transport exception as the cause for callers inspecting frame errors.
      TException failure =
          new TException(
              String.format(ClientMessages.ERROR_IN_CALLING_METHOD, method, cause.getMessage()),
              cause);
      ThriftClient.resolveException(failure, client);
      throw failure;
    }
  }
}
