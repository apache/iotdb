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

package org.apache.iotdb.db.protocol.client.an;

import org.apache.iotdb.ainode.rpc.thrift.TForecastReq;
import org.apache.iotdb.ainode.rpc.thrift.TForecastResp;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.queryengine.plan.relational.function.ITableFunctionAINodeService;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.ainode.AINodeConnectionException;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;

import org.apache.thrift.TException;

import java.util.HashMap;
import java.util.Map;

public class DataNodeTableFunctionAINodeService implements ITableFunctionAINodeService {

  private static final IClientManager<Integer, AINodeClient> CLIENT_MANAGER =
      AINodeClientManager.getInstance();

  public static final DataNodeTableFunctionAINodeService INSTANCE =
      new DataNodeTableFunctionAINodeService();

  private DataNodeTableFunctionAINodeService() {}

  @Override
  public int getMaxInputLength() {
    return IoTDBDescriptor.getInstance().getConfig().getAINodeMaxInputLength();
  }

  @Override
  public TForecastResp forecast(TForecastReq req) {
    try (AINodeClient client =
        CLIENT_MANAGER.borrowClient(AINodeClientManager.AINODE_ID_PLACEHOLDER)) {
      return client.forecast(req);
    } catch (ClientManagerException | TException e) {
      throw new AINodeConnectionException(e);
    }
  }

  @Override
  public TForecastResp forecast(
      TForecastReq req, long deadlineMillis, ForecastCancellation cancellation) {
    try {
      remainingTimeoutMillis(deadlineMillis, cancellation);
      try (AINodeClient client =
          CLIENT_MANAGER.borrowClient(AINodeClientManager.AINODE_ID_PLACEHOLDER)) {
        if (!cancellation.register(client::invalidate)) {
          throw inferenceCancelled();
        }
        try {
          long remainingMillis = remainingTimeoutMillis(deadlineMillis, cancellation);
          if (deadlineMillis > 0) {
            Map<String, String> options =
                req.isSetOptions() ? new HashMap<>(req.getOptions()) : new HashMap<>();
            options.put(AINodeClient.INFERENCE_TIMEOUT_OPTION, Long.toString(remainingMillis));
            req.setOptions(options);
          }
          return client.forecast(req);
        } finally {
          cancellation.unregister();
        }
      }
    } catch (ClientManagerException | TException e) {
      throw new AINodeConnectionException(e);
    }
  }

  private static long remainingTimeoutMillis(long deadlineMillis, ForecastCancellation cancellation)
      throws TException {
    long remaining =
        deadlineMillis > 0 ? deadlineMillis - System.currentTimeMillis() : Long.MAX_VALUE;
    if (remaining <= 0 || cancellation.isCancelled() || Thread.currentThread().isInterrupted()) {
      throw inferenceCancelled();
    }
    return remaining;
  }

  private static TException inferenceCancelled() {
    return new TException(
        DataNodeMiscMessages
            .EXCEPTION_INFERENCE_QUERY_DEADLINE_EXCEEDED_OR_QUERY_WAS_CANCELLED_8AA7D05C);
  }
}
