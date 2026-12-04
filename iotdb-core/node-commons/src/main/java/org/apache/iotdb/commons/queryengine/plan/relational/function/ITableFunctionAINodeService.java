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

package org.apache.iotdb.commons.queryengine.plan.relational.function;

import org.apache.iotdb.ainode.rpc.thrift.TForecastReq;
import org.apache.iotdb.ainode.rpc.thrift.TForecastResp;

public interface ITableFunctionAINodeService {

  int DEFAULT_MAX_INPUT_LENGTH = 2880;

  default int getMaxInputLength() {
    return DEFAULT_MAX_INPUT_LENGTH;
  }

  TForecastResp forecast(TForecastReq req);

  default TForecastResp forecast(
      TForecastReq req, long deadlineMillis, ForecastCancellation cancellation) {
    return forecast(req);
  }

  final class ForecastCancellation {
    private boolean cancelled;
    private Runnable invalidate;

    public synchronized boolean isCancelled() {
      return cancelled;
    }

    public synchronized boolean register(Runnable invalidate) {
      if (cancelled) {
        return false;
      }
      this.invalidate = invalidate;
      return true;
    }

    public synchronized void unregister() {
      invalidate = null;
    }

    public synchronized void cancel() {
      cancelled = true;
      if (invalidate != null) {
        invalidate.run();
        invalidate = null;
      }
    }
  }
}
