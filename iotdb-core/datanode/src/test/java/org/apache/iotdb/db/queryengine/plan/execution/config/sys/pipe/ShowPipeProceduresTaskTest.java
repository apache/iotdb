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

package org.apache.iotdb.db.queryengine.plan.execution.config.sys.pipe;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.confignode.rpc.thrift.TPipeProcedureInfo;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeProceduresResp;
import org.apache.iotdb.db.queryengine.plan.execution.config.ConfigTaskResult;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.SettableFuture;
import org.apache.tsfile.enums.TSDataType;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.concurrent.ExecutionException;

public class ShowPipeProceduresTaskTest {

  @Test
  public void testProcedureIdIsInt64() throws Exception {
    final long id = 1L << 40;
    final TPipeProcedureInfo info =
        new TPipeProcedureInfo(id, "CREATE_PIPE", "QUEUED", "WAITING_FOR_PROCEDURE_WORKER")
            .setPipeName("p");
    final SettableFuture<ConfigTaskResult> future = SettableFuture.create();
    ShowPipeProceduresTask.buildTSBlock(
        new TShowPipeProceduresResp(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
            .setPipeProcedureInfoList(Collections.singletonList(info)),
        future);
    final ConfigTaskResult result = future.get();
    Assert.assertEquals(TSDataType.INT64, result.getResultSetHeader().getRespDataTypes().get(1));
    Assert.assertEquals(id, result.getResultSet().getColumn(1).getLong(0));
  }

  @Test
  public void testConfigNodeErrorWithoutProcedureList() {
    final TSStatus status =
        new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode())
            .setMessage("Consensus read failed");
    final SettableFuture<ConfigTaskResult> future = SettableFuture.create();
    ShowPipeProceduresTask.buildTSBlock(new TShowPipeProceduresResp(status), future);
    final Throwable cause = Assert.assertThrows(ExecutionException.class, future::get).getCause();
    Assert.assertTrue(cause instanceof IoTDBException);
    Assert.assertEquals(status.getCode(), ((IoTDBException) cause).getErrorCode());
    Assert.assertEquals(status.getMessage(), cause.getMessage());
  }
}
