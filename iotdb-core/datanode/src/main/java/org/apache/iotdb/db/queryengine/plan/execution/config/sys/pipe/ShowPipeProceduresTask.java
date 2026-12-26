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

import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.schema.column.ColumnHeader;
import org.apache.iotdb.commons.schema.column.ColumnHeaderConstant;
import org.apache.iotdb.confignode.rpc.thrift.TPipeProcedureInfo;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeProceduresResp;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeader;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeaderFactory;
import org.apache.iotdb.db.queryengine.plan.execution.config.ConfigTaskResult;
import org.apache.iotdb.db.queryengine.plan.execution.config.IConfigTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.executor.IConfigTaskExecutor;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.SettableFuture;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.utils.BytesUtils;

import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

public class ShowPipeProceduresTask implements IConfigTask {
  private final String userName;

  public ShowPipeProceduresTask(final String userName) {
    this.userName = userName;
  }

  @Override
  public ListenableFuture<ConfigTaskResult> execute(final IConfigTaskExecutor configTaskExecutor)
      throws InterruptedException {
    return configTaskExecutor.showPipeProcedures(userName);
  }

  public static void buildTSBlock(
      final TShowPipeProceduresResp response, final SettableFuture<ConfigTaskResult> future) {
    if (response.getStatus().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      future.setException(new IoTDBException(response.getStatus()));
      return;
    }
    final List<TPipeProcedureInfo> pipeProcedureInfoList =
        response.isSetPipeProcedureInfoList()
            ? response.getPipeProcedureInfoList()
            : Collections.emptyList();
    final List<TSDataType> outputDataTypes =
        ColumnHeaderConstant.showPipeProceduresColumnHeaders.stream()
            .map(ColumnHeader::getColumnType)
            .collect(Collectors.toList());
    final TsBlockBuilder builder = new TsBlockBuilder(outputDataTypes);
    for (final TPipeProcedureInfo procedure : pipeProcedureInfoList) {
      builder.getTimeColumnBuilder().writeLong(0L);
      if (procedure.isSetPipeName()) {
        builder.getColumnBuilder(0).writeBinary(BytesUtils.valueOf(procedure.getPipeName()));
      } else {
        builder.getColumnBuilder(0).appendNull();
      }
      builder.getColumnBuilder(1).writeLong(procedure.getProcedureId());
      builder.getColumnBuilder(2).writeBinary(BytesUtils.valueOf(procedure.getOperation()));
      builder.getColumnBuilder(3).writeBinary(BytesUtils.valueOf(procedure.getState()));
      builder.getColumnBuilder(4).writeBinary(BytesUtils.valueOf(procedure.getProgress()));
      if (procedure.isSetErrorMessage()) {
        builder.getColumnBuilder(5).writeBinary(BytesUtils.valueOf(procedure.getErrorMessage()));
      } else {
        builder.getColumnBuilder(5).appendNull();
      }
      builder.declarePosition();
    }
    final DatasetHeader datasetHeader = DatasetHeaderFactory.getShowPipeProceduresHeader();
    future.set(new ConfigTaskResult(TSStatusCode.SUCCESS_STATUS, builder.build(), datasetHeader));
  }
}
