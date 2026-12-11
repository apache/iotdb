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

package org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational;

import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.schema.column.ColumnHeader;
import org.apache.iotdb.commons.schema.column.ColumnHeaderConstant;
import org.apache.iotdb.confignode.rpc.thrift.TDatabaseInfo;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeader;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeaderFactory;
import org.apache.iotdb.db.queryengine.plan.execution.config.ConfigTaskResult;
import org.apache.iotdb.db.queryengine.plan.execution.config.IConfigTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.executor.IConfigTaskExecutor;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ShowCreateFunctionTask;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.SettableFuture;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.utils.Binary;

import java.util.List;
import java.util.stream.Collectors;

public class ShowCreateDatabaseTask implements IConfigTask {

  private final String database;

  public ShowCreateDatabaseTask(final String database) {
    this.database = database;
  }

  @Override
  public ListenableFuture<ConfigTaskResult> execute(final IConfigTaskExecutor configTaskExecutor)
      throws InterruptedException {
    return configTaskExecutor.showCreateDatabase(database);
  }

  public static void buildTsBlock(
      final TDatabaseInfo databaseInfo,
      final String createSql,
      final SettableFuture<ConfigTaskResult> future) {
    final List<TSDataType> outputDataTypes =
        ColumnHeaderConstant.showCreateDatabaseColumnHeaders.stream()
            .map(ColumnHeader::getColumnType)
            .collect(Collectors.toList());

    final TsBlockBuilder builder = new TsBlockBuilder(outputDataTypes);
    builder.getTimeColumnBuilder().writeLong(0L);
    builder
        .getColumnBuilder(0)
        .writeBinary(new Binary(databaseInfo.getName(), TSFileConfig.STRING_CHARSET));
    builder.getColumnBuilder(1).writeBinary(new Binary(createSql, TSFileConfig.STRING_CHARSET));
    builder.declarePosition();

    final DatasetHeader datasetHeader = DatasetHeaderFactory.getShowCreateDatabaseColumnHeader();
    future.set(new ConfigTaskResult(TSStatusCode.SUCCESS_STATUS, builder.build(), datasetHeader));
  }

  public static String getShowCreateDatabaseSQL(final TDatabaseInfo databaseInfo) {
    return new StringBuilder("CREATE DATABASE ")
        .append(ShowCreateTableTask.getIdentifier(databaseInfo.getName()))
        .append(" WITH (ttl=")
        .append(
            databaseInfo.getTTL() == Long.MAX_VALUE
                ? ShowCreateTableTask.getString(IoTDBConstant.TTL_INFINITE)
                : databaseInfo.getTTL())
        .append(",time_partition_interval=")
        .append(databaseInfo.getTimePartitionInterval())
        .append(",max_schema_region_group_num=")
        .append(databaseInfo.getMaxSchemaRegionNum())
        .append(",max_data_region_group_num=")
        .append(databaseInfo.getMaxDataRegionNum())
        .append(")")
        .toString();
  }

  public static String getShowCreateTreeDatabaseSQL(
      final TDatabaseInfo databaseInfo,
      final List<String> pathNodes,
      final boolean canSetMaxSchemaRegionGroupNum,
      final boolean canSetMaxDataRegionGroupNum) {
    final StringBuilder builder = new StringBuilder("CREATE DATABASE ").append(pathNodes.get(0));
    for (int i = 1; i < pathNodes.size(); i++) {
      final String node = pathNodes.get(i);
      builder
          .append('.')
          .append(
              node.startsWith("`") && node.endsWith("`")
                  ? node
                  : ShowCreateFunctionTask.quoteTreeIdentifier(node));
    }
    builder
        .append(" WITH TTL=")
        .append(databaseInfo.getTTL())
        .append(", TIME_PARTITION_INTERVAL=")
        .append(databaseInfo.getTimePartitionInterval());
    if (canSetMaxSchemaRegionGroupNum) {
      builder.append(", MAX_SCHEMA_REGION_GROUP_NUM=").append(databaseInfo.getMaxSchemaRegionNum());
    }
    if (canSetMaxDataRegionGroupNum) {
      builder.append(", MAX_DATA_REGION_GROUP_NUM=").append(databaseInfo.getMaxDataRegionNum());
    }
    if (databaseInfo.isSetNeedLastCache()) {
      builder.append(", NEED_LAST_CACHE=").append(databaseInfo.isNeedLastCache());
    }
    return builder.toString();
  }
}
