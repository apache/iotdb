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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.db.queryengine.plan.execution.config.metadata.template;

import org.apache.iotdb.commons.schema.column.ColumnHeader;
import org.apache.iotdb.commons.schema.column.ColumnHeaderConstant;
import org.apache.iotdb.commons.schema.template.Template;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeader;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeaderFactory;
import org.apache.iotdb.db.queryengine.plan.execution.config.ConfigTaskResult;
import org.apache.iotdb.db.queryengine.plan.execution.config.IConfigTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.executor.IConfigTaskExecutor;
import org.apache.iotdb.db.queryengine.plan.execution.config.metadata.ShowCreateFunctionTask;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.template.ShowCreateSchemaTemplateStatement;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.SettableFuture;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.write.schema.IMeasurementSchema;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

public class ShowCreateSchemaTemplateTask implements IConfigTask {

  private final ShowCreateSchemaTemplateStatement statement;

  public ShowCreateSchemaTemplateTask(ShowCreateSchemaTemplateStatement statement) {
    this.statement = statement;
  }

  @Override
  public ListenableFuture<ConfigTaskResult> execute(IConfigTaskExecutor configTaskExecutor)
      throws InterruptedException {
    return configTaskExecutor.showCreateSchemaTemplate(statement);
  }

  public static void buildTsBlock(Template template, SettableFuture<ConfigTaskResult> future) {
    List<TSDataType> outputDataTypes =
        ColumnHeaderConstant.showCreateDeviceTemplateColumnHeaders.stream()
            .map(ColumnHeader::getColumnType)
            .collect(Collectors.toList());
    TsBlockBuilder builder = new TsBlockBuilder(outputDataTypes);
    if (template != null) {
      builder.getTimeColumnBuilder().writeLong(0L);
      builder
          .getColumnBuilder(0)
          .writeBinary(new Binary(template.getName(), TSFileConfig.STRING_CHARSET));
      builder
          .getColumnBuilder(1)
          .writeBinary(
              new Binary(getShowCreateSchemaTemplateSQL(template), TSFileConfig.STRING_CHARSET));
      builder.declarePosition();
    }
    DatasetHeader datasetHeader = DatasetHeaderFactory.getShowCreateDeviceTemplateHeader();
    future.set(new ConfigTaskResult(TSStatusCode.SUCCESS_STATUS, builder.build(), datasetHeader));
  }

  public static String getShowCreateSchemaTemplateSQL(Template template) {
    StringBuilder builder =
        new StringBuilder("CREATE DEVICE TEMPLATE ")
            .append(quoteTreeIdentifier(template.getName()));
    if (template.isDirectAligned()) {
      builder.append(" ALIGNED");
    }
    Map<String, IMeasurementSchema> schemaMap = new TreeMap<>(template.getSchemaMap());
    if (!schemaMap.isEmpty()) {
      builder.append(" (");
      boolean first = true;
      for (Map.Entry<String, IMeasurementSchema> entry : schemaMap.entrySet()) {
        if (!first) {
          builder.append(", ");
        }
        IMeasurementSchema schema = entry.getValue();
        builder
            .append(quoteTreeIdentifier(entry.getKey()))
            .append(" ")
            .append(schema.getType().name())
            .append(" ENCODING=")
            .append(schema.getEncodingType().name())
            .append(" COMPRESSOR=")
            .append(schema.getCompressor().name());
        first = false;
      }
      builder.append(")");
    }
    return builder.toString();
  }

  private static String quoteTreeIdentifier(String identifier) {
    if (identifier.startsWith("`") && identifier.endsWith("`")) {
      return identifier;
    }
    return ShowCreateFunctionTask.quoteTreeIdentifier(identifier);
  }
}
