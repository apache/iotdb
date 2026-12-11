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

package org.apache.iotdb.db.queryengine.plan.execution.config.metadata;

import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.path.PathPatternUtil;
import org.apache.iotdb.commons.schema.column.ColumnHeader;
import org.apache.iotdb.commons.schema.column.ColumnHeaderConstant;
import org.apache.iotdb.commons.trigger.TriggerInformation;
import org.apache.iotdb.commons.trigger.service.TriggerExecutableManager;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeader;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeaderFactory;
import org.apache.iotdb.db.queryengine.plan.execution.config.ConfigTaskResult;
import org.apache.iotdb.db.queryengine.plan.execution.config.IConfigTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.executor.IConfigTaskExecutor;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.SettableFuture;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.utils.Binary;

import java.io.File;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static org.apache.iotdb.db.queryengine.plan.execution.config.metadata.relational.ShowCreateTableTask.getString;

public class ShowCreateTriggerTask implements IConfigTask {

  private final String triggerName;

  public ShowCreateTriggerTask(String triggerName) {
    this.triggerName = triggerName;
  }

  @Override
  public ListenableFuture<ConfigTaskResult> execute(IConfigTaskExecutor configTaskExecutor)
      throws InterruptedException {
    return configTaskExecutor.showCreateTrigger(triggerName);
  }

  public static void buildTsBlock(
      TriggerInformation triggerInformation, SettableFuture<ConfigTaskResult> future) {
    List<TSDataType> outputDataTypes =
        ColumnHeaderConstant.showCreateTriggerColumnHeaders.stream()
            .map(ColumnHeader::getColumnType)
            .collect(Collectors.toList());
    TsBlockBuilder builder = new TsBlockBuilder(outputDataTypes);
    builder.getTimeColumnBuilder().writeLong(0L);
    builder
        .getColumnBuilder(0)
        .writeBinary(new Binary(triggerInformation.getTriggerName(), TSFileConfig.STRING_CHARSET));
    builder
        .getColumnBuilder(1)
        .writeBinary(
            new Binary(getShowCreateTriggerSQL(triggerInformation), TSFileConfig.STRING_CHARSET));
    builder.declarePosition();

    DatasetHeader datasetHeader = DatasetHeaderFactory.getShowCreateTriggerColumnHeader();
    future.set(new ConfigTaskResult(TSStatusCode.SUCCESS_STATUS, builder.build(), datasetHeader));
  }

  public static String getShowCreateTriggerSQL(TriggerInformation triggerInformation) {
    // The URI is based on this DataNode's local installation path.
    String jarUri =
        triggerInformation.isUsingURI()
            ? new File(
                    TriggerExecutableManager.getInstance()
                        .getFileStringUnderInstallByName(triggerInformation.getJarName()))
                .toURI()
                .toString()
            : null;
    return getShowCreateTriggerSQL(triggerInformation, jarUri);
  }

  static String getShowCreateTriggerSQL(TriggerInformation triggerInformation, String jarUri) {
    StringBuilder builder =
        new StringBuilder("CREATE ")
            .append(triggerInformation.isStateful() ? "STATEFUL" : "STATELESS")
            .append(" TRIGGER ")
            .append(ShowCreateFunctionTask.quoteTreeIdentifier(triggerInformation.getTriggerName()))
            .append(" ")
            .append(triggerInformation.getEvent().toString().replace('_', ' '))
            .append(" ON ")
            .append(quotePathPattern(triggerInformation.getPathPattern()))
            .append(" AS ")
            .append(getString(triggerInformation.getClassName()));
    if (triggerInformation.isUsingURI()) {
      builder.append(" USING URI ").append(getString(jarUri));
    }

    Map<String, String> attributes = triggerInformation.getAttributes();
    if (attributes != null && !attributes.isEmpty()) {
      builder.append(" WITH (");
      boolean first = true;
      for (Map.Entry<String, String> entry : new TreeMap<>(attributes).entrySet()) {
        if (!first) {
          builder.append(", ");
        }
        builder
            .append(ShowCreateFunctionTask.quoteTreeIdentifier(entry.getKey()))
            .append("=")
            .append(getString(isSensitiveAttribute(entry.getKey()) ? "******" : entry.getValue()));
        first = false;
      }
      builder.append(")");
    }
    return builder.toString();
  }

  private static boolean isSensitiveAttribute(String key) {
    String reducedKey = PipeParameters.KeyReducer.reduce(key);
    return PipeParameters.ValueHider.isHiddenKey(key)
        || "username".equalsIgnoreCase(reducedKey)
        || "encrypted_password".equalsIgnoreCase(reducedKey)
        || "encrypted-password".equalsIgnoreCase(reducedKey)
        || "encryptedPassword".equalsIgnoreCase(reducedKey);
  }

  private static String quotePathPattern(PartialPath pathPattern) {
    String[] nodes = pathPattern.getNodes();
    StringBuilder builder = new StringBuilder(nodes[0]);
    for (int i = 1; i < nodes.length; i++) {
      String node = nodes[i];
      builder
          .append('.')
          .append(
              PathPatternUtil.hasWildcard(node) || (node.startsWith("`") && node.endsWith("`"))
                  ? node
                  : ShowCreateFunctionTask.quoteTreeIdentifier(node));
    }
    return builder.toString();
  }
}
