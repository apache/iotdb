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

package org.apache.iotdb.pipe.it.dual.tablemodel.manual.basic;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.sync.SyncConfigNodeIServiceClient;
import org.apache.iotdb.confignode.rpc.thrift.TAlterPipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TCreatePipeReq;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.MultiClusterIT2DualTableManualBasic;
import org.apache.iotdb.pipe.it.dual.tablemodel.TableModelUtils;
import org.apache.iotdb.pipe.it.dual.tablemodel.manual.AbstractPipeTableModelDualManualIT;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;

import static org.apache.iotdb.db.it.utils.TestUtils.executeNonQueryWithRetry;

@RunWith(IoTDBTestRunner.class)
@Category({MultiClusterIT2DualTableManualBasic.class})
public class IoTDBPipeMemoryQueueIT extends AbstractPipeTableModelDualManualIT {

  @Override
  @Before
  public void setUp() {
    super.setUp();
  }

  @Override
  protected void setupConfig() {
    super.setupConfig();
    senderEnv
        .getConfig()
        .getCommonConfig()
        .setPipeMemoryManagementEnabled(true)
        .setIsPipeEnableMemoryCheck(true)
        .setDatanodeMemoryProportion("1000:1000:1000:1000:1000:1000");
    receiverEnv
        .getConfig()
        .getCommonConfig()
        .setPipeMemoryManagementEnabled(true)
        .setIsPipeEnableMemoryCheck(true)
        .setDatanodeMemoryProportion("1000:1000:1000:1000:1000:1000");
  }

  @Test
  public void testPipeMemoryAdmissionAfterStopAlterAndDrop() throws Exception {
    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);
    final Consumer<String> handleFailure =
        ignored -> {
          executeNonQueryWithRetry(senderEnv, "flush");
          executeNonQueryWithRetry(receiverEnv, "flush");
        };

    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      TableModelUtils.createDataBaseAndTable(senderEnv, "memory_queue", "events");

      final Map<String, String> sourceAttributes = new HashMap<>();
      sourceAttributes.put("capture.table", "true");
      sourceAttributes.put("__system.sql-dialect", "table");
      sourceAttributes.put("user", SessionConfig.DEFAULT_USER);

      final Map<String, String> sinkAttributes = new HashMap<>();
      sinkAttributes.put("sink", "iotdb-thrift-sink");
      sinkAttributes.put("sink.batch.enable", "false");
      sinkAttributes.put("sink.ip", receiverDataNode.getIp());
      sinkAttributes.put("sink.port", Integer.toString(receiverDataNode.getPort()));

      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          createPipe(client, "memory_queue_first", sourceAttributes, sinkAttributes).getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client.startPipe("memory_queue_first").getCode());

      TableModelUtils.insertData("memory_queue", "events", 0, 10, senderEnv);
      TableModelUtils.assertCountData("memory_queue", "events", 10, receiverEnv, handleFailure);

      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client.stopPipe("memory_queue_first").getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client
              .alterPipe(
                  new TAlterPipeReq(
                          "memory_queue_first",
                          Collections.emptyMap(),
                          Collections.singletonMap("sink.batch.enable", "true"),
                          false,
                          false)
                      .setExtractorAttributes(Collections.emptyMap())
                      .setIsReplaceAllExtractorAttributes(false)
                      .setIsTableModel(true))
              .getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client.startPipe("memory_queue_first").getCode());
      TableModelUtils.insertData("memory_queue", "events", 10, 20, senderEnv);
      TableModelUtils.assertCountData("memory_queue", "events", 20, receiverEnv, handleFailure);

      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client.stopPipe("memory_queue_first").getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client.dropPipe("memory_queue_first").getCode());

      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          createPipe(client, "memory_queue_second", sourceAttributes, sinkAttributes).getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client.startPipe("memory_queue_second").getCode());
      TableModelUtils.insertData("memory_queue", "events", 20, 30, senderEnv);
      TableModelUtils.assertCountData("memory_queue", "events", 30, receiverEnv, handleFailure);
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client.stopPipe("memory_queue_second").getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client.dropPipe("memory_queue_second").getCode());
    }
  }

  private static TSStatus createPipe(
      final SyncConfigNodeIServiceClient client,
      final String pipeName,
      final Map<String, String> sourceAttributes,
      final Map<String, String> sinkAttributes)
      throws Exception {
    return client.createPipe(
        new TCreatePipeReq(pipeName, sinkAttributes)
            .setExtractorAttributes(sourceAttributes)
            .setProcessorAttributes(Collections.emptyMap()));
  }
}
