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

package org.apache.iotdb.confignode.procedure.impl.subscription.topic;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.subscription.meta.topic.TopicMeta;
import org.apache.iotdb.confignode.client.async.DataNodeTransportFailureUtils;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.load.LoadManager;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;
import org.apache.iotdb.confignode.procedure.store.ProcedureFactory;
import org.apache.iotdb.confignode.rpc.thrift.TCreateTopicReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushTopicMetaResp;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.subscription.exception.SubscriptionException;

import org.apache.tsfile.utils.PublicBAOS;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.DataOutputStream;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class CreateTopicProcedureTest {
  @Test
  public void serializeDeserializeTest() {
    PublicBAOS byteArrayOutputStream = new PublicBAOS();
    DataOutputStream outputStream = new DataOutputStream(byteArrayOutputStream);

    Map<String, String> topicAttributes = new HashMap<>();
    topicAttributes.put("path", "root.db.**");

    CreateTopicProcedure proc =
        new CreateTopicProcedure(
            new TCreateTopicReq("test_topic").setTopicAttributes(topicAttributes));

    try {
      proc.serialize(outputStream);
      ByteBuffer buffer =
          ByteBuffer.wrap(byteArrayOutputStream.getBuf(), 0, byteArrayOutputStream.size());
      CreateTopicProcedure proc2 =
          (CreateTopicProcedure) ProcedureFactory.getInstance().create(buffer);

      assertEquals(proc, proc2);
    } catch (Exception e) {
      fail();
    }
  }

  @Test
  public void executeFromOperateOnDataNodesShouldIgnoreOfflineTransportFailure() throws Exception {
    final CreateTopicProcedure procedure = createTopicProcedure();
    final ConfigNodeProcedureEnv env = mockEnvWithNodeStatus(NodeStatus.Unknown);
    Mockito.when(env.pushSingleTopicMetaToDataNodes(Mockito.any(ByteBuffer.class)))
        .thenReturn(
            Map.of(
                1,
                new TPushTopicMetaResp(transportFailureStatus("Connection refused")),
                2,
                new TPushTopicMetaResp(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))));

    procedure.executeFromOperateOnDataNodes(env);
  }

  @Test
  public void executeFromOperateOnDataNodesShouldNotIgnoreOtherFailures() throws Exception {
    assertCreateTopicPushFailure(
        NodeStatus.Unknown,
        new TSStatus(TSStatusCode.TOPIC_PUSH_META_ERROR.getStatusCode())
            .setMessage("metadata rejected"));
    assertCreateTopicPushFailure(NodeStatus.Running, transportFailureStatus("Connection refused"));
  }

  private static void assertCreateTopicPushFailure(
      final NodeStatus nodeStatus, final TSStatus failedStatus) throws Exception {
    final CreateTopicProcedure procedure = createTopicProcedure();
    final ConfigNodeProcedureEnv env = mockEnvWithNodeStatus(nodeStatus);
    Mockito.when(env.pushSingleTopicMetaToDataNodes(Mockito.any(ByteBuffer.class)))
        .thenReturn(Collections.singletonMap(1, new TPushTopicMetaResp(failedStatus)));

    try {
      procedure.executeFromOperateOnDataNodes(env);
      fail("Expected the topic push failure to be reported");
    } catch (SubscriptionException e) {
      assertTrue(e.getMessage().contains(failedStatus.getMessage()));
    }
  }

  private static CreateTopicProcedure createTopicProcedure() throws Exception {
    final CreateTopicProcedure procedure = new CreateTopicProcedure();
    final Field topicMetaField = CreateTopicProcedure.class.getDeclaredField("topicMeta");
    topicMetaField.setAccessible(true);
    topicMetaField.set(procedure, new TopicMeta("topic", 1, Collections.emptyMap()));
    return procedure;
  }

  private static ConfigNodeProcedureEnv mockEnvWithNodeStatus(final NodeStatus nodeStatus) {
    final ConfigNodeProcedureEnv env = Mockito.mock(ConfigNodeProcedureEnv.class);
    final ConfigManager configManager = Mockito.mock(ConfigManager.class);
    final LoadManager loadManager = Mockito.mock(LoadManager.class);
    Mockito.when(env.getConfigManager()).thenReturn(configManager);
    Mockito.when(configManager.getLoadManager()).thenReturn(loadManager);
    Mockito.when(loadManager.getNodeStatus(1)).thenReturn(nodeStatus);
    return env;
  }

  private static TSStatus transportFailureStatus(final String message) {
    return DataNodeTransportFailureUtils.markTransportFailure(
        new TSStatus(TSStatusCode.TOPIC_PUSH_META_ERROR.getStatusCode()).setMessage(message));
  }
}
