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

package org.apache.iotdb.confignode.procedure.impl.subscription.consumer.runtime;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.confignode.client.async.DataNodeTransportFailureUtils;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.load.LoadManager;
import org.apache.iotdb.confignode.manager.subscription.SubscriptionManager;
import org.apache.iotdb.confignode.manager.subscription.SubscriptionReadyDataNodeTracker;
import org.apache.iotdb.confignode.persistence.subscription.SubscriptionInfo;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;
import org.apache.iotdb.confignode.procedure.store.ProcedureFactory;
import org.apache.iotdb.mpp.rpc.thrift.TPushConsumerGroupMetaResp;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.subscription.exception.SubscriptionException;

import org.apache.tsfile.utils.PublicBAOS;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.DataOutputStream;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ConsumerGroupMetaSyncProcedureTest {

  @Test
  public void serializeDeserializeTest() {
    final PublicBAOS byteArrayOutputStream = new PublicBAOS();
    final DataOutputStream outputStream = new DataOutputStream(byteArrayOutputStream);

    final ConsumerGroupMetaSyncProcedure proc1 = new ConsumerGroupMetaSyncProcedure();

    try {
      proc1.serialize(outputStream);
      ByteBuffer buffer =
          ByteBuffer.wrap(byteArrayOutputStream.getBuf(), 0, byteArrayOutputStream.size());

      final ConsumerGroupMetaSyncProcedure proc2 =
          (ConsumerGroupMetaSyncProcedure) ProcedureFactory.getInstance().create(buffer);

      assertEquals(proc1, proc2);
    } catch (Exception e) {
      fail();
    }
  }

  @Test
  public void executeFromOperateOnDataNodesShouldIgnoreOfflineTransportFailure() throws Exception {
    final ConsumerGroupMetaSyncProcedure procedure = createProcedure();
    final ConfigNodeProcedureEnv env = mockEnvWithNodeStatus(NodeStatus.Unknown);
    Mockito.when(env.pushAllConsumerGroupMetaToDataNodesBestEffort(Mockito.anyList()))
        .thenReturn(
            Map.of(
                1, new TPushConsumerGroupMetaResp(transportFailureStatus("Connection refused")),
                2,
                    new TPushConsumerGroupMetaResp(
                        new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))));

    procedure.executeFromOperateOnDataNodes(env);
  }

  @Test
  public void executeFromOperateOnDataNodesShouldNotIgnoreOtherFailures() throws Exception {
    assertPushFailure(NodeStatus.Running, transportFailureStatus("Connection refused"));
    assertPushFailure(
        NodeStatus.Unknown,
        new TSStatus(TSStatusCode.CONSUMER_PUSH_META_ERROR.getStatusCode())
            .setMessage("metadata rejected"));
  }

  private static void assertPushFailure(final NodeStatus nodeStatus, final TSStatus failedStatus)
      throws Exception {
    final ConsumerGroupMetaSyncProcedure procedure = createProcedure();
    final ConfigNodeProcedureEnv env = mockEnvWithNodeStatus(nodeStatus);
    Mockito.when(env.pushAllConsumerGroupMetaToDataNodesBestEffort(Mockito.anyList()))
        .thenReturn(Collections.singletonMap(1, new TPushConsumerGroupMetaResp(failedStatus)));

    try {
      procedure.executeFromOperateOnDataNodes(env);
      fail("Expected the consumer group metadata push failure to be reported");
    } catch (SubscriptionException e) {
      assertTrue(e.getMessage().contains(failedStatus.getMessage()));
    }
  }

  private static ConsumerGroupMetaSyncProcedure createProcedure() {
    return new ConsumerGroupMetaSyncProcedure() {
      {
        subscriptionInfo = new AtomicReference<>(new SubscriptionInfo());
      }
    };
  }

  private static ConfigNodeProcedureEnv mockEnvWithNodeStatus(final NodeStatus nodeStatus) {
    final ConfigNodeProcedureEnv env = Mockito.mock(ConfigNodeProcedureEnv.class);
    final ConfigManager configManager = Mockito.mock(ConfigManager.class);
    final LoadManager loadManager = Mockito.mock(LoadManager.class);
    final SubscriptionManager subscriptionManager = Mockito.mock(SubscriptionManager.class);
    final SubscriptionReadyDataNodeTracker readyDataNodeTracker =
        Mockito.mock(SubscriptionReadyDataNodeTracker.class);
    Mockito.when(env.getConfigManager()).thenReturn(configManager);
    Mockito.when(configManager.getLoadManager()).thenReturn(loadManager);
    Mockito.when(loadManager.getNodeStatus(1)).thenReturn(nodeStatus);
    Mockito.when(configManager.getSubscriptionManager()).thenReturn(subscriptionManager);
    Mockito.when(subscriptionManager.getSubscriptionReadyDataNodeTracker())
        .thenReturn(readyDataNodeTracker);
    return env;
  }

  private static TSStatus transportFailureStatus(final String message) {
    return DataNodeTransportFailureUtils.markTransportFailure(
        new TSStatus(TSStatusCode.CONSUMER_PUSH_META_ERROR.getStatusCode()).setMessage(message));
  }
}
