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

package org.apache.iotdb.db.subscription.receiver;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.consensus.ConfigRegionId;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.subscription.config.SubscriptionConfig;
import org.apache.iotdb.commons.subscription.meta.consumer.ConsumerGroupMeta;
import org.apache.iotdb.commons.subscription.meta.consumer.ConsumerMeta;
import org.apache.iotdb.commons.subscription.meta.topic.TopicMeta;
import org.apache.iotdb.confignode.rpc.thrift.TSubscribeReq;
import org.apache.iotdb.confignode.rpc.thrift.TUnsubscribeReq;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.protocol.client.ConfigNodeClient;
import org.apache.iotdb.db.protocol.client.ConfigNodeInfo;
import org.apache.iotdb.db.protocol.thrift.impl.DataNodeInternalRPCServiceImpl;
import org.apache.iotdb.db.service.DataNode.DataNodeContext;
import org.apache.iotdb.db.subscription.agent.SubscriptionAgent;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.subscription.config.ConsumerConfig;
import org.apache.iotdb.rpc.subscription.config.ConsumerConstant;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;
import org.apache.iotdb.rpc.subscription.payload.poll.SubscriptionCommitContext;
import org.apache.iotdb.rpc.subscription.payload.request.PipeSubscribeCloseReq;
import org.apache.iotdb.rpc.subscription.payload.request.PipeSubscribeHandshakeReq;
import org.apache.iotdb.rpc.subscription.payload.request.PipeSubscribeRequestType;
import org.apache.iotdb.rpc.subscription.payload.request.PipeSubscribeRequestVersion;
import org.apache.iotdb.rpc.subscription.payload.request.PipeSubscribeSliceReqBuilder;
import org.apache.iotdb.rpc.subscription.payload.request.SubscriptionHeartbeatReq;
import org.apache.iotdb.service.rpc.thrift.TPipeSubscribeReq;
import org.apache.iotdb.service.rpc.thrift.TPipeSubscribeResp;

import org.junit.Assert;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

public class SubscriptionReceiverV1Test {

  @Test
  public void testHandleTimeoutKeepsRecentlyActiveConsumer() throws Exception {
    final SubscriptionReceiverV1 receiver = new SubscriptionReceiverV1();
    final ConsumerConfig consumerConfig = createConsumerConfig(1_000L);

    setField(receiver, "sharedConsumerConfig", consumerConfig);
    setField(receiver, "lastActivityTimeMs", System.currentTimeMillis() - 1_000L);

    receiver.handleTimeout();

    Assert.assertSame(consumerConfig, getField(receiver, "sharedConsumerConfig"));
    Assert.assertFalse((boolean) getField(receiver, "consumerInvalidated"));
  }

  @Test
  public void testHandleTimeoutKeepsConsumerOnRemovingNode() throws Exception {
    assertRetiringNodeKeepsConsumer(NodeStatus.Removing, false);
  }

  @Test
  public void testHandleTimeoutKeepsConsumerOnStoppingNode() throws Exception {
    assertRetiringNodeKeepsConsumer(NodeStatus.ReadOnly, true);
  }

  private void assertRetiringNodeKeepsConsumer(final NodeStatus status, final boolean stopping)
      throws Exception {
    final AtomicLong closeAttemptCount = new AtomicLong();
    final SubscriptionReceiverV1 receiver =
        new SubscriptionReceiverV1() {
          @Override
          void closeConsumer(final ConsumerConfig consumerConfig) {
            closeAttemptCount.incrementAndGet();
          }
        };
    final ConsumerConfig consumerConfig = createConsumerConfig(1_000L);
    setField(receiver, "sharedConsumerConfig", consumerConfig);
    final long timeoutMs = invokeCalculateConsumerInactivityTimeoutMs(receiver, consumerConfig);
    setField(receiver, "lastActivityTimeMs", System.currentTimeMillis() - timeoutMs - 1L);

    final CommonConfig commonConfig = CommonDescriptor.getInstance().getConfig();
    final NodeStatus originalStatus = commonConfig.getNodeStatus();
    final String originalReason = commonConfig.getStatusReason();
    final boolean originalStopping = commonConfig.isStopping();
    try {
      commonConfig.setNodeStatus(status);
      commonConfig.setStopping(stopping);
      receiver.handleTimeout();

      Assert.assertEquals(
          "Retiring a node must not unsubscribe a live consumer", 0L, closeAttemptCount.get());
      Assert.assertSame(consumerConfig, getField(receiver, "sharedConsumerConfig"));
      Assert.assertTrue(receiver.hasActiveConsumer());

      // A failed removal can restore this node. Normal inactivity cleanup must still work then,
      // including on a read-only node that is not stopping.
      commonConfig.setNodeStatus(NodeStatus.ReadOnly);
      commonConfig.setStopping(false);
      receiver.handleTimeout();
      Assert.assertEquals(0L, closeAttemptCount.get());
      Assert.assertTrue(receiver.hasActiveConsumer());

      // Endpoint discovery may lag behind rollback. Only a new request can establish a fresh
      // inactivity deadline on this node.
      final ConsumerGroupMeta consumerGroupMeta =
          new ConsumerGroupMeta(
              consumerConfig.getConsumerGroupId(),
              System.currentTimeMillis(),
              new ConsumerMeta(
                  consumerConfig.getConsumerId(),
                  System.currentTimeMillis(),
                  consumerConfig.getAttribute()));
      Assert.assertNull(
          SubscriptionAgent.consumer().handleSingleConsumerGroupMetaChanges(consumerGroupMeta));
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          receiver
              .handle(PipeSubscribeHandshakeReq.toTPipeSubscribeReq(consumerConfig))
              .getStatus()
              .getCode());
      receiver.handleTimeout();
      Assert.assertEquals(0L, closeAttemptCount.get());

      setField(receiver, "lastActivityTimeMs", System.currentTimeMillis() - timeoutMs - 1L);
      receiver.handleTimeout();
      Assert.assertEquals(1L, closeAttemptCount.get());
      Assert.assertFalse(receiver.hasActiveConsumer());
    } finally {
      SubscriptionAgent.consumer().handleDropConsumerGroup(consumerConfig.getConsumerGroupId());
      commonConfig.setNodeStatusWithReason(originalStatus, originalReason);
      commonConfig.setStopping(originalStopping);
    }
  }

  @Test
  public void testHandleExitRetiresTimeoutStateOnRetiringNode() throws Exception {
    assertExitRetiresTimeoutState(false, false);
  }

  @Test
  public void testHandleTimeoutRetiresPreviouslyDisconnectedConsumer() throws Exception {
    assertExitRetiresTimeoutState(true, false);
  }

  @Test
  public void testHandleExitRetiresTimeoutStateAfterRemovalRollback() throws Exception {
    assertExitRetiresTimeoutState(false, true);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testRemovalRollbackRetiresConsumerWithoutTimeoutTick() throws Exception {
    final CommonConfig commonConfig = CommonDescriptor.getInstance().getConfig();
    final NodeStatus originalStatus = commonConfig.getNodeStatus();
    final String originalReason = commonConfig.getStatusReason();
    final boolean originalStopping = commonConfig.isStopping();
    final int originalDataNodeId = IoTDBDescriptor.getInstance().getConfig().getDataNodeId();
    try {
      // Coordinator requires a registered DataNode ID when the internal RPC service initializes.
      IoTDBDescriptor.getInstance().getConfig().setDataNodeId(0);
      final DataNodeInternalRPCServiceImpl service =
          new DataNodeInternalRPCServiceImpl(Mockito.mock(DataNodeContext.class));
      for (final boolean exitBeforeRemoval : new boolean[] {false, true}) {
        commonConfig.setNodeStatus(NodeStatus.Running);
        commonConfig.setStopping(false);
        final AtomicLong closeAttemptCount = new AtomicLong();
        final SubscriptionReceiverV1 receiver =
            new SubscriptionReceiverV1() {
              @Override
              void closeConsumer(final ConsumerConfig consumerConfig) {
                closeAttemptCount.incrementAndGet();
              }
            };
        final ConsumerConfig consumerConfig = createConsumerConfig(1_000L);
        setField(receiver, "sharedConsumerConfig", consumerConfig);
        ((ThreadLocal<ConsumerConfig>) getField(receiver, "consumerConfigThreadLocal"))
            .set(consumerConfig);
        final long timeoutMs = invokeCalculateConsumerInactivityTimeoutMs(receiver, consumerConfig);
        setField(receiver, "lastActivityTimeMs", System.currentTimeMillis() - timeoutMs - 1L);
        if (exitBeforeRemoval) {
          receiver.handleExit();
        }
        // The entire Removing interval can fall between two scheduled timeout checks and between
        // requests. A delayed transport-exit callback may only run after the removal rolls back.
        Assert.assertEquals(
            TSStatusCode.SUCCESS_STATUS.getStatusCode(),
            service.setSystemStatus(NodeStatus.Removing.getStatus()).getCode());
        Assert.assertEquals(
            TSStatusCode.SUCCESS_STATUS.getStatusCode(),
            service.setSystemStatus(NodeStatus.Running.getStatus()).getCode());
        if (!exitBeforeRemoval) {
          receiver.handleExit();
        }
        receiver.handleTimeout();

        Assert.assertEquals(0L, closeAttemptCount.get());
        Assert.assertFalse(receiver.hasActiveConsumer());
      }
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setDataNodeId(originalDataNodeId);
      commonConfig.setNodeStatusWithReason(originalStatus, originalReason);
      commonConfig.setStopping(originalStopping);
    }
  }

  @SuppressWarnings("unchecked")
  private void assertExitRetiresTimeoutState(
      final boolean exitBeforeRetirement, final boolean restoreBeforeExit) throws Exception {
    final CommonConfig commonConfig = CommonDescriptor.getInstance().getConfig();
    final NodeStatus originalStatus = commonConfig.getNodeStatus();
    final String originalReason = commonConfig.getStatusReason();
    final boolean originalStopping = commonConfig.isStopping();
    try {
      for (final boolean stopping : new boolean[] {false, true}) {
        commonConfig.setNodeStatus(NodeStatus.Running);
        commonConfig.setStopping(false);
        final AtomicLong closeAttemptCount = new AtomicLong();
        final SubscriptionReceiverV1 receiver =
            new SubscriptionReceiverV1() {
              @Override
              void closeConsumer(final ConsumerConfig consumerConfig) {
                closeAttemptCount.incrementAndGet();
              }
            };
        final ConsumerConfig consumerConfig = createConsumerConfig(1_000L);
        setField(receiver, "sharedConsumerConfig", consumerConfig);
        ((ThreadLocal<ConsumerConfig>) getField(receiver, "consumerConfigThreadLocal"))
            .set(consumerConfig);
        final long timeoutMs = invokeCalculateConsumerInactivityTimeoutMs(receiver, consumerConfig);
        setField(receiver, "lastActivityTimeMs", System.currentTimeMillis() - timeoutMs - 1L);

        if (exitBeforeRetirement) {
          receiver.handleExit();
          Assert.assertTrue(receiver.hasActiveConsumer());
        }
        commonConfig.setNodeStatus(stopping ? NodeStatus.ReadOnly : NodeStatus.Removing);
        commonConfig.setStopping(stopping);
        receiver.handleTimeout();
        if (restoreBeforeExit) {
          commonConfig.setNodeStatus(NodeStatus.ReadOnly);
          commonConfig.setStopping(false);
        }
        if (!exitBeforeRetirement) {
          receiver.handleExit();
        }

        Assert.assertFalse(receiver.hasActiveConsumer());
        Assert.assertNull(
            ((ThreadLocal<ConsumerConfig>) getField(receiver, "consumerConfigThreadLocal")).get());
        commonConfig.setNodeStatus(NodeStatus.ReadOnly);
        commonConfig.setStopping(false);
        receiver.handleTimeout();
        Assert.assertEquals(0L, closeAttemptCount.get());
      }
    } finally {
      commonConfig.setNodeStatusWithReason(originalStatus, originalReason);
      commonConfig.setStopping(originalStopping);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testExplicitCloseStillWorksOnRetiringNode() throws Exception {
    final CommonConfig commonConfig = CommonDescriptor.getInstance().getConfig();
    final NodeStatus originalStatus = commonConfig.getNodeStatus();
    final String originalReason = commonConfig.getStatusReason();
    final boolean originalStopping = commonConfig.isStopping();
    try {
      for (final boolean stopping : new boolean[] {false, true}) {
        final AtomicLong closeAttemptCount = new AtomicLong();
        final SubscriptionReceiverV1 receiver =
            new SubscriptionReceiverV1() {
              @Override
              void closeConsumer(final ConsumerConfig consumerConfig) {
                closeAttemptCount.incrementAndGet();
              }
            };
        final ConsumerConfig consumerConfig = createConsumerConfig(1_000L);
        setField(receiver, "sharedConsumerConfig", consumerConfig);
        ((ThreadLocal<ConsumerConfig>) getField(receiver, "consumerConfigThreadLocal"))
            .set(consumerConfig);
        final long timeoutMs = invokeCalculateConsumerInactivityTimeoutMs(receiver, consumerConfig);
        setField(receiver, "lastActivityTimeMs", System.currentTimeMillis() - timeoutMs - 1L);
        commonConfig.setNodeStatus(stopping ? NodeStatus.ReadOnly : NodeStatus.Removing);
        commonConfig.setStopping(stopping);
        receiver.handleTimeout();

        Assert.assertEquals(
            TSStatusCode.SUCCESS_STATUS.getStatusCode(),
            receiver.handle(PipeSubscribeCloseReq.toTPipeSubscribeReq()).getStatus().getCode());
        Assert.assertEquals(1L, closeAttemptCount.get());
        Assert.assertFalse(receiver.hasActiveConsumer());
      }
    } finally {
      commonConfig.setNodeStatusWithReason(originalStatus, originalReason);
      commonConfig.setStopping(originalStopping);
    }
  }

  @Test
  public void testHandleTimeoutSkipsConsumerWithInFlightRequests() throws Exception {
    final SubscriptionReceiverV1 receiver = new SubscriptionReceiverV1();
    final ConsumerConfig consumerConfig = createConsumerConfig(1_000L);

    setField(receiver, "sharedConsumerConfig", consumerConfig);
    setField(receiver, "lastActivityTimeMs", System.currentTimeMillis() - 15_000L);
    ((AtomicLong) getField(receiver, "inFlightRequestCount")).set(1L);

    receiver.handleTimeout();

    Assert.assertSame(consumerConfig, getField(receiver, "sharedConsumerConfig"));
    Assert.assertFalse((boolean) getField(receiver, "consumerInvalidated"));
  }

  @Test
  public void testHandleTimeoutRetriesAfterInFlightRequestCompletes() throws Exception {
    final AtomicLong closeAttemptCount = new AtomicLong();
    final SubscriptionReceiverV1 receiver =
        new SubscriptionReceiverV1() {
          @Override
          void closeConsumer(final ConsumerConfig consumerConfig) {
            closeAttemptCount.incrementAndGet();
          }
        };
    final ConsumerConfig consumerConfig = createConsumerConfig(1_000L);
    setField(receiver, "sharedConsumerConfig", consumerConfig);
    final long timeoutMs = invokeCalculateConsumerInactivityTimeoutMs(receiver, consumerConfig);
    setField(receiver, "lastActivityTimeMs", System.currentTimeMillis() - timeoutMs - 1L);
    final AtomicLong inFlightRequestCount = (AtomicLong) getField(receiver, "inFlightRequestCount");

    inFlightRequestCount.set(1L);
    receiver.handleTimeout();

    Assert.assertEquals(0L, closeAttemptCount.get());
    Assert.assertSame(consumerConfig, getField(receiver, "sharedConsumerConfig"));

    inFlightRequestCount.set(0L);
    receiver.handleTimeout();

    Assert.assertEquals(1L, closeAttemptCount.get());
    Assert.assertNull(getField(receiver, "sharedConsumerConfig"));
    Assert.assertTrue((boolean) getField(receiver, "consumerInvalidated"));
  }

  @Test
  public void testHandleTimeoutRetriesAfterCleanupFailure() throws Exception {
    final AtomicLong closeAttemptCount = new AtomicLong();
    final SubscriptionReceiverV1 receiver =
        new SubscriptionReceiverV1() {
          @Override
          void closeConsumer(final ConsumerConfig consumerConfig) {
            closeAttemptCount.incrementAndGet();
            throw new RuntimeException("expected cleanup failure");
          }
        };
    final ConsumerConfig consumerConfig = createConsumerConfig(1_000L);
    setField(receiver, "sharedConsumerConfig", consumerConfig);
    final long timeoutMs = invokeCalculateConsumerInactivityTimeoutMs(receiver, consumerConfig);
    setField(receiver, "lastActivityTimeMs", System.currentTimeMillis() - timeoutMs - 1L);

    receiver.handleTimeout();
    receiver.handleTimeout();

    Assert.assertEquals(2L, closeAttemptCount.get());
    Assert.assertSame(consumerConfig, getField(receiver, "sharedConsumerConfig"));
    Assert.assertFalse((boolean) getField(receiver, "consumerInvalidated"));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testHandleExitKeepsSharedConsumerStateForTimeoutCleanup() throws Exception {
    final AtomicLong releaseCount = new AtomicLong();
    final SubscriptionReceiverV1 receiver =
        new SubscriptionReceiverV1() {
          @Override
          protected int releaseInFlightEvents(final ConsumerConfig consumerConfig) {
            releaseCount.incrementAndGet();
            return 1;
          }
        };
    final ConsumerConfig consumerConfig = createConsumerConfig(1_000L);
    setField(receiver, "sharedConsumerConfig", consumerConfig);
    final ThreadLocal<ConsumerConfig> consumerConfigThreadLocal =
        (ThreadLocal<ConsumerConfig>) getField(receiver, "consumerConfigThreadLocal");
    consumerConfigThreadLocal.set(consumerConfig);

    receiver.handleExit();

    Assert.assertSame(consumerConfig, getField(receiver, "sharedConsumerConfig"));
    Assert.assertFalse((boolean) getField(receiver, "consumerInvalidated"));
    Assert.assertTrue(receiver.hasActiveConsumer());
    Assert.assertNull(consumerConfigThreadLocal.get());
    Assert.assertEquals(1L, releaseCount.get());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testHandleExitClearsThreadLocalStateAfterInvalidation() throws Exception {
    final AtomicLong releaseCount = new AtomicLong();
    final SubscriptionReceiverV1 receiver =
        new SubscriptionReceiverV1() {
          @Override
          protected int releaseInFlightEvents(final ConsumerConfig consumerConfig) {
            releaseCount.incrementAndGet();
            return 1;
          }
        };
    final ConsumerConfig consumerConfig = createConsumerConfig(1_000L);
    setField(receiver, "sharedConsumerConfig", consumerConfig);
    final ThreadLocal<ConsumerConfig> consumerConfigThreadLocal =
        (ThreadLocal<ConsumerConfig>) getField(receiver, "consumerConfigThreadLocal");
    consumerConfigThreadLocal.set(consumerConfig);

    receiver.invalidateConsumer();
    receiver.handleExit();

    Assert.assertFalse(receiver.hasActiveConsumer());
    Assert.assertTrue((boolean) getField(receiver, "consumerInvalidated"));
    Assert.assertNull(consumerConfigThreadLocal.get());
    Assert.assertEquals(0L, releaseCount.get());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testHandleExitSkipsAutoUnsubscribeForRetainedSnapshotTopics() throws Exception {
    final java.util.List<java.util.Set<String>> unsubscribedBatches = new java.util.ArrayList<>();
    final Map<String, String> retainedSnapshotAttrs = new HashMap<>();
    retainedSnapshotAttrs.put(TopicConstant.MODE_KEY, TopicConstant.MODE_SNAPSHOT_VALUE);
    retainedSnapshotAttrs.put(
        TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY, Boolean.TRUE.toString());
    final Map<String, String> plainSnapshotAttrs = new HashMap<>();
    plainSnapshotAttrs.put(TopicConstant.MODE_KEY, TopicConstant.MODE_SNAPSHOT_VALUE);

    final Map<String, org.apache.iotdb.rpc.subscription.config.TopicConfig> subscribedTopics =
        new HashMap<>();
    subscribedTopics.put(
        "retained_snapshot",
        new org.apache.iotdb.rpc.subscription.config.TopicConfig(retainedSnapshotAttrs));
    subscribedTopics.put(
        "plain_snapshot",
        new org.apache.iotdb.rpc.subscription.config.TopicConfig(plainSnapshotAttrs));

    final java.util.concurrent.atomic.AtomicReference<java.util.List<String>> completedTopics =
        new java.util.concurrent.atomic.AtomicReference<>(
            Collections.singletonList("retained_snapshot"));

    final SubscriptionReceiverV1 receiver =
        new SubscriptionReceiverV1() {
          @Override
          protected int releaseInFlightEvents(final ConsumerConfig consumerConfig) {
            return 0;
          }

          @Override
          Map<String, org.apache.iotdb.rpc.subscription.config.TopicConfig>
              fetchSubscribedTopicConfigs(final ConsumerConfig consumerConfig) {
            return subscribedTopics;
          }

          @Override
          java.util.List<String> fetchTopicNamesToUnsubscribe(
              final ConsumerConfig consumerConfig, final java.util.Set<String> topicNames) {
            return new java.util.ArrayList<>(completedTopics.get());
          }

          @Override
          void unsubscribe(
              final ConsumerConfig consumerConfig, final java.util.Set<String> topicNames) {
            unsubscribedBatches.add(new java.util.HashSet<>(topicNames));
          }
        };

    final ConsumerConfig consumerConfig = createConsumerConfig(1_000L);
    final ThreadLocal<ConsumerConfig> consumerConfigThreadLocal =
        (ThreadLocal<ConsumerConfig>) getField(receiver, "consumerConfigThreadLocal");

    // When only a retained snapshot topic has completed on this DataNode, handleExit must not
    // globally unsubscribe the consumer group on ConfigNode.
    consumerConfigThreadLocal.set(consumerConfig);
    receiver.handleExit();
    Assert.assertTrue(unsubscribedBatches.isEmpty());

    // When both a retained snapshot topic and a non-retained snapshot topic have completed, only
    // the non-retained topic may be unsubscribed during handleExit.
    completedTopics.set(java.util.Arrays.asList("retained_snapshot", "plain_snapshot"));
    consumerConfigThreadLocal.set(consumerConfig);
    receiver.handleExit();
    Assert.assertEquals(
        Collections.singletonList(Collections.singleton("plain_snapshot")), unsubscribedBatches);
  }

  @Test
  public void testInvalidatedConsumerReturnsFencedStatus() throws Exception {
    final SubscriptionReceiverV1 receiver = new SubscriptionReceiverV1();
    final ConsumerConfig consumerConfig = createConsumerConfig(1_000L);
    setField(receiver, "sharedConsumerConfig", consumerConfig);

    receiver.invalidateConsumer();

    Assert.assertEquals(
        TSStatusCode.SUBSCRIPTION_CONSUMER_FENCED.getStatusCode(),
        receiver.handle(SubscriptionHeartbeatReq.toThriftReq()).getStatus().getCode());
  }

  @Test
  public void testReplacedConnectionReturnsRetryableStatusForAllRequests() throws Exception {
    final SubscriptionReceiverV1 receiver = new SubscriptionReceiverV1();
    final ConsumerConfig consumerConfig = createConsumerConfig(1_000L);
    setField(receiver, "sharedConsumerConfig", consumerConfig);

    receiver.invalidateConnection();

    for (final PipeSubscribeRequestType requestType : PipeSubscribeRequestType.values()) {
      Assert.assertEquals(
          requestType.name(),
          TSStatusCode.SUBSCRIPTION_CONNECTION_REPLACED.getStatusCode(),
          receiver
              .handle(new TPipeSubscribeReq((byte) 1, requestType.getType()))
              .getStatus()
              .getCode());
    }
    Assert.assertFalse(receiver.hasActiveConsumer());
    Assert.assertFalse((boolean) getField(receiver, "consumerFenced"));
    Assert.assertTrue((boolean) getField(receiver, "consumerInvalidated"));
    Assert.assertEquals(0L, ((AtomicLong) getField(receiver, "inFlightRequestCount")).get());
  }

  @Test
  public void testFencedConsumerCannotHandshakeAgain() throws Exception {
    final SubscriptionReceiverV1 receiver = new SubscriptionReceiverV1();
    final ConsumerConfig consumerConfig = createConsumerConfig(1_000L);

    setField(receiver, "sharedConsumerConfig", consumerConfig);
    receiver.invalidateConsumer();

    Assert.assertEquals(
        TSStatusCode.SUBSCRIPTION_CONSUMER_FENCED.getStatusCode(),
        receiver
            .handle(PipeSubscribeHandshakeReq.toTPipeSubscribeReq(consumerConfig))
            .getStatus()
            .getCode());
    Assert.assertTrue((boolean) getField(receiver, "consumerFenced"));
  }

  @Test
  public void testHandshakeRepairsMissingBrokerWithoutChangingConsumerMetadata() throws Exception {
    final String consumerGroupId = "group-" + UUID.randomUUID();
    final String consumerId = "consumer-" + UUID.randomUUID();
    final ConsumerConfig consumerConfig =
        createConsumerConfig(1_000L, null, null, consumerId, consumerGroupId);
    final ConsumerGroupMeta consumerGroupMeta =
        new ConsumerGroupMeta(
            consumerGroupId,
            System.currentTimeMillis(),
            new ConsumerMeta(
                consumerId, System.currentTimeMillis(), consumerConfig.getAttribute()));
    final SubscriptionReceiverV1 receiver = new SubscriptionReceiverV1();
    Assert.assertNull(
        SubscriptionAgent.consumer().handleSingleConsumerGroupMetaChanges(consumerGroupMeta));
    try {
      Assert.assertTrue(SubscriptionAgent.broker().dropBroker(consumerGroupId));
      Assert.assertFalse(SubscriptionAgent.broker().isBrokerExist(consumerGroupId));

      final TSStatus status =
          receiver
              .handle(PipeSubscribeHandshakeReq.toTPipeSubscribeReq(consumerConfig))
              .getStatus();

      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      Assert.assertTrue(SubscriptionAgent.broker().isBrokerExist(consumerGroupId));
      Assert.assertTrue(
          SubscriptionAgent.consumer().isConsumerExisted(consumerGroupId, consumerId));
    } finally {
      SubscriptionAgent.consumer().handleDropConsumerGroup(consumerGroupId);
    }
  }

  @Test
  public void testNeverHandshakenConsumerStillReturnsMissingConsumerStatus() {
    final SubscriptionReceiverV1 receiver = new SubscriptionReceiverV1();

    final TSStatus status = receiver.handle(SubscriptionHeartbeatReq.toThriftReq()).getStatus();

    Assert.assertEquals(
        TSStatusCode.SUBSCRIPTION_MISSING_CONSUMER.getStatusCode(), status.getCode());
    Assert.assertEquals(
        DataNodePipeMessages.MESSAGE_MISSING_CONSUMER_CONFIG_PLEASE_HANDSHAKE_FIRST_CE588329,
        status.getMessage());
  }

  @Test
  public void testUnknownRequestTypeReturnsLocalizedMessageTemplate() {
    final SubscriptionReceiverV1 receiver = new SubscriptionReceiverV1();
    final short requestType = Short.MAX_VALUE;

    final TSStatus status =
        receiver.handle(new TPipeSubscribeReq().setType(requestType)).getStatus();

    Assert.assertEquals(TSStatusCode.SUBSCRIPTION_TYPE_ERROR.getStatusCode(), status.getCode());
    Assert.assertEquals(
        String.format(
            DataNodePipeMessages.MESSAGE_UNKNOWN_PIPESUBSCRIBEREQUESTTYPE_ARG_7EBB93F8,
            requestType),
        status.getMessage());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testCloseFailurePreservesRequestAndExceptionInResponse() throws Exception {
    final RuntimeException failure = new RuntimeException("expected cleanup failure");
    final SubscriptionReceiverV1 receiver =
        new SubscriptionReceiverV1() {
          @Override
          void closeConsumer(final ConsumerConfig consumerConfig) {
            throw failure;
          }
        };
    final ThreadLocal<ConsumerConfig> consumerConfigThreadLocal =
        (ThreadLocal<ConsumerConfig>) getField(receiver, "consumerConfigThreadLocal");
    consumerConfigThreadLocal.set(createConsumerConfig(1_000L));
    final PipeSubscribeCloseReq req = PipeSubscribeCloseReq.toTPipeSubscribeReq();

    final TSStatus status = receiver.handle(req).getStatus();

    Assert.assertEquals(TSStatusCode.SUBSCRIPTION_CLOSE_ERROR.getStatusCode(), status.getCode());
    Assert.assertEquals(
        String.format(
            DataNodePipeMessages
                .MESSAGE_SUBSCRIPTION_SOMETHING_UNEXPECTED_HAPPENED_WHEN_CLOSING_WITH_REQUEST_ARG_ARG_1E3215D2,
            req,
            failure),
        status.getMessage());
  }

  @Test
  public void testHandleSlicesDispatchesReassembledRequest() throws Exception {
    final SubscriptionReceiverV1 receiver = new SubscriptionReceiverV1();
    final TPipeSubscribeReq heartbeatReq =
        SubscriptionHeartbeatReq.toThriftReq(Collections.emptyList());
    final int bodySizeLimit = 2;
    final int sliceCount = PipeSubscribeSliceReqBuilder.getSliceCount(heartbeatReq, bodySizeLimit);

    final TPipeSubscribeResp firstResp =
        receiver.handle(
            PipeSubscribeSliceReqBuilder.buildSliceReq(
                heartbeatReq, 1, 0, sliceCount, bodySizeLimit));
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(), firstResp.getStatus().getCode());

    final TPipeSubscribeResp lastResp =
        receiver.handle(
            PipeSubscribeSliceReqBuilder.buildSliceReq(
                heartbeatReq, 1, 1, sliceCount, bodySizeLimit));
    Assert.assertEquals(
        TSStatusCode.SUBSCRIPTION_MISSING_CONSUMER.getStatusCode(), lastResp.getStatus().getCode());
  }

  @Test
  public void testMalformedSliceReturnsMessageAndAllowsCompleteRequestRetry() throws Exception {
    final SubscriptionReceiverV1 receiver = new SubscriptionReceiverV1();
    final TPipeSubscribeReq heartbeatReq =
        SubscriptionHeartbeatReq.toThriftReq(Collections.emptyList());
    final int bodySizeLimit = 2;
    final int sliceCount = PipeSubscribeSliceReqBuilder.getSliceCount(heartbeatReq, bodySizeLimit);

    receiver.handle(
        PipeSubscribeSliceReqBuilder.buildSliceReq(heartbeatReq, 1, 0, sliceCount, bodySizeLimit));
    final TSStatus status =
        receiver
            .handle(
                new TPipeSubscribeReq()
                    .setVersion(PipeSubscribeRequestVersion.VERSION_1.getVersion())
                    .setType(PipeSubscribeRequestType.SLICE.getType())
                    .setBody(ByteBuffer.allocate(1)))
            .getStatus();

    Assert.assertEquals(TSStatusCode.SUBSCRIPTION_TYPE_ERROR.getStatusCode(), status.getCode());
    Assert.assertEquals(
        DataNodePipeMessages
            .MESSAGE_SUBSCRIPTION_MALFORMED_REQUEST_SLICE_RESEND_THE_COMPLETE_REQUEST_STARTING_FROM_SLICE_INDEX_0_D91FD262,
        status.getMessage());
    Assert.assertEquals(
        TSStatusCode.SUBSCRIPTION_TYPE_ERROR.getStatusCode(),
        receiver
            .handle(
                PipeSubscribeSliceReqBuilder.buildSliceReq(
                    heartbeatReq, 1, 1, sliceCount, bodySizeLimit))
            .getStatus()
            .getCode());
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        receiver
            .handle(
                PipeSubscribeSliceReqBuilder.buildSliceReq(
                    heartbeatReq, 2, 0, sliceCount, bodySizeLimit))
            .getStatus()
            .getCode());
    Assert.assertEquals(
        TSStatusCode.SUBSCRIPTION_MISSING_CONSUMER.getStatusCode(),
        receiver
            .handle(
                PipeSubscribeSliceReqBuilder.buildSliceReq(
                    heartbeatReq, 2, 1, sliceCount, bodySizeLimit))
            .getStatus()
            .getCode());
  }

  @Test
  public void testOversizedSliceReturnsRequestedSizeAndReceiverLimit() throws Exception {
    final SubscriptionReceiverV1 receiver = new SubscriptionReceiverV1();
    final int maxBodySize = (int) getField(receiver, "maxReassembledRequestBodySize");
    final int requestedBodySize = maxBodySize + 1;
    final TPipeSubscribeReq heartbeatReq =
        SubscriptionHeartbeatReq.toThriftReq(Collections.emptyList());
    final int bodySizeLimit = 2;
    final int sliceCount = PipeSubscribeSliceReqBuilder.getSliceCount(heartbeatReq, bodySizeLimit);
    final TPipeSubscribeReq sliceReq =
        PipeSubscribeSliceReqBuilder.buildSliceReq(heartbeatReq, 1, 0, sliceCount, bodySizeLimit);
    // Advertise an oversized body without allocating it. The size follows the order ID, version,
    // and type in the slice header.
    sliceReq.body.putInt(Integer.BYTES + Byte.BYTES + Short.BYTES, requestedBodySize);

    final TSStatus status = receiver.handle(sliceReq).getStatus();

    Assert.assertEquals(TSStatusCode.SUBSCRIPTION_TYPE_ERROR.getStatusCode(), status.getCode());
    Assert.assertEquals(
        String.format(
            DataNodePipeMessages
                .MESSAGE_SUBSCRIPTION_REQUEST_BODY_SIZE_ARG_BYTES_EXCEEDS_THE_RECEIVER_LIMIT_OF_ARG_BYTES_SPLIT_THE_OPERATION_INTO_SMALLER_REQUESTS_C9513027,
            requestedBodySize,
            maxBodySize),
        status.getMessage());
  }

  @Test
  public void testNonSliceRequestClearsIncompleteSlices() throws Exception {
    final SubscriptionReceiverV1 receiver = new SubscriptionReceiverV1();
    final TPipeSubscribeReq heartbeatReq =
        SubscriptionHeartbeatReq.toThriftReq(Collections.emptyList());
    final int bodySizeLimit = 2;
    final int sliceCount = PipeSubscribeSliceReqBuilder.getSliceCount(heartbeatReq, bodySizeLimit);

    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        receiver
            .handle(
                PipeSubscribeSliceReqBuilder.buildSliceReq(
                    heartbeatReq, 1, 0, sliceCount, bodySizeLimit))
            .getStatus()
            .getCode());
    Assert.assertEquals(
        TSStatusCode.SUBSCRIPTION_MISSING_CONSUMER.getStatusCode(),
        receiver.handle(SubscriptionHeartbeatReq.toThriftReq()).getStatus().getCode());
    final TSStatus status =
        receiver
            .handle(
                PipeSubscribeSliceReqBuilder.buildSliceReq(
                    heartbeatReq, 1, 1, sliceCount, bodySizeLimit))
            .getStatus();
    Assert.assertEquals(TSStatusCode.SUBSCRIPTION_TYPE_ERROR.getStatusCode(), status.getCode());
    Assert.assertEquals(
        String.format(
            DataNodePipeMessages
                .MESSAGE_SUBSCRIPTION_INVALID_OR_OUT_OF_ORDER_REQUEST_SLICE_ORDERID_ARG_SLICEINDEX_ARG_SLICECOUNT_ARG_ORIGINBODYSIZE_ARG_BYTES_RESEND_THE_COMPLETE_REQUEST_STARTING_FROM_SLICE_INDEX_0_A08D6D8E,
            1,
            1,
            sliceCount,
            heartbeatReq.body.remaining()),
        status.getMessage());
  }

  @Test
  public void testCalculateConsumerInactivityTimeoutUsesDefaultTimeout() throws Exception {
    final SubscriptionReceiverV1 receiver = new SubscriptionReceiverV1();

    Assert.assertEquals(
        SubscriptionConfig.getInstance().getSubscriptionDefaultTimeoutInMs(),
        invokeCalculateConsumerInactivityTimeoutMs(receiver, createConsumerConfig(1_000L)));
  }

  @Test
  public void testCalculateConsumerInactivityTimeoutUsesHeartbeatMultiple() throws Exception {
    final SubscriptionReceiverV1 receiver = new SubscriptionReceiverV1();

    Assert.assertEquals(
        15_000L,
        invokeCalculateConsumerInactivityTimeoutMs(receiver, createConsumerConfig(5_000L)));
  }

  @Test
  public void testSubscribeAndUnsubscribeUsePersistedConsumerGroupModel() throws Exception {
    final String consumerGroupId = "table-group-" + UUID.randomUUID();
    final String consumerId = "consumer-" + UUID.randomUUID();
    final Map<String, String> persistedConsumerAttributes = new HashMap<>();
    persistedConsumerAttributes.put(ConsumerConstant.CONSUMER_ID_KEY, consumerId);
    persistedConsumerAttributes.put(ConsumerConstant.CONSUMER_GROUP_ID_KEY, consumerGroupId);
    persistedConsumerAttributes.put(
        ConsumerConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TABLE_VALUE);
    final ConsumerGroupMeta consumerGroupMeta =
        new ConsumerGroupMeta(
            consumerGroupId,
            System.currentTimeMillis(),
            new ConsumerMeta(consumerId, System.currentTimeMillis(), persistedConsumerAttributes));
    Assert.assertNull(
        SubscriptionAgent.consumer().handleSingleConsumerGroupMetaChanges(consumerGroupMeta));

    final IClientManager<ConfigRegionId, ConfigNodeClient> clientManager =
        Mockito.mock(IClientManager.class);
    final ConfigNodeClient configNodeClient = Mockito.mock(ConfigNodeClient.class);
    Mockito.when(clientManager.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID))
        .thenReturn(configNodeClient);
    Mockito.when(configNodeClient.createSubscription(Mockito.any(TSubscribeReq.class)))
        .thenReturn(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    Mockito.when(configNodeClient.dropSubscription(Mockito.any(TUnsubscribeReq.class)))
        .thenReturn(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));

    try {
      final Map<String, String> clientConsumerAttributes = new HashMap<>();
      clientConsumerAttributes.put(ConsumerConstant.CONSUMER_ID_KEY, consumerId);
      clientConsumerAttributes.put(ConsumerConstant.CONSUMER_GROUP_ID_KEY, consumerGroupId);
      clientConsumerAttributes.put(
          ConsumerConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TREE_VALUE);
      final ConsumerConfig clientConsumerConfig = new ConsumerConfig(clientConsumerAttributes);
      final SubscriptionReceiverV1 receiver = new SubscriptionReceiverV1(clientManager);
      receiver.subscribe(clientConsumerConfig, Collections.singleton("topic"));
      receiver.unsubscribe(clientConsumerConfig, Collections.singleton("topic"));

      final ArgumentCaptor<TSubscribeReq> subscribeRequestCaptor =
          ArgumentCaptor.forClass(TSubscribeReq.class);
      Mockito.verify(configNodeClient).createSubscription(subscribeRequestCaptor.capture());
      Assert.assertTrue(subscribeRequestCaptor.getValue().isIsTableModel());

      final ArgumentCaptor<TUnsubscribeReq> unsubscribeRequestCaptor =
          ArgumentCaptor.forClass(TUnsubscribeReq.class);
      Mockito.verify(configNodeClient).dropSubscription(unsubscribeRequestCaptor.capture());
      Assert.assertTrue(unsubscribeRequestCaptor.getValue().isIsTableModel());
    } finally {
      SubscriptionAgent.consumer().handleDropConsumerGroup(consumerGroupId);
    }
  }

  @Test
  public void testTopicOwnerFencingStatus() {
    final String topicName = "topic-" + UUID.randomUUID();

    SubscriptionAgent.topic()
        .handleSingleTopicMetaChanges(createTopicMeta(topicName, "owner1", 7L));
    try {
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          SubscriptionAgent.topic()
              .checkTopicOwner(createConsumerConfig(1_000L, "owner1", 7L), topicName)
              .getCode());
      Assert.assertEquals(
          TSStatusCode.SUBSCRIPTION_OWNER_FENCED.getStatusCode(),
          SubscriptionAgent.topic()
              .checkTopicOwner(createConsumerConfig(1_000L, "owner2", 7L), topicName)
              .getCode());
      Assert.assertEquals(
          TSStatusCode.SUBSCRIPTION_OWNER_REQUIRED.getStatusCode(),
          SubscriptionAgent.topic()
              .checkTopicOwner(createConsumerConfig(1_000L), topicName)
              .getCode());
    } finally {
      SubscriptionAgent.topic().handleDropTopic(topicName);
    }
  }

  @Test
  public void testOldOwnerFencedAfterNetworkPartitionAndTopicOwnerTransfer() {
    final String topicName = "topic-" + UUID.randomUUID();
    final TopicMeta topicMeta = createTopicMeta(topicName, "owner1", 5L);
    final ConsumerConfig oldOwnerConsumer = createConsumerConfig(1_000L, "owner1", 5L);
    final ConsumerConfig newOwnerConsumer = createConsumerConfig(1_000L, "owner2", 6L);

    SubscriptionAgent.topic().handleSingleTopicMetaChanges(topicMeta);
    try {
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          SubscriptionAgent.topic().checkTopicOwner(oldOwnerConsumer, topicName).getCode());

      final TopicMeta transferredTopicMeta = topicMeta.deepCopy();
      transferredTopicMeta.transferOwner("owner2", 6L);
      SubscriptionAgent.topic().handleSingleTopicMetaChanges(transferredTopicMeta);

      Assert.assertEquals(
          TSStatusCode.SUBSCRIPTION_OWNER_FENCED.getStatusCode(),
          SubscriptionAgent.topic().checkTopicOwner(oldOwnerConsumer, topicName).getCode());
      Assert.assertEquals(
          TSStatusCode.SUBSCRIPTION_OWNER_FENCED.getStatusCode(),
          SubscriptionAgent.topic()
              .checkTopicOwners(oldOwnerConsumer, Collections.singleton(topicName))
              .getCode());
      Assert.assertNotNull(
          SubscriptionAgent.topic()
              .handleSingleTopicMetaChanges(createTopicMeta(topicName, "owner1", 5L)));
      Assert.assertEquals(
          TSStatusCode.SUBSCRIPTION_OWNER_FENCED.getStatusCode(),
          SubscriptionAgent.topic().checkTopicOwner(oldOwnerConsumer, topicName).getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          SubscriptionAgent.topic().checkTopicOwner(newOwnerConsumer, topicName).getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          SubscriptionAgent.topic()
              .checkTopicOwners(newOwnerConsumer, Collections.singleton(topicName))
              .getCode());
    } finally {
      SubscriptionAgent.topic().handleDropTopic(topicName);
    }
  }

  @Test
  public void testOldTableModelOwnerFencedAfterNetworkPartitionAndTopicOwnerTransfer() {
    final String topicName = "topic-" + UUID.randomUUID();
    final String consumerGroupId = "group-" + UUID.randomUUID();
    final String oldConsumerId = "consumer-" + UUID.randomUUID();
    final String newConsumerId = "consumer-" + UUID.randomUUID();
    final ConsumerConfig oldOwnerConsumer =
        createConsumerConfig(1_000L, "owner1", 5L, oldConsumerId, consumerGroupId);
    final ConsumerConfig newOwnerConsumer =
        createConsumerConfig(1_000L, "owner2", 6L, newConsumerId, consumerGroupId);
    oldOwnerConsumer
        .getAttribute()
        .put(ConsumerConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TABLE_VALUE);
    newOwnerConsumer
        .getAttribute()
        .put(ConsumerConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TABLE_VALUE);

    final ConsumerGroupMeta consumerGroupMeta =
        new ConsumerGroupMeta(
            consumerGroupId,
            System.currentTimeMillis(),
            new ConsumerMeta(
                oldConsumerId, System.currentTimeMillis(), oldOwnerConsumer.getAttribute()));
    consumerGroupMeta.addConsumer(
        new ConsumerMeta(
            newConsumerId, System.currentTimeMillis(), newOwnerConsumer.getAttribute()));
    Assert.assertNull(
        SubscriptionAgent.consumer().handleSingleConsumerGroupMetaChanges(consumerGroupMeta));
    final TopicMeta topicMeta = createTableTopicMeta(topicName, "owner1", 5L);
    Assert.assertNull(SubscriptionAgent.topic().handleSingleTopicMetaChanges(topicMeta));

    try {
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          SubscriptionAgent.topic().checkTopicOwner(oldOwnerConsumer, topicName).getCode());

      final TopicMeta transferredTopicMeta = topicMeta.deepCopy();
      transferredTopicMeta.transferOwner("owner2", 6L);
      Assert.assertNull(
          SubscriptionAgent.topic().handleSingleTopicMetaChanges(transferredTopicMeta));

      Assert.assertEquals(
          TSStatusCode.SUBSCRIPTION_OWNER_FENCED.getStatusCode(),
          SubscriptionAgent.topic().checkTopicOwner(oldOwnerConsumer, topicName).getCode());
      Assert.assertEquals(
          TSStatusCode.SUBSCRIPTION_OWNER_FENCED.getStatusCode(),
          SubscriptionAgent.topic()
              .checkTopicOwners(oldOwnerConsumer, Collections.singleton(topicName))
              .getCode());
      Assert.assertNotNull(
          SubscriptionAgent.topic()
              .handleSingleTopicMetaChanges(createTableTopicMeta(topicName, "owner1", 5L)));
      Assert.assertEquals(
          TSStatusCode.SUBSCRIPTION_OWNER_FENCED.getStatusCode(),
          SubscriptionAgent.topic().checkTopicOwner(oldOwnerConsumer, topicName).getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          SubscriptionAgent.topic().checkTopicOwner(newOwnerConsumer, topicName).getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          SubscriptionAgent.topic()
              .checkTopicOwners(newOwnerConsumer, Collections.singleton(topicName))
              .getCode());
    } finally {
      SubscriptionAgent.consumer().handleDropConsumerGroup(consumerGroupId);
      SubscriptionAgent.topic().handleDropTopic(topicName, true);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testFencedOwnerHeartbeatDoesNotRefreshBufferedEventLeases() throws Exception {
    final String topicName = "topic-" + UUID.randomUUID();
    final String consumerGroupId = "group-" + UUID.randomUUID();
    final String consumerId = "consumer-" + UUID.randomUUID();
    final ConsumerConfig oldOwnerConsumer =
        createConsumerConfig(1_000L, "owner1", 5L, consumerId, consumerGroupId);
    final SubscriptionCommitContext bufferedContext =
        new SubscriptionCommitContext(1, 0, topicName, consumerGroupId, 1L);

    final TopicMeta topicMeta = createTopicMeta(topicName, "owner1", 5L);
    SubscriptionAgent.topic().handleSingleTopicMetaChanges(topicMeta);
    final ConsumerGroupMeta consumerGroupMeta =
        new ConsumerGroupMeta(
            consumerGroupId,
            System.currentTimeMillis(),
            new ConsumerMeta(
                consumerId, System.currentTimeMillis(), oldOwnerConsumer.getAttribute()));
    consumerGroupMeta.addSubscription(consumerId, Collections.singleton(topicName));
    SubscriptionAgent.consumer().handleSingleConsumerGroupMetaChanges(consumerGroupMeta);

    try {
      final TopicMeta transferredTopicMeta = topicMeta.deepCopy();
      transferredTopicMeta.transferOwner("owner2", 6L);
      SubscriptionAgent.topic().handleSingleTopicMetaChanges(transferredTopicMeta);

      final AtomicLong refreshCount = new AtomicLong();
      final SubscriptionReceiverV1 receiver =
          new SubscriptionReceiverV1() {
            @Override
            protected int refreshInFlightEventLeases(
                final ConsumerConfig consumerConfig,
                final java.util.List<SubscriptionCommitContext> processorBufferedCommitContexts) {
              refreshCount.incrementAndGet();
              return 1;
            }
          };
      setField(receiver, "sharedConsumerConfig", oldOwnerConsumer);
      final ThreadLocal<ConsumerConfig> consumerConfigThreadLocal =
          (ThreadLocal<ConsumerConfig>) getField(receiver, "consumerConfigThreadLocal");
      consumerConfigThreadLocal.set(oldOwnerConsumer);

      Assert.assertEquals(
          TSStatusCode.SUBSCRIPTION_OWNER_FENCED.getStatusCode(),
          receiver
              .handle(
                  SubscriptionHeartbeatReq.toThriftReq(Collections.singletonList(bufferedContext)))
              .getStatus()
              .getCode());
      Assert.assertEquals(0L, refreshCount.get());
    } finally {
      SubscriptionAgent.consumer().handleDropConsumerGroup(consumerGroupId);
      SubscriptionAgent.topic().handleDropTopic(topicName);
    }
  }

  private long invokeCalculateConsumerInactivityTimeoutMs(
      final SubscriptionReceiverV1 receiver, final ConsumerConfig consumerConfig) throws Exception {
    final Method method =
        SubscriptionReceiverV1.class.getDeclaredMethod(
            "calculateConsumerInactivityTimeoutMs", ConsumerConfig.class);
    method.setAccessible(true);
    return (long) method.invoke(receiver, consumerConfig);
  }

  private TopicMeta createTopicMeta(
      final String topicName, final String ownerId, final long ownerEpoch) {
    final Map<String, String> topicAttributes = new HashMap<>();
    topicAttributes.put(TopicConstant.OWNER_ID_KEY, ownerId);
    topicAttributes.put(TopicConstant.OWNER_EPOCH_KEY, String.valueOf(ownerEpoch));
    return new TopicMeta(topicName, 1, topicAttributes);
  }

  private TopicMeta createTableTopicMeta(
      final String topicName, final String ownerId, final long ownerEpoch) {
    final Map<String, String> topicAttributes = new HashMap<>();
    topicAttributes.put(SystemConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TABLE_VALUE);
    topicAttributes.put(TopicConstant.OWNER_ID_KEY, ownerId);
    topicAttributes.put(TopicConstant.OWNER_EPOCH_KEY, String.valueOf(ownerEpoch));
    return new TopicMeta(topicName, 1, topicAttributes);
  }

  private ConsumerConfig createConsumerConfig(final long heartbeatIntervalMs) {
    return createConsumerConfig(heartbeatIntervalMs, null, null);
  }

  private ConsumerConfig createConsumerConfig(
      final long heartbeatIntervalMs, final String ownerId, final Long ownerEpoch) {
    return createConsumerConfig(
        heartbeatIntervalMs,
        ownerId,
        ownerEpoch,
        "consumer-" + UUID.randomUUID(),
        "group-" + UUID.randomUUID());
  }

  private ConsumerConfig createConsumerConfig(
      final long heartbeatIntervalMs,
      final String ownerId,
      final Long ownerEpoch,
      final String consumerId,
      final String consumerGroupId) {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(ConsumerConstant.CONSUMER_ID_KEY, consumerId);
    attributes.put(ConsumerConstant.CONSUMER_GROUP_ID_KEY, consumerGroupId);
    attributes.put(ConsumerConstant.HEARTBEAT_INTERVAL_MS_KEY, String.valueOf(heartbeatIntervalMs));
    if (ownerId != null) {
      attributes.put(ConsumerConstant.OWNER_ID_KEY, ownerId);
    }
    if (ownerEpoch != null) {
      attributes.put(ConsumerConstant.OWNER_EPOCH_KEY, String.valueOf(ownerEpoch));
    }
    return new ConsumerConfig(attributes);
  }

  private Object getField(final Object target, final String fieldName) throws Exception {
    final Field field = SubscriptionReceiverV1.class.getDeclaredField(fieldName);
    field.setAccessible(true);
    return field.get(target);
  }

  private void setField(final Object target, final String fieldName, final Object value)
      throws Exception {
    final Field field = SubscriptionReceiverV1.class.getDeclaredField(fieldName);
    field.setAccessible(true);
    field.set(target, value);
  }
}
