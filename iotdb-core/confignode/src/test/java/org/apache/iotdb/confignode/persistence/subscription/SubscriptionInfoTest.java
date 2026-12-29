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

package org.apache.iotdb.confignode.persistence.subscription;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.subscription.meta.consumer.CommitProgressKeeper;
import org.apache.iotdb.commons.subscription.meta.consumer.ConsumerGroupMeta;
import org.apache.iotdb.commons.subscription.meta.consumer.ConsumerMeta;
import org.apache.iotdb.commons.subscription.meta.topic.TopicMeta;
import org.apache.iotdb.confignode.consensus.request.write.subscription.consumer.AlterConsumerGroupPlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.topic.AlterTopicPlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.topic.CreateTopicPlan;
import org.apache.iotdb.confignode.consensus.request.write.subscription.topic.DropTopicPlan;
import org.apache.iotdb.confignode.consensus.response.subscription.TopicTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowTopicInfo;
import org.apache.iotdb.confignode.rpc.thrift.TShowTopicResp;
import org.apache.iotdb.mpp.rpc.thrift.TTopicOwnerLeaseEntry;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.subscription.config.ConsumerConstant;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;

import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

public class SubscriptionInfoTest {

  @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testLastConsumerClosePreservesConfiguredProgressAcrossSnapshot() throws Exception {
    for (final boolean tableModel : new boolean[] {false, true}) {
      for (final boolean unsubscribeFirst : new boolean[] {false, true}) {
        assertLastConsumerClosePreservesProgress(tableModel, unsubscribeFirst);
      }
    }
  }

  @Test
  public void testStreamNodeUnsubscribeRetainsProgressAndUserUnsubscribeClearsIt() {
    final String consumerGroupId = "consumer-group";
    final String consumerId = "consumer";
    final String streamTopicName = TopicConstant.STREAM_NODE_TOPIC_NAME_PREFIX + "stream";
    final String userPrefixTopicName = TopicConstant.STREAM_NODE_TOPIC_NAME_PREFIX + "user";
    final String userTopicName = "user-topic";
    final SubscriptionInfo subscriptionInfo = new SubscriptionInfo();
    final Map<String, String> streamTopicAttributes = new HashMap<>();
    streamTopicAttributes.put(TopicConstant.MODE_KEY, TopicConstant.MODE_INCREMENTAL_VALUE);
    streamTopicAttributes.put(TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY, "true");
    final Map<String, String> userTopicAttributes =
        Collections.singletonMap(TopicConstant.MODE_KEY, TopicConstant.MODE_INCREMENTAL_VALUE);
    subscriptionInfo.createTopic(
        new CreateTopicPlan(new TopicMeta(streamTopicName, 1L, streamTopicAttributes)));
    subscriptionInfo.createTopic(
        new CreateTopicPlan(new TopicMeta(userPrefixTopicName, 1L, userTopicAttributes)));
    subscriptionInfo.createTopic(
        new CreateTopicPlan(new TopicMeta(userTopicName, 1L, userTopicAttributes)));

    final ConsumerGroupMeta subscribedMeta =
        new ConsumerGroupMeta(
            consumerGroupId, 1L, new ConsumerMeta(consumerId, 1L, Collections.emptyMap()));
    subscribedMeta.addSubscription(
        consumerId, Set.of(streamTopicName, userPrefixTopicName, userTopicName));
    subscriptionInfo.alterConsumerGroup(new AlterConsumerGroupPlan(subscribedMeta));

    final CommitProgressKeeper keeper = subscriptionInfo.getCommitProgressKeeper();
    final String streamProgressKey =
        CommitProgressKeeper.generateKey(consumerGroupId, streamTopicName, "DataRegion[1]", 1);
    final String userProgressKey =
        CommitProgressKeeper.generateKey(consumerGroupId, userTopicName, "DataRegion[1]", 1);
    final String userPrefixProgressKey =
        CommitProgressKeeper.generateKey(consumerGroupId, userPrefixTopicName, "DataRegion[1]", 1);
    keeper.updateRegionProgress(streamProgressKey, ByteBuffer.wrap(new byte[] {1}));
    keeper.updateRegionProgress(userProgressKey, ByteBuffer.wrap(new byte[] {1}));
    keeper.updateRegionProgress(userPrefixProgressKey, ByteBuffer.wrap(new byte[] {1}));

    final ConsumerGroupMeta unsubscribedMeta = subscribedMeta.deepCopy();
    unsubscribedMeta.removeSubscription(
        consumerId, Set.of(streamTopicName, userPrefixTopicName, userTopicName));
    subscriptionInfo.alterConsumerGroup(new AlterConsumerGroupPlan(unsubscribedMeta));

    Assert.assertNotNull(keeper.getRegionProgress(streamProgressKey));
    Assert.assertNull(keeper.getRegionProgress(userPrefixProgressKey));
    Assert.assertNull(keeper.getRegionProgress(userProgressKey));
    Assert.assertTrue(subscriptionInfo.isConsumerGroupExisted(consumerGroupId));
  }

  private void assertLastConsumerClosePreservesProgress(
      final boolean tableModel, final boolean unsubscribeFirst) throws Exception {
    final SubscriptionInfo info = new SubscriptionInfo();
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(TopicConstant.MODE_KEY, TopicConstant.MODE_INCREMENTAL_VALUE);
    attributes.put(TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY, "true");
    attributes.put(SystemConstant.SQL_DIALECT_KEY, tableModel ? "table" : "tree");
    info.createTopic(new CreateTopicPlan(new TopicMeta("kept", 1L, attributes)));
    final Map<String, String> discardedAttributes = new HashMap<>(attributes);
    discardedAttributes.put(TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY, "false");
    info.createTopic(new CreateTopicPlan(new TopicMeta("discarded", 1L, discardedAttributes)));
    final ConsumerGroupMeta group =
        new ConsumerGroupMeta(
            "group",
            1L,
            new ConsumerMeta(
                "consumer",
                1L,
                Collections.singletonMap(
                    ConsumerConstant.SQL_DIALECT_KEY, tableModel ? "table" : "tree")));
    group.addSubscription(
        "consumer", new java.util.HashSet<>(java.util.Arrays.asList("kept", "discarded")));
    info.alterConsumerGroup(new AlterConsumerGroupPlan(group));
    final String keptKey = CommitProgressKeeper.generateKey("group", "kept", "DataRegion[1]", 1);
    final String legacyKey =
        CommitProgressKeeper.generateLegacyKey("group", "kept", "DataRegion[1]", 2);
    final String discardedKey =
        CommitProgressKeeper.generateKey("group", "discarded", "DataRegion[1]", 1);
    for (final String key : new String[] {keptKey, legacyKey, discardedKey}) {
      info.getCommitProgressKeeper().updateRegionProgress(key, ByteBuffer.wrap(new byte[] {1}));
    }
    final ConsumerGroupMeta updated = group.deepCopy();
    if (unsubscribeFirst) {
      updated.removeSubscription(
          "consumer", new java.util.HashSet<>(java.util.Arrays.asList("kept", "discarded")));
      info.alterConsumerGroup(new AlterConsumerGroupPlan(updated.deepCopy()));
    }
    updated.removeConsumer("consumer");
    info.alterConsumerGroup(new AlterConsumerGroupPlan(updated));
    Assert.assertNotNull(
        "tableModel=" + tableModel + ", unsubscribeFirst=" + unsubscribeFirst,
        info.getCommitProgressKeeper().getRegionProgress(keptKey));
    Assert.assertNotNull(info.getCommitProgressKeeper().getRegionProgress(legacyKey));
    Assert.assertNull(info.getCommitProgressKeeper().getRegionProgress(discardedKey));
    Assert.assertTrue(info.getConsumerGroupMeta("group").isEmpty());
    Assert.assertTrue(info.getConsumerGroupMeta("group").visibleUnder(tableModel));

    final java.io.File snapshotDir = temporaryFolder.newFolder();
    Assert.assertTrue(info.processTakeSnapshot(snapshotDir));
    final SubscriptionInfo restored = new SubscriptionInfo();
    restored.processLoadSnapshot(snapshotDir);
    Assert.assertNotNull(restored.getCommitProgressKeeper().getRegionProgress(keptKey));
    final ConsumerGroupMeta restoredGroup = restored.deepCopyConsumerGroupMeta("group");
    Assert.assertTrue(restoredGroup.isEmpty());
    Assert.assertTrue(restoredGroup.visibleUnder(tableModel));
    final ConsumerMeta replacement =
        new ConsumerMeta(
            "replacement",
            2L,
            Collections.singletonMap(
                ConsumerConstant.SQL_DIALECT_KEY, tableModel ? "table" : "tree"));
    restoredGroup.checkAuthorityBeforeJoinConsumerGroup(replacement);
    restoredGroup.addConsumer(replacement);
    restored.alterConsumerGroup(new AlterConsumerGroupPlan(restoredGroup));
    Assert.assertNotNull(restored.getCommitProgressKeeper().getRegionProgress(keptKey));
    restoredGroup.removeConsumer("replacement");
    restored.alterConsumerGroup(new AlterConsumerGroupPlan(restoredGroup));

    // Same-name topics in the other model must not remove this retained group's progress.
    final Map<String, String> otherAttributes = new HashMap<>(attributes);
    otherAttributes.put(SystemConstant.SQL_DIALECT_KEY, tableModel ? "tree" : "table");
    restored.createTopic(new CreateTopicPlan(new TopicMeta("kept", 2L, otherAttributes)));
    restored.dropTopic(new DropTopicPlan("kept", !tableModel));
    Assert.assertNotNull(restored.getCommitProgressKeeper().getRegionProgress(keptKey));
    if (unsubscribeFirst) {
      attributes.put(TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY, "false");
      restored.alterTopic(new AlterTopicPlan(new TopicMeta("kept", 2L, attributes)));
    } else {
      restored.dropTopic(new DropTopicPlan("kept", tableModel));
    }
    Assert.assertNull(restored.getCommitProgressKeeper().getRegionProgress(keptKey));
    Assert.assertNull(restored.getCommitProgressKeeper().getRegionProgress(legacyKey));
    Assert.assertFalse(restored.isConsumerGroupExisted("group"));
  }

  @Test
  public void testSameNameTreeAndTableTopicsCanBeManagedIndependently() {
    final String topicName = "same-name-topic";
    final SubscriptionInfo subscriptionInfo = new SubscriptionInfo();
    final TopicMeta treeTopicMeta =
        new TopicMeta(
            topicName,
            1L,
            Collections.singletonMap(
                SystemConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TREE_VALUE));
    final TopicMeta tableTopicMeta =
        new TopicMeta(
            topicName,
            2L,
            Collections.singletonMap(
                SystemConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TABLE_VALUE));

    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        subscriptionInfo.createTopic(new CreateTopicPlan(treeTopicMeta)).getCode());
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        subscriptionInfo.createTopic(new CreateTopicPlan(tableTopicMeta)).getCode());
    Assert.assertSame(treeTopicMeta, subscriptionInfo.getTopicMeta(topicName, false));
    Assert.assertSame(tableTopicMeta, subscriptionInfo.getTopicMeta(topicName, true));

    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        subscriptionInfo.dropTopic(new DropTopicPlan(topicName, false)).getCode());
    Assert.assertFalse(subscriptionInfo.isTopicExisted(topicName, false));
    Assert.assertTrue(subscriptionInfo.isTopicExisted(topicName, true));
  }

  @Test
  public void testAlterTopicRejectsOwnerEpochRollback() {
    final String topicName = "topic-" + UUID.randomUUID();
    final SubscriptionInfo subscriptionInfo = new SubscriptionInfo();

    final TopicMeta initialTopicMeta = createTopicMeta(topicName, "owner1", 5L);
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        subscriptionInfo.createTopic(new CreateTopicPlan(initialTopicMeta)).getCode());

    final TopicMeta transferredTopicMeta = initialTopicMeta.deepCopy();
    transferredTopicMeta.transferOwner("owner2", 6L);
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        subscriptionInfo.alterTopic(new AlterTopicPlan(transferredTopicMeta)).getCode());

    final TSStatus rollbackStatus =
        subscriptionInfo.alterTopic(new AlterTopicPlan(createTopicMeta(topicName, "owner1", 5L)));

    Assert.assertEquals(
        TSStatusCode.SUBSCRIPTION_OWNER_EPOCH_CONFLICT.getStatusCode(), rollbackStatus.getCode());
    Assert.assertEquals("owner2", subscriptionInfo.getTopicMeta(topicName).getOwnerId());
    Assert.assertEquals(6L, subscriptionInfo.getTopicMeta(topicName).getOwnerEpoch());
  }

  @Test
  public void testAlterTopicTransfersOwnerWithUpdatedAttributes() {
    final String topicName = "topic-" + UUID.randomUUID();
    final SubscriptionInfo subscriptionInfo = new SubscriptionInfo();

    final TopicMeta initialTopicMeta = createTopicMeta(topicName, "owner1", 5L);
    initialTopicMeta.getConfig().getAttribute().put(TopicConstant.PATH_KEY, "root.sg.**");
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        subscriptionInfo.createTopic(new CreateTopicPlan(initialTopicMeta)).getCode());

    final Map<String, String> updatedAttributes = new HashMap<>();
    updatedAttributes.put(TopicConstant.OWNER_ID_KEY, "owner2");
    updatedAttributes.put(TopicConstant.OWNER_EPOCH_KEY, "6");
    final TSStatus alterStatus =
        subscriptionInfo.alterTopic(
            new AlterTopicPlan(initialTopicMeta.deepCopyWithUpdatedAttributes(updatedAttributes)));

    Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), alterStatus.getCode());
    Assert.assertEquals("owner2", subscriptionInfo.getTopicMeta(topicName).getOwnerId());
    Assert.assertEquals(6L, subscriptionInfo.getTopicMeta(topicName).getOwnerEpoch());
    Assert.assertEquals(
        "root.sg.**",
        subscriptionInfo.getTopicMeta(topicName).getConfig().getString(TopicConstant.PATH_KEY));
  }

  @Test
  public void testCollectTopicOwnerLeaseEntriesSkipsBlockedTopic() {
    final String topicName = "topic-" + UUID.randomUUID();
    final String blockedTopicName = "topic-" + UUID.randomUUID();
    final SubscriptionInfo subscriptionInfo = new SubscriptionInfo();

    final long ownerLeaseDurationMs = 60000;
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        subscriptionInfo
            .createTopic(
                new CreateTopicPlan(createTopicMeta(topicName, "owner1", 5L, ownerLeaseDurationMs)))
            .getCode());
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        subscriptionInfo
            .createTopic(
                new CreateTopicPlan(
                    createTopicMeta(blockedTopicName, "owner1", 5L, ownerLeaseDurationMs)))
            .getCode());

    final List<TTopicOwnerLeaseEntry> entries =
        subscriptionInfo.collectTopicOwnerLeaseEntries(Collections.singleton(blockedTopicName));

    Assert.assertEquals(1, entries.size());
    final TTopicOwnerLeaseEntry entry = entries.get(0);
    Assert.assertEquals(topicName, entry.getTopicName());
    Assert.assertEquals("owner1", entry.getOwnerId());
    Assert.assertEquals(5L, entry.getOwnerEpoch());
    // Relative remaining duration equals the configured lease duration; read-only, no mutation.
    Assert.assertEquals(ownerLeaseDurationMs, entry.getLeaseRemainingMs());
  }

  @Test
  public void testCollectTopicOwnerLeaseEntriesIsolatedByModel() {
    final String topicName = "topic-" + UUID.randomUUID();
    final long ownerLeaseDurationMs = 60000;
    final SubscriptionInfo subscriptionInfo = new SubscriptionInfo();

    final TopicMeta treeTopicMeta =
        createTopicMeta(topicName, "tree-owner", 5L, ownerLeaseDurationMs);
    final TopicMeta tableTopicMeta =
        createTopicMeta(topicName, "table-owner", 6L, ownerLeaseDurationMs);
    tableTopicMeta
        .getConfig()
        .getAttribute()
        .put(SystemConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TABLE_VALUE);
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        subscriptionInfo.createTopic(new CreateTopicPlan(treeTopicMeta)).getCode());
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        subscriptionInfo.createTopic(new CreateTopicPlan(tableTopicMeta)).getCode());

    final List<TTopicOwnerLeaseEntry> entries =
        subscriptionInfo.collectTopicOwnerLeaseEntries(
            Collections.singleton(topicName), Collections.emptySet());

    Assert.assertEquals(1, entries.size());
    Assert.assertEquals(topicName, entries.get(0).getTopicName());
    Assert.assertEquals("table-owner", entries.get(0).getOwnerId());
    Assert.assertTrue(entries.get(0).isIsTableModel());
  }

  @Test
  public void testAlterTopicOwnerAndShowTopicOwner() {
    final String topicName = "topic-" + UUID.randomUUID();
    final long ownerLeaseDurationMs = 123456L;
    final SubscriptionInfo subscriptionInfo = new SubscriptionInfo();

    final TopicMeta initialTopicMeta = createTopicMeta(topicName, "owner1", 5L);
    initialTopicMeta.getConfig().getAttribute().put(TopicConstant.PATH_KEY, "root.sg.**");
    initialTopicMeta.getConfig().getAttribute().put(TopicConstant.START_TIME_KEY, "0");
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        subscriptionInfo.createTopic(new CreateTopicPlan(initialTopicMeta)).getCode());

    final Map<String, String> updatedAttributes = new HashMap<>();
    updatedAttributes.put(TopicConstant.OWNER_ID_KEY, "owner2");
    updatedAttributes.put(TopicConstant.OWNER_EPOCH_KEY, "6");
    updatedAttributes.put(
        TopicConstant.OWNER_LEASE_DURATION_MS_KEY, String.valueOf(ownerLeaseDurationMs));
    final TopicMeta updatedTopicMeta =
        initialTopicMeta.deepCopyWithUpdatedAttributes(updatedAttributes);
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        subscriptionInfo.alterTopic(new AlterTopicPlan(updatedTopicMeta)).getCode());

    final TShowTopicResp showTopicResp =
        ((TopicTableResp) subscriptionInfo.showTopics()).convertToTShowTopicResp();

    Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), showTopicResp.status.code);
    Assert.assertEquals(1, showTopicResp.getTopicInfoListSize());

    final TShowTopicInfo showTopicInfo = showTopicResp.getTopicInfoList().get(0);
    Assert.assertEquals(topicName, showTopicInfo.getTopicName());
    Assert.assertEquals(1L, showTopicInfo.getCreationTime());
    Assert.assertTrue(showTopicInfo.getTopicAttributes().contains("path=root.sg.**"));
    Assert.assertTrue(showTopicInfo.getTopicAttributes().contains("start-time=0"));
    Assert.assertTrue(showTopicInfo.getTopicAttributes().contains("owner-id=owner2"));
    Assert.assertTrue(showTopicInfo.getTopicAttributes().contains("owner-epoch=6"));
    Assert.assertTrue(
        showTopicInfo
            .getTopicAttributes()
            .contains("owner-lease-duration-ms=" + ownerLeaseDurationMs));
    // The absolute lease expiry is DataNode-local runtime state; it is never a topic attribute and
    // must not appear in SHOW TOPICS output.
    Assert.assertFalse(showTopicInfo.getTopicAttributes().contains("owner-lease-expire-time-ms"));
  }

  @Test
  public void testAlterConsumerGroupRemovesUnsubscribedTopicProgress() {
    final String consumerGroupId = "consumer-group";
    final String consumerId = "consumer";
    final String removedTopic = "removed-topic";
    final String retainedTopic = "retained-topic";
    final String regionId = "DataRegion[1]";
    final SubscriptionInfo subscriptionInfo = new SubscriptionInfo();
    subscriptionInfo.createTopic(
        new CreateTopicPlan(
            new TopicMeta(
                removedTopic,
                1L,
                Collections.singletonMap(
                    TopicConstant.MODE_KEY, TopicConstant.MODE_INCREMENTAL_VALUE))));
    final ConsumerGroupMeta currentMeta =
        new ConsumerGroupMeta(
            consumerGroupId, 1, new ConsumerMeta(consumerId, 1, Collections.emptyMap()));
    currentMeta.addSubscription(consumerId, Set.of(removedTopic, retainedTopic));
    subscriptionInfo.alterConsumerGroup(new AlterConsumerGroupPlan(currentMeta));

    final CommitProgressKeeper keeper = subscriptionInfo.getCommitProgressKeeper();
    final String removedVersionedKey =
        CommitProgressKeeper.generateKey(consumerGroupId, removedTopic, regionId, 1);
    final String removedLegacyKey =
        CommitProgressKeeper.generateLegacyKey(consumerGroupId, removedTopic, regionId, 2);
    final String retainedKey =
        CommitProgressKeeper.generateKey(consumerGroupId, retainedTopic, regionId, 1);
    keeper.updateRegionProgress(removedVersionedKey, ByteBuffer.wrap(new byte[] {1}));
    keeper.updateRegionProgress(removedLegacyKey, ByteBuffer.wrap(new byte[] {2}));
    keeper.updateRegionProgress(retainedKey, ByteBuffer.wrap(new byte[] {3}));

    final ConsumerGroupMeta updatedMeta = currentMeta.deepCopy();
    updatedMeta.removeSubscription(consumerId, Collections.singleton(removedTopic));
    subscriptionInfo.alterConsumerGroup(new AlterConsumerGroupPlan(updatedMeta));

    Assert.assertNull(keeper.getRegionProgress(removedVersionedKey));
    Assert.assertNull(keeper.getRegionProgress(removedLegacyKey));
    Assert.assertNotNull(keeper.getRegionProgress(retainedKey));
  }

  @Test
  public void testAlterConsumerGroupRetainsUnsubscribedTopicProgressWhenConfigured() {
    final String consumerGroupId = "consumer-group";
    final String consumerId = "consumer";
    final String topicName = "retained-topic";
    final String regionId = "DataRegion[1]";
    final SubscriptionInfo subscriptionInfo = new SubscriptionInfo();
    final Map<String, String> topicAttributes = new HashMap<>();
    topicAttributes.put(TopicConstant.MODE_KEY, TopicConstant.MODE_INCREMENTAL_VALUE);
    topicAttributes.put(TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY, "true");
    subscriptionInfo.createTopic(
        new CreateTopicPlan(new TopicMeta(topicName, 1L, topicAttributes)));

    final ConsumerGroupMeta currentMeta =
        new ConsumerGroupMeta(
            consumerGroupId, 1, new ConsumerMeta(consumerId, 1, Collections.emptyMap()));
    currentMeta.addSubscription(consumerId, Collections.singleton(topicName));
    subscriptionInfo.alterConsumerGroup(new AlterConsumerGroupPlan(currentMeta));

    final CommitProgressKeeper keeper = subscriptionInfo.getCommitProgressKeeper();
    final String progressKey =
        CommitProgressKeeper.generateKey(consumerGroupId, topicName, regionId, 1);
    keeper.updateRegionProgress(progressKey, ByteBuffer.wrap(new byte[] {1}));

    final ConsumerGroupMeta updatedMeta = currentMeta.deepCopy();
    updatedMeta.removeSubscription(consumerId, Collections.singleton(topicName));
    subscriptionInfo.alterConsumerGroup(new AlterConsumerGroupPlan(updatedMeta));

    Assert.assertNotNull(keeper.getRegionProgress(progressKey));
  }

  @Test
  public void testUnsubscribingRetainedInitialAndSnapshotTopicsPersistsMarkers() {
    for (final String mode :
        new String[] {TopicConstant.MODE_INITIAL_VALUE, TopicConstant.MODE_SNAPSHOT_VALUE}) {
      final String consumerGroupId = "consumer-group-" + mode;
      final String consumerId = "consumer";
      final String topicName = "retained-topic-" + mode;
      final SubscriptionInfo subscriptionInfo = new SubscriptionInfo();
      final Map<String, String> topicAttributes = new HashMap<>();
      topicAttributes.put(TopicConstant.MODE_KEY, mode);
      topicAttributes.put(TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY, "true");
      subscriptionInfo.createTopic(
          new CreateTopicPlan(new TopicMeta(topicName, 1L, topicAttributes)));

      final ConsumerGroupMeta currentMeta =
          new ConsumerGroupMeta(
              consumerGroupId, 1L, new ConsumerMeta(consumerId, 1L, Collections.emptyMap()));
      currentMeta.addSubscription(consumerId, Collections.singleton(topicName));
      subscriptionInfo.alterConsumerGroup(new AlterConsumerGroupPlan(currentMeta));

      Assert.assertEquals(
          TopicConstant.MODE_SNAPSHOT_VALUE.equals(mode),
          subscriptionInfo.shouldRetainSubscriptionPipe(consumerGroupId, topicName, false));
      Assert.assertFalse(
          subscriptionInfo.shouldRetainSubscriptionPipe(consumerGroupId, topicName, true));

      final ConsumerGroupMeta updatedMeta = currentMeta.deepCopy();
      updatedMeta.removeSubscription(consumerId, Collections.singleton(topicName));
      subscriptionInfo.retainSubscriptionProgress(currentMeta, updatedMeta);
      subscriptionInfo.alterConsumerGroup(new AlterConsumerGroupPlan(updatedMeta));

      Assert.assertTrue(updatedMeta.getRetainedTopicNames().contains(topicName));
      Assert.assertTrue(
          subscriptionInfo.shouldRetainSubscriptionPipe(consumerGroupId, topicName, false));

      final ConsumerGroupMeta rejoinedMeta = updatedMeta.deepCopy();
      rejoinedMeta.addSubscription(consumerId, Collections.singleton(topicName));
      subscriptionInfo.retainSubscriptionProgress(updatedMeta, rejoinedMeta);
      subscriptionInfo.alterConsumerGroup(new AlterConsumerGroupPlan(rejoinedMeta));
      Assert.assertTrue(rejoinedMeta.getRetainedTopicNames().isEmpty());
      Assert.assertEquals(
          TopicConstant.MODE_SNAPSHOT_VALUE.equals(mode),
          subscriptionInfo.shouldRetainSubscriptionPipe(consumerGroupId, topicName, false));

      topicAttributes.put(TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY, "false");
      subscriptionInfo.alterTopic(
          new AlterTopicPlan(new TopicMeta(topicName, 2L, topicAttributes)));
      Assert.assertFalse(
          subscriptionInfo.shouldRetainSubscriptionPipe(consumerGroupId, topicName, false));
    }
  }

  @Test
  public void testAlterTopicDisablingRetentionRemovesUnsubscribedProgress() {
    final String consumerGroupId = "consumer-group";
    final String consumerId = "consumer";
    final String topicName = "retained-topic";
    final String regionId = "DataRegion[1]";
    final SubscriptionInfo subscriptionInfo = new SubscriptionInfo();
    final Map<String, String> topicAttributes = new HashMap<>();
    topicAttributes.put(TopicConstant.MODE_KEY, TopicConstant.MODE_INCREMENTAL_VALUE);
    topicAttributes.put(TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY, "true");
    subscriptionInfo.createTopic(
        new CreateTopicPlan(new TopicMeta(topicName, 1L, topicAttributes)));

    final ConsumerGroupMeta currentMeta =
        new ConsumerGroupMeta(
            consumerGroupId, 1, new ConsumerMeta(consumerId, 1, Collections.emptyMap()));
    currentMeta.addSubscription(consumerId, Collections.singleton(topicName));
    subscriptionInfo.alterConsumerGroup(new AlterConsumerGroupPlan(currentMeta));

    final CommitProgressKeeper keeper = subscriptionInfo.getCommitProgressKeeper();
    final String progressKey =
        CommitProgressKeeper.generateKey(consumerGroupId, topicName, regionId, 1);
    keeper.updateRegionProgress(progressKey, ByteBuffer.wrap(new byte[] {1}));

    final ConsumerGroupMeta unsubscribedMeta = currentMeta.deepCopy();
    unsubscribedMeta.removeSubscription(consumerId, Collections.singleton(topicName));
    subscriptionInfo.alterConsumerGroup(new AlterConsumerGroupPlan(unsubscribedMeta));
    Assert.assertNotNull(keeper.getRegionProgress(progressKey));

    final Map<String, String> updatedAttributes = new HashMap<>(topicAttributes);
    updatedAttributes.put(TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY, "false");
    subscriptionInfo.alterTopic(
        new AlterTopicPlan(new TopicMeta(topicName, 2L, updatedAttributes)));

    Assert.assertNull(keeper.getRegionProgress(progressKey));
  }

  @Test
  public void testDropTopicRemovesRetainedProgress() {
    final String consumerGroupId = "consumer-group";
    final String consumerId = "consumer";
    final String topicName = "retained-topic";
    final String regionId = "DataRegion[1]";
    final SubscriptionInfo subscriptionInfo = new SubscriptionInfo();
    final Map<String, String> topicAttributes = new HashMap<>();
    topicAttributes.put(TopicConstant.MODE_KEY, TopicConstant.MODE_INCREMENTAL_VALUE);
    topicAttributes.put(TopicConstant.RETAIN_PROGRESS_AFTER_UNSUBSCRIBE_KEY, "true");
    subscriptionInfo.createTopic(
        new CreateTopicPlan(new TopicMeta(topicName, 1L, topicAttributes)));

    final ConsumerGroupMeta currentMeta =
        new ConsumerGroupMeta(
            consumerGroupId, 1, new ConsumerMeta(consumerId, 1, Collections.emptyMap()));
    subscriptionInfo.alterConsumerGroup(new AlterConsumerGroupPlan(currentMeta));
    final CommitProgressKeeper keeper = subscriptionInfo.getCommitProgressKeeper();
    final String progressKey =
        CommitProgressKeeper.generateKey(consumerGroupId, topicName, regionId, 1);
    keeper.updateRegionProgress(progressKey, ByteBuffer.wrap(new byte[] {1}));

    subscriptionInfo.dropTopic(new DropTopicPlan(topicName, false));

    Assert.assertNull(keeper.getRegionProgress(progressKey));
  }

  @Test
  public void testDropConsumerGroupRemovesAllRetainedProgress() {
    final String consumerGroupId = "consumer-group";
    final String consumerId = "consumer";
    final String topicName = "retained-topic";
    final String regionId = "DataRegion[1]";
    final SubscriptionInfo subscriptionInfo = new SubscriptionInfo();
    final ConsumerGroupMeta currentMeta =
        new ConsumerGroupMeta(
            consumerGroupId, 1, new ConsumerMeta(consumerId, 1, Collections.emptyMap()));
    subscriptionInfo.alterConsumerGroup(new AlterConsumerGroupPlan(currentMeta));
    final CommitProgressKeeper keeper = subscriptionInfo.getCommitProgressKeeper();
    final String progressKey =
        CommitProgressKeeper.generateKey(consumerGroupId, topicName, regionId, 1);
    keeper.updateRegionProgress(progressKey, ByteBuffer.wrap(new byte[] {1}));

    final ConsumerGroupMeta emptyMeta = currentMeta.deepCopy();
    emptyMeta.removeConsumer(consumerId);
    subscriptionInfo.alterConsumerGroup(new AlterConsumerGroupPlan(emptyMeta));

    Assert.assertNull(keeper.getRegionProgress(progressKey));
  }

  private TopicMeta createTopicMeta(
      final String topicName, final String ownerId, final long ownerEpoch) {
    final Map<String, String> topicAttributes = new HashMap<>();
    topicAttributes.put(TopicConstant.OWNER_ID_KEY, ownerId);
    topicAttributes.put(TopicConstant.OWNER_EPOCH_KEY, String.valueOf(ownerEpoch));
    return new TopicMeta(topicName, 1, topicAttributes);
  }

  private TopicMeta createTopicMeta(
      final String topicName,
      final String ownerId,
      final long ownerEpoch,
      final long ownerLeaseDurationMs) {
    final Map<String, String> topicAttributes = new HashMap<>();
    topicAttributes.put(TopicConstant.OWNER_ID_KEY, ownerId);
    topicAttributes.put(TopicConstant.OWNER_EPOCH_KEY, String.valueOf(ownerEpoch));
    topicAttributes.put(
        TopicConstant.OWNER_LEASE_DURATION_MS_KEY, String.valueOf(ownerLeaseDurationMs));
    return new TopicMeta(topicName, 1, topicAttributes);
  }
}
