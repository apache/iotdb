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

package org.apache.iotdb.db.subscription.agent;

import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TablePattern;
import org.apache.iotdb.commons.subscription.config.SubscriptionConfig;
import org.apache.iotdb.commons.subscription.meta.consumer.ConsumerGroupMeta;
import org.apache.iotdb.commons.subscription.meta.consumer.ConsumerMeta;
import org.apache.iotdb.commons.subscription.meta.topic.TopicMeta;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.subscription.config.ConsumerConfig;
import org.apache.iotdb.rpc.subscription.config.ConsumerConstant;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;

import org.junit.Assert;
import org.junit.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

public class SubscriptionTopicAgentTest {

  @Test
  public void testRecycleIntervalUpdateAndFallback() {
    final SubscriptionTopicAgent agent = new SubscriptionTopicAgent();
    final long defaultInterval =
        SubscriptionConfig.getInstance().getSubscriptionRecycleUncommittedEventIntervalMs();
    Assert.assertEquals(
        defaultInterval, agent.getTopicRecycleUncommittedEventIntervalMs("recycle_topic", false));

    Assert.assertNull(agent.handleSingleTopicMetaChanges(createRecycleTopicMeta(false, "1200000")));
    Assert.assertEquals(
        1200000L, agent.getTopicRecycleUncommittedEventIntervalMs("recycle_topic", false));

    for (final long intervalMs : new long[] {0L, -1L, Long.MIN_VALUE}) {
      Assert.assertNull(
          agent.handleSingleTopicMetaChanges(
              createRecycleTopicMeta(false, Long.toString(intervalMs))));
      Assert.assertEquals(
          intervalMs, agent.getTopicRecycleUncommittedEventIntervalMs("recycle_topic", false));
    }

    Assert.assertNull(agent.handleSingleTopicMetaChanges(createRecycleTopicMeta(false, "300000")));
    Assert.assertEquals(
        300000L, agent.getTopicRecycleUncommittedEventIntervalMs("recycle_topic", false));

    Assert.assertNull(agent.handleSingleTopicMetaChanges(createRecycleTopicMeta(false, null)));
    Assert.assertEquals(
        defaultInterval, agent.getTopicRecycleUncommittedEventIntervalMs("recycle_topic", false));
  }

  @Test
  public void testRecycleIntervalIsolationAndDrop() {
    final SubscriptionTopicAgent agent = new SubscriptionTopicAgent();
    final long defaultInterval =
        SubscriptionConfig.getInstance().getSubscriptionRecycleUncommittedEventIntervalMs();
    Assert.assertNull(agent.handleSingleTopicMetaChanges(createRecycleTopicMeta(false, "1200000")));
    Assert.assertNull(agent.handleSingleTopicMetaChanges(createRecycleTopicMeta(true, "300000")));

    Assert.assertEquals(
        1200000L, agent.getTopicRecycleUncommittedEventIntervalMs("recycle_topic", false));
    Assert.assertEquals(
        300000L, agent.getTopicRecycleUncommittedEventIntervalMs("recycle_topic", true));

    Assert.assertNull(agent.handleDropTopic("recycle_topic"));
    Assert.assertEquals(
        defaultInterval, agent.getTopicRecycleUncommittedEventIntervalMs("recycle_topic", false));
    Assert.assertEquals(
        300000L, agent.getTopicRecycleUncommittedEventIntervalMs("recycle_topic", true));
    Assert.assertNull(agent.handleDropTopic("recycle_topic", true));
    Assert.assertEquals(
        defaultInterval, agent.getTopicRecycleUncommittedEventIntervalMs("recycle_topic", true));
  }

  @Test
  public void testRecycleIntervalSnapshotPreservesCurrentOverride() {
    final SubscriptionTopicAgent agent = new SubscriptionTopicAgent();
    final TopicMeta topicMeta = spy(createRecycleTopicMeta(false, "0"));
    Assert.assertNull(agent.handleSingleTopicMetaChanges(topicMeta));
    doAnswer(
            invocation -> {
              Assert.assertEquals(
                  0L, agent.getTopicRecycleUncommittedEventIntervalMs("recycle_topic", false));
              return invocation.callRealMethod();
            })
        .when(topicMeta)
        .getConfig();

    Assert.assertNull(agent.handleTopicMetaChanges(List.of(topicMeta)));
  }

  @Test
  public void testRecycleIntervalSnapshotRemovesAbsentOverride() {
    final SubscriptionTopicAgent agent = new SubscriptionTopicAgent();
    final long defaultInterval =
        SubscriptionConfig.getInstance().getSubscriptionRecycleUncommittedEventIntervalMs();
    Assert.assertNull(
        agent.handleTopicMetaChanges(
            List.of(
                createRecycleTopicMeta(false, "1200000"), createRecycleTopicMeta(true, "300000"))));
    Assert.assertNull(agent.handleTopicMetaChanges(List.of(createRecycleTopicMeta(true, null))));

    Assert.assertEquals(
        defaultInterval, agent.getTopicRecycleUncommittedEventIntervalMs("recycle_topic", false));
    Assert.assertEquals(
        defaultInterval, agent.getTopicRecycleUncommittedEventIntervalMs("recycle_topic", true));
  }

  @Test
  public void testInvalidSnapshotPreservesExistingRecycleInterval() {
    final SubscriptionTopicAgent agent = new SubscriptionTopicAgent();
    Assert.assertNull(agent.handleSingleTopicMetaChanges(createRecycleTopicMeta(false, "1200000")));
    Assert.assertNotNull(
        agent.handleTopicMetaChanges(List.of(createRecycleTopicMeta(false, "invalid"))));
    Assert.assertEquals(
        1200000L, agent.getTopicRecycleUncommittedEventIntervalMs("recycle_topic", false));
    Assert.assertTrue(agent.isTopicExisted("recycle_topic"));
  }

  @Test
  public void testFullSnapshotRemovesAbsentTopicWithoutRecycleOverride() {
    final SubscriptionTopicAgent agent = new SubscriptionTopicAgent();
    Assert.assertNull(agent.handleTopicMetaChanges(List.of(createRecycleTopicMeta(false, null))));
    Assert.assertTrue(agent.isTopicExisted("recycle_topic"));

    Assert.assertNull(agent.handleTopicMetaChanges(List.of()));

    Assert.assertFalse(agent.isTopicExisted("recycle_topic"));
  }

  @Test
  public void testSnapshotReplacesRecreatedTopicBeforeOwnerProgressionValidation() {
    final SubscriptionTopicAgent agent = new SubscriptionTopicAgent();
    Assert.assertNull(agent.handleSingleTopicMetaChanges(createOwnedTopicMeta(1L, "owner-1", 10L)));

    Assert.assertNull(
        agent.handleTopicMetaChanges(List.of(createOwnedTopicMeta(2L, "owner-2", 1L))));
    Assert.assertNull(
        agent.handleTopicMetaChanges(List.of(createOwnedTopicMeta(2L, "owner-2", 2L))));
  }

  @Test
  public void testSnapshotRejectsOwnerEpochRollbackForSameTopicInstance() {
    final SubscriptionTopicAgent agent = new SubscriptionTopicAgent();
    Assert.assertNull(agent.handleSingleTopicMetaChanges(createOwnedTopicMeta(1L, "owner-1", 10L)));

    Assert.assertNotNull(
        agent.handleTopicMetaChanges(List.of(createOwnedTopicMeta(1L, "owner-2", 1L))));
  }

  @Test
  public void testConsumerGroupModelOverridesClientDialectForTopicChecks() {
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

    try {
      final String topicName = "topic-" + UUID.randomUUID();
      final SubscriptionTopicAgent agent = new SubscriptionTopicAgent();
      final Map<String, String> treeTopicAttributes = new HashMap<>();
      treeTopicAttributes.put(
          SystemConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TREE_VALUE);
      Assert.assertNull(
          agent.handleSingleTopicMetaChanges(new TopicMeta(topicName, 1L, treeTopicAttributes)));

      final Map<String, String> tableTopicAttributes = new HashMap<>();
      tableTopicAttributes.put(
          SystemConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TABLE_VALUE);
      final TopicMeta tableTopicMeta = new TopicMeta(topicName, 1L, tableTopicAttributes);
      tableTopicMeta.transferOwner("owner-1", 1L);
      Assert.assertNull(agent.handleSingleTopicMetaChanges(tableTopicMeta));

      final Map<String, String> clientConsumerAttributes = new HashMap<>();
      clientConsumerAttributes.put(ConsumerConstant.CONSUMER_ID_KEY, consumerId);
      clientConsumerAttributes.put(ConsumerConstant.CONSUMER_GROUP_ID_KEY, consumerGroupId);
      clientConsumerAttributes.put(
          ConsumerConstant.SQL_DIALECT_KEY, SystemConstant.SQL_DIALECT_TREE_VALUE);
      final ConsumerConfig clientConsumerConfig = new ConsumerConfig(clientConsumerAttributes);
      final boolean tableModel = SubscriptionAgent.consumer().isTableModel(consumerGroupId);

      Assert.assertEquals(
          TSStatusCode.SUBSCRIPTION_OWNER_REQUIRED.getStatusCode(),
          agent.checkTopicOwner(clientConsumerConfig, topicName, tableModel).getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          agent
              .checkTopicReadPermissions(
                  "root", clientConsumerConfig, List.of(topicName), tableModel)
              .getCode());
    } finally {
      SubscriptionAgent.consumer().handleDropConsumerGroup(consumerGroupId);
    }
  }

  @Test
  public void testResolvedTableModelChecksPermissionWhenConsumerMetadataIsMissing() {
    final SubscriptionTopicAgent agent = new SubscriptionTopicAgent();
    final String consumerGroupId = "table-group-" + UUID.randomUUID();
    final ConsumerConfig consumerConfig =
        new ConsumerConfig(
            Map.of(
                ConsumerConstant.CONSUMER_ID_KEY,
                "consumer-" + UUID.randomUUID(),
                ConsumerConstant.CONSUMER_GROUP_ID_KEY,
                consumerGroupId,
                ConsumerConstant.SQL_DIALECT_KEY,
                SystemConstant.SQL_DIALECT_TABLE_VALUE));
    Assert.assertFalse(SubscriptionAgent.consumer().containsConsumerGroup(consumerGroupId));
    Assert.assertNull(
        agent.handleSingleTopicMetaChanges(
            createTableTopicMeta("column_name = \"temperature\"", "db", "t1")));

    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        agent
            .checkTopicReadPermissions(
                "unauthorized-" + UUID.randomUUID(), consumerConfig, List.of("topic"), true)
            .getCode());
  }

  public void testReadPermissionPathsUseEffectiveSourceBackdoor() throws Exception {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put("path", "root.original.**");
    attributes.put("source.path", "root.effective.**");

    Assert.assertEquals(
        List.of(new PartialPath("root.effective.**")),
        SubscriptionTopicAgent.getTopicReadPermissionPaths(new TopicMeta("topic", 1L, attributes)));
  }

  @Test
  public void testReadPermissionPathsSupportMultiplePathsAndExclusions() throws Exception {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(TopicConstant.PATH_KEY, "root.sg1.**, root.sg2.**");
    attributes.put("source.path.exclusion", "root.sg1.internal.**");
    attributes.put("source.pattern.exclusion", "root.sg2.internal");

    Assert.assertEquals(
        List.of(new PartialPath("root.sg1.**"), new PartialPath("root.sg2.**")),
        SubscriptionTopicAgent.getTopicReadPermissionPaths(new TopicMeta("topic", 1L, attributes)));
  }

  @Test
  public void testReadPermissionPathsSupportTopicPathInclusionAndExclusionWrapper()
      throws Exception {
    final TopicMeta topicMeta =
        new TopicMeta(
            "topic",
            1L,
            Map.of(
                TopicConstant.PATH_KEY,
                "INCLUSION(root.sg1.**,root.sg2.**), EXCLUSION(root.sg1.internal.**)"));

    Assert.assertEquals(
        List.of(new PartialPath("root.sg1.**"), new PartialPath("root.sg2.**")),
        SubscriptionTopicAgent.getTopicReadPermissionPaths(topicMeta));
  }

  @Test
  public void testReadPermissionPathsSupportMultiplePrefixPatterns() throws Exception {
    final TopicMeta topicMeta =
        new TopicMeta("topic", 1L, Map.of(TopicConstant.PATTERN_KEY, "root.sg1, root.sg2"));

    final List<PartialPath> paths = SubscriptionTopicAgent.getTopicReadPermissionPaths(topicMeta);

    Assert.assertEquals(8, paths.size());
    Assert.assertTrue(paths.contains(new PartialPath("root.sg1.**")));
    Assert.assertTrue(paths.contains(new PartialPath("root.sg2.**")));
  }

  @Test(expected = PipeException.class)
  public void testReadPermissionPathsRejectFullyExcludedInclusion() {
    final TopicMeta topicMeta =
        new TopicMeta(
            "topic",
            1L,
            Map.of(TopicConstant.PATH_KEY, "root.sg1.**", "source.path.exclusion", "root.sg1.**"));

    SubscriptionTopicAgent.getTopicReadPermissionPaths(topicMeta);
  }

  @Test
  public void testIncrementalReadPermissionPathsSupportMultiplePathsAndExclusions()
      throws Exception {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(TopicConstant.MODE_KEY, TopicConstant.MODE_INCREMENTAL_VALUE);
    attributes.put(TopicConstant.PATH_KEY, "root.sg1.**, root.sg2.**");
    attributes.put("source.path.exclusion", "root.sg1.internal.**");

    Assert.assertEquals(
        List.of(new PartialPath("root.sg1.**"), new PartialPath("root.sg2.**")),
        SubscriptionTopicAgent.getTopicReadPermissionPaths(new TopicMeta("topic", 1L, attributes)));
  }

  @Test
  public void testReadPermissionPathsIgnoreTreeExclusionAliases() throws Exception {
    Assert.assertEquals(
        List.of(new PartialPath("root.user.**")),
        SubscriptionTopicAgent.getTopicReadPermissionPaths(
            new TopicMeta(
                "topic",
                1L,
                Map.of(
                    "path", "root.user.**", "extractor.path.exclusion", "root.user.secret.**"))));
  }

  @Test
  public void testTableTopicReadPermissionUsesEffectiveSourceBackdoor() {
    final TopicMeta topicMeta =
        new TopicMeta(
            "topic",
            1L,
            Map.of(
                SystemConstant.SQL_DIALECT_KEY,
                SystemConstant.SQL_DIALECT_TABLE_VALUE,
                TopicConstant.MODE_KEY,
                TopicConstant.MODE_INCREMENTAL_VALUE,
                TopicConstant.DATABASE_KEY,
                "user_db",
                TopicConstant.TABLE_KEY,
                "t1",
                "source.database",
                "other_db",
                "source.table",
                "t2"));

    final TablePattern tablePattern =
        SubscriptionTopicAgent.getTableTopicReadPermissionPattern(topicMeta);

    Assert.assertEquals("other_db", tablePattern.getDatabasePattern());
    Assert.assertEquals("t2", tablePattern.getTablePattern());
  }

  @Test
  public void testIncrementalTreeTopicReadPermissionPathsUseEffectiveSourceBackdoor()
      throws Exception {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(TopicConstant.MODE_KEY, TopicConstant.MODE_INCREMENTAL_VALUE);
    attributes.put(TopicConstant.PATH_KEY, "root.original.**");
    attributes.put("source.path", "root.effective.**");

    Assert.assertEquals(
        List.of(new PartialPath("root.effective.**")),
        SubscriptionTopicAgent.getTopicReadPermissionPaths(new TopicMeta("topic", 1L, attributes)));
  }

  private static TopicMeta createOwnedTopicMeta(
      final long creationTime, final String ownerId, final long ownerEpoch) {
    final TopicMeta topicMeta = new TopicMeta("owned_topic", creationTime, Map.of());
    topicMeta.transferOwner(ownerId, ownerEpoch);
    return topicMeta;
  }

  private static TopicMeta createRecycleTopicMeta(
      final boolean tableModel, final String intervalMs) {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(
        SystemConstant.SQL_DIALECT_KEY,
        tableModel
            ? SystemConstant.SQL_DIALECT_TABLE_VALUE
            : SystemConstant.SQL_DIALECT_TREE_VALUE);
    if (intervalMs != null) {
      attributes.put(TopicConstant.RECYCLE_UNCOMMITTED_EVENT_INTERVAL_MS_KEY, intervalMs);
    }
    return new TopicMeta("recycle_topic", 1L, attributes);
  }

  @Test
  public void testColumnFilterRefreshSkippedForOwnerOnlyUpdate() {
    final TopicMeta oldMeta = createTableTopicMeta("column_name = \"temperature\"", "db", "t1");
    final Map<String, String> updatedAttributes = new HashMap<>();
    updatedAttributes.put(TopicConstant.OWNER_ID_KEY, "owner-1");
    updatedAttributes.put(TopicConstant.OWNER_EPOCH_KEY, "1");

    Assert.assertFalse(
        SubscriptionTopicAgent.shouldRefreshColumnFilter(
            oldMeta, oldMeta.deepCopyWithUpdatedAttributes(updatedAttributes)));
  }

  @Test
  public void testColumnFilterRefreshTriggeredForBindingInputUpdate() {
    final TopicMeta oldMeta = createTableTopicMeta("column_name = \"temperature\"", "db", "t1");

    Assert.assertTrue(
        SubscriptionTopicAgent.shouldRefreshColumnFilter(
            oldMeta, createTableTopicMeta("column_name = \"status\"", "db", "t1")));
    Assert.assertTrue(
        SubscriptionTopicAgent.shouldRefreshColumnFilter(
            oldMeta, createTableTopicMeta("column_name = \"temperature\"", "db2", "t1")));
    Assert.assertTrue(
        SubscriptionTopicAgent.shouldRefreshColumnFilter(
            oldMeta, createTableTopicMeta("column_name = \"temperature\"", "db", "t2")));
  }

  @Test
  public void testColumnFilterRefreshTriggeredForNewTableTopicOnly() {
    Assert.assertTrue(
        SubscriptionTopicAgent.shouldRefreshColumnFilter(
            null, createTableTopicMeta("column_name = \"temperature\"", "db", "t1")));
    Assert.assertFalse(
        SubscriptionTopicAgent.shouldRefreshColumnFilter(null, createTreeTopicMeta()));
  }

  @Test
  public void testTagFilterRefreshSkippedForOwnerOnlyUpdate() {
    final TopicMeta oldMeta =
        createTableTopicMeta("column_name = \"temperature\"", "region = \"north\"", "db", "t1");
    final Map<String, String> updatedAttributes = new HashMap<>();
    updatedAttributes.put(TopicConstant.OWNER_ID_KEY, "owner-1");
    updatedAttributes.put(TopicConstant.OWNER_EPOCH_KEY, "1");

    Assert.assertFalse(
        SubscriptionTopicAgent.shouldRefreshTagFilter(
            oldMeta, oldMeta.deepCopyWithUpdatedAttributes(updatedAttributes)));
  }

  @Test
  public void testTagFilterRefreshTriggeredForBindingInputUpdate() {
    final TopicMeta oldMeta =
        createTableTopicMeta("column_name = \"temperature\"", "region = \"north\"", "db", "t1");

    Assert.assertTrue(
        SubscriptionTopicAgent.shouldRefreshTagFilter(
            oldMeta,
            createTableTopicMeta(
                "column_name = \"temperature\"", "region = \"north\"", "db2", "t1")));
    Assert.assertTrue(
        SubscriptionTopicAgent.shouldRefreshTagFilter(
            oldMeta,
            createTableTopicMeta(
                "column_name = \"temperature\"", "region = \"north\"", "db", "t2")));
  }

  @Test
  public void testTagFilterRefreshTriggeredForCaseSensitiveExpressionUpdate() {
    final TopicMeta oldMeta =
        createTableTopicMeta("column_name = \"temperature\"", "region = \"north\"", "db", "t1");

    Assert.assertTrue(
        SubscriptionTopicAgent.shouldRefreshTagFilter(
            oldMeta,
            createTableTopicMeta(
                "column_name = \"temperature\"", "region = \"North\"", "db", "t1")));
  }

  @Test
  public void testTagFilterRefreshTriggeredForNewTableTopicOnly() {
    Assert.assertTrue(
        SubscriptionTopicAgent.shouldRefreshTagFilter(
            null,
            createTableTopicMeta(
                "column_name = \"temperature\"", "region = \"north\"", "db", "t1")));
    Assert.assertFalse(SubscriptionTopicAgent.shouldRefreshTagFilter(null, createTreeTopicMeta()));
  }

  private static TopicMeta createTableTopicMeta(
      final String columnFilter, final String database, final String table) {
    return createTableTopicMeta(columnFilter, null, database, table);
  }

  private static TopicMeta createTableTopicMeta(
      final String columnFilter,
      final String tagFilter,
      final String database,
      final String table) {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put("__system.sql-dialect", "table");
    attributes.put(TopicConstant.COLUMN_FILTER_KEY, columnFilter);
    if (tagFilter != null) {
      attributes.put(TopicConstant.TAG_FILTER_KEY, tagFilter);
    }
    attributes.put(TopicConstant.DATABASE_KEY, database);
    attributes.put(TopicConstant.TABLE_KEY, table);
    return new TopicMeta("topic", 1L, attributes);
  }

  private static TopicMeta createTreeTopicMeta() {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put("__system.sql-dialect", "tree");
    attributes.put(TopicConstant.PATH_KEY, "root.**");
    return new TopicMeta("topic", 1L, attributes);
  }
}
