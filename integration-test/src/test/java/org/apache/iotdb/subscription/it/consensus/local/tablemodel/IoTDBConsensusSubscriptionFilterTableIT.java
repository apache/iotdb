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

package org.apache.iotdb.subscription.it.consensus.local.tablemodel;

import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.session.subscription.consumer.table.SubscriptionTablePullConsumer;
import org.apache.iotdb.subscription.it.consensus.local.AbstractSubscriptionConsensusLocalIT;

import org.junit.Assert;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;

@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class, TableLocalStandaloneIT.class})
public class IoTDBConsensusSubscriptionFilterTableIT extends AbstractSubscriptionConsensusLocalIT {

  @Test
  public void testDatabaseAndTableFiltering() throws Exception {
    final ConsensusSubscriptionTableITSupport.TestIdentifiers ids =
        ConsensusSubscriptionTableITSupport.newIdentifiers("table_filter_database_and_table");
    final String database1 = ids.database("db1");
    final String database2 = ids.database("db2");
    final String table1 = "t1";
    final String table2 = "t2";
    SubscriptionTablePullConsumer consumer = null;

    try {
      ConsensusSubscriptionTableITSupport.createDatabaseAndTable(
          database1, table1, ConsensusSubscriptionTableITSupport.DEFAULT_TABLE_SCHEMA);
      ConsensusSubscriptionTableITSupport.createTable(
          database1, table2, ConsensusSubscriptionTableITSupport.DEFAULT_TABLE_SCHEMA);
      ConsensusSubscriptionTableITSupport.createDatabaseAndTable(
          database2, table1, ConsensusSubscriptionTableITSupport.DEFAULT_TABLE_SCHEMA);

      ConsensusSubscriptionTableITSupport.insertRows(database1, table1, 0L, 1, false);
      ConsensusSubscriptionTableITSupport.insertRows(database1, table2, 0L, 1, false);
      ConsensusSubscriptionTableITSupport.insertRows(database2, table1, 0L, 1, true);

      ConsensusSubscriptionTableITSupport.createConsensusTopic(ids.getTopic(), database1, table1);

      consumer =
          ConsensusSubscriptionTableITSupport.createConsumer(
              ids.getConsumerId(), ids.getConsumerGroupId());
      consumer.subscribe(ids.getTopic());

      final Set<String> expectedRowKeys =
          ConsensusSubscriptionTableITSupport.insertRows(database1, table1, 100L, 10, false);
      ConsensusSubscriptionTableITSupport.insertRows(database1, table2, 100L, 10, false);
      ConsensusSubscriptionTableITSupport.insertRows(database2, table1, 100L, 10, true);

      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumed =
          ConsensusSubscriptionTableITSupport.pollAndCommitUntilAtLeast(
              consumer, expectedRowKeys.size(), 50);

      ConsensusSubscriptionTableITSupport.assertExactRowKeys(expectedRowKeys, consumed);
      Assert.assertFalse(consumed.getRowsPerTable().containsKey(table2));
      Assert.assertFalse(consumed.getRowsPerDatabase().containsKey(database2));
      Assert.assertEquals(
          expectedRowKeys.size(),
          consumed.getRowsPerDatabase().getOrDefault(database1, 0).intValue());
      ConsensusSubscriptionTableITSupport.assertNoMoreMessages(consumer, 3, Duration.ofMillis(500));
    } finally {
      ConsensusSubscriptionTableITSupport.cleanup(consumer, ids.getTopic(), database1, database2);
    }
  }

  @Test
  public void testPollWithInfoTopicFilter() throws Exception {
    final ConsensusSubscriptionTableITSupport.TestIdentifiers ids =
        ConsensusSubscriptionTableITSupport.newIdentifiers("table_filter_poll_with_info");
    final String database = ids.getDatabase();
    final String table1 = "t1";
    final String table2 = "t2";
    final String topic1 = ids.topic("t1");
    final String topic2 = ids.topic("t2");
    final Set<String> subscribedTopics = new LinkedHashSet<>(Arrays.asList(topic1, topic2));
    SubscriptionTablePullConsumer consumer = null;

    try {
      ConsensusSubscriptionTableITSupport.createDatabaseAndTable(
          database, table1, ConsensusSubscriptionTableITSupport.DEFAULT_TABLE_SCHEMA);
      ConsensusSubscriptionTableITSupport.createTable(
          database, table2, ConsensusSubscriptionTableITSupport.DEFAULT_TABLE_SCHEMA);
      ConsensusSubscriptionTableITSupport.insertRows(database, table1, 0L, 1, false);
      ConsensusSubscriptionTableITSupport.insertRows(database, table2, 0L, 1, true);

      ConsensusSubscriptionTableITSupport.createConsensusTopic(topic1, database, table1);
      ConsensusSubscriptionTableITSupport.createConsensusTopic(topic2, database, table2);

      consumer =
          ConsensusSubscriptionTableITSupport.createConsumer(
              ids.getConsumerId(), ids.getConsumerGroupId());
      consumer.subscribe(subscribedTopics);

      final Set<String> expectedRowsTopic1 =
          ConsensusSubscriptionTableITSupport.insertRows(database, table1, 100L, 12, false);
      final Set<String> expectedRowsTopic2 =
          ConsensusSubscriptionTableITSupport.insertRows(database, table2, 200L, 8, true);

      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumedTopic1 =
          ConsensusSubscriptionTableITSupport.pollWithInfoAndCommitUntilAtLeast(
              consumer, Collections.singleton(topic1), expectedRowsTopic1.size(), 40);
      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumedTopic2 =
          ConsensusSubscriptionTableITSupport.pollWithInfoAndCommitUntilAtLeast(
              consumer, Collections.singleton(topic2), expectedRowsTopic2.size(), 40);

      ConsensusSubscriptionTableITSupport.assertExactRowKeys(expectedRowsTopic1, consumedTopic1);
      ConsensusSubscriptionTableITSupport.assertExactRowKeys(expectedRowsTopic2, consumedTopic2);
      Assert.assertEquals(
          expectedRowsTopic1.size(),
          consumedTopic1.getRowsPerTable().getOrDefault(table1, 0).intValue());
      Assert.assertEquals(
          expectedRowsTopic2.size(),
          consumedTopic2.getRowsPerTable().getOrDefault(table2, 0).intValue());
      ConsensusSubscriptionTableITSupport.assertNoMoreMessages(consumer, 3, Duration.ofMillis(500));
    } finally {
      ConsensusSubscriptionTableITSupport.cleanup(consumer, subscribedTopics, database);
    }
  }

  @Test
  public void testColumnFiltering() throws Exception {
    final ConsensusSubscriptionTableITSupport.TestIdentifiers ids =
        ConsensusSubscriptionTableITSupport.newIdentifiers("table_filter_columns");
    final String database = ids.getDatabase();
    final String table = "t1";
    final String schema = "tag1 STRING TAG, s1 INT64 FIELD, s2 DOUBLE FIELD, s3 BOOLEAN FIELD";
    final String expectedColumnSignature =
        ConsensusSubscriptionTableITSupport.normalizeColumnSignature("tag1", "s2");
    final Set<String> expectedSeenColumns = new LinkedHashSet<>(Arrays.asList("tag1", "s2"));
    final Set<String> expectedRowKeys = new LinkedHashSet<>();
    SubscriptionTablePullConsumer consumer = null;

    try {
      ConsensusSubscriptionTableITSupport.createDatabaseAndTable(database, table, schema);
      try (final ITableSession session = EnvFactory.getEnv().getTableSessionConnection()) {
        session.executeNonQueryStatement("use " + database);
        session.executeNonQueryStatement(
            "insert into "
                + table
                + "(tag1, s1, s2, s3, time) values ('bootstrap', 0, 0.0, true, 0)");
        session.executeNonQueryStatement("flush");
      }

      ConsensusSubscriptionTableITSupport.createConsensusTopic(
          ids.getTopic(), database, table, "column_name REGEXP \"(tag1|s2)\"");

      consumer =
          ConsensusSubscriptionTableITSupport.createConsumer(
              ids.getConsumerId(), ids.getConsumerGroupId());
      consumer.subscribe(ids.getTopic());

      try (final ITableSession session = EnvFactory.getEnv().getTableSessionConnection()) {
        session.executeNonQueryStatement("use " + database);
        for (int i = 1; i <= 10; i++) {
          final long timestamp = 100L + i;
          session.executeNonQueryStatement(
              String.format(
                  Locale.ROOT,
                  "insert into %s(tag1, s1, s2, s3, time) values ('tag_%d', %d, %.1f, %s, %d)",
                  table,
                  i,
                  i * 10L,
                  i + 0.5d,
                  i % 2 == 0 ? "true" : "false",
                  timestamp));
          expectedRowKeys.add(
              ConsensusSubscriptionTableITSupport.rowKey(database, table, timestamp));
        }
        session.executeNonQueryStatement("flush");
      }

      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumed =
          ConsensusSubscriptionTableITSupport.pollAndCommitUntilAtLeast(
              consumer, expectedRowKeys.size(), 50);

      ConsensusSubscriptionTableITSupport.assertExactRowKeys(expectedRowKeys, consumed);
      Assert.assertEquals(expectedSeenColumns, consumed.getSeenColumns());
      Assert.assertEquals(
          Collections.singleton(expectedColumnSignature), consumed.getSeenColumnSignatures());
      Assert.assertFalse(consumed.getSeenColumns().contains("s1"));
      Assert.assertFalse(consumed.getSeenColumns().contains("s3"));
      ConsensusSubscriptionTableITSupport.assertNoMoreMessages(consumer, 3, Duration.ofMillis(500));
    } finally {
      ConsensusSubscriptionTableITSupport.cleanup(consumer, ids.getTopic(), database);
    }
  }

  @Test
  public void testColumnFilteringWithNoMatchedColumnsReturnsNothing() throws Exception {
    final ConsensusSubscriptionTableITSupport.TestIdentifiers ids =
        ConsensusSubscriptionTableITSupport.newIdentifiers("table_filter_columns_no_match");
    final String database = ids.getDatabase();
    final String table = "t1";
    final String schema = "tag1 STRING TAG, s1 INT64 FIELD, s2 DOUBLE FIELD";
    final String expectedColumnSignature =
        ConsensusSubscriptionTableITSupport.normalizeColumnSignature("tag1", "s2");
    SubscriptionTablePullConsumer consumer = null;

    try {
      ConsensusSubscriptionTableITSupport.createDatabaseAndTable(database, table, schema);
      try (final ITableSession session = EnvFactory.getEnv().getTableSessionConnection()) {
        session.executeNonQueryStatement("use " + database);
        session.executeNonQueryStatement(
            "insert into " + table + "(tag1, s1, s2, time) values ('bootstrap', 0, 0.0, 0)");
        session.executeNonQueryStatement("flush");
      }

      ConsensusSubscriptionTableITSupport.createConsensusTopic(
          ids.getTopic(), database, table, "column_name = \"not_exist\"");

      consumer =
          ConsensusSubscriptionTableITSupport.createConsumer(
              ids.getConsumerId(), ids.getConsumerGroupId());
      consumer.subscribe(ids.getTopic());

      try (final ITableSession session = EnvFactory.getEnv().getTableSessionConnection()) {
        session.executeNonQueryStatement("use " + database);
        for (int i = 1; i <= 5; i++) {
          session.executeNonQueryStatement(
              String.format(
                  Locale.ROOT,
                  "insert into %s(tag1, s1, s2, time) values ('tag_%d', %d, %.1f, %d)",
                  table,
                  i,
                  i * 10L,
                  i + 0.25d,
                  200L + i));
        }
        session.executeNonQueryStatement("flush");
      }

      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumed =
          ConsensusSubscriptionTableITSupport.pollAndCommitUntilAtLeast(consumer, 0, 20);

      Assert.assertEquals(0, consumed.getRowCount());
      Assert.assertTrue(consumed.getRowKeys().isEmpty());
      Assert.assertTrue(consumed.getSeenColumns().isEmpty());
      Assert.assertTrue(consumed.getSeenColumnSignatures().isEmpty());

      ConsensusSubscriptionTableITSupport.alterConsensusTopicColumnFilter(
          ids.getTopic(), "column_name = \"s2\"");
      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumedAfterEmptyWindow =
          ConsensusSubscriptionTableITSupport.insertRowsAndPollUntilColumnSignature(
              consumer, database, table, 300L, 3, true, false, expectedColumnSignature, 50);

      Assert.assertTrue(
          consumedAfterEmptyWindow.getSeenColumnSignatures().contains(expectedColumnSignature));
      Assert.assertTrue(consumedAfterEmptyWindow.getSeenColumns().contains("s2"));
      Assert.assertFalse(consumedAfterEmptyWindow.getSeenColumns().contains("s1"));
      ConsensusSubscriptionTableITSupport.assertNoMoreMessages(consumer, 3, Duration.ofMillis(500));
    } finally {
      ConsensusSubscriptionTableITSupport.cleanup(consumer, ids.getTopic(), database);
    }
  }

  @Test
  public void testTagFilteringAndAlterInConsensusQueue() throws Exception {
    final ConsensusSubscriptionTableITSupport.TestIdentifiers ids =
        ConsensusSubscriptionTableITSupport.newIdentifiers("table_filter_tags");
    final String database = ids.getDatabase();
    final String table = "t1";
    final String schema = "tag1 STRING TAG, s1 INT64 FIELD, s2 DOUBLE FIELD";
    final String expectedColumnSignature =
        ConsensusSubscriptionTableITSupport.normalizeColumnSignature("tag1", "s2");
    SubscriptionTablePullConsumer consumer = null;

    try {
      ConsensusSubscriptionTableITSupport.createDatabaseAndTable(database, table, schema);
      try (final ITableSession session = EnvFactory.getEnv().getTableSessionConnection()) {
        session.executeNonQueryStatement("use " + database);
        session.executeNonQueryStatement(
            "insert into " + table + "(tag1, s1, s2, time) values ('bootstrap', 0, 0.0, 0)");
        session.executeNonQueryStatement("flush");
      }

      ConsensusSubscriptionTableITSupport.createConsensusTopic(
          ids.getTopic(), database, table, "column_name = \"s2\"", "tag1 = \"keep\"");

      consumer =
          ConsensusSubscriptionTableITSupport.createConsumer(
              ids.getConsumerId(), ids.getConsumerGroupId());
      consumer.subscribe(ids.getTopic());

      final Set<String> expectedBeforeAlter = new LinkedHashSet<>();
      try (final ITableSession session = EnvFactory.getEnv().getTableSessionConnection()) {
        session.executeNonQueryStatement("use " + database);
        for (int i = 1; i <= 5; i++) {
          final long timestamp = 100L + i;
          final String tag = i % 2 == 1 ? "keep" : "drop";
          session.executeNonQueryStatement(
              String.format(
                  Locale.ROOT,
                  "insert into %s(tag1, s1, s2, time) values ('%s', %d, %.1f, %d)",
                  table,
                  tag,
                  i * 10L,
                  i + 0.5d,
                  timestamp));
          if ("keep".equals(tag)) {
            expectedBeforeAlter.add(
                ConsensusSubscriptionTableITSupport.rowKey(database, table, timestamp));
          }
        }
        session.executeNonQueryStatement("flush");
      }

      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumedBeforeAlter =
          ConsensusSubscriptionTableITSupport.pollAndCommitUntilContains(
              consumer, expectedBeforeAlter, 50);
      ConsensusSubscriptionTableITSupport.assertExactRowKeys(
          expectedBeforeAlter, consumedBeforeAlter);
      Assert.assertEquals(
          Collections.singleton(expectedColumnSignature),
          consumedBeforeAlter.getSeenColumnSignatures());

      ConsensusSubscriptionTableITSupport.alterConsensusTopicTagFilter(
          ids.getTopic(), "tag1 LIKE \"t1_tag_%\"");
      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumedAfterAlter =
          ConsensusSubscriptionTableITSupport.insertRowsAndPollUntilColumnSignature(
              consumer, database, table, 200L, 3, true, false, expectedColumnSignature, 60);
      Assert.assertTrue(consumedAfterAlter.getRowCount() > 0);
      Assert.assertTrue(
          consumedAfterAlter.getSeenColumnSignatures().contains(expectedColumnSignature));
      ConsensusSubscriptionTableITSupport.assertNoMoreMessages(consumer, 3, Duration.ofMillis(500));
    } finally {
      ConsensusSubscriptionTableITSupport.cleanup(consumer, ids.getTopic(), database);
    }
  }

  @Test
  public void testColumnFilteringComplexOperatorsInConsensusQueue() throws Exception {
    final ConsensusSubscriptionTableITSupport.TestIdentifiers ids =
        ConsensusSubscriptionTableITSupport.newIdentifiers("table_filter_complex_operators");
    final String database = ids.getDatabase();
    final String table = "t1";
    final String schema = "tag1 STRING TAG, s1 INT64 FIELD, s2 DOUBLE FIELD, s3 BOOLEAN FIELD";
    final String expectedColumnSignature =
        ConsensusSubscriptionTableITSupport.normalizeColumnSignature("tag1", "s2");
    final String columnFilter =
        "datatype IS NOT NULL"
            + " AND column_name != \"s1\""
            + " AND column_name NOT IN (\"s1\", \"s3\")"
            + " AND column_name NOT LIKE \"unknown%\""
            + " AND column_name NOT REGEXP \"unknown.*\""
            + " AND (column_name LIKE \"s%\" OR column_name = \"tag1\")";
    SubscriptionTablePullConsumer consumer = null;

    try {
      ConsensusSubscriptionTableITSupport.createDatabaseAndTable(database, table, schema);
      ConsensusSubscriptionTableITSupport.insertRows(database, table, 0L, 1, true, true, true);

      ConsensusSubscriptionTableITSupport.createConsensusTopic(
          ids.getTopic(), database, table, columnFilter);

      consumer =
          ConsensusSubscriptionTableITSupport.createConsumer(
              ids.getConsumerId(), ids.getConsumerGroupId());
      consumer.subscribe(ids.getTopic());

      final Set<String> expectedRows =
          ConsensusSubscriptionTableITSupport.insertRows(
              database, table, 250L, 5, true, true, true);
      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumed =
          ConsensusSubscriptionTableITSupport.pollAndCommitUntilAtLeast(
              consumer, expectedRows.size(), 50);

      ConsensusSubscriptionTableITSupport.assertExactRowKeys(expectedRows, consumed);
      Assert.assertEquals(
          Collections.singleton(expectedColumnSignature), consumed.getSeenColumnSignatures());
      Assert.assertFalse(consumed.getSeenColumns().contains("s1"));
      Assert.assertFalse(consumed.getSeenColumns().contains("s3"));
      ConsensusSubscriptionTableITSupport.assertNoMoreMessages(consumer, 3, Duration.ofMillis(500));
    } finally {
      ConsensusSubscriptionTableITSupport.cleanup(consumer, ids.getTopic(), database);
    }
  }

  @Test
  public void testColumnFilteringAlterRebindsConsensusQueue() throws Exception {
    final ConsensusSubscriptionTableITSupport.TestIdentifiers ids =
        ConsensusSubscriptionTableITSupport.newIdentifiers("table_filter_alter_rebind");
    final String database = ids.getDatabase();
    final String table = "t1";
    final String schema = "tag1 STRING TAG, s1 INT64 FIELD, s2 DOUBLE FIELD, s3 BOOLEAN FIELD";
    final String tagAndS1Signature =
        ConsensusSubscriptionTableITSupport.normalizeColumnSignature("tag1", "s1");
    final String tagAndS2Signature =
        ConsensusSubscriptionTableITSupport.normalizeColumnSignature("tag1", "s2");
    SubscriptionTablePullConsumer consumer = null;

    try {
      ConsensusSubscriptionTableITSupport.createDatabaseAndTable(database, table, schema);
      ConsensusSubscriptionTableITSupport.insertRows(database, table, 0L, 1, true, true, true);

      ConsensusSubscriptionTableITSupport.createConsensusTopic(
          ids.getTopic(), database, table, "column_name = \"s1\"");

      consumer =
          ConsensusSubscriptionTableITSupport.createConsumer(
              ids.getConsumerId(), ids.getConsumerGroupId());
      consumer.subscribe(ids.getTopic());

      final Set<String> beforeAlterRows =
          ConsensusSubscriptionTableITSupport.insertRows(
              database, table, 100L, 5, true, true, true);
      final ConsensusSubscriptionTableITSupport.ConsumedRecords beforeAlterConsumed =
          ConsensusSubscriptionTableITSupport.pollAndCommitUntilAtLeast(
              consumer, beforeAlterRows.size(), 50);

      ConsensusSubscriptionTableITSupport.assertExactRowKeys(beforeAlterRows, beforeAlterConsumed);
      Assert.assertEquals(
          Collections.singleton(tagAndS1Signature), beforeAlterConsumed.getSeenColumnSignatures());
      ConsensusSubscriptionTableITSupport.assertNoMoreMessages(consumer, 3, Duration.ofMillis(500));

      ConsensusSubscriptionTableITSupport.alterConsensusTopicColumnFilter(
          ids.getTopic(), "column_name = \"s2\"");

      final ConsensusSubscriptionTableITSupport.ConsumedRecords afterAlterConsumed =
          ConsensusSubscriptionTableITSupport.insertRowsAndPollUntilColumnSignature(
              consumer, database, table, 200L, 5, true, true, tagAndS2Signature, 60);

      Assert.assertTrue(afterAlterConsumed.getSeenColumnSignatures().contains(tagAndS2Signature));
      Assert.assertFalse(afterAlterConsumed.getSeenColumns().contains("s3"));
      ConsensusSubscriptionTableITSupport.assertNoMoreMessages(consumer, 3, Duration.ofMillis(500));
    } finally {
      ConsensusSubscriptionTableITSupport.cleanup(consumer, ids.getTopic(), database);
    }
  }

  @Test
  public void testColumnFilteringConsistentAcrossConsumerGroups() throws Exception {
    final ConsensusSubscriptionTableITSupport.TestIdentifiers ids =
        ConsensusSubscriptionTableITSupport.newIdentifiers("table_filter_multi_group");
    final String database = ids.getDatabase();
    final String table = "t1";
    final String schema = "tag1 STRING TAG, s1 INT64 FIELD, s2 DOUBLE FIELD, s3 BOOLEAN FIELD";
    final String expectedColumnSignature =
        ConsensusSubscriptionTableITSupport.normalizeColumnSignature("tag1", "s2");
    SubscriptionTablePullConsumer consumer1 = null;
    SubscriptionTablePullConsumer consumer2 = null;

    try {
      ConsensusSubscriptionTableITSupport.createDatabaseAndTable(database, table, schema);
      ConsensusSubscriptionTableITSupport.insertRows(database, table, 0L, 1, true, true, true);

      ConsensusSubscriptionTableITSupport.createConsensusTopic(
          ids.getTopic(), database, table, "column_name = \"s2\"");

      consumer1 =
          ConsensusSubscriptionTableITSupport.createConsumer(
              ids.consumer("g1"), ids.consumerGroup("g1"));
      consumer2 =
          ConsensusSubscriptionTableITSupport.createConsumer(
              ids.consumer("g2"), ids.consumerGroup("g2"));
      consumer1.subscribe(ids.getTopic());
      consumer2.subscribe(ids.getTopic());

      final Set<String> expectedRows =
          ConsensusSubscriptionTableITSupport.insertRows(
              database, table, 300L, 6, true, true, true);
      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumed1 =
          ConsensusSubscriptionTableITSupport.pollAndCommitUntilAtLeast(
              consumer1, expectedRows.size(), 50);
      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumed2 =
          ConsensusSubscriptionTableITSupport.pollAndCommitUntilAtLeast(
              consumer2, expectedRows.size(), 50);

      ConsensusSubscriptionTableITSupport.assertExactRowKeys(expectedRows, consumed1);
      ConsensusSubscriptionTableITSupport.assertExactRowKeys(expectedRows, consumed2);
      Assert.assertEquals(consumed1.getRowKeys(), consumed2.getRowKeys());
      Assert.assertEquals(
          Collections.singleton(expectedColumnSignature), consumed1.getSeenColumnSignatures());
      Assert.assertEquals(
          Collections.singleton(expectedColumnSignature), consumed2.getSeenColumnSignatures());
      ConsensusSubscriptionTableITSupport.assertNoMoreMessages(
          consumer1, 3, Duration.ofMillis(500));
      ConsensusSubscriptionTableITSupport.assertNoMoreMessages(
          consumer2, 3, Duration.ofMillis(500));
    } finally {
      if (consumer2 != null) {
        try {
          consumer2.unsubscribe(Collections.singleton(ids.getTopic()));
        } catch (final Exception ignored) {
          // ignored on cleanup
        }
        try {
          consumer2.close();
        } catch (final Exception ignored) {
          // ignored on cleanup
        }
      }
      ConsensusSubscriptionTableITSupport.cleanup(consumer1, ids.getTopic(), database);
    }
  }
}
