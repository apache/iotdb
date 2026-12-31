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

package org.apache.iotdb.subscription.it.consensus.local;

import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.isession.ISession;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.config.MppBaseConfig;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.ClusterIT;
import org.apache.iotdb.rpc.subscription.config.TopicConstant;
import org.apache.iotdb.session.subscription.SubscriptionSessionWrapper;
import org.apache.iotdb.session.subscription.SubscriptionTreeSession;
import org.apache.iotdb.session.subscription.consumer.tree.SubscriptionTreePullConsumer;
import org.apache.iotdb.session.subscription.payload.SubscriptionMessage;
import org.apache.iotdb.session.subscription.payload.SubscriptionRecordHandler;
import org.apache.iotdb.subscription.it.AbstractSubscriptionIT;

import org.apache.thrift.transport.TTransport;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.read.query.dataset.ResultSet;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@RunWith(IoTDBTestRunner.class)
@Category({ClusterIT.class})
public class IoTDBConsensusSubscriptionRedeliveryIT extends AbstractSubscriptionIT {

  private static final int DATA_NODE_COUNT = 3;
  private static final int DATA_REGION_COUNT = 6;
  private static final int DEVICE_COUNT = 10;
  private static final int SENSOR_COUNT = 100;
  private static final int ROWS_PER_DEVICE = 4_000;
  private static final int ROWS_PER_SMALL_ROUND = 200;
  private static final int SMALL_ROUND_COUNT = 11;
  private static final int ROWS_PER_TABLET = 2;
  private static final long HEARTBEAT_INTERVAL_MS = 250L;
  private static final Duration POLL_TIMEOUT = Duration.ofMillis(250L);
  private static final Duration DRAIN_TIMEOUT = Duration.ofMinutes(5);

  @Override
  @Before
  public void setUp() throws Exception {
    super.setUp();
    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setConfigNodeConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS)
        .setSchemaRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS)
        .setDataRegionConsensusProtocolClass(ConsensusFactory.IOT_CONSENSUS)
        .setDataRegionGroupExtensionPolicy("CUSTOM")
        .setDefaultDataRegionGroupNumPerDatabase(DATA_REGION_COUNT)
        .setDataRegionPerDataNode(2)
        .setSchemaReplicationFactor(1)
        .setDataReplicationFactor(2)
        .setAutoCreateSchemaEnabled(true)
        .setPipeMemoryManagementEnabled(false)
        .setIsPipeEnableMemoryCheck(false);

    final Properties dataNodeProperties = new Properties();
    dataNodeProperties.setProperty("subscription_enabled", "true");
    dataNodeProperties.setProperty("subscription_poll_max_blocking_time_ms", "250");
    dataNodeProperties.setProperty("subscription_consensus_prefetching_queue_capacity", "256");
    // Small segments create a long covered-WAL history without a long benchmark run.
    dataNodeProperties.setProperty("wal_file_size_threshold_in_byte", "8192");
    ((MppBaseConfig) EnvFactory.getEnv().getConfig().getDataNodeCommonConfig())
        .updateProperties(dataNodeProperties);

    final Properties configNodeProperties = new Properties();
    configNodeProperties.setProperty("subscription_enabled", "true");
    ((MppBaseConfig) EnvFactory.getEnv().getConfig().getConfigNodeCommonConfig())
        .updateProperties(configNodeProperties);

    EnvFactory.getEnv().initClusterEnvironment(1, DATA_NODE_COUNT);
  }

  @Override
  @After
  public void tearDown() throws Exception {
    try {
      EnvFactory.getEnv().cleanClusterEnvironment();
    } finally {
      super.tearDown();
    }
  }

  @Test
  public void testRepeatedHardDisconnectRedeliversFromFullMultiRegionBacklog() throws Exception {
    final ConsensusSubscriptionITSupport.TestIdentifiers ids =
        ConsensusSubscriptionITSupport.newIdentifiers("wal_redelivery_restart");
    final Set<String> finalBacklogRows = new LinkedHashSet<>();
    SubscriptionTreePullConsumer consumer = null;

    try {
      ConsensusSubscriptionITSupport.createDatabase(ids.getDatabase());
      createLeaderOnlyTopic(ids.getTopic(), ids.getDatabase());

      final List<IMeasurementSchema> schemas = createMeasurementSchemas();
      try (final ISession writer = EnvFactory.getEnv().getSessionConnection()) {
        Set<String> previousRoundRows = new LinkedHashSet<>();

        for (int round = 0; round <= SMALL_ROUND_COUNT; round++) {
          consumer = createConsumer(ids);
          consumer.subscribe(ids.getTopic());

          if (!previousRoundRows.isEmpty()) {
            ConsensusSubscriptionITSupport.assertExactRowKeys(
                previousRoundRows, consumeAndCommitRows(consumer, previousRoundRows));
          }

          if (round < SMALL_ROUND_COUNT) {
            previousRoundRows =
                writeRows(
                    writer,
                    ids.getDatabase(),
                    schemas,
                    round * ROWS_PER_SMALL_ROUND,
                    ROWS_PER_SMALL_ROUND);
            Assert.assertFalse(
                "Expected rows before the consumer is disconnected",
                pollNonEmpty(consumer, "round " + round).isEmpty());
            disconnectWithoutClose(consumer);
            consumer = null;
            continue;
          }

          final int rowsWrittenBeforeBacklog = SMALL_ROUND_COUNT * ROWS_PER_SMALL_ROUND;
          finalBacklogRows.addAll(
              writeRows(
                  writer,
                  ids.getDatabase(),
                  schemas,
                  rowsWrittenBeforeBacklog,
                  ROWS_PER_DEVICE - rowsWrittenBeforeBacklog));
          Assert.assertEquals(
              "Unexpected number of rows in the final write phase",
              DEVICE_COUNT * (ROWS_PER_DEVICE - rowsWrittenBeforeBacklog),
              finalBacklogRows.size());

          Assert.assertFalse(
              "Expected a detached event before the last hard disconnect",
              pollNonEmpty(consumer, "full backlog").isEmpty());
          for (int poll = 0; poll < 3; poll++) {
            consumer.poll(POLL_TIMEOUT);
          }
          disconnectWithoutClose(consumer);
          consumer = null;
        }
      }

      consumer = createConsumer(ids);
      consumer.subscribe(ids.getTopic());
      final List<SubscriptionMessage> firstResumedBatch = pollNonEmpty(consumer, "final resume");
      final ConsensusSubscriptionITSupport.ConsumedRecords resumedRows =
          consumeRows(firstResumedBatch);
      consumer.commitSync(firstResumedBatch);
      drainAndCommitRows(consumer, finalBacklogRows, resumedRows);

      ConsensusSubscriptionITSupport.assertExactRowKeys(finalBacklogRows, resumedRows);
      Assert.assertEquals(
          "Expected subscription progress for every DataRegion",
          DATA_REGION_COUNT,
          consumer.committedPositions(ids.getTopic()).getRegionProgress().size());
    } finally {
      ConsensusSubscriptionITSupport.cleanup(consumer, ids.getTopic(), ids.getDatabase());
    }
  }

  private static void createLeaderOnlyTopic(final String topicName, final String database)
      throws Exception {
    try (final SubscriptionTreeSession session =
        new SubscriptionTreeSession(
            EnvFactory.getEnv().getIP(), Integer.parseInt(EnvFactory.getEnv().getPort()))) {
      session.open();
      session.dropTopicIfExists(topicName);
      final Properties properties = new Properties();
      properties.setProperty(TopicConstant.MODE_KEY, TopicConstant.MODE_INCREMENTAL_VALUE);
      properties.setProperty(TopicConstant.FORMAT_KEY, TopicConstant.FORMAT_RECORD_HANDLER_VALUE);
      properties.setProperty(TopicConstant.PATH_KEY, database + ".**");
      properties.setProperty(
          TopicConstant.ORDER_MODE_KEY, TopicConstant.ORDER_MODE_LEADER_ONLY_VALUE);
      session.createTopic(topicName, properties);
    }
  }

  private static SubscriptionTreePullConsumer createConsumer(
      final ConsensusSubscriptionITSupport.TestIdentifiers ids) throws Exception {
    final SubscriptionTreePullConsumer consumer =
        new SubscriptionTreePullConsumer.Builder()
            .host(EnvFactory.getEnv().getIP())
            .port(Integer.parseInt(EnvFactory.getEnv().getPort()))
            .consumerId(ids.getConsumerId())
            .consumerGroupId(ids.getConsumerGroupId())
            .heartbeatIntervalMs(HEARTBEAT_INTERVAL_MS)
            .endpointsSyncIntervalMs(HEARTBEAT_INTERVAL_MS)
            .autoCommit(false)
            .buildPullConsumer();
    consumer.open();
    return consumer;
  }

  private static List<IMeasurementSchema> createMeasurementSchemas() {
    final List<IMeasurementSchema> schemas = new ArrayList<>(SENSOR_COUNT);
    for (int sensor = 0; sensor < SENSOR_COUNT; sensor++) {
      schemas.add(new MeasurementSchema("sensor_" + sensor, TSDataType.INT64));
    }
    return schemas;
  }

  private static Set<String> writeRows(
      final ISession session,
      final String database,
      final List<IMeasurementSchema> schemas,
      final int startRow,
      final int rowCount)
      throws Exception {
    final Set<String> rowKeys = new LinkedHashSet<>(DEVICE_COUNT * rowCount);
    for (int deviceIndex = 0; deviceIndex < DEVICE_COUNT; deviceIndex++) {
      final String device = database + ".device_" + deviceIndex;
      for (int offset = 0; offset < rowCount; offset += ROWS_PER_TABLET) {
        final int batchSize = Math.min(ROWS_PER_TABLET, rowCount - offset);
        final Tablet tablet = new Tablet(device, schemas, batchSize);
        for (int row = 0; row < batchSize; row++) {
          final int timestamp = startRow + offset + row;
          tablet.addTimestamp(row, timestamp);
          for (int sensor = 0; sensor < SENSOR_COUNT; sensor++) {
            tablet.addValue(
                schemas.get(sensor).getMeasurementName(), row, timestamp * 100L + sensor);
          }
          rowKeys.add(ConsensusSubscriptionITSupport.rowKey(device, timestamp));
        }
        session.insertTablet(tablet);
      }
    }
    session.executeNonQueryStatement("flush");
    return rowKeys;
  }

  private static ConsensusSubscriptionITSupport.ConsumedRecords consumeAndCommitRows(
      final SubscriptionTreePullConsumer consumer, final Set<String> expectedRows)
      throws Exception {
    final ConsensusSubscriptionITSupport.ConsumedRecords consumedRows =
        new ConsensusSubscriptionITSupport.ConsumedRecords();
    final List<SubscriptionMessage> firstBatch = pollNonEmpty(consumer, "recovered round");
    consumedRows.merge(consumeRows(firstBatch));
    consumer.commitSync(firstBatch);
    drainAndCommitRows(consumer, expectedRows, consumedRows);
    return consumedRows;
  }

  private static void drainAndCommitRows(
      final SubscriptionTreePullConsumer consumer,
      final Set<String> expectedRows,
      final ConsensusSubscriptionITSupport.ConsumedRecords consumedRows)
      throws Exception {
    final long deadlineNanos = System.nanoTime() + DRAIN_TIMEOUT.toNanos();
    while (!consumedRows.getRowKeys().containsAll(expectedRows)
        && System.nanoTime() < deadlineNanos) {
      final List<SubscriptionMessage> messages = consumer.poll(POLL_TIMEOUT);
      if (messages.isEmpty()) {
        continue;
      }
      consumedRows.merge(consumeRows(messages));
      consumer.commitSync(messages);
    }
    Assert.assertTrue(
        "Timed out waiting for rows "
            + expectedRows.size()
            + ", received "
            + consumedRows.getUniqueRowCount(),
        consumedRows.getRowKeys().containsAll(expectedRows));
  }

  private static List<SubscriptionMessage> pollNonEmpty(
      final SubscriptionTreePullConsumer consumer, final String phase) throws Exception {
    final List<SubscriptionMessage> messages = consumer.poll(POLL_TIMEOUT);
    Assert.assertFalse("Expected subscription records in " + phase, messages.isEmpty());
    return messages;
  }

  private static ConsensusSubscriptionITSupport.ConsumedRecords consumeRows(
      final List<SubscriptionMessage> messages) throws Exception {
    final ConsensusSubscriptionITSupport.ConsumedRecords consumedRows =
        new ConsensusSubscriptionITSupport.ConsumedRecords();
    for (final SubscriptionMessage message : messages) {
      for (final ResultSet resultSet : message.getResultSets()) {
        final SubscriptionRecordHandler.SubscriptionResultSet subscriptionResultSet =
            (SubscriptionRecordHandler.SubscriptionResultSet) resultSet;
        final List<String> columnNames = subscriptionResultSet.getColumnNames();
        final String devicePath = devicePath(columnNames);
        while (subscriptionResultSet.hasNext()) {
          final RowRecord record = subscriptionResultSet.nextRecord();
          consumedRows.addRow(devicePath, record.getTimestamp());
        }
      }
    }
    return consumedRows;
  }

  private static String devicePath(final List<String> columnNames) {
    Assert.assertTrue("Expected timestamp and at least one measurement", columnNames.size() > 1);
    final String firstMeasurement = columnNames.get(1);
    final int lastDot = firstMeasurement.lastIndexOf('.');
    Assert.assertTrue("Expected a qualified measurement path", lastDot > 0);
    return firstMeasurement.substring(0, lastDot);
  }

  private static void disconnectWithoutClose(final SubscriptionTreePullConsumer consumer)
      throws Exception {
    final AtomicBoolean isClosed = (AtomicBoolean) getField(consumer, "isClosed");
    isClosed.set(true);
    TimeUnit.MILLISECONDS.sleep(HEARTBEAT_INTERVAL_MS * 2L);

    final Map<?, ?> providers =
        (Map<?, ?>) getField(getField(consumer, "providers"), "subscriptionProviders");
    Assert.assertEquals("Expected one provider per DataNode", DATA_NODE_COUNT, providers.size());
    for (final Object provider : providers.values()) {
      final SubscriptionSessionWrapper session =
          (SubscriptionSessionWrapper) getField(provider, "session");
      final TTransport transport =
          (TTransport) getField(session.getSessionConnection(), "transport");
      Assert.assertTrue("Expected an open subscription transport", transport.isOpen());
      transport.close();
    }
  }

  private static Object getField(final Object target, final String name) throws Exception {
    for (Class<?> type = target.getClass(); type != null; type = type.getSuperclass()) {
      try {
        final Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
      } catch (final NoSuchFieldException ignored) {
        // Subscription client state is declared in its base classes.
      }
    }
    throw new NoSuchFieldException(name);
  }
}
