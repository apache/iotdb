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

import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.schema.column.ColumnHeaderConstant;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.config.MppBaseConfig;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.rpc.UrlUtils;
import org.apache.iotdb.session.TableSessionBuilder;
import org.apache.iotdb.session.subscription.consumer.table.SubscriptionTablePullConsumer;
import org.apache.iotdb.session.subscription.consumer.table.SubscriptionTablePullConsumerBuilder;
import org.apache.iotdb.subscription.it.AbstractSubscriptionIT;

import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

@RunWith(IoTDBTestRunner.class)
@Category({TableClusterIT.class})
public class IoTDBConsensusSubscriptionLeaderFailoverTableIT extends AbstractSubscriptionIT {

  private static final Pattern IOT_CONSENSUS_METRIC_PATTERN =
      Pattern.compile("iot_consensus\\{([^}]*)}\\s+(\\S+)");
  private static final Pattern SUBSCRIPTION_QUEUE_METRIC_PATTERN =
      Pattern.compile("(subscription_consensus_[a-z_]+)\\{([^}]*)}\\s+(\\S+)");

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
        .setSchemaReplicationFactor(1)
        .setDataReplicationFactor(3)
        .setDefaultDataRegionGroupNumPerDatabase(1)
        .setAutoCreateSchemaEnabled(true)
        .setPipeMemoryManagementEnabled(false)
        .setIsPipeEnableMemoryCheck(false);

    final Properties dataNodeProperties = new Properties();
    dataNodeProperties.setProperty("subscription_enabled", "true");
    dataNodeProperties.setProperty("subscription_consensus_commit_persist_interval", "1");
    dataNodeProperties.setProperty("subscription_consensus_commit_fsync_enabled", "true");
    ((MppBaseConfig) EnvFactory.getEnv().getConfig().getDataNodeCommonConfig())
        .updateProperties(dataNodeProperties);
    EnvFactory.getEnv()
        .getConfig()
        .getDataNodeConfig()
        .setMetricReporterType(Collections.singletonList("PROMETHEUS"));
    EnvFactory.getEnv().initClusterEnvironment(1, 3);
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
  public void testSubscriptionContinuesAfterSameWriterRuntimeRefreshAndLeaderFailovers()
      throws Exception {
    final ConsensusSubscriptionTableITSupport.TestIdentifiers ids =
        ConsensusSubscriptionTableITSupport.newIdentifiers("leader_kill_9");
    final String tableName = "t1";
    SubscriptionTablePullConsumer consumer = null;

    try {
      ConsensusSubscriptionTableITSupport.bootstrapDatabaseAndTable(
          ids.getDatabase(), tableName, ConsensusSubscriptionTableITSupport.DEFAULT_TABLE_SCHEMA);
      ConsensusSubscriptionTableITSupport.createConsensusTopic(ids.getTopic(), ".*", ".*");
      consumer = createConsumer(ids);
      consumer.subscribe(ids.getTopic());

      final Set<String> baselineRows =
          ConsensusSubscriptionTableITSupport.insertRows(
              ids.getDatabase(), tableName, 1_000L, 16, true);
      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumedBaseline =
          ConsensusSubscriptionTableITSupport.pollAndCommitUntilContains(
              consumer, baselineRows, 90);

      final Set<String> rowsBeforeFailover =
          ConsensusSubscriptionTableITSupport.insertRows(
              ids.getDatabase(), tableName, 2_000L, 32, true);
      final DataNodeWrapper queryNode = EnvFactory.getEnv().getDataNodeWrapperList().get(0);
      final Map<Integer, DataNodeWrapper> regionLeaders =
          awaitDataRegionLeaders(ids.getDatabase(), queryNode);
      final Map.Entry<Integer, DataNodeWrapper> targetRegionLeader =
          regionLeaders.entrySet().iterator().next();
      final int targetRegionId = targetRegionLeader.getKey();
      final DataNodeWrapper oldLeader = targetRegionLeader.getValue();
      awaitRegionReplicationOnSurvivingReplicas(oldLeader, targetRegionId);
      final Set<String> rowsBeforeRuntimeRefresh = new LinkedHashSet<>(rowsBeforeFailover);
      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumedBeforeFailover =
          ConsensusSubscriptionTableITSupport.pollAndCommitUntilContains(
              consumer, rowsBeforeRuntimeRefresh, 120);
      Assert.assertTrue(consumedBeforeFailover.getRowKeys().containsAll(rowsBeforeRuntimeRefresh));
      final Set<String> rowsAfterLeaderWrites =
          insertRows(oldLeader, ids.getDatabase(), tableName, 3_000L, 32);
      rowsBeforeRuntimeRefresh.addAll(rowsAfterLeaderWrites);
      awaitRegionReplicationOnSurvivingReplicas(oldLeader, targetRegionId);
      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumedBeforeRuntimeRefresh =
          ConsensusSubscriptionTableITSupport.pollAndCommitUntilContains(
              consumer, rowsAfterLeaderWrites, 120);
      Assert.assertTrue(
          consumedBeforeRuntimeRefresh.getRowKeys().containsAll(rowsAfterLeaderWrites));

      final String queueId = ids.getConsumerGroupId() + "_" + ids.getTopic();
      final String consensusGroupId = new DataRegionId(targetRegionId).toString();
      final double runtimeChangesBeforeRestart =
          getSubscriptionQueueMetricValue(
              oldLeader, "subscription_consensus_routing_epoch_change", queueId, consensusGroupId);
      final double seekGenerationBeforeRestart =
          getSubscriptionQueueMetricValue(
              oldLeader, "subscription_consensus_seek_generation", queueId, consensusGroupId);
      final double activeBeforeStop =
          getSubscriptionQueueMetricValue(
              oldLeader, "subscription_consensus_active", queueId, consensusGroupId);
      Assert.assertFalse(
          "Missing active queue runtime metric", Double.isNaN(runtimeChangesBeforeRestart));
      Assert.assertFalse(
          "Missing active queue seek metric", Double.isNaN(seekGenerationBeforeRestart));
      Assert.assertEquals("The elected leader queue is inactive", 1.0, activeBeforeStop, 0.0);

      final List<DataNodeWrapper> dataNodes = EnvFactory.getEnv().getDataNodeWrapperList();
      final DataNodeWrapper followerToRestart =
          dataNodes.stream()
              .filter(DataNodeWrapper::isAlive)
              .filter(node -> node != oldLeader)
              .findFirst()
              .orElseThrow(() -> new AssertionError("No follower is available to restart"));
      final int followerIndex = dataNodes.indexOf(followerToRestart);
      Assert.assertTrue(
          "The follower is not registered in the test environment", followerIndex >= 0);
      EnvFactory.getEnv().shutdownDataNode(followerIndex);
      Awaitility.await()
          .pollInSameThread()
          .atMost(Duration.ofSeconds(60))
          .until(() -> !followerToRestart.isAlive());
      awaitRegionLeaderRemains(ids.getDatabase(), oldLeader, targetRegionId, oldLeader);
      awaitSubscriptionRuntimeUpdateWithoutProgressAdvance(
          oldLeader,
          ids.getConsumerGroupId(),
          ids.getTopic(),
          targetRegionId,
          runtimeChangesBeforeRestart,
          seekGenerationBeforeRestart);

      final double runtimeChangesBeforeFollowerRestart =
          getSubscriptionQueueMetricValue(
              oldLeader, "subscription_consensus_routing_epoch_change", queueId, consensusGroupId);
      final double seekGenerationBeforeFollowerRestart =
          getSubscriptionQueueMetricValue(
              oldLeader, "subscription_consensus_seek_generation", queueId, consensusGroupId);
      EnvFactory.getEnv().startDataNode(followerIndex);
      Awaitility.await()
          .pollInSameThread()
          .atMost(Duration.ofSeconds(60))
          .until(followerToRestart::isAlive);
      awaitRegionReplicationOnSurvivingReplicas(oldLeader, targetRegionId);
      awaitSubscriptionRuntimeUpdateWithoutProgressAdvance(
          oldLeader,
          ids.getConsumerGroupId(),
          ids.getTopic(),
          targetRegionId,
          runtimeChangesBeforeFollowerRestart,
          seekGenerationBeforeFollowerRestart);

      final Set<String> rowsAfterRuntimeRefresh =
          insertRows(oldLeader, ids.getDatabase(), tableName, 4_000L, 32);
      awaitRegionReplicationOnSurvivingReplicas(oldLeader, targetRegionId);
      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumedAfterRuntimeRefresh =
          ConsensusSubscriptionTableITSupport.pollAndCommitUntilContains(
              consumer, rowsAfterRuntimeRefresh, 120);
      Assert.assertTrue(
          consumedAfterRuntimeRefresh.getRowKeys().containsAll(rowsAfterRuntimeRefresh));

      final Set<String> rowsAfterFailover =
          insertRows(oldLeader, ids.getDatabase(), tableName, 5_000L, 32);
      awaitRegionReplicationOnSurvivingReplicas(oldLeader, targetRegionId);
      oldLeader.stopForcibly();
      Assert.assertFalse("The killed DataNode process is still alive", oldLeader.isAlive());

      final DataNodeWrapper secondSurvivingNode =
          EnvFactory.getEnv().getDataNodeWrapperList().stream()
              .filter(DataNodeWrapper::isAlive)
              .findFirst()
              .orElseThrow(() -> new AssertionError("No DataNode survived the second forced stop"));
      final DataNodeWrapper leaderAfterFailover =
          awaitRegionLeaderAfterFailover(
              ids.getDatabase(), secondSurvivingNode, targetRegionId, oldLeader);

      leaderAfterFailover.stopForcibly();
      Assert.assertFalse(
          "The killed DataNode process is still alive", leaderAfterFailover.isAlive());

      final DataNodeWrapper lastSurvivingNode =
          EnvFactory.getEnv().getDataNodeWrapperList().stream()
              .filter(DataNodeWrapper::isAlive)
              .findFirst()
              .orElseThrow(() -> new AssertionError("No DataNode survived the second forced stop"));
      final DataNodeWrapper secondNewLeader =
          awaitRegionLeaderAfterFailover(
              ids.getDatabase(), lastSurvivingNode, targetRegionId, leaderAfterFailover);

      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumedAfterSecondFailover =
          ConsensusSubscriptionTableITSupport.pollAndCommitUntilContains(
              consumer, rowsAfterFailover, 120);
      Assert.assertTrue(consumedAfterSecondFailover.getRowKeys().containsAll(rowsAfterFailover));

      final Set<String> expectedRows = new LinkedHashSet<>(baselineRows);
      expectedRows.addAll(rowsBeforeRuntimeRefresh);
      expectedRows.addAll(rowsAfterRuntimeRefresh);
      expectedRows.addAll(rowsAfterFailover);
      final Set<String> consumedRows = new LinkedHashSet<>(baselineRows);
      consumedRows.addAll(consumedBeforeFailover.getRowKeys());
      consumedRows.addAll(consumedBeforeRuntimeRefresh.getRowKeys());
      consumedRows.addAll(consumedAfterRuntimeRefresh.getRowKeys());
      consumedRows.addAll(consumedAfterSecondFailover.getRowKeys());
      Assert.assertTrue(consumedRows.containsAll(expectedRows));

      final ConsensusSubscriptionTableITSupport.ConsumedRecords allConsumed =
          new ConsensusSubscriptionTableITSupport.ConsumedRecords();
      allConsumed.merge(consumedBaseline);
      allConsumed.merge(consumedBeforeFailover);
      allConsumed.merge(consumedBeforeRuntimeRefresh);
      allConsumed.merge(consumedAfterRuntimeRefresh);
      allConsumed.merge(consumedAfterSecondFailover);
      Assert.assertEquals(
          "consume_count must equal source_count", expectedRows.size(), allConsumed.getRowCount());
      Assert.assertEquals(expectedRows.size(), allConsumed.getUniqueRowCount());
      Assert.assertEquals(0, allConsumed.getDuplicateRowKeys().size());
      Assert.assertTrue(
          "Writer progress moved backward after kill -9: " + allConsumed.getOutOfOrderWriters(),
          allConsumed.getOutOfOrderWriters().isEmpty());
    } finally {
      ConsensusSubscriptionTableITSupport.cleanup(consumer, ids.getTopic(), ids.getDatabase());
    }
  }

  @Test
  public void testSubscriptionContinuesAfterGracefulCurrentLeaderStopWithoutDuplicates()
      throws Exception {
    final ConsensusSubscriptionTableITSupport.TestIdentifiers ids =
        ConsensusSubscriptionTableITSupport.newIdentifiers("leader_graceful_stop");
    final String tableName = "t1";
    SubscriptionTablePullConsumer consumer = null;

    try {
      ConsensusSubscriptionTableITSupport.bootstrapDatabaseAndTable(
          ids.getDatabase(), tableName, ConsensusSubscriptionTableITSupport.DEFAULT_TABLE_SCHEMA);
      ConsensusSubscriptionTableITSupport.createConsensusTopic(ids.getTopic(), ".*", ".*");
      consumer = createConsumer(ids);
      consumer.subscribe(ids.getTopic());

      final Set<String> sourceRows =
          ConsensusSubscriptionTableITSupport.insertRows(
              ids.getDatabase(), tableName, 10_000L, 32, true);
      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumedBeforeStop =
          ConsensusSubscriptionTableITSupport.pollAndCommitUntilContains(consumer, sourceRows, 120);
      final Map<Integer, DataNodeWrapper> regionLeaders =
          awaitDataRegionLeaders(
              ids.getDatabase(), EnvFactory.getEnv().getDataNodeWrapperList().get(0));
      final Map.Entry<Integer, DataNodeWrapper> targetRegionLeader =
          regionLeaders.entrySet().iterator().next();
      final int targetRegionId = targetRegionLeader.getKey();
      final DataNodeWrapper oldLeader = targetRegionLeader.getValue();
      final int oldLeaderIndex = EnvFactory.getEnv().getDataNodeWrapperList().indexOf(oldLeader);
      Assert.assertTrue(
          "The leader is not registered in the test environment", oldLeaderIndex >= 0);

      final Set<String> rowsBeforeGracefulStop =
          insertRows(oldLeader, ids.getDatabase(), tableName, 11_000L, 32);
      EnvFactory.getEnv().shutdownDataNode(oldLeaderIndex);
      Awaitility.await()
          .pollInSameThread()
          .atMost(Duration.ofSeconds(60))
          .until(() -> !oldLeader.isAlive());
      final DataNodeWrapper survivingNode =
          EnvFactory.getEnv().getDataNodeWrapperList().stream()
              .filter(DataNodeWrapper::isAlive)
              .findFirst()
              .orElseThrow(() -> new AssertionError("No DataNode survived graceful stop"));
      awaitRegionLeaderAfterFailover(ids.getDatabase(), survivingNode, targetRegionId, oldLeader);

      final ConsensusSubscriptionTableITSupport.ConsumedRecords consumedAfterStop =
          ConsensusSubscriptionTableITSupport.pollAndCommitUntilContains(
              consumer, rowsBeforeGracefulStop, 120);
      Assert.assertTrue(consumedAfterStop.getRowKeys().containsAll(rowsBeforeGracefulStop));

      final Set<String> expectedRows = new LinkedHashSet<>(sourceRows);
      expectedRows.addAll(rowsBeforeGracefulStop);
      final ConsensusSubscriptionTableITSupport.ConsumedRecords allConsumed =
          new ConsensusSubscriptionTableITSupport.ConsumedRecords();
      allConsumed.merge(consumedBeforeStop);
      allConsumed.merge(consumedAfterStop);
      Assert.assertEquals(expectedRows.size(), allConsumed.getRowCount());
      Assert.assertEquals(expectedRows.size(), allConsumed.getUniqueRowCount());
      Assert.assertEquals(0, allConsumed.getDuplicateRowKeys().size());
      Assert.assertTrue(
          "Writer progress moved backward after graceful stop: "
              + allConsumed.getOutOfOrderWriters(),
          allConsumed.getOutOfOrderWriters().isEmpty());
    } finally {
      ConsensusSubscriptionTableITSupport.cleanup(consumer, ids.getTopic(), ids.getDatabase());
    }
  }

  private static SubscriptionTablePullConsumer createConsumer(
      final ConsensusSubscriptionTableITSupport.TestIdentifiers ids) throws Exception {
    final List<String> nodeUrls =
        EnvFactory.getEnv().getDataNodeWrapperList().stream()
            .map(DataNodeWrapper::getIpAndPortString)
            .collect(Collectors.toList());
    final SubscriptionTablePullConsumer consumer =
        (SubscriptionTablePullConsumer)
            new SubscriptionTablePullConsumerBuilder()
                .nodeUrls(nodeUrls)
                .consumerId(ids.getConsumerId())
                .consumerGroupId(ids.getConsumerGroupId())
                .heartbeatIntervalMs(1_000L)
                .endpointsSyncIntervalMs(1_000L)
                .autoCommit(false)
                .build();
    consumer.open();
    return consumer;
  }

  private static Map<Integer, DataNodeWrapper> awaitDataRegionLeaders(
      final String database, final DataNodeWrapper queryNode) throws SQLException {
    final AtomicReference<Map<Integer, DataNodeWrapper>> leadersReference = new AtomicReference<>();
    Awaitility.await()
        .pollInSameThread()
        .atMost(Duration.ofSeconds(60))
        .untilAsserted(
            () -> {
              final List<String> regionRows = new ArrayList<>();
              final Map<Integer, DataNodeWrapper> leaders =
                  getDataRegionLeaders(database, queryNode, regionRows);
              Assert.assertEquals(
                  "Expected DataRegion leaders in SHOW REGIONS rows " + regionRows,
                  false,
                  leaders.isEmpty());
              leadersReference.set(leaders);
            });
    return leadersReference.get();
  }

  private static DataNodeWrapper awaitRegionLeaderAfterFailover(
      final String database,
      final DataNodeWrapper queryNode,
      final int regionId,
      final DataNodeWrapper oldLeader)
      throws SQLException {
    final AtomicReference<DataNodeWrapper> leaderReference = new AtomicReference<>();
    Awaitility.await()
        .pollInSameThread()
        .atMost(Duration.ofMinutes(2))
        .untilAsserted(
            () -> {
              final Map<Integer, DataNodeWrapper> leaders =
                  getDataRegionLeaders(database, queryNode, new ArrayList<>());
              final DataNodeWrapper newLeader = leaders.get(regionId);
              Assert.assertNotNull(
                  "Expected an elected leader for DataRegion " + regionId, newLeader);
              Assert.assertNotEquals(oldLeader.getPort(), newLeader.getPort());
              leaderReference.set(newLeader);
            });
    return leaderReference.get();
  }

  private static void awaitRegionReplicationOnSurvivingReplicas(
      final DataNodeWrapper leader, final int regionId) {
    final List<DataNodeWrapper> survivingReplicas =
        EnvFactory.getEnv().getDataNodeWrapperList().stream()
            .filter(DataNodeWrapper::isAlive)
            .filter(node -> node != leader)
            .collect(Collectors.toList());
    Assert.assertFalse(
        "Expected at least one surviving DataRegion replica", survivingReplicas.isEmpty());

    final String metricsUrl =
        "http://"
            + UrlUtils.formatTEndPointIpv4AndIpv6Url(leader.getIp(), leader.getMetricPort())
            + "/metrics";
    final String consensusGroupId = new DataRegionId(regionId).toString();
    Awaitility.await()
        .pollInterval(Duration.ofMillis(500))
        .atMost(Duration.ofMinutes(2))
        .untilAsserted(
            () -> {
              final String metrics = EnvFactory.getEnv().getUrlContent(metricsUrl, null);
              Assert.assertNotNull("Failed to fetch metrics from DataRegion leader", metrics);
              final double searchIndex =
                  findIoTConsensusMetricValue(
                      metrics, consensusGroupId, "ioTConsensusServerImpl", "searchIndex");
              Assert.assertFalse(
                  "Missing IoTConsensus searchIndex metric for " + consensusGroupId,
                  Double.isNaN(searchIndex));
              for (final DataNodeWrapper replica : survivingReplicas) {
                final String dispatcherName =
                    "logDispatcher-" + replica.getIp() + ":" + replica.getDataRegionConsensusPort();
                final double currentSyncIndex =
                    findIoTConsensusMetricValue(
                        metrics, consensusGroupId, dispatcherName, "currentSyncIndex");
                Assert.assertFalse(
                    "Missing IoTConsensus replication metric for " + dispatcherName,
                    Double.isNaN(currentSyncIndex));
                Assert.assertTrue(
                    "Replica "
                        + dispatcherName
                        + " is behind the leader search index "
                        + searchIndex
                        + " at "
                        + currentSyncIndex,
                    currentSyncIndex >= searchIndex);
              }
            });
  }

  private static double findIoTConsensusMetricValue(
      final String metrics, final String consensusGroupId, final String name, final String type) {
    final Matcher matcher = IOT_CONSENSUS_METRIC_PATTERN.matcher(metrics);
    while (matcher.find()) {
      final String labels = matcher.group(1);
      if (labels.contains("region=\"" + consensusGroupId + "\"")
          && labels.contains("name=\"" + name + "\"")
          && labels.contains("type=\"" + type + "\"")) {
        return Double.parseDouble(matcher.group(2));
      }
    }
    return Double.NaN;
  }

  private static double getSubscriptionQueueMetricValue(
      final DataNodeWrapper node,
      final String metricName,
      final String queueId,
      final String consensusGroupId) {
    final String metricsUrl =
        "http://"
            + UrlUtils.formatTEndPointIpv4AndIpv6Url(node.getIp(), node.getMetricPort())
            + "/metrics";
    final String metrics = EnvFactory.getEnv().getUrlContent(metricsUrl, null);
    Assert.assertNotNull("Failed to fetch subscription queue metrics", metrics);

    final Matcher matcher = SUBSCRIPTION_QUEUE_METRIC_PATTERN.matcher(metrics);
    while (matcher.find()) {
      final String labels = matcher.group(2);
      if (metricName.equals(matcher.group(1))
          && labels.contains("name=\"" + queueId + "\"")
          && labels.contains("region=\"" + consensusGroupId + "\"")) {
        return Double.parseDouble(matcher.group(3));
      }
    }
    return Double.NaN;
  }

  private static void awaitSubscriptionRuntimeUpdateWithoutProgressAdvance(
      final DataNodeWrapper activeLeader,
      final String consumerGroupId,
      final String topicName,
      final int regionId,
      final double previousRuntimeChanges,
      final double previousSeekGeneration) {
    final String queueId = consumerGroupId + "_" + topicName;
    final String consensusGroupId = new DataRegionId(regionId).toString();
    Awaitility.await()
        .pollInterval(Duration.ofMillis(500))
        .atMost(Duration.ofMinutes(2))
        .untilAsserted(
            () -> {
              final double runtimeChanges =
                  getSubscriptionQueueMetricValue(
                      activeLeader,
                      "subscription_consensus_routing_epoch_change",
                      queueId,
                      consensusGroupId);
              final double seekGeneration =
                  getSubscriptionQueueMetricValue(
                      activeLeader,
                      "subscription_consensus_seek_generation",
                      queueId,
                      consensusGroupId);
              final double active =
                  getSubscriptionQueueMetricValue(
                      activeLeader, "subscription_consensus_active", queueId, consensusGroupId);
              Assert.assertFalse(
                  "Missing active queue runtime metric", Double.isNaN(runtimeChanges));
              Assert.assertFalse("Missing active queue seek metric", Double.isNaN(seekGeneration));
              Assert.assertEquals(
                  "The runtime update deactivated the current leader queue", 1.0, active, 0.0);
              Assert.assertTrue(
                  "The active queue did not apply a newer runtime state",
                  runtimeChanges > previousRuntimeChanges);
              Assert.assertEquals(
                  "The runtime update triggered an unnecessary seek",
                  previousSeekGeneration,
                  seekGeneration,
                  0.0);
            });
  }

  private static void awaitRegionLeaderRemains(
      final String database,
      final DataNodeWrapper queryNode,
      final int regionId,
      final DataNodeWrapper expectedLeader)
      throws SQLException {
    Awaitility.await()
        .pollInSameThread()
        .atMost(Duration.ofMinutes(2))
        .untilAsserted(
            () -> {
              final DataNodeWrapper currentLeader =
                  getDataRegionLeaders(database, queryNode, new ArrayList<>()).get(regionId);
              Assert.assertNotNull("Expected an elected DataRegion leader", currentLeader);
              Assert.assertEquals(expectedLeader.getPort(), currentLeader.getPort());
            });
  }

  private static Map<Integer, DataNodeWrapper> getDataRegionLeaders(
      final String database, final DataNodeWrapper queryNode, final List<String> regionRows)
      throws SQLException {
    final Map<Integer, DataNodeWrapper> leaders = new java.util.LinkedHashMap<>();
    try (final Connection connection =
            EnvFactory.getEnv()
                .getConnection(
                    queryNode,
                    SessionConfig.DEFAULT_USER,
                    SessionConfig.DEFAULT_PASSWORD,
                    BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement();
        final ResultSet resultSet = statement.executeQuery("SHOW REGIONS")) {
      final int typeIndex = resultSet.findColumn(ColumnHeaderConstant.TYPE);
      final int databaseIndex = resultSet.findColumn(ColumnHeaderConstant.DATABASE);
      final int regionIdIndex = resultSet.findColumn(ColumnHeaderConstant.REGION_ID);
      final int rpcAddressIndex = resultSet.findColumn(ColumnHeaderConstant.RPC_ADDRESS);
      final int rpcPortIndex = resultSet.findColumn(ColumnHeaderConstant.RPC_PORT);
      final int roleIndex = resultSet.findColumn(ColumnHeaderConstant.ROLE);
      while (resultSet.next()) {
        final String type = resultSet.getString(typeIndex);
        final String databaseName = resultSet.getString(databaseIndex);
        final String role = resultSet.getString(roleIndex);
        regionRows.add(
            String.format(
                "type=%s,database=%s,role=%s,rpcAddress=%s,rpcPort=%s",
                type,
                databaseName,
                role,
                resultSet.getString(rpcAddressIndex),
                resultSet.getString(rpcPortIndex)));
        if (!"DataRegion".equalsIgnoreCase(type)
            || !database.equals(databaseName)
            || !"Leader".equalsIgnoreCase(role)) {
          continue;
        }

        final String rpcAddress = resultSet.getString(rpcAddressIndex);
        final int rpcPort = resultSet.getInt(rpcPortIndex);
        final DataNodeWrapper leader =
            EnvFactory.getEnv().getDataNodeWrapperList().stream()
                .filter(node -> node.getIp().equals(rpcAddress) && node.getPort() == rpcPort)
                .findFirst()
                .orElseThrow(
                    () ->
                        new AssertionError(
                            "No DataNode wrapper matches the DataRegion leader endpoint"));
        leaders.put(resultSet.getInt(regionIdIndex), leader);
      }
    }
    return leaders;
  }

  private static Set<String> insertRows(
      final DataNodeWrapper node,
      final String database,
      final String tableName,
      final long startTimestamp,
      final int rowCount)
      throws Exception {
    final Set<String> rowKeys = new LinkedHashSet<>();
    try (final ITableSession session =
        new TableSessionBuilder()
            .nodeUrls(Collections.singletonList(node.getIpAndPortString()))
            .build()) {
      session.executeNonQueryStatement("use " + database);
      for (int row = 0; row < rowCount; row++) {
        final long timestamp = startTimestamp + row;
        session.executeNonQueryStatement(
            String.format(
                "insert into %s(tag1, s1, time) values ('%s', %d, %d)",
                tableName, tableName + "_tag", timestamp * 10L, timestamp));
        rowKeys.add(ConsensusSubscriptionTableITSupport.rowKey(database, tableName, timestamp));
      }
    }
    return rowKeys;
  }
}
