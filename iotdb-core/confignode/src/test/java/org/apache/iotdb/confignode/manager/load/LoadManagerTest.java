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

package org.apache.iotdb.confignode.manager.load;

import org.apache.iotdb.common.rpc.thrift.TConfigNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.cluster.NodeType;
import org.apache.iotdb.commons.cluster.RegionStatus;
import org.apache.iotdb.confignode.consensus.request.write.confignode.UpdateNodeStatusPlan;
import org.apache.iotdb.confignode.i18n.ManagerMessages;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.IManager;
import org.apache.iotdb.confignode.manager.load.cache.LoadCache;
import org.apache.iotdb.confignode.manager.load.cache.consensus.ConsensusGroupHeartbeatSample;
import org.apache.iotdb.confignode.manager.load.cache.consensus.ConsensusGroupStatistics;
import org.apache.iotdb.confignode.manager.load.cache.node.ConfigNodeHeartbeatCache;
import org.apache.iotdb.confignode.manager.load.cache.node.NodeHeartbeatSample;
import org.apache.iotdb.confignode.manager.load.cache.node.NodeStatistics;
import org.apache.iotdb.confignode.manager.load.cache.region.RegionGroupStatistics;
import org.apache.iotdb.confignode.manager.load.cache.region.RegionHeartbeatSample;
import org.apache.iotdb.confignode.manager.load.cache.region.RegionStatistics;
import org.apache.iotdb.confignode.manager.node.NodeManager;
import org.apache.iotdb.confignode.manager.partition.RegionGroupStatus;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.utils.Pair;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class LoadManagerTest {
  private static LoadManager LOAD_MANAGER;
  private static LoadCache LOAD_CACHE;
  private static FakeSubscriber FAKE_SUBSCRIBER;
  private static Semaphore NODE_SEMAPHORE;
  private static Semaphore REGION_GROUP_SEMAPHORE;
  private static Semaphore CONSENSUS_GROUP_SEMAPHORE;

  @BeforeClass
  public static void setUp() throws IOException {
    IManager CONFIG_MANAGER = new ConfigManager();
    LOAD_MANAGER = CONFIG_MANAGER.getLoadManager();
    LOAD_CACHE = LOAD_MANAGER.getLoadCache();
    // These cache/event tests use successful stub writes without starting consensus.
    LOAD_CACHE.setNodeStatusPersistence(
        nodeId -> null, plan -> new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
  }

  @Before
  public void renewFakeSubscriber() {
    NODE_SEMAPHORE = new Semaphore(0);
    REGION_GROUP_SEMAPHORE = new Semaphore(0);
    CONSENSUS_GROUP_SEMAPHORE = new Semaphore(0);
    FAKE_SUBSCRIBER =
        new FakeSubscriber(NODE_SEMAPHORE, REGION_GROUP_SEMAPHORE, CONSENSUS_GROUP_SEMAPHORE);
    LOAD_MANAGER.getEventService().getEventPublisher().register(FAKE_SUBSCRIBER);
  }

  @Test
  public void testNodeCache() throws InterruptedException {
    // Create 1 ConfigNode and 1 DataNode heartbeat cache
    LOAD_CACHE.createNodeHeartbeatCache(NodeType.ConfigNode, 0);
    LOAD_CACHE.createNodeHeartbeatCache(NodeType.DataNode, 1);

    // Default NodeStatus is Unknown
    Assert.assertEquals(NodeStatus.Unknown, LOAD_CACHE.getNodeStatus(0));
    Assert.assertEquals(NodeStatus.Unknown, LOAD_CACHE.getNodeStatus(1));

    // Simulate update to Running status
    LOAD_CACHE.cacheConfigNodeHeartbeatSample(0, new NodeHeartbeatSample(NodeStatus.Running));
    LOAD_CACHE.cacheDataNodeHeartbeatSample(1, new NodeHeartbeatSample(NodeStatus.Running));
    LOAD_CACHE.updateNodeStatistics();
    LOAD_MANAGER.getEventService().checkAndBroadcastNodeStatisticsChangeEventIfNecessary();
    NODE_SEMAPHORE.acquire();
    Assert.assertEquals(NodeStatus.Running, LOAD_CACHE.getNodeStatus(0));
    Assert.assertEquals(NodeStatus.Running, LOAD_CACHE.getNodeStatus(1));
    Map<Integer, Pair<NodeStatistics, NodeStatistics>> differentNodeStatisticsMap =
        FAKE_SUBSCRIBER.getDifferentNodeStatisticsMap();
    Assert.assertEquals(
        new Pair<>(null, new NodeStatistics(NodeStatus.Running)),
        differentNodeStatisticsMap.get(0));
    Assert.assertEquals(
        new Pair<>(null, new NodeStatistics(NodeStatus.Running)),
        differentNodeStatisticsMap.get(1));

    // Force update to Removing status
    LOAD_MANAGER.trySetNodeStatus(1, NodeStatus.Removing, true);
    NODE_SEMAPHORE.acquire();
    Assert.assertEquals(NodeStatus.Removing, LOAD_CACHE.getNodeStatus(1));
    differentNodeStatisticsMap = FAKE_SUBSCRIBER.getDifferentNodeStatisticsMap();
    // Only DataNode 1 is updated
    Assert.assertEquals(1, differentNodeStatisticsMap.size());
    Assert.assertEquals(
        new Pair<>(new NodeStatistics(NodeStatus.Running), new NodeStatistics(NodeStatus.Removing)),
        differentNodeStatisticsMap.get(1));

    // Removing status can't be updated to any other status automatically
    LOAD_CACHE.cacheDataNodeHeartbeatSample(1, new NodeHeartbeatSample(NodeStatus.ReadOnly));
    LOAD_CACHE.updateNodeStatistics();
    LOAD_MANAGER.getEventService().checkAndBroadcastNodeStatisticsChangeEventIfNecessary();
    Assert.assertEquals(NodeStatus.Removing, LOAD_CACHE.getNodeStatus(1));

    // An explicit rollback forwards its reason through LoadManager and the change event.
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        LOAD_MANAGER.trySetNodeStatus(1, NodeStatus.ReadOnly, NodeStatus.MANUAL, true).getCode());
    Assert.assertTrue(NODE_SEMAPHORE.tryAcquire(5, TimeUnit.SECONDS));
    Assert.assertEquals(NodeStatus.ReadOnly, LOAD_CACHE.getNodeStatus(1));
    Assert.assertEquals(NodeStatus.MANUAL, LOAD_CACHE.getNodeStatusReason(1));
    differentNodeStatisticsMap = FAKE_SUBSCRIBER.getDifferentNodeStatisticsMap();
    Assert.assertEquals(1, differentNodeStatisticsMap.size());
    Assert.assertEquals(
        NodeStatus.Removing, differentNodeStatisticsMap.get(1).getLeft().getStatus());
    Assert.assertEquals(
        NodeStatus.ReadOnly, differentNodeStatisticsMap.get(1).getRight().getStatus());
    Assert.assertEquals(
        NodeStatus.MANUAL, differentNodeStatisticsMap.get(1).getRight().getStatusReason());

    // The overload without a reason clears it and broadcasts the reason-only change.
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        LOAD_MANAGER.trySetNodeStatus(1, NodeStatus.ReadOnly, false).getCode());
    Assert.assertTrue(NODE_SEMAPHORE.tryAcquire(5, TimeUnit.SECONDS));
    Assert.assertEquals(NodeStatus.ReadOnly, LOAD_CACHE.getNodeStatus(1));
    Assert.assertNull(LOAD_CACHE.getNodeStatusReason(1));
    differentNodeStatisticsMap = FAKE_SUBSCRIBER.getDifferentNodeStatisticsMap();
    Assert.assertEquals(1, differentNodeStatisticsMap.size());
    Assert.assertEquals(
        NodeStatus.ReadOnly, differentNodeStatisticsMap.get(1).getLeft().getStatus());
    Assert.assertEquals(
        NodeStatus.MANUAL, differentNodeStatisticsMap.get(1).getLeft().getStatusReason());
    Assert.assertEquals(
        NodeStatus.ReadOnly, differentNodeStatisticsMap.get(1).getRight().getStatus());
    Assert.assertNull(differentNodeStatisticsMap.get(1).getRight().getStatusReason());

    // Remove NodeCache
    LOAD_MANAGER.removeNodeCache(1);
    NODE_SEMAPHORE.acquire();
    differentNodeStatisticsMap = FAKE_SUBSCRIBER.getDifferentNodeStatisticsMap();
    // Only DataNode 1 is updated
    Assert.assertEquals(1, differentNodeStatisticsMap.size());
    Assert.assertEquals(
        new Pair<>(new NodeStatistics(NodeStatus.ReadOnly), null),
        differentNodeStatisticsMap.get(1));
  }

  @Test
  public void testRegionGroupCache() throws InterruptedException {
    // Create 1 RegionGroup heartbeat cache
    TConsensusGroupId regionGroupId = new TConsensusGroupId(TConsensusGroupType.DataRegion, 0);
    Set<Integer> dataNodeIds = Stream.of(0, 1, 2).collect(Collectors.toSet());
    LOAD_CACHE.createRegionGroupHeartbeatCache("root.db", regionGroupId, dataNodeIds);

    // Default RegionGroupStatus is Disabled and RegionStatus are Unknown
    Assert.assertEquals(RegionGroupStatus.Disabled, LOAD_CACHE.getRegionGroupStatus(regionGroupId));
    dataNodeIds.forEach(
        dataNodeId ->
            Assert.assertEquals(
                RegionStatus.Unknown, LOAD_CACHE.getRegionStatus(regionGroupId, dataNodeId)));

    // Simulate update Regions to Running status
    dataNodeIds.forEach(
        dataNodeId ->
            LOAD_CACHE.cacheRegionHeartbeatSample(
                regionGroupId, dataNodeId, new RegionHeartbeatSample(RegionStatus.Running), false));
    LOAD_CACHE.updateRegionGroupStatistics();
    LOAD_MANAGER.getEventService().checkAndBroadcastRegionGroupStatisticsChangeEventIfNecessary();
    REGION_GROUP_SEMAPHORE.acquire();
    Assert.assertEquals(RegionGroupStatus.Running, LOAD_CACHE.getRegionGroupStatus(regionGroupId));
    dataNodeIds.forEach(
        dataNodeId ->
            Assert.assertEquals(
                RegionStatus.Running, LOAD_CACHE.getRegionStatus(regionGroupId, dataNodeId)));
    Map<TConsensusGroupId, Pair<RegionGroupStatistics, RegionGroupStatistics>>
        differentRegionGroupStatisticsMap = FAKE_SUBSCRIBER.getDifferentRegionGroupStatisticsMap();
    Map<Integer, RegionStatistics> allRunningRegionStatisticsMap =
        dataNodeIds.stream()
            .collect(
                Collectors.toMap(
                    dataNodeId -> dataNodeId,
                    dataNodeId -> new RegionStatistics(RegionStatus.Running)));
    Assert.assertEquals(
        new Pair<>(
            null,
            new RegionGroupStatistics(RegionGroupStatus.Running, allRunningRegionStatisticsMap)),
        differentRegionGroupStatisticsMap.get(regionGroupId));

    // Simulate Region migration from [0, 1, 2] to [1, 2, 3]
    int removeDataNodeId = 0;
    LOAD_MANAGER.forceUpdateRegionCache(regionGroupId, removeDataNodeId, RegionStatus.Removing);
    REGION_GROUP_SEMAPHORE.acquire();
    // Mark Region 0 as Removing
    Assert.assertEquals(
        RegionStatus.Removing, LOAD_CACHE.getRegionStatus(regionGroupId, removeDataNodeId));
    differentRegionGroupStatisticsMap = FAKE_SUBSCRIBER.getDifferentRegionGroupStatisticsMap();
    Map<Integer, RegionStatistics> oneRemovingRegionStatisticsMap =
        new TreeMap<>(allRunningRegionStatisticsMap);
    oneRemovingRegionStatisticsMap.replace(
        removeDataNodeId, new RegionStatistics(RegionStatus.Removing));
    Assert.assertEquals(
        new Pair<>(
            new RegionGroupStatistics(RegionGroupStatus.Running, allRunningRegionStatisticsMap),
            new RegionGroupStatistics(RegionGroupStatus.Running, oneRemovingRegionStatisticsMap)),
        differentRegionGroupStatisticsMap.get(regionGroupId));
    // Add and mark Region 3 as Adding
    int addDataNodeId = 3;
    LOAD_CACHE.createRegionCache(regionGroupId, addDataNodeId);
    LOAD_MANAGER.forceUpdateRegionCache(regionGroupId, addDataNodeId, RegionStatus.Adding);
    REGION_GROUP_SEMAPHORE.acquire();
    Assert.assertEquals(
        RegionStatus.Adding, LOAD_CACHE.getRegionStatus(regionGroupId, addDataNodeId));
    differentRegionGroupStatisticsMap = FAKE_SUBSCRIBER.getDifferentRegionGroupStatisticsMap();
    Map<Integer, RegionStatistics> oneAddingRegionStatisticsMap =
        new TreeMap<>(oneRemovingRegionStatisticsMap);
    oneAddingRegionStatisticsMap.put(addDataNodeId, new RegionStatistics(RegionStatus.Adding));
    Assert.assertEquals(
        new Pair<>(
            new RegionGroupStatistics(RegionGroupStatus.Running, oneRemovingRegionStatisticsMap),
            new RegionGroupStatistics(RegionGroupStatus.Running, oneAddingRegionStatisticsMap)),
        differentRegionGroupStatisticsMap.get(regionGroupId));
    // Both Region 0 and 3 can't be updated
    LOAD_CACHE.cacheRegionHeartbeatSample(
        regionGroupId, removeDataNodeId, new RegionHeartbeatSample(RegionStatus.Unknown), false);
    LOAD_CACHE.cacheRegionHeartbeatSample(
        regionGroupId, addDataNodeId, new RegionHeartbeatSample(RegionStatus.ReadOnly), false);
    LOAD_CACHE.updateRegionGroupStatistics();
    LOAD_MANAGER.getEventService().checkAndBroadcastRegionGroupStatisticsChangeEventIfNecessary();
    Assert.assertEquals(
        RegionStatus.Removing, LOAD_CACHE.getRegionStatus(regionGroupId, removeDataNodeId));
    Assert.assertEquals(
        RegionStatus.Adding, LOAD_CACHE.getRegionStatus(regionGroupId, addDataNodeId));
    // Adding process completed
    LOAD_MANAGER.forceUpdateRegionCache(regionGroupId, addDataNodeId, RegionStatus.Running);
    REGION_GROUP_SEMAPHORE.acquire();
    Assert.assertEquals(
        RegionStatus.Running, LOAD_CACHE.getRegionStatus(regionGroupId, addDataNodeId));
    differentRegionGroupStatisticsMap = FAKE_SUBSCRIBER.getDifferentRegionGroupStatisticsMap();
    oneRemovingRegionStatisticsMap.put(addDataNodeId, new RegionStatistics(RegionStatus.Running));
    Assert.assertEquals(
        new Pair<>(
            new RegionGroupStatistics(RegionGroupStatus.Running, oneAddingRegionStatisticsMap),
            new RegionGroupStatistics(RegionGroupStatus.Running, oneRemovingRegionStatisticsMap)),
        differentRegionGroupStatisticsMap.get(regionGroupId));
    // Removing process completed
    LOAD_MANAGER.removeRegionCache(regionGroupId, removeDataNodeId);
    REGION_GROUP_SEMAPHORE.acquire();
    differentRegionGroupStatisticsMap = FAKE_SUBSCRIBER.getDifferentRegionGroupStatisticsMap();
    allRunningRegionStatisticsMap.remove(removeDataNodeId);
    allRunningRegionStatisticsMap.put(addDataNodeId, new RegionStatistics(RegionStatus.Running));
    Assert.assertEquals(
        new Pair<>(
            new RegionGroupStatistics(RegionGroupStatus.Running, oneRemovingRegionStatisticsMap),
            new RegionGroupStatistics(RegionGroupStatus.Running, allRunningRegionStatisticsMap)),
        differentRegionGroupStatisticsMap.get(regionGroupId));
  }

  @Test
  public void testConsensusGroupCache() throws InterruptedException {
    // Create 1 Consensus heartbeat cache
    TConsensusGroupId regionGroupId = new TConsensusGroupId(TConsensusGroupType.SchemaRegion, 1);
    Set<Integer> dataNodeIds = Stream.of(0, 1, 2).collect(Collectors.toSet());
    LOAD_CACHE.createRegionGroupHeartbeatCache("root.db", regionGroupId, dataNodeIds);

    // Default ConsensusGroupStatus is leaderId == -1
    Assert.assertEquals(-1, (int) LOAD_CACHE.getRegionLeaderMap().get(regionGroupId));

    // Simulate select leaderId == 1
    int originLeaderId = 1;
    LOAD_CACHE.cacheConsensusSample(
        regionGroupId, new ConsensusGroupHeartbeatSample(originLeaderId));
    LOAD_CACHE.updateConsensusGroupStatistics();
    LOAD_MANAGER
        .getEventService()
        .checkAndBroadcastConsensusGroupStatisticsChangeEventIfNecessary();
    CONSENSUS_GROUP_SEMAPHORE.acquire();
    Map<TConsensusGroupId, Pair<ConsensusGroupStatistics, ConsensusGroupStatistics>>
        differentConsensusGroupStatisticsMap =
            FAKE_SUBSCRIBER.getDifferentConsensusGroupStatisticsMap();
    Assert.assertEquals(
        new Pair<>(null, new ConsensusGroupStatistics(originLeaderId)),
        differentConsensusGroupStatisticsMap.get(regionGroupId));

    // Force update leader to 2
    int newLeaderId = 2;
    LOAD_MANAGER.forceUpdateConsensusGroupCache(
        Collections.singletonMap(regionGroupId, new ConsensusGroupHeartbeatSample(newLeaderId)));
    CONSENSUS_GROUP_SEMAPHORE.acquire();
    differentConsensusGroupStatisticsMap =
        FAKE_SUBSCRIBER.getDifferentConsensusGroupStatisticsMap();
    Assert.assertEquals(
        new Pair<>(
            new ConsensusGroupStatistics(originLeaderId),
            new ConsensusGroupStatistics(newLeaderId)),
        differentConsensusGroupStatisticsMap.get(regionGroupId));

    // Remove ConsensusGroupCache
    LOAD_MANAGER.removeRegionGroupRelatedCache(regionGroupId);
    CONSENSUS_GROUP_SEMAPHORE.acquire();
    differentConsensusGroupStatisticsMap =
        FAKE_SUBSCRIBER.getDifferentConsensusGroupStatisticsMap();
    // Only SchemaRegionGroup 1 is updated
    Assert.assertEquals(1, differentConsensusGroupStatisticsMap.size());
    Assert.assertEquals(
        new Pair<>(new ConsensusGroupStatistics(newLeaderId), null),
        differentConsensusGroupStatisticsMap.get(regionGroupId));
  }

  // V2 DataRegions do not report leader-election samples, while SchemaRegions still require them.
  @Test
  public void testIoTConsensusV2DataRegionsDoNotWaitForLeaderElection() {
    TConsensusGroupId dataRegionId = new TConsensusGroupId(TConsensusGroupType.DataRegion, 101);
    TConsensusGroupId schemaRegionId = new TConsensusGroupId(TConsensusGroupType.SchemaRegion, 102);
    List<TConsensusGroupId> regionGroupIds = List.of(dataRegionId, schemaRegionId);

    Assert.assertEquals(
        Collections.singletonList(schemaRegionId),
        LoadManager.getRegionGroupsForLeaderElection(
            regionGroupIds, ConsensusFactory.IOT_CONSENSUS_V2));
    Assert.assertEquals(
        Collections.singletonList(schemaRegionId),
        LoadManager.getRegionGroupsForLeaderElection(
            regionGroupIds, ConsensusFactory.LEGACY_IOT_CONSENSUS_V2));
    Assert.assertEquals(
        Collections.singletonList(schemaRegionId),
        LoadManager.getRegionGroupsForLeaderElection(
            regionGroupIds, ConsensusFactory.REAL_IOT_CONSENSUS_V2));
  }

  // Ratis DataRegions publish leader samples, so activation must continue waiting for their
  // election.
  @Test
  public void testRatisDataRegionsStillWaitForLeaderElection() {
    List<TConsensusGroupId> regionGroupIds =
        List.of(
            new TConsensusGroupId(TConsensusGroupType.DataRegion, 103),
            new TConsensusGroupId(TConsensusGroupType.SchemaRegion, 104));

    Assert.assertEquals(
        regionGroupIds,
        LoadManager.getRegionGroupsForLeaderElection(
            regionGroupIds, ConsensusFactory.RATIS_CONSENSUS));
  }

  @Test
  public void testLoadWarmUpRequiresOnlyConfigNodeAndDataNodeSamples() {
    LoadCache loadCache = new LoadCache();
    TConsensusGroupId regionGroupId = new TConsensusGroupId(TConsensusGroupType.DataRegion, 100);
    Set<Integer> dataNodeIds = Stream.of(11, 12).collect(Collectors.toSet());

    loadCache.createNodeHeartbeatCache(NodeType.ConfigNode, 10);
    dataNodeIds.forEach(
        dataNodeId -> loadCache.createNodeHeartbeatCache(NodeType.DataNode, dataNodeId));
    loadCache.createNodeHeartbeatCache(NodeType.AINode, 13);
    loadCache.createRegionGroupHeartbeatCache("root.warmup", regionGroupId, dataNodeIds);

    Assert.assertEquals(
        Collections.singletonList("nodes=[10, 11, 12]"),
        loadCache.getNodeHeartbeatUnreadyReasons());

    loadCache.cacheConfigNodeHeartbeatSample(10, new NodeHeartbeatSample(NodeStatus.Unknown));

    dataNodeIds.forEach(
        dataNodeId ->
            loadCache.cacheDataNodeHeartbeatSample(
                dataNodeId, new NodeHeartbeatSample(NodeStatus.Running)));
    loadCache.updateNodeStatistics();

    Assert.assertTrue(loadCache.getNodeHeartbeatUnreadyReasons().isEmpty());
  }

  @Test
  public void testRegionAndConsensusGroupsDoNotBlockLoadWarmUp() {
    LoadCache loadCache = new LoadCache();
    TConsensusGroupId regionGroupId = new TConsensusGroupId(TConsensusGroupType.SchemaRegion, 101);
    Set<Integer> dataNodeIds = Stream.of(21, 22).collect(Collectors.toSet());

    dataNodeIds.forEach(
        dataNodeId -> loadCache.createNodeHeartbeatCache(NodeType.DataNode, dataNodeId));
    loadCache.createRegionGroupHeartbeatCache("root.warmup", regionGroupId, dataNodeIds);
    dataNodeIds.forEach(
        dataNodeId -> {
          loadCache.cacheDataNodeHeartbeatSample(
              dataNodeId, new NodeHeartbeatSample(NodeStatus.Running));
        });
    loadCache.updateNodeStatistics();
    loadCache.updateRegionGroupStatistics();
    loadCache.updateConsensusGroupStatistics();

    Assert.assertTrue(loadCache.getNodeHeartbeatUnreadyReasons().isEmpty());
  }

  @Test
  public void testLoadWarmUpWaitsForLeaderStoppedMarkerToBeCleared() throws Exception {
    int leaderId = ConfigNodeHeartbeatCache.CURRENT_NODE_ID;
    IManager configManager = mock(IManager.class, RETURNS_DEEP_STUBS);
    NodeManager nodeManager = configManager.getNodeManager();
    when(nodeManager.getRegisteredConfigNodes())
        .thenReturn(Collections.singletonList(new TConfigNodeLocation().setConfigNodeId(leaderId)));
    when(nodeManager.getRegisteredDataNodes()).thenReturn(Collections.emptyList());
    when(nodeManager.getRegisteredAINodes()).thenReturn(Collections.emptyList());
    when(configManager.getClusterSchemaManager().getDatabaseNames(null))
        .thenReturn(Collections.emptyList());
    AtomicReference<Pair<NodeStatus, String>> persistedLeaderStatus =
        new AtomicReference<>(new Pair<>(NodeStatus.Stopped, null));
    Function<UpdateNodeStatusPlan, TSStatus> nodeStatusWriter = mock(Function.class);
    when(nodeStatusWriter.apply(new UpdateNodeStatusPlan(leaderId, null)))
        .thenReturn(new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode()))
        .thenReturn(new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode()))
        .thenAnswer(
            invocation -> {
              persistedLeaderStatus.set(null);
              return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
            });
    LoadManager loadManager = new LoadManager(configManager);
    when(configManager.getLoadManager()).thenReturn(loadManager);
    LoadCache loadCache = loadManager.getLoadCache();
    loadCache.setNodeStatusPersistence(id -> persistedLeaderStatus.get(), nodeStatusWriter::apply);
    loadCache.initHeartbeatCache(configManager);

    try {
      Assert.assertEquals(NodeStatus.Running, loadCache.getNodeStatus(leaderId));
      Assert.assertTrue(loadCache.getNodeHeartbeatUnreadyReasons().isEmpty());
      loadManager.markLoadServicesStartedForTest(
          System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(31));

      Assert.assertFalse(loadManager.isLoadReady());
      Assert.assertEquals(new Pair<>(NodeStatus.Stopped, null), persistedLeaderStatus.get());
      Assert.assertEquals(
          ManagerMessages.MESSAGE_CONFIGNODE_LEADER_IS_WAITING_FOR_NODE_STATUS_PERSISTENCE_8CA96809,
          loadManager.getLoadReadyReason());
      // The first-heartbeat timeout must not bypass a repeated persistence failure.
      Assert.assertFalse(loadManager.isLoadReady());
      Assert.assertEquals(new Pair<>(NodeStatus.Stopped, null), persistedLeaderStatus.get());

      Assert.assertTrue(loadManager.isLoadReady());
      Assert.assertNull(persistedLeaderStatus.get());
      verify(nodeStatusWriter, times(3)).apply(new UpdateNodeStatusPlan(leaderId, null));
    } finally {
      loadManager.stopLoadServices();
    }
  }

  @Test
  public void testLoadWarmUpToleratesMissingFirstHeartbeatAfterThirtySeconds() {
    LOAD_CACHE.clearHeartbeatCache();
    LOAD_CACHE.createNodeHeartbeatCache(NodeType.DataNode, 31);

    try {
      LOAD_MANAGER.markLoadServicesStartedForTest(System.currentTimeMillis());

      Assert.assertFalse(LOAD_MANAGER.isLoadReady());
      Assert.assertTrue(LOAD_MANAGER.getLoadReadyReason().contains("waiting for first heartbeat"));

      LOAD_MANAGER.markLoadServicesStartedForTest(
          System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(31));

      Assert.assertTrue(LOAD_MANAGER.isLoadReady());
      Assert.assertTrue(LOAD_MANAGER.getLoadReadyReason().contains("Missing heartbeats"));
    } finally {
      LOAD_MANAGER.stopLoadServices();
    }
  }
}
