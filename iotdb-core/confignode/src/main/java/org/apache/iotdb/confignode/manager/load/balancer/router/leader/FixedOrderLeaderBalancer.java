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

package org.apache.iotdb.confignode.manager.load.balancer.router.leader;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.cluster.RegionStatus;
import org.apache.iotdb.commons.schema.InternalDatabaseUtils;
import org.apache.iotdb.confignode.manager.IManager;
import org.apache.iotdb.confignode.manager.load.cache.node.NodeStatistics;
import org.apache.iotdb.confignode.manager.load.cache.region.RegionStatistics;

import org.apache.ratis.thirdparty.com.google.common.collect.Maps;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Selects the first writable member in each user RegionGroup's persisted placement order. */
public class FixedOrderLeaderBalancer extends AbstractLeaderBalancer {

  private final IManager configManager;
  private final CostFlowSelectionLeaderBalancer internalBalancer =
      new CostFlowSelectionLeaderBalancer();

  public FixedOrderLeaderBalancer(IManager configManager) {
    this.configManager = configManager;
  }

  @Override
  public Map<TConsensusGroupId, Integer> generateOptimalLeaderDistribution(
      Map<String, List<TConsensusGroupId>> databaseRegionGroupMap,
      Map<TConsensusGroupId, Set<Integer>> regionLocationMap,
      Map<TConsensusGroupId, Integer> regionLeaderMap,
      Map<Integer, NodeStatistics> dataNodeStatisticsMap,
      Map<TConsensusGroupId, Map<Integer, RegionStatistics>> regionStatisticsMap) {
    Map<TConsensusGroupId, Integer> leaders = new HashMap<>();
    Map<String, List<TConsensusGroupId>> internalDatabases = new HashMap<>();
    Set<TConsensusGroupId> internalGroups = new HashSet<>();
    for (Map.Entry<String, List<TConsensusGroupId>> database : databaseRegionGroupMap.entrySet()) {
      if (!InternalDatabaseUtils.isUserDatabase(database.getKey())) {
        internalDatabases.put(database.getKey(), database.getValue());
        internalGroups.addAll(database.getValue());
        continue;
      }
      // The persisted list retains the placement order even when a backup is the current leader.
      for (TRegionReplicaSet group :
          configManager
              .getPartitionManager()
              .getReplicaSets(database.getKey(), database.getValue())) {
        TConsensusGroupId id = group.getRegionId();
        Integer currentLeader = regionLeaderMap.get(id);
        if (currentLeader != null) {
          leaders.put(
              id,
              selectLeader(
                  group,
                  currentLeader,
                  dataNodeStatisticsMap,
                  regionStatisticsMap.getOrDefault(id, Collections.emptyMap())));
        }
      }
    }

    if (!internalGroups.isEmpty()) {
      Map<TConsensusGroupId, Integer> internalLeaders =
          internalBalancer.generateOptimalLeaderDistribution(
              internalDatabases,
              Maps.filterKeys(regionLocationMap, internalGroups::contains),
              Maps.filterKeys(regionLeaderMap, internalGroups::contains),
              dataNodeStatisticsMap,
              Maps.filterKeys(regionStatisticsMap, internalGroups::contains));
      // A newly registered group may not have a consensus cache yet.
      internalLeaders.forEach(
          (groupId, leaderId) -> {
            if (regionLeaderMap.containsKey(groupId)) {
              leaders.put(groupId, leaderId);
            }
          });
    }
    return leaders;
  }

  private static int selectLeader(
      TRegionReplicaSet group,
      int currentLeader,
      Map<Integer, NodeStatistics> nodes,
      Map<Integer, RegionStatistics> replicas) {
    for (TDataNodeLocation member : group.getDataNodeLocations()) {
      int nodeId = member.getDataNodeId();
      NodeStatistics node = nodes.get(nodeId);
      RegionStatistics replica = replicas.get(nodeId);
      if (node != null
          && node.getStatus() == NodeStatus.Running
          && replica != null
          && replica.getRegionStatus() == RegionStatus.Running) {
        return nodeId;
      }
    }
    return currentLeader;
  }
}
