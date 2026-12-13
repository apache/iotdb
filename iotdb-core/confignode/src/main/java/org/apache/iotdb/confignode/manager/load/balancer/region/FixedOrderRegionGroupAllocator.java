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

package org.apache.iotdb.confignode.manager.load.balancer.region;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TDataNodeConfiguration;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.commons.schema.InternalDatabaseUtils;
import org.apache.iotdb.confignode.exception.DatabaseNotExistsException;
import org.apache.iotdb.confignode.exception.NotEnoughDataNodeException;
import org.apache.iotdb.confignode.i18n.ManagerMessages;
import org.apache.iotdb.confignode.manager.IManager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Places user RegionGroups on a DataNode ring. PGP handles internal databases and databases whose
 * fixed window contains an ineligible node.
 */
public final class FixedOrderRegionGroupAllocator
    extends PartiteGraphPlacementRegionGroupAllocator {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(FixedOrderRegionGroupAllocator.class);

  private final IManager configManager;

  public FixedOrderRegionGroupAllocator(IManager configManager) {
    this.configManager = configManager;
  }

  /**
   * Return the full allotment of replica sets for each database with a fixed placement. Omitted
   * databases use {@link #generateOptimalRegionReplicasDistribution}.
   */
  public Map<String, List<TRegionReplicaSet>> generateFixedRegionReplicasDistribution(
      Map<String, Integer> allotments,
      Map<String, Integer> replicationFactors,
      List<TDataNodeConfiguration> availableDataNodes,
      TConsensusGroupType regionType)
      throws DatabaseNotExistsException, NotEnoughDataNodeException {
    List<String> allotmentDatabases =
        allotments.keySet().stream()
            .filter(InternalDatabaseUtils::isUserDatabase)
            .collect(Collectors.toList());
    if (allotmentDatabases.isEmpty()) {
      return Collections.emptyMap();
    }
    // The catalog includes databases which do not have a RegionGroup yet.
    List<String> rankedDatabases =
        configManager.getClusterSchemaManager().getDatabaseNames(null).stream()
            .filter(InternalDatabaseUtils::isUserDatabase)
            .sorted()
            .collect(Collectors.toList());
    List<TDataNodeConfiguration> registeredDataNodes =
        configManager.getNodeManager().getRegisteredDataNodes();
    List<Integer> ring =
        registeredDataNodes.stream()
            .map(node -> node.getLocation().getDataNodeId())
            .sorted()
            .collect(Collectors.toList());

    Map<Integer, TDataNodeLocation> eligible =
        availableDataNodes.stream()
            .map(TDataNodeConfiguration::getLocation)
            .collect(Collectors.toMap(TDataNodeLocation::getDataNodeId, location -> location));

    Map<String, List<TDataNodeLocation>> placements = new TreeMap<>();
    for (String database : allotmentDatabases) {
      int rank = Collections.binarySearch(rankedDatabases, database);
      if (rank < 0) {
        throw new DatabaseNotExistsException(database);
      }
      int replicationFactor = replicationFactors.get(database);
      if (ring.size() < replicationFactor) {
        throw new NotEnoughDataNodeException(registeredDataNodes, replicationFactor);
      }
      int start = rank % ring.size();
      List<Integer> window =
          IntStream.range(0, replicationFactor)
              .mapToObj(offset -> ring.get((start + offset) % ring.size()))
              .collect(Collectors.toList());
      List<TDataNodeLocation> locations = new ArrayList<>(replicationFactor);
      for (int nodeId : window) {
        TDataNodeLocation member = eligible.get(nodeId);
        if (member == null) {
          LOGGER.warn(
              ManagerMessages
                  .LOG_USING_PGP_FOR_NEW_REGIONGROUPS_IN_DATABASE_ARG_BECAUSE_DATANODE_ARG_IN_THE_DB_FIXED_ORDER_WINDOW_ARG_IS_INELIGIBLE_36527B92,
              database,
              nodeId,
              window);
          break;
        }
        locations.add(member);
      }
      if (locations.size() == replicationFactor) {
        placements.put(database, locations);
      }
    }
    Map<String, List<TRegionReplicaSet>> replicaSets = new HashMap<>();
    placements.forEach(
        (database, locations) -> {
          for (int i = 0; i < allotments.get(database); i++) {
            TConsensusGroupId id =
                new TConsensusGroupId(
                    regionType, configManager.getPartitionManager().generateNextRegionGroupId());
            replicaSets
                .computeIfAbsent(database, ignored -> new ArrayList<>())
                .add(new TRegionReplicaSet(id, new ArrayList<>(locations)));
          }
        });
    return replicaSets;
  }

  @Override
  public Map<TConsensusGroupId, TDataNodeConfiguration> removeNodeReplicaSelect(
      Map<Integer, TDataNodeConfiguration> availableDataNodeMap,
      Map<Integer, Double> freeDiskSpaceMap,
      List<TRegionReplicaSet> allocatedRegionGroups,
      Map<TConsensusGroupId, String> regionDatabaseMap,
      Map<String, List<TRegionReplicaSet>> databaseAllocatedRegionGroupMap,
      Map<TConsensusGroupId, TRegionReplicaSet> remainReplicasMap) {
    throw new UnsupportedOperationException(
        ManagerMessages.EXCEPTION_DB_FIXED_ORDER_ONLY_ALLOCATES_NEW_REGIONGROUPS_CC123FDF);
  }
}
