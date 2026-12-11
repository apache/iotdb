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
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.cluster.RegionStatus;
import org.apache.iotdb.confignode.manager.load.cache.node.NodeStatistics;
import org.apache.iotdb.confignode.manager.load.cache.region.RegionStatistics;

import org.junit.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class CFSLeaderSelectionFlowTest {

  @Test
  public void testBalancesMultipleGroupsWithoutMutatingMemberOrder() {
    Fixture fixture = new Fixture();
    for (int group = 1; group <= 3; group++) {
      fixture.addGroup(group, 1);
    }
    TrackingBalancer balancer = new TrackingBalancer();

    Map<TConsensusGroupId, Integer> result = fixture.balance(balancer);

    assertEquals(fixture.locations.keySet(), result.keySet());
    assertEquals(Set.of(1, 2, 3), new LinkedHashSet<>(result.values()));
    fixture
        .locations
        .values()
        .forEach(members -> assertEquals(List.of(3, 1, 2), new ArrayList<>(members)));
    assertEquals(1, balancer.clearCalls);
    assertFalse(balancer.hasCachedInput());

    fixture.leaders.clear();
    fixture.leaders.putAll(result);
    assertEquals(result, fixture.balance(balancer));
    assertEquals(2, balancer.clearCalls);
    assertFalse(balancer.hasCachedInput());
  }

  @Test
  public void testSuccessfulSolveCanBeReusedWithDifferentGroups() {
    TrackingBalancer balancer = new TrackingBalancer();
    Fixture first = new Fixture();
    first.addGroup(1, 1);
    assertEquals(first.leaders, first.balance(balancer));

    Fixture second = new Fixture();
    second.addGroup(9, 2);
    assertEquals(second.leaders, second.balance(balancer));
    assertEquals(2, balancer.clearCalls);
    assertFalse(balancer.hasCachedInput());
  }

  @Test
  public void testInitializationFailurePreservesExceptionAndCleanupBehavior() {
    Fixture fixture = new Fixture();
    fixture.addGroup(1, 1);
    TrackingBalancer balancer = new TrackingBalancer();
    RuntimeException failure = new IllegalStateException("initialization failed");
    balancer.initializationFailure = failure;

    assertSame(failure, assertThrows(RuntimeException.class, () -> fixture.balance(balancer)));
    assertEquals(0, balancer.clearCalls);
    assertTrue(balancer.hasCachedInput());

    int clearsBeforeSuccess = balancer.clearCalls;
    balancer.initializationFailure = null;
    assertEquals(fixture.leaders, fixture.balance(balancer));
    assertEquals(clearsBeforeSuccess + 1, balancer.clearCalls);
    assertFalse(balancer.hasCachedInput());
  }

  private static final class Fixture {
    private final List<TConsensusGroupId> groups = new ArrayList<>();
    private final Map<TConsensusGroupId, Set<Integer>> locations = new LinkedHashMap<>();
    private final Map<TConsensusGroupId, Integer> leaders = new LinkedHashMap<>();
    private final Map<Integer, NodeStatistics> nodes = new LinkedHashMap<>();
    private final Map<TConsensusGroupId, Map<Integer, RegionStatistics>> regions =
        new LinkedHashMap<>();

    private Fixture() {
      for (int node : List.of(3, 1, 2)) {
        nodes.put(node, new NodeStatistics(NodeStatus.Running));
      }
    }

    private void addGroup(int groupId, int currentLeader) {
      TConsensusGroupId group = new TConsensusGroupId(TConsensusGroupType.DataRegion, groupId);
      groups.add(group);
      locations.put(group, new LinkedHashSet<>(List.of(3, 1, 2)));
      leaders.put(group, currentLeader);
      Map<Integer, RegionStatistics> replicas = new LinkedHashMap<>();
      nodes
          .keySet()
          .forEach(node -> replicas.put(node, new RegionStatistics(RegionStatus.Running)));
      regions.put(group, replicas);
    }

    private Map<TConsensusGroupId, Integer> balance(TrackingBalancer balancer) {
      return balancer.generateOptimalLeaderDistribution(
          Map.of("root.test", groups), locations, leaders, nodes, regions);
    }
  }

  private static final class TrackingBalancer extends CostFlowSelectionLeaderBalancer {
    private int clearCalls;
    private RuntimeException initializationFailure;

    @Override
    protected void initialize(
        Map<String, List<TConsensusGroupId>> databaseRegionGroupMap,
        Map<TConsensusGroupId, Set<Integer>> regionLocationMap,
        Map<TConsensusGroupId, Integer> regionLeaderMap,
        Map<Integer, NodeStatistics> dataNodeStatisticsMap,
        Map<TConsensusGroupId, Map<Integer, RegionStatistics>> regionStatisticsMap) {
      super.initialize(
          databaseRegionGroupMap,
          regionLocationMap,
          regionLeaderMap,
          dataNodeStatisticsMap,
          regionStatisticsMap);
      if (initializationFailure != null) {
        throw initializationFailure;
      }
    }

    @Override
    protected void clear() {
      clearCalls++;
      super.clear();
    }

    private boolean hasCachedInput() {
      return !regionGroupIntersection.isEmpty()
          || !databaseRegionGroupMap.isEmpty()
          || !regionLocationMap.isEmpty()
          || !regionLeaderMap.isEmpty()
          || !dataNodeStatisticsMap.isEmpty()
          || !regionStatisticsMap.isEmpty();
    }
  }
}
