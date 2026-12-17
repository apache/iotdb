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
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.cluster.RegionStatus;
import org.apache.iotdb.confignode.manager.IManager;
import org.apache.iotdb.confignode.manager.load.cache.node.NodeStatistics;
import org.apache.iotdb.confignode.manager.load.cache.region.RegionStatistics;

import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.function.IntUnaryOperator;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class FixedOrderLeaderBalancerTest {

  private static final TConsensusGroupType DATA = TConsensusGroupType.DataRegion;

  @Test
  public void testWrapAroundFailoverAndRecovery() {
    verifyWrapAroundFailoverAndRecovery(DATA);
    verifyWrapAroundFailoverAndRecovery(TConsensusGroupType.SchemaRegion);
  }

  private void verifyWrapAroundFailoverAndRecovery(TConsensusGroupType type) {
    IManager manager = mock(IManager.class, RETURNS_DEEP_STUBS);
    TConsensusGroupId id = new TConsensusGroupId(type, 91);
    TRegionReplicaSet placement =
        new TRegionReplicaSet(
            id,
            Arrays.asList(
                new TDataNodeLocation().setDataNodeId(11),
                new TDataNodeLocation().setDataNodeId(2),
                new TDataNodeLocation().setDataNodeId(7)));
    when(manager.getPartitionManager().getReplicaSets("root.sg", Collections.singletonList(id)))
        .thenReturn(Collections.singletonList(placement));
    FixedOrderLeaderBalancer fixed = new FixedOrderLeaderBalancer(manager);
    Map<Integer, NodeStatistics> nodes = new HashMap<>();
    Map<Integer, RegionStatistics> replicas = new HashMap<>();
    for (int nodeId : Arrays.asList(2, 7, 11)) {
      nodes.put(nodeId, new NodeStatistics(1, NodeStatus.Running, null, 0));
      replicas.put(nodeId, new RegionStatistics(RegionStatus.Running));
    }
    IntUnaryOperator selectLeader =
        currentLeader ->
            fixed
                .generateOptimalLeaderDistribution(
                    Collections.singletonMap("root.sg", Collections.singletonList(id)),
                    Collections.singletonMap(id, nodes.keySet()),
                    Collections.singletonMap(id, currentLeader),
                    nodes,
                    Collections.singletonMap(id, replicas))
                .get(id);

    assertEquals(11, selectLeader.applyAsInt(-1));
    nodes.put(11, new NodeStatistics(2, NodeStatus.Unknown, null, 0));
    assertEquals(2, selectLeader.applyAsInt(11));
    replicas.put(2, new RegionStatistics(RegionStatus.ReadOnly));
    assertEquals(7, selectLeader.applyAsInt(2));
    replicas.remove(7);
    assertEquals(7, selectLeader.applyAsInt(7));
    assertEquals(-1, selectLeader.applyAsInt(-1));
    replicas.put(2, new RegionStatistics(RegionStatus.Running));
    assertEquals(2, selectLeader.applyAsInt(7));
    nodes.put(11, new NodeStatistics(3, NodeStatus.Running, null, 0));
    assertEquals(11, selectLeader.applyAsInt(2));
  }

  @Test
  public void testInternalDatabaseUsesCfs() {
    FixedOrderLeaderBalancer fixed = new FixedOrderLeaderBalancer(mock(IManager.class));
    TConsensusGroupId id = new TConsensusGroupId(DATA, 40);
    TConsensusGroupId groupWithoutLeaderCache = new TConsensusGroupId(DATA, 41);
    Map<TConsensusGroupId, Integer> result =
        fixed.generateOptimalLeaderDistribution(
            Collections.singletonMap("root.__audit", Arrays.asList(id, groupWithoutLeaderCache)),
            Collections.singletonMap(id, Collections.singleton(7)),
            Collections.singletonMap(id, -1),
            Collections.singletonMap(7, new NodeStatistics(NodeStatus.Running)),
            Collections.singletonMap(
                id, Collections.singletonMap(7, new RegionStatistics(RegionStatus.Running))));
    assertEquals(Collections.singletonMap(id, 7), result);
  }
}
