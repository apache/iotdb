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

package org.apache.iotdb.confignode.manager.load.balancer;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TDataNodeConfiguration;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.confignode.conf.ConfigNodeConfig;
import org.apache.iotdb.confignode.conf.ConfigNodeDescriptor;
import org.apache.iotdb.confignode.consensus.request.write.region.CreateRegionGroupsPlan;
import org.apache.iotdb.confignode.exception.NotEnoughDataNodeException;
import org.apache.iotdb.confignode.manager.IManager;
import org.apache.iotdb.confignode.manager.ProcedureManager;
import org.apache.iotdb.confignode.manager.load.LoadManager;
import org.apache.iotdb.confignode.manager.load.balancer.RegionBalancer.RegionGroupAllocatePolicy;
import org.apache.iotdb.confignode.manager.node.NodeManager;
import org.apache.iotdb.confignode.manager.partition.PartitionManager;
import org.apache.iotdb.confignode.manager.schema.ClusterSchemaManager;

import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentMatchers;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class FixedOrderRegionBalancerTest {

  private static final TConsensusGroupType DATA = TConsensusGroupType.DataRegion;
  private final IManager manager = mock(IManager.class);
  private final NodeManager nodes = mock(NodeManager.class);
  private final LoadManager load = mock(LoadManager.class);
  private final ProcedureManager procedures = mock(ProcedureManager.class);
  private final ClusterSchemaManager schemas = mock(ClusterSchemaManager.class);
  private final PartitionManager partitions = mock(PartitionManager.class);
  private RegionBalancer balancer;

  @Before
  public void setUp() throws Exception {
    ConfigNodeConfig conf = ConfigNodeDescriptor.getInstance().getConf();
    RegionGroupAllocatePolicy previousPolicy = conf.getRegionGroupAllocatePolicy();
    try {
      conf.setRegionAllocateStrategy(RegionGroupAllocatePolicy.DB_FIXED_ORDER);
      balancer = new RegionBalancer(manager);
    } finally {
      conf.setRegionAllocateStrategy(previousPolicy);
    }
    when(manager.getNodeManager()).thenReturn(nodes);
    when(manager.getLoadManager()).thenReturn(load);
    when(manager.getProcedureManager()).thenReturn(procedures);
    when(manager.getClusterSchemaManager()).thenReturn(schemas);
    when(manager.getPartitionManager()).thenReturn(partitions);
    when(procedures.getRemovingDataNodeIds()).thenReturn(Collections.emptySet());
    List<TDataNodeConfiguration> registered = new ArrayList<>();
    for (int id : Arrays.asList(11, 2, 7)) {
      registered.add(new TDataNodeConfiguration().setLocation(location(id)));
    }
    when(nodes.getRegisteredDataNodes()).thenReturn(registered);
    when(nodes.filterDataNodeThroughStatus(ArgumentMatchers.<Function<NodeStatus, Boolean>>any()))
        .thenReturn(registered);
    when(schemas.getReplicationFactor(anyString(), any())).thenReturn(2);
    when(partitions.getAllReplicaSets(anyString(), any())).thenAnswer(call -> new ArrayList<>());
    when(partitions.getAllReplicaSets(any(TConsensusGroupType.class)))
        .thenAnswer(call -> new ArrayList<>());
    AtomicInteger ids = new AtomicInteger();
    when(partitions.generateNextRegionGroupId()).thenAnswer(call -> ids.incrementAndGet());
  }

  @Test
  public void testFirstPlacementUsesFullCatalogAndRegisteredRing() throws Exception {
    when(schemas.getDatabaseNames(null))
        .thenReturn(
            Arrays.asList(
                "root.f",
                "root.a",
                "__audit",
                "root.__system",
                "root.b",
                "root.c",
                "root.e",
                "root.d",
                "information_schema",
                "root.__audit"));
    when(schemas.getReplicationFactor("root.a", DATA)).thenReturn(1);
    when(schemas.getReplicationFactor("root.d", DATA)).thenReturn(3);
    Map<String, Integer> allotments = new LinkedHashMap<>();
    allotments.put("root.f", 2);
    allotments.put("root.d", 1);
    allotments.put("root.a", 1);
    CreateRegionGroupsPlan plan = balancer.genRegionGroupsAllocationPlan(allotments, DATA);

    Assert.assertEquals(Collections.singletonList(2), nodeIds(group(plan, "root.a", 0)));
    Assert.assertEquals(Arrays.asList(2, 7, 11), nodeIds(group(plan, "root.d", 0)));
    Assert.assertEquals(Arrays.asList(11, 2), nodeIds(group(plan, "root.f", 0)));
    Assert.assertEquals(Arrays.asList(11, 2), nodeIds(group(plan, "root.f", 1)));
    Assert.assertEquals(1, group(plan, "root.a", 0).getRegionId().getId());
    Assert.assertEquals(4, group(plan, "root.f", 1).getRegionId().getId());
    verify(schemas).getDatabaseNames(null);
    verify(nodes).getRegisteredDataNodes();
    verify(load, never()).getFreeDiskSpace(anyInt());
    verify(partitions, never()).getAllReplicaSets(DATA);
  }

  @Test
  public void testExtensionUsesCurrentCatalogAfterDatabaseIsAdded() throws Exception {
    when(schemas.getDatabaseNames(null)).thenReturn(Arrays.asList("a", "b", "c"));
    TRegionReplicaSet first =
        group(
            balancer.genRegionGroupsAllocationPlan(Collections.singletonMap("c", 1), DATA), "c", 0);
    Assert.assertEquals(Arrays.asList(11, 2), nodeIds(first));
    when(partitions.getAllReplicaSets("c", DATA)).thenReturn(Collections.singletonList(first));
    when(schemas.getDatabaseNames(null)).thenReturn(Arrays.asList("0", "a", "b", "c"));

    CreateRegionGroupsPlan extension =
        balancer.genRegionGroupsAllocationPlan(Collections.singletonMap("c", 2), DATA);
    Assert.assertEquals(Arrays.asList(2, 7), nodeIds(group(extension, "c", 0)));
    Assert.assertEquals(Arrays.asList(2, 7), nodeIds(group(extension, "c", 1)));
    Assert.assertEquals(Arrays.asList(11, 2), nodeIds(first));
    verify(schemas, times(2)).getDatabaseNames(null);
    verify(partitions, never()).getAllReplicaSets("c", DATA);
  }

  @Test
  public void testRemovingNodeFallsBackOnlyForAffectedDatabase() throws Exception {
    when(schemas.getDatabaseNames(null)).thenReturn(Arrays.asList("a", "b", "c"));
    when(procedures.getRemovingDataNodeIds()).thenReturn(Collections.singleton(11));
    Map<String, Integer> allotments = new LinkedHashMap<>();
    allotments.put("c", 2); // Both groups fall back because the first DN in [11, 2] is removing.
    allotments.put("a", 1); // Eligible in full: [2, 7].
    CreateRegionGroupsPlan plan = balancer.genRegionGroupsAllocationPlan(allotments, DATA);

    for (int i = 0; i < 2; i++) {
      List<Integer> fallback = nodeIds(group(plan, "c", i));
      Collections.sort(fallback);
      Assert.assertEquals(Arrays.asList(2, 7), fallback);
    }
    Assert.assertEquals(Arrays.asList(2, 7), nodeIds(group(plan, "a", 0)));
    verify(partitions).getAllReplicaSets("c", DATA);
    verify(partitions, never()).getAllReplicaSets("a", DATA);
  }

  @Test
  public void testFallbackAccountsForFixedReplicasInSameBatch() throws Exception {
    when(schemas.getDatabaseNames(null)).thenReturn(Arrays.asList("a", "b", "c"));
    when(schemas.getReplicationFactor(anyString(), any())).thenReturn(1);
    when(procedures.getRemovingDataNodeIds()).thenReturn(Collections.singleton(11));
    Map<String, Integer> allotments = new LinkedHashMap<>();
    allotments.put("c", 1); // Its prescribed node 11 is being removed.
    allotments.put("a", 2); // Both fixed replicas occupy node 2.
    // Node 7 had one replica already. Only counting the fixed groups makes it the lighter node.
    TRegionReplicaSet existing =
        new TRegionReplicaSet(
            new TConsensusGroupId(DATA, 100), Collections.singletonList(location(7)));
    when(partitions.getAllReplicaSets(DATA))
        .thenReturn(new ArrayList<>(Collections.singletonList(existing)));

    CreateRegionGroupsPlan plan = balancer.genRegionGroupsAllocationPlan(allotments, DATA);

    Assert.assertEquals(Collections.singletonList(2), nodeIds(group(plan, "a", 0)));
    Assert.assertEquals(Collections.singletonList(2), nodeIds(group(plan, "a", 1)));
    Assert.assertEquals(Collections.singletonList(7), nodeIds(group(plan, "c", 0)));
  }

  @Test
  public void testTooFewEligibleNodesFailsBeforeAllocation() throws Exception {
    when(procedures.getRemovingDataNodeIds()).thenReturn(Collections.singleton(7));
    when(schemas.getReplicationFactor("a", DATA)).thenReturn(3);
    Assert.assertThrows(
        NotEnoughDataNodeException.class,
        () -> balancer.genRegionGroupsAllocationPlan(Collections.singletonMap("a", 1), DATA));
    verify(partitions, never()).generateNextRegionGroupId();
  }

  @Test
  public void testSchemaAndDataUseSameStartWithTheirOwnReplicationFactors() throws Exception {
    TConsensusGroupType schema = TConsensusGroupType.SchemaRegion;
    when(schemas.getDatabaseNames(null)).thenReturn(Arrays.asList("a", "b", "c"));
    when(schemas.getReplicationFactor("c", schema)).thenReturn(3);
    Map<String, Integer> allotment = Collections.singletonMap("c", 1);
    Assert.assertEquals(
        Arrays.asList(11, 2, 7),
        nodeIds(group(balancer.genRegionGroupsAllocationPlan(allotment, schema), "c", 0)));
    Assert.assertEquals(
        Arrays.asList(11, 2),
        nodeIds(group(balancer.genRegionGroupsAllocationPlan(allotment, DATA), "c", 0)));
  }

  @Test
  public void testInternalGroupsUseNormalPlacement() throws Exception {
    balancer.genRegionGroupsAllocationPlan(
        Collections.singletonMap("root.__system", 1), TConsensusGroupType.SchemaRegion);
    balancer.genRegionGroupsAllocationPlan(Collections.singletonMap("root.__system", 1), DATA);
    balancer.genRegionGroupsAllocationPlan(Collections.singletonMap("__audit", 1), DATA);
    verify(schemas, never()).getDatabaseNames(null);
    verify(partitions, times(3)).generateNextRegionGroupId();
  }

  private static TRegionReplicaSet group(CreateRegionGroupsPlan plan, String db, int index) {
    return plan.getRegionGroupMap().get(db).get(index);
  }

  private static List<Integer> nodeIds(TRegionReplicaSet group) {
    return group.getDataNodeLocations().stream()
        .map(TDataNodeLocation::getDataNodeId)
        .collect(Collectors.toList());
  }

  private static TDataNodeLocation location(int id) {
    return new TDataNodeLocation().setDataNodeId(id);
  }
}
