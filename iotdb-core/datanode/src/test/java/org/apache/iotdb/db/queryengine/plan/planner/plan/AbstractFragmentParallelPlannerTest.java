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

package org.apache.iotdb.db.queryengine.plan.planner.plan;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.TableScanNode;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.commons.schema.table.InformationSchema;
import org.apache.iotdb.db.queryengine.common.DataNodeEndPoints;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.plan.analyze.QueryType;
import org.apache.iotdb.db.queryengine.plan.planner.exceptions.ReplicaSetUnreachableException;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.Analysis;
import org.apache.iotdb.db.queryengine.plan.relational.planner.distribute.TableModelQueryFragmentPlanner;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.DeviceTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.InformationSchemaTableScanNode;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class AbstractFragmentParallelPlannerTest {
  private final QueryId queryId = new QueryId("placement");
  private final TDataNodeLocation restarted =
      new TDataNodeLocation()
          .setDataNodeId(6)
          .setInternalEndPoint(new TEndPoint("127.0.0.1", 10736));
  private final TDataNodeLocation reachable = new TDataNodeLocation().setDataNodeId(7);

  private final MPPQueryContext context = new MPPQueryContext(queryId);
  private final Map<TDataNodeLocation, List<FragmentInstance>> placements = new HashMap<>();
  private boolean probeSuccess;
  private int probes;
  private long probeTimeout;

  private InformationSchemaTableScanNode connectionsScan(TDataNodeLocation target) {
    InformationSchemaTableScanNode scan =
        new InformationSchemaTableScanNode(
            queryId.genPlanNodeId(),
            new QualifiedObjectName(
                InformationSchema.INFORMATION_DATABASE, InformationSchema.CONNECTIONS),
            List.of(),
            Map.of());
    scan.setRegionReplicaSet(new TRegionReplicaSet(null, List.of(target)));
    return scan;
  }

  @Test
  public void testConnectionsScanKeepsTargetMissingFromTopology() {
    probeSuccess = true;

    // ConfigNode already lists the restarted node as readable, but the topology still excludes it.
    FragmentInstance instance = place(connectionsScan(restarted));

    assertFalse(instance.getExecutorType().isStorageExecutor());
    assertSame(restarted, instance.getHostDataNode());
    assertSame(restarted, place(connectionsScan(restarted)).getHostDataNode());
    assertEquals(1, probes);
    assertEquals(100, probeTimeout);
  }

  @Test
  public void testUnreachableTargetStillFails() {
    ReplicaSetUnreachableException error =
        assertThrows(ReplicaSetUnreachableException.class, () -> place(connectionsScan(restarted)));
    assertEquals(TSStatusCode.PLAN_FAILED_NETWORK_PARTITION.getStatusCode(), error.getErrorCode());
    assertEquals(1, probes);
    assertTrue(placements.isEmpty());
  }

  @Test
  public void testNoProbeForReachableOrBlacklistedTarget() {
    assertSame(reachable, place(connectionsScan(reachable)).getHostDataNode());
    context.addFailedEndPoint(restarted.getInternalEndPoint());
    assertThrows(ReplicaSetUnreachableException.class, () -> place(connectionsScan(restarted)));
    assertEquals(0, probes);
  }

  @Test
  public void testRegionUsesOnlyReachableReplicas() {
    FragmentInstance instance = place(deviceScan(List.of(restarted, reachable)));

    assertTrue(instance.getExecutorType().isStorageExecutor());
    assertSame(reachable, instance.getHostDataNode());
    assertEquals(List.of(reachable), instance.getRegionReplicaSet().getDataNodeLocations());
    assertEquals(0, probes);
  }

  @Test
  public void testUnreachableRegionStillFails() {
    probeSuccess = true;
    DeviceTableScanNode scan = deviceScan(List.of(restarted));
    ReplicaSetUnreachableException error =
        assertThrows(ReplicaSetUnreachableException.class, () -> place(scan));

    assertEquals(TSStatusCode.PLAN_FAILED_NETWORK_PARTITION.getStatusCode(), error.getErrorCode());
    assertEquals(0, probes);
  }

  @Test
  public void testUnassignedScanRunsLocally() {
    FragmentInstance instance = place(deviceScan(null));

    assertFalse(instance.getExecutorType().isStorageExecutor());
    assertEquals(DataNodeEndPoints.getLocalDataNodeLocation(), instance.getHostDataNode());
  }

  private DeviceTableScanNode deviceScan(List<TDataNodeLocation> locations) {
    DeviceTableScanNode scan =
        new DeviceTableScanNode(
            queryId.genPlanNodeId(),
            new QualifiedObjectName("db", "devices"),
            List.of(),
            Map.of(),
            Map.of());
    if (locations != null) {
      scan.setRegionReplicaSet(
          new TRegionReplicaSet(
              new TConsensusGroupId(TConsensusGroupType.DataRegion, 1), locations));
    }
    return scan;
  }

  private TRegionReplicaSet filterReachable(TRegionReplicaSet candidates) {
    return new TRegionReplicaSet(
        candidates.getRegionId(),
        candidates.getDataNodeLocations().stream().filter(reachable::equals).toList());
  }

  private FragmentInstance place(TableScanNode scan) {
    PlanFragment fragment = new PlanFragment(queryId.genPlanFragmentId(), scan);
    AbstractFragmentParallelPlanner planner =
        new TableModelQueryFragmentPlanner(
            new SubPlan(fragment), new Analysis(null, Map.of()), context, Map.of()) {
          @Override
          protected boolean probeTarget(TDataNodeLocation target, long timeoutMs) {
            assertSame(restarted, target);
            probeTimeout = timeoutMs;
            probes++;
            return probeSuccess;
          }
        };
    FragmentInstance instance =
        new FragmentInstance(
            fragment,
            fragment.getId().genFragmentInstanceId(),
            null,
            QueryType.READ,
            100,
            null,
            false,
            false);
    planner.selectExecutorAndHost(
        fragment,
        instance,
        () -> fragment.getTargetRegionForTableModel(Map.of()),
        this::filterReachable,
        placements);
    return instance;
  }
}
