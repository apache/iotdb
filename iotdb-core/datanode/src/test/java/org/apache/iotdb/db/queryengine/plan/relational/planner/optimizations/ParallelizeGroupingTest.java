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

package org.apache.iotdb.db.queryengine.plan.relational.planner.optimizations;

import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ColumnSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.OrderingScheme;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.GroupNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.SortNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.UnionNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ValuesNode;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.warnings.WarningCollector;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.Analysis;
import org.apache.iotdb.db.queryengine.plan.relational.execution.querystats.PlanOptimizersStatsCollector;
import org.apache.iotdb.db.queryengine.plan.relational.function.tvf.read_tsfile.ExternalTsFileQueryResource;
import org.apache.iotdb.db.queryengine.plan.relational.planner.SymbolAllocator;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.ExternalTsFileScanNode;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableListMultimap;
import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableMap;
import org.junit.Test;

import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;

import static org.apache.iotdb.commons.queryengine.plan.relational.planner.SortOrder.ASC_NULLS_LAST;
import static org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory.TAG;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.SESSION_INFO;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.TEST_MATADATA;
import static org.apache.tsfile.read.common.type.StringType.STRING;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class ParallelizeGroupingTest {

  @Test
  public void testExternalTsFileScanKeepsGroupNodeWhenPartitionedByAllTags() {
    Symbol region = new Symbol("region");
    Symbol site = new Symbol("site");
    Map<Symbol, ColumnSchema> assignments =
        ImmutableMap.of(
            region, new ColumnSchema("region", STRING, false, TAG),
            site, new ColumnSchema("site", STRING, false, TAG));

    MPPQueryContext queryContext = new MPPQueryContext(new QueryId("parallelize_grouping"));
    ExternalTsFileQueryResource resource =
        new ExternalTsFileQueryResource(
            queryContext,
            Path.of("target", "parallelize-grouping"),
            "metrics",
            Collections.emptyList(),
            assignments,
            1024 * 1024);
    try {
      ExternalTsFileScanNode scanNode =
          new ExternalTsFileScanNode(
              new PlanNodeId("scan"),
              QualifiedObjectName.valueOf("external.metrics"),
              ImmutableList.of(region, site),
              assignments,
              ImmutableMap.of(region, 0, site, 1),
              resource);
      OrderingScheme orderingScheme =
          new OrderingScheme(
              ImmutableList.of(region, site),
              ImmutableMap.of(region, ASC_NULLS_LAST, site, ASC_NULLS_LAST));
      GroupNode groupNode = new GroupNode(new PlanNodeId("group"), scanNode, orderingScheme, 2);

      Analysis analysis = new Analysis(null, Collections.emptyMap());
      analysis.setQuery(true);
      PlanNode optimizedPlan =
          new ParallelizeGrouping()
              .optimize(
                  groupNode,
                  new PlanOptimizer.Context(
                      SESSION_INFO,
                      analysis,
                      TEST_MATADATA,
                      queryContext,
                      new SymbolAllocator(),
                      new QueryId("parallelize_grouping"),
                      WarningCollector.NOOP,
                      PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector()));

      assertTrue(optimizedPlan instanceof GroupNode);
      assertSame(scanNode, ((GroupNode) optimizedPlan).getChild());
    } finally {
      resource.closeByQueryExecution();
    }
  }

  @Test
  public void testUnionDoesNotInheritFirstBranchGrouping() {
    Symbol key = new Symbol("key");
    OrderingScheme ordering =
        new OrderingScheme(ImmutableList.of(key), ImmutableMap.of(key, ASC_NULLS_LAST));
    PlanNode left =
        new SortNode(
            new PlanNodeId("leftSort"),
            new ValuesNode(new PlanNodeId("left"), ImmutableList.of(key), ImmutableList.of()),
            ordering,
            false,
            false);
    PlanNode right =
        new SortNode(
            new PlanNodeId("rightSort"),
            new ValuesNode(new PlanNodeId("right"), ImmutableList.of(key), ImmutableList.of()),
            ordering,
            false,
            false);
    UnionNode union =
        new UnionNode(
            new PlanNodeId("union"),
            ImmutableList.of(left, right),
            ImmutableListMultimap.of(key, key, key, key),
            ImmutableList.of(key));
    PlanNode optimized = optimizeGroup(new GroupNode(new PlanNodeId("group"), union, ordering, 1));
    assertTrue(optimized instanceof SortNode);
    // The multi-branch fan-in must not leave a segmented GroupNode above it.
    assertFalse(optimized instanceof GroupNode);
    // An explicit sort above the fan-in restores the grouping property.
    SortNode restored = new SortNode(new PlanNodeId("restored"), union, ordering, false, false);
    assertTrue(
        optimizeGroup(new GroupNode(new PlanNodeId("group2"), restored, ordering, 1))
            instanceof GroupNode);
  }

  @Test
  public void testPartitioningOverCompositeAggregation() {
    Symbol key = new Symbol("key");
    Symbol subkey = new Symbol("subkey");
    OrderingScheme ordering =
        new OrderingScheme(
            ImmutableList.of(key, subkey),
            ImmutableMap.of(key, ASC_NULLS_LAST, subkey, ASC_NULLS_LAST));
    AggregationNode aggregation =
        AggregationNode.singleAggregation(
            new PlanNodeId("aggregation"),
            new ValuesNode(new PlanNodeId("input"), ordering.getOrderBy(), ImmutableList.of()),
            ImmutableMap.of(),
            AggregationNode.singleGroupingSet(ordering.getOrderBy()));
    GroupNode byKey = new GroupNode(new PlanNodeId("group"), aggregation, ordering, 1);
    // Hash aggregation can interleave different values of the first key across output blocks.
    assertSame(SortNode.class, optimizeGroup(byKey).getClass());

    GroupNode byBothKeys = new GroupNode(new PlanNodeId("groupBoth"), aggregation, ordering, 2);
    assertTrue(optimizeGroup(byBothKeys) instanceof GroupNode);

    // Hash output can visit (A, 1), (B, 1), (A, 2). Grouping each pair leaves A in two runs.
    GroupNode byKeyAfterPairs =
        new GroupNode(new PlanNodeId("groupPrefix"), byBothKeys, ordering, 1);
    assertSame(SortNode.class, optimizeGroup(byKeyAfterPairs).getClass());

    // A full sort of the same pairs does make all rows for A contiguous.
    SortNode sortedPairs =
        new SortNode(new PlanNodeId("sortPairs"), aggregation, ordering, false, false);
    assertTrue(
        optimizeGroup(new GroupNode(new PlanNodeId("groupSortedPrefix"), sortedPairs, ordering, 1))
            instanceof GroupNode);

    aggregation.setPreGroupedSymbols(ImmutableList.of(key));
    assertTrue(optimizeGroup(byKey) instanceof GroupNode);
  }

  private PlanNode optimizeGroup(GroupNode group) {
    Analysis analysis = new Analysis(null, Collections.emptyMap());
    analysis.setQuery(true);
    return new ParallelizeGrouping()
        .optimize(
            group,
            new PlanOptimizer.Context(
                SESSION_INFO,
                analysis,
                TEST_MATADATA,
                new MPPQueryContext(new QueryId("group_union")),
                new SymbolAllocator(),
                new QueryId("group_union"),
                WarningCollector.NOOP,
                PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector()));
  }
}
