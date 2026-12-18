/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.queryengine.plan.relational.analyzer;

import org.apache.iotdb.calc.plan.relational.utils.matching.Captures;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.common.SqlDialect;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.TableScanNode;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.CollectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.LimitNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.OffsetNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ProjectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.StreamSortNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TopKNode;
import org.apache.iotdb.commons.schema.table.InformationSchema;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.plan.planner.plan.DistributedQueryPlan;
import org.apache.iotdb.db.queryengine.plan.planner.plan.LogicalQueryPlan;
import org.apache.iotdb.db.queryengine.plan.planner.plan.PlanFragment;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.Metadata;
import org.apache.iotdb.db.queryengine.plan.relational.planner.PlanNodeSearcher;
import org.apache.iotdb.db.queryengine.plan.relational.planner.PlanTester;
import org.apache.iotdb.db.queryengine.plan.relational.planner.SymbolAllocator;
import org.apache.iotdb.db.queryengine.plan.relational.planner.TableLogicalPlanner;
import org.apache.iotdb.db.queryengine.plan.relational.planner.assertions.PlanMatchPattern;
import org.apache.iotdb.db.queryengine.plan.relational.planner.distribute.TableDistributedPlanner;
import org.apache.iotdb.db.queryengine.plan.relational.planner.iterative.Lookup;
import org.apache.iotdb.db.queryengine.plan.relational.planner.iterative.Rule;
import org.apache.iotdb.db.queryengine.plan.relational.planner.iterative.rule.PushDownOffsetIntoTableScan;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.DeviceTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.ExchangeNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.InformationSchemaTableScanNode;

import org.junit.BeforeClass;
import org.junit.Test;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.AnalyzerTest.analyzeSQL;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.MockTableModelDataPartition.DEVICES_REGION_GROUP;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.DEFAULT_WARNING;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.QUERY_CONTEXT;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.SESSION_INFO;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.TEST_MATADATA;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.assertTableScan;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.assertTableScanWithoutEntryOrder;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.getChildrenNode;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.assertions.PlanAssert.assertPlan;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.assertions.PlanMatchPattern.filter;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.assertions.PlanMatchPattern.limit;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.assertions.PlanMatchPattern.offset;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.assertions.PlanMatchPattern.output;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.assertions.PlanMatchPattern.tableScan;
import static org.apache.iotdb.db.queryengine.plan.statement.component.Ordering.ASC;
import static org.apache.iotdb.db.queryengine.plan.statement.component.Ordering.DESC;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

public class LimitOffsetPushDownTest {
  QueryId queryId = new QueryId("test_query");
  SessionInfo sessionInfo =
      new SessionInfo(
          1L,
          "iotdb-user",
          ZoneId.systemDefault(),
          IoTDBConstant.ClientVersion.V_1_0,
          "db",
          SqlDialect.TABLE);
  Metadata metadata = new TestMetadata();
  String sql;
  Analysis analysis;
  LogicalQueryPlan logicalQueryPlan;
  PlanNode rootNode;
  TableDistributedPlanner distributionPlanner;
  DistributedQueryPlan distributedQueryPlan;
  DeviceTableScanNode deviceTableScanNode;

  @BeforeClass
  public static void setUp() {
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(1);
  }

  // without sort operation, limit can be pushed into TableScan, pushLimitToEachDevice==false
  @Test
  public void noOrderByTest() {
    sql = "SELECT time, tag3, cast(s2 AS double) FROM table1 where s1>1 offset 5 limit 10";
    analysis = analyzeSQL(sql, TEST_MATADATA, QUERY_CONTEXT);
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    // LogicalPlan: `Output - Project - Offset - Limit - TableScan`
    assertTrue(getChildrenNode(rootNode, 3) instanceof LimitNode);
    assertTrue(getChildrenNode(rootNode, 4) instanceof DeviceTableScanNode);

    // DistributePlan: `Output - Project - Offset - Limit - Collect - Exchange`
    distributionPlanner =
        new TableDistributedPlanner(
            this.analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    assertEquals(4, distributedQueryPlan.getFragments().size());
    CollectNode collectNode =
        (CollectNode)
            getChildrenNode(distributedQueryPlan.getFragments().get(0).getPlanNodeTree(), 5);
    assertTrue(collectNode.getChildren().get(0) instanceof ExchangeNode);
    assertTrue(collectNode.getChildren().get(1) instanceof ExchangeNode);
    assertTrue(collectNode.getChildren().get(2) instanceof ExchangeNode);
    for (int i = 1; i < 4; i++) {
      DeviceTableScanNode deviceTableScanNode =
          (DeviceTableScanNode)
              getChildrenNode(distributedQueryPlan.getFragments().get(i).getPlanNodeTree(), 1);
      assertTableScanWithoutEntryOrder(
          deviceTableScanNode, DEVICES_REGION_GROUP.get(i - 1), ASC, 15, 0, false, "(\"s1\" > 1)");
    }
  }

  // order by all IDs, limit can be pushed into TableScan, pushLimitToEachDevice==false
  @Test
  public void orderByAllIDsTest() {
    sql =
        "SELECT time, tag3, cast(s2 AS double) FROM table1 where s1>1 order by tag2 desc, tag1 asc, attr1 desc, tag3 desc, time desc, s1+s3 asc offset 5 limit 10";
    analysis = analyzeSQL(sql, TEST_MATADATA, QUERY_CONTEXT);
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    // LogicalPlan: `Output - Offset - Limit - Project - StreamSort -  Project - TableScan`
    assertTrue(getChildrenNode(rootNode, 6) instanceof DeviceTableScanNode);

    // DistributePlan: `IdentitySink - Output - Offset - Project - TopK - Project - Exchange`
    distributionPlanner =
        new TableDistributedPlanner(
            this.analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    assertEquals(4, distributedQueryPlan.getFragments().size());
    TopKNode topKNode =
        (TopKNode) getChildrenNode(distributedQueryPlan.getFragments().get(0).getPlanNodeTree(), 4);
    assertTrue(topKNode.getChildren().get(0) instanceof ExchangeNode);
    assertTrue(topKNode.getChildren().get(1) instanceof ExchangeNode);
    assertTrue(topKNode.getChildren().get(2) instanceof ExchangeNode);
    for (int i = 1; i < 4; i++) {
      DeviceTableScanNode deviceTableScanNode =
          (DeviceTableScanNode)
              getChildrenNode(distributedQueryPlan.getFragments().get(i).getPlanNodeTree(), 2);
      assertTableScan(
          deviceTableScanNode, DEVICES_REGION_GROUP.get(i - 1), DESC, 15, 0, false, "(\"s1\" > 1)");
    }

    sql = "SELECT * FROM table1 order by tag2 desc, tag1 asc, attr1 desc, tag3 desc limit 10";
    analysis = analyzeSQL(sql, TEST_MATADATA, QUERY_CONTEXT);
    symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    // LogicalPlan: `Output - Limit - StreamSort - TableScan`
    assertTrue(getChildrenNode(rootNode, 3) instanceof DeviceTableScanNode);

    // DistributePlan: `IdentitySink - Output - TopK - Exchange`
    distributionPlanner =
        new TableDistributedPlanner(
            this.analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    assertEquals(4, distributedQueryPlan.getFragments().size());
    topKNode =
        (TopKNode) getChildrenNode(distributedQueryPlan.getFragments().get(0).getPlanNodeTree(), 2);
    assertTrue(topKNode.getChildren().get(0) instanceof ExchangeNode);
    assertTrue(topKNode.getChildren().get(1) instanceof ExchangeNode);
    assertTrue(topKNode.getChildren().get(2) instanceof ExchangeNode);
    for (int i = 1; i < 4; i++) {
      DeviceTableScanNode deviceTableScanNode =
          (DeviceTableScanNode)
              getChildrenNode(distributedQueryPlan.getFragments().get(i).getPlanNodeTree(), 1);
      assertTableScan(deviceTableScanNode, DEVICES_REGION_GROUP.get(i - 1), ASC, 10, 0, false, "");
    }
  }

  // order by some tags, limit can be pushed into TableScan, pushLimitToEachDevice==true
  @Test
  public void orderBySomeTagsTest() {
    sql =
        "SELECT time, tag3, cast(s2 AS double) FROM table1 where s1>1 order by tag2 desc, attr1 desc, tag3 desc, time desc, s1+s3 asc offset 5 limit 10";
    analysis = analyzeSQL(sql, TEST_MATADATA, QUERY_CONTEXT);
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    // LogicalPlan: `Output - Offset - Limit - Project - StreamSort - Project - TableScan`
    assertTrue(getChildrenNode(rootNode, 4) instanceof StreamSortNode);
    assertTrue(getChildrenNode(rootNode, 6) instanceof DeviceTableScanNode);

    // DistributePlan: `Identity - Output - Offset - Project - TopK - Exchange`
    distributionPlanner =
        new TableDistributedPlanner(
            analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    assertEquals(4, distributedQueryPlan.getFragments().size());
    TopKNode topKNode =
        (TopKNode) getChildrenNode(distributedQueryPlan.getFragments().get(0).getPlanNodeTree(), 4);
    assertTrue(topKNode.getChildren().get(0) instanceof ExchangeNode);
    assertTrue(topKNode.getChildren().get(1) instanceof ExchangeNode);
    assertTrue(topKNode.getChildren().get(2) instanceof ExchangeNode);

    // `IdentitySink - Limit - StreamSort - Project - TableScan`
    for (int i = 1; i < 4; i++) {
      DeviceTableScanNode deviceTableScanNode =
          (DeviceTableScanNode)
              getChildrenNode(distributedQueryPlan.getFragments().get(i).getPlanNodeTree(), 4);
      assertTableScan(
          deviceTableScanNode, DEVICES_REGION_GROUP.get(i - 1), DESC, 15, 0, true, "(\"s1\" > 1)");
    }
  }

  // order by time, limit can be pushed into TableScan, pushLimitToEachDevice==true
  @Test
  public void orderByTimeTest() {
    sql =
        "SELECT time, tag3, cast(s2 AS double) FROM table1 where s1>1 order by time desc, tag2 asc, s1+s3 asc offset 5 limit 10";
    analysis = analyzeSQL(sql, TEST_MATADATA, QUERY_CONTEXT);
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
            .plan(analysis);
    // LogicalPlan: `Output - Offset - Project - TopK - Project - TableScan`
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(getChildrenNode(rootNode, 3) instanceof TopKNode);
    assertTrue(getChildrenNode(rootNode, 5) instanceof DeviceTableScanNode);

    // DistributePlan-1 `Identity - Output - Offset - Project - TopK - Exchange
    // DistributePlan-2 `Identity - TopK - Project - TableScan`
    distributionPlanner =
        new TableDistributedPlanner(
            analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    assertEquals(4, distributedQueryPlan.getFragments().size());
    TopKNode topKNode =
        (TopKNode) getChildrenNode(distributedQueryPlan.getFragments().get(0).getPlanNodeTree(), 4);
    assertTrue(topKNode.getChildren().get(0) instanceof ExchangeNode);
    assertTrue(topKNode.getChildren().get(1) instanceof ExchangeNode);
    assertTrue(topKNode.getChildren().get(2) instanceof ExchangeNode);
    for (int i = 1; i < 4; i++) {
      DeviceTableScanNode deviceTableScanNode =
          (DeviceTableScanNode)
              getChildrenNode(distributedQueryPlan.getFragments().get(i).getPlanNodeTree(), 3);
      assertTableScanWithoutEntryOrder(
          deviceTableScanNode, DEVICES_REGION_GROUP.get(i - 1), DESC, 15, 0, true, "(\"s1\" > 1)");
    }
  }

  // order by others, limit can not be pushed into TableScan
  @Test
  public void orderByOthersTest() {
    sql =
        "SELECT time, tag3, cast(s2 AS double) FROM table1 where s1>1 order by s1 desc, tag2 desc, attr1 desc, tag3 desc, time desc, s1+s3 asc offset 5 limit 10";
    analysis = analyzeSQL(sql, TEST_MATADATA, QUERY_CONTEXT);
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
            .plan(analysis);
    // LogicalPlan: `Output - Offset - Project - TopK - Project - TableScan`
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(getChildrenNode(rootNode, 3) instanceof TopKNode);
    assertTrue(getChildrenNode(rootNode, 5) instanceof DeviceTableScanNode);

    // DistributePlan-1 `Identity - Output - Offset - Project - TopK - Exchange
    // DistributePlan-2 `Identity - TopK - Project - TableScan`
    distributionPlanner =
        new TableDistributedPlanner(
            analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    assertEquals(4, distributedQueryPlan.getFragments().size());
    TopKNode topKNode =
        (TopKNode) getChildrenNode(distributedQueryPlan.getFragments().get(0).getPlanNodeTree(), 4);
    assertTrue(topKNode.getChildren().get(0) instanceof ExchangeNode);
    assertTrue(topKNode.getChildren().get(1) instanceof ExchangeNode);
    assertTrue(topKNode.getChildren().get(2) instanceof ExchangeNode);
    for (int i = 1; i < 4; i++) {
      DeviceTableScanNode deviceTableScanNode =
          (DeviceTableScanNode)
              getChildrenNode(distributedQueryPlan.getFragments().get(i).getPlanNodeTree(), 3);
      assertTableScanWithoutEntryOrder(
          deviceTableScanNode, DEVICES_REGION_GROUP.get(i - 1), ASC, 0, 0, false, "(\"s1\" > 1)");
    }
  }

  /** Actually with diff function, LimitNode should be above of ProjectNode. */
  @Test
  public void limitDiffProjectTest() {
    sql = "SELECT time, diff(s1) FROM table1 limit 10";
    analysis = analyzeSQL(sql, TEST_MATADATA, QUERY_CONTEXT);
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
            .plan(analysis);
    // LogicalPlan: `Output - Project - Limit - TableScan`
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(getChildrenNode(rootNode, 1) instanceof ProjectNode);
    assertTrue(getChildrenNode(rootNode, 2) instanceof LimitNode);
    assertTrue(getChildrenNode(rootNode, 3) instanceof DeviceTableScanNode);
  }

  @Test
  public void PushDownOffsetIntoTableScan() {
    PlanTester planTester = new PlanTester();
    sql = "select * from table1 where tag1='Beijing' and tag2='A1' limit 1 offset 1";
    logicalQueryPlan = planTester.createPlan(sql);
    // the offset node has been push down into TableScanNode
    assertPlan(planTester.getFragmentPlan(0), output(tableScan("testdb.table1")));
  }

  @Test
  public void zeroOffsetPreservesPerDeviceLimitPushdown() {
    PlanTester tester = new PlanTester();
    tester.createPlan(
        "SELECT * FROM (SELECT * FROM table1 OFFSET 0) q ORDER BY time, tag1 LIMIT 5");

    List<DeviceTableScanNode> scans = new ArrayList<>();
    for (PlanFragment fragment : tester.getDistributedPlan().getFragments()) {
      scans.addAll(
          PlanNodeSearcher.searchFrom(fragment.getPlanNodeTree())
              .whereIsInstanceOfAny(DeviceTableScanNode.class)
              .findAll());
    }
    assertEquals(DEVICES_REGION_GROUP.size(), scans.size());
    for (DeviceTableScanNode scan : scans) {
      assertEquals(5, scan.getPushDownLimit());
      assertEquals(0, scan.getPushDownOffset());
      assertTrue(scan.isPushLimitToEachDevice());
    }
  }

  @Test
  public void distributedPaginationAcrossSubqueries() {
    String device = "select * from table1 where tag1='Beijing' and tag2='A1'";
    assertDistributedPlan(
        "select * from (" + device + " limit 1) q offset 1",
        output(offset(1, scanWithPagination(1, 0))));
    assertDistributedPlan(
        "select * from (" + device + " limit 2 offset 2) q offset 1",
        output(offset(1, scanWithPagination(2, 2))));
    assertDistributedPlan(
        "select * from (" + device + " offset 2) q order by tag1, tag2, tag3, time limit 1",
        output(limit(1, scanWithPagination(0, 2))));
    assertDistributedPlan(
        "select * from (" + device + " offset 2) q limit " + Long.MAX_VALUE,
        output(limit(Long.MAX_VALUE, scanWithPagination(0, 2))));
    // The filter blocks the outer limit, but the scan should still enforce the inner limit.
    assertDistributedPlan(
        "select * from (" + device + " limit 7) q where s1 >= 5 limit 1",
        output(limit(1, filter(scanWithPagination(7, 0)))));
  }

  private static void assertDistributedPlan(String query, PlanMatchPattern expected) {
    PlanTester tester = new PlanTester();
    tester.createPlan(query);
    assertPlan(tester.getFragmentPlan(0), expected);
  }

  private static PlanMatchPattern scanWithPagination(long limit, long offset) {
    return tableScan("testdb.table1")
        .with(
            DeviceTableScanNode.class,
            scan ->
                scan.getPushDownLimit() == limit
                    && scan.getPushDownOffset() == offset
                    && !scan.isPushLimitToEachDevice());
  }

  @Test
  public void keepOffsetWhenItExhaustsScanLimit() {
    DeviceTableScanNode scan = newDeviceScan();
    scan.setPushDownLimit(1);
    for (long offset : new long[] {1, 2}) {
      assertTrue(applyOffset(scan, offset).isEmpty());
      assertEquals(1, scan.getPushDownLimit());
      assertEquals(0, scan.getPushDownOffset());
    }
  }

  @Test
  public void keepOffsetOverExistingScanPagination() {
    DeviceTableScanNode scan = newDeviceScan();
    scan.setPushDownLimit(3);
    scan.setPushDownOffset(2);
    for (long offset : new long[] {0, 1}) {
      assertTrue(applyOffset(scan, offset).isEmpty());
      assertEquals(3, scan.getPushDownLimit());
      assertEquals(2, scan.getPushDownOffset());
    }
  }

  @Test
  public void onlyPushOffsetIntoInformationSchemaTablesThatSupportPagination() {
    InformationSchemaTableScanNode databases =
        newInformationSchemaScan(InformationSchema.DATABASES);
    assertTrue(applyOffset(databases, 2).isEmpty());
    assertEquals(0, databases.getPushDownOffset());

    InformationSchemaTableScanNode diskUsage =
        newInformationSchemaScan(InformationSchema.TABLE_DISK_USAGE);
    assertSame(diskUsage, applyOffset(diskUsage, 2).getTransformedPlan().orElse(null));
    assertEquals(2, diskUsage.getPushDownOffset());
  }

  private static Rule.Result applyOffset(TableScanNode scan, long offset) {
    PushDownOffsetIntoTableScan rule = new PushDownOffsetIntoTableScan();
    OffsetNode parent = new OffsetNode(new PlanNodeId("offset"), scan, offset);
    Captures captures =
        rule.getPattern()
            .match(parent, Lookup.noLookup())
            .findFirst()
            .orElseThrow(() -> new AssertionError("Expected OFFSET over a table scan to match"))
            .captures();
    return rule.apply(parent, captures, mock(Rule.Context.class));
  }

  private static DeviceTableScanNode newDeviceScan() {
    return new DeviceTableScanNode(
        new PlanNodeId("scan"),
        new QualifiedObjectName("db", "table1"),
        Collections.emptyList(),
        Collections.emptyMap(),
        Collections.emptyMap());
  }

  private static InformationSchemaTableScanNode newInformationSchemaScan(String table) {
    return new InformationSchemaTableScanNode(
        new PlanNodeId("scan"),
        new QualifiedObjectName("information_schema", table),
        Collections.emptyList(),
        Collections.emptyMap());
  }
}
