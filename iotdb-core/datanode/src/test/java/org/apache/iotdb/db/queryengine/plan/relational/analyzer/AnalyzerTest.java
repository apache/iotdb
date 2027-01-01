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

package org.apache.iotdb.db.queryengine.plan.relational.analyzer;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TSeriesPartitionSlot;
import org.apache.iotdb.common.rpc.thrift.TTimePartitionSlot;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.partition.DataPartition;
import org.apache.iotdb.commons.partition.DataPartitionQueryParam;
import org.apache.iotdb.commons.partition.executor.SeriesPartitionExecutor;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.common.SqlDialect;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.relational.function.OperatorType;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ColumnSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.TableSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.CollectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.FilterNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.LimitNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.MarkDistinctNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.OffsetNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.OutputNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ProjectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.UnpivotNode;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LogicalExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.PivotRelation;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.QualifiedName;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Query;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.StringLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Table;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.UnpivotRelation;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.WithQuery;
import org.apache.iotdb.commons.queryengine.plan.relational.type.InternalTypeManager;
import org.apache.iotdb.commons.queryengine.utils.cte.CteDataStore;
import org.apache.iotdb.commons.schema.filter.SchemaFilter;
import org.apache.iotdb.commons.schema.table.InsertNodeMeasurementInfo;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.AttributeColumnSchema;
import org.apache.iotdb.commons.schema.table.column.FieldColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TagColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TimeColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.protocol.session.InternalClientSession;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.PivotInputStore;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.warnings.WarningCollector;
import org.apache.iotdb.db.queryengine.plan.planner.memory.NotThreadSafeMemoryReservationManager;
import org.apache.iotdb.db.queryengine.plan.planner.plan.DistributedQueryPlan;
import org.apache.iotdb.db.queryengine.plan.planner.plan.LogicalQueryPlan;
import org.apache.iotdb.db.queryengine.plan.planner.plan.PlanFragment;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.sink.IdentitySinkNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalInsertRowNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalInsertTabletNode;
import org.apache.iotdb.db.queryengine.plan.relational.execution.querystats.PlanOptimizersStatsCollector;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.ColumnHandle;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.ITableDeviceSchemaValidation;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.Metadata;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.OperatorNotFoundException;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.TableHeaderSchemaValidator;
import org.apache.iotdb.db.queryengine.plan.relational.planner.PlanNodeSearcher;
import org.apache.iotdb.db.queryengine.plan.relational.planner.PlanTester;
import org.apache.iotdb.db.queryengine.plan.relational.planner.PlannerContext;
import org.apache.iotdb.db.queryengine.plan.relational.planner.SymbolAllocator;
import org.apache.iotdb.db.queryengine.plan.relational.planner.TableLogicalPlanner;
import org.apache.iotdb.db.queryengine.plan.relational.planner.distribute.TableDistributedPlanner;
import org.apache.iotdb.db.queryengine.plan.relational.planner.iterative.rule.PruneUnpivotColumns;
import org.apache.iotdb.db.queryengine.plan.relational.planner.iterative.rule.PruneUnpivotSourceColumns;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.AggregationTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.DeviceTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.ExchangeNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.optimizations.LogicalOptimizeFactory;
import org.apache.iotdb.db.queryengine.plan.relational.planner.optimizations.PlanOptimizer;
import org.apache.iotdb.db.queryengine.plan.relational.security.AccessControl;
import org.apache.iotdb.db.queryengine.plan.relational.security.AllowAllAccessControl;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.AbstractQueryDeviceWithCache;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowDevice;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.Update;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.UpdateAssignment;
import org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser;
import org.apache.iotdb.db.queryengine.plan.relational.sql.rewrite.StatementRewriteFactory;
import org.apache.iotdb.db.queryengine.plan.statement.StatementTestUtils;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertTabletStatement;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableSet;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.IDeviceID.Factory;
import org.apache.tsfile.utils.Binary;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.Mockito;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.iotdb.db.queryengine.execution.warnings.WarningCollector.NOOP;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.MockTableModelDataPartition.DEVICES_REGION_GROUP;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.DEFAULT_WARNING;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.QUERY_CONTEXT;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.SESSION_INFO;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.TEST_MATADATA;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.assertTableScanWithoutEntryOrder;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.getChildrenNode;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.assertions.PlanAssert.assertPlan;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.assertions.PlanMatchPattern.aggregation;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.assertions.PlanMatchPattern.exchange;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.assertions.PlanMatchPattern.filter;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.assertions.PlanMatchPattern.mergeSort;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.assertions.PlanMatchPattern.output;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.assertions.PlanMatchPattern.project;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.assertions.PlanMatchPattern.sort;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.assertions.PlanMatchPattern.tableScan;
import static org.apache.iotdb.db.queryengine.plan.statement.component.Ordering.ASC;
import static org.apache.tsfile.read.common.type.BooleanType.BOOLEAN;
import static org.apache.tsfile.read.common.type.DoubleType.DOUBLE;
import static org.apache.tsfile.read.common.type.IntType.INT32;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.eq;

public class AnalyzerTest {

  private static final AccessControl nopAccessControl = new AllowAllAccessControl();
  final String database = "db";
  final String table = "table1";

  QueryId queryId = new QueryId("test_query");
  SessionInfo sessionInfo =
      new SessionInfo(
          1L,
          "iotdb-user",
          ZoneId.systemDefault(),
          IoTDBConstant.ClientVersion.V_1_0,
          database,
          SqlDialect.TABLE);
  Metadata metadata = new TestMetadata();
  WarningCollector warningCollector = NOOP;
  String sql;
  Analysis analysis;
  MPPQueryContext context;
  TableLogicalPlanner logicalPlanner;
  LogicalQueryPlan logicalQueryPlan;
  PlanNode rootNode;
  TableDistributedPlanner distributionPlanner;
  DistributedQueryPlan distributedQueryPlan;
  DeviceTableScanNode deviceTableScanNode;

  @BeforeClass
  public static void setUp() {
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(1);
  }

  @Test
  public void testInvalidTupleIn() {
    String query = "SELECT s1 FROM table1 WHERE (tag1, tag2) IN ";
    TestUtils.assertAnalyzeSemanticException(
        query + "(('a','b'),('a','b','c'))", "Values rows have mismatched sizes: 2 vs 3");
    String invalidOperands =
        "Tuple IN requires column references on the left and rows of string literals or NULL on the right";
    TestUtils.assertAnalyzeSemanticException(query + "(('a','b'),('a',tag2))", invalidOperands);
    TestUtils.assertAnalyzeSemanticException(query + "(('a','b'),'c')", invalidOperands);
    TestUtils.assertAnalyzeSemanticException(
        "SELECT s1 FROM table1 WHERE (lower(tag1),tag2) IN (('a','b'))", invalidOperands);
    String unsupportedRow =
        "Subquery must return only one column for now. Row Type is not supported for now.";
    TestUtils.assertAnalyzeSemanticException(
        query + "(SELECT tag1, tag2 FROM table1)", unsupportedRow);
    TestUtils.assertAnalyzeSemanticException(
        "SELECT (tag1, tag2) IN (('a','b')) FROM table1", unsupportedRow);
  }

  @Test
  public void testColumnsExpansionPreservesTupleIn() {
    String tuple = "(t.tag1, t.tag2) IN (('a','b'), ('c',NULL))";
    String query = "SELECT s1 FROM table1 t WHERE COLUMNS('^s[12]$') > 1 AND " + tuple;
    Analysis result =
        analyzeSQL(query, metadata, new MPPQueryContext(query, queryId, sessionInfo, null, null));
    Query statement = (Query) result.getStatement();
    SqlParser parser = new SqlParser();
    assertEquals(
        LogicalExpression.and(
            parser.createExpression("s1 > 1 AND " + tuple, ZoneId.systemDefault()),
            parser.createExpression("s2 > 1 AND " + tuple, ZoneId.systemDefault())),
        result.getWhere(statement.getQueryBody()));
  }

  @Test
  public void testLimitZeroRejected() {
    TestUtils.assertAnalyzeSemanticException(
        "SELECT * FROM table1 LIMIT 0", "LIMIT row count must be greater than 0 (actual value: 0)");
    TestUtils.assertAnalyzeSemanticException(
        "SELECT * FROM table1 ORDER BY time LIMIT 0",
        "LIMIT row count must be greater than 0 (actual value: 0)");
  }

  @Test
  public void testMockQuery() throws OperatorNotFoundException {
    final String sql =
        "SELECT s1, (s1 + 1) as t from table1 where time > 100 and s2 > 10 offset 2 limit 3";
    final Metadata metadata = Mockito.mock(Metadata.class);
    Mockito.when(metadata.tableExists(Mockito.any())).thenReturn(true);

    final Map<String, ColumnHandle> map = new HashMap<>();
    final TableSchema tableSchema = Mockito.mock(TableSchema.class);
    Mockito.when(tableSchema.getTableName()).thenReturn(table);
    final ColumnSchema column1 =
        ColumnSchema.builder().setName("time").setType(INT64).setHidden(false).build();
    final ColumnHandle column1Handle = Mockito.mock(ColumnHandle.class);
    map.put("time", column1Handle);
    final ColumnSchema column2 =
        ColumnSchema.builder().setName("s1").setType(INT32).setHidden(false).build();
    final ColumnHandle column2Handle = Mockito.mock(ColumnHandle.class);
    map.put("s1", column2Handle);
    final ColumnSchema column3 =
        ColumnSchema.builder().setName("s2").setType(INT64).setHidden(false).build();
    final ColumnHandle column3Handle = Mockito.mock(ColumnHandle.class);
    map.put("s2", column3Handle);
    final List<ColumnSchema> columnSchemaList = Arrays.asList(column1, column2, column3);
    Mockito.when(tableSchema.getColumns()).thenReturn(columnSchemaList);

    Mockito.when(
            metadata.getTableSchema(Mockito.any(), eq(new QualifiedObjectName("testdb", table))))
        .thenReturn(Optional.of(tableSchema));

    Mockito.when(
            metadata.getOperatorReturnType(
                eq(OperatorType.LESS_THAN), eq(Arrays.asList(INT64, INT32))))
        .thenReturn(BOOLEAN);
    Mockito.when(
            metadata.getOperatorReturnType(eq(OperatorType.ADD), eq(Arrays.asList(INT32, INT32))))
        .thenReturn(DOUBLE);

    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    final Analysis actualAnalysis = analyzeSQL(sql, metadata, context);
    assertNotNull(actualAnalysis);
    System.out.println(actualAnalysis.getTypes());
  }

  @Test
  public void singleTableNoFilterTest() {
    // wildcard
    sql = "SELECT * FROM testdb.table1";
    analysis = analyzeSQL(sql, TEST_MATADATA, QUERY_CONTEXT);
    final SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
            .plan(analysis);
    assertEquals(1, analysis.getTables().size());

    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode instanceof OutputNode);
    assertTrue(((OutputNode) rootNode).getChild() instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) ((OutputNode) rootNode).getChild();
    assertEquals("testdb.table1", deviceTableScanNode.getQualifiedObjectName().toString());
    assertEquals(
        Arrays.asList("time", "tag1", "tag2", "tag3", "attr1", "attr2", "s1", "s2", "s3"),
        deviceTableScanNode.getOutputColumnNames());
    assertEquals(9, deviceTableScanNode.getOutputSymbols().size());
    assertEquals(9, deviceTableScanNode.getAssignments().size());
    assertEquals(6, deviceTableScanNode.getDeviceEntries().size());
    assertEquals(5, deviceTableScanNode.getTagAndAttributeIndexMap().size());
    assertEquals(ASC, deviceTableScanNode.getScanOrder());

    distributionPlanner =
        new TableDistributedPlanner(
            analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    assertEquals(4, distributedQueryPlan.getFragments().size());
    assertTrue(
        distributedQueryPlan
                .getFragments()
                .get(0)
                .getPlanNodeTree()
                .getChildren()
                .get(0)
                .getChildren()
                .get(0)
            instanceof CollectNode);
  }

  @Test
  public void singleTableWithFilterTest1() {
    // only global time filter
    sql = "SELECT * FROM table1 where time > 1";
    analysis = analyzeSQL(sql, TEST_MATADATA, QUERY_CONTEXT);
    final SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode instanceof OutputNode);
    assertTrue(((OutputNode) rootNode).getChild() instanceof DeviceTableScanNode);
    this.deviceTableScanNode = (DeviceTableScanNode) ((OutputNode) rootNode).getChild();
    assertEquals("testdb.table1", this.deviceTableScanNode.getQualifiedObjectName().toString());
    assertEquals(
        Arrays.asList("time", "tag1", "tag2", "tag3", "attr1", "attr2", "s1", "s2", "s3"),
        this.deviceTableScanNode.getOutputColumnNames());
    assertEquals(9, this.deviceTableScanNode.getAssignments().size());
    assertEquals(6, this.deviceTableScanNode.getDeviceEntries().size());
    assertEquals(5, this.deviceTableScanNode.getTagAndAttributeIndexMap().size());
    assertEquals(
        "(\"time\" > 1)",
        this.deviceTableScanNode.getTimePredicate().map(Expression::toString).orElse(null));
    assertNull(this.deviceTableScanNode.getPushDownPredicate());
    assertEquals(ASC, this.deviceTableScanNode.getScanOrder());

    distributionPlanner =
        new TableDistributedPlanner(
            analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    assertEquals(4, distributedQueryPlan.getFragments().size());
    OutputNode outputNode =
        (OutputNode)
            distributedQueryPlan.getFragments().get(0).getPlanNodeTree().getChildren().get(0);
    assertTrue(outputNode.getChildren().get(0) instanceof CollectNode);
    CollectNode collectNode = (CollectNode) outputNode.getChildren().get(0);
    assertTrue(
        collectNode.getChildren().get(0) instanceof ExchangeNode
            && collectNode.getChildren().get(2) instanceof ExchangeNode);
    assertTrue(collectNode.getChildren().get(1) instanceof ExchangeNode);
    for (int i = 1; i < 4; i++) {
      DeviceTableScanNode deviceTableScanNode =
          (DeviceTableScanNode)
              distributedQueryPlan.getFragments().get(i).getPlanNodeTree().getChildren().get(0);
      assertTableScanWithoutEntryOrder(
          deviceTableScanNode, DEVICES_REGION_GROUP.get(i - 1), ASC, 0, 0, false, "");
    }
  }

  @Test
  public void singleTableWithFilterTest2() {
    // measurement value filter, which can be pushed down to DeviceTableScanNode
    sql = "SELECT tag1, attr2, s2 FROM table1 where s1 > 1";
    analysis = analyzeSQL(sql, TEST_MATADATA, QUERY_CONTEXT);
    final SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode instanceof OutputNode);
    assertTrue(rootNode.getChildren().get(0) instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) rootNode.getChildren().get(0);
    assertNotNull(deviceTableScanNode.getPushDownPredicate());
    assertEquals("(\"s1\" > 1)", deviceTableScanNode.getPushDownPredicate().toString());
    assertFalse(deviceTableScanNode.getTimePredicate().isPresent());
    assertTrue(
        Stream.of(Symbol.of("tag1"), Symbol.of("tag2"), Symbol.of("tag3"), Symbol.of("attr2"))
            .allMatch(deviceTableScanNode.getTagAndAttributeIndexMap()::containsKey));
    assertEquals(0, (int) deviceTableScanNode.getTagAndAttributeIndexMap().get(Symbol.of("attr2")));
    assertEquals(Arrays.asList("tag1", "attr2", "s2"), deviceTableScanNode.getOutputColumnNames());
    assertEquals(
        ImmutableSet.of("tag1", "attr2", "s1", "s2"),
        deviceTableScanNode.getAssignments().keySet().stream()
            .map(Symbol::toString)
            .collect(Collectors.toSet()));

    distributionPlanner =
        new TableDistributedPlanner(
            analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    assertEquals(4, distributedQueryPlan.getFragments().size());
    OutputNode outputNode =
        (OutputNode)
            distributedQueryPlan.getFragments().get(0).getPlanNodeTree().getChildren().get(0);
    assertTrue(outputNode.getChildren().get(0) instanceof CollectNode);
    CollectNode collectNode = (CollectNode) outputNode.getChildren().get(0);
    assertTrue(
        collectNode.getChildren().get(0) instanceof ExchangeNode
            && collectNode.getChildren().get(2) instanceof ExchangeNode);
    assertTrue(collectNode.getChildren().get(1) instanceof ExchangeNode);
    for (int i = 1; i < 4; i++) {
      DeviceTableScanNode deviceTableScanNode =
          (DeviceTableScanNode)
              distributedQueryPlan.getFragments().get(i).getPlanNodeTree().getChildren().get(0);
      assertTableScanWithoutEntryOrder(
          deviceTableScanNode, DEVICES_REGION_GROUP.get(i - 1), ASC, 0, 0, false, "(\"s1\" > 1)");
    }
  }

  @Test
  public void singleTableWithFilterTest3() {
    // measurement value filter with time filter, take apart into pushDownPredicate and
    // timePredicate of DeviceTableScanNode
    sql =
        "SELECT tag1, attr1, s2 FROM table1 where s1 > 1 and s2>2 and tag1='A' and time > 1 and time < 10";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    assertNotNull(analysis);
    assertEquals(1, analysis.getTables().size());
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalPlanner =
        new TableLogicalPlanner(
            context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP);
    logicalQueryPlan = logicalPlanner.plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode instanceof OutputNode);
    assertTrue(rootNode.getChildren().get(0) instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) rootNode.getChildren().get(0);
    assertNotNull(deviceTableScanNode.getPushDownPredicate());
    assertEquals(
        "((\"s1\" > 1) AND (\"s2\" > 2))", deviceTableScanNode.getPushDownPredicate().toString());
    assertTrue(deviceTableScanNode.getTimePredicate().isPresent());
    assertEquals(
        "((\"time\" > 1) AND (\"time\" < 10))",
        deviceTableScanNode.getTimePredicate().get().toString());
    assertEquals(Arrays.asList("tag1", "attr1", "s2"), deviceTableScanNode.getOutputColumnNames());
    assertEquals(
        ImmutableSet.of("time", "tag1", "attr1", "s1", "s2"),
        deviceTableScanNode.getAssignments().keySet().stream()
            .map(Symbol::toString)
            .collect(Collectors.toSet()));
  }

  @Test
  public void singleTableWithFilterTest4() {
    // measurement value filter with time filter
    // transfer to : ((("time" > 1) OR ("s1" > 1)) AND (("time" > 1) OR ("s2" > 2)) AND (("time" >
    // 1) OR ("time" < 10)))
    sql = "SELECT tag1, attr1, s2 FROM table1 where time > 1 or s1 > 1 and s2 > 2 and time < 10";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    assertNotNull(analysis);
    assertEquals(1, analysis.getTables().size());
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalPlanner =
        new TableLogicalPlanner(
            context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP);
    logicalQueryPlan = logicalPlanner.plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode instanceof OutputNode);
    assertTrue(rootNode.getChildren().get(0) instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) rootNode.getChildren().get(0);
    assertTrue(deviceTableScanNode.getTimePredicate().isPresent());
    assertEquals(
        "((\"time\" > 1) OR (\"time\" < 10))",
        deviceTableScanNode.getTimePredicate().get().toString());
    assertNotNull(deviceTableScanNode.getPushDownPredicate());
    assertEquals(
        "(((\"time\" > 1) OR (\"s1\" > 1)) AND ((\"time\" > 1) OR (\"s2\" > 2)))",
        deviceTableScanNode.getPushDownPredicate().toString());
    assertEquals(Arrays.asList("tag1", "attr1", "s2"), deviceTableScanNode.getOutputColumnNames());
    assertEquals(
        ImmutableSet.of("time", "tag1", "attr1", "s1", "s2"),
        deviceTableScanNode.getAssignments().keySet().stream()
            .map(Symbol::toString)
            .collect(Collectors.toSet()));
  }

  @Test
  public void singleTableWithFilterTest5() {
    // measurement value filter with time filter
    sql = "SELECT tag1, attr1, s2 FROM table1 where time > 1 or s1 > 1 or time < 10 or s2 > 2";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    assertNotNull(analysis);
    assertEquals(1, analysis.getTables().size());
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalPlanner =
        new TableLogicalPlanner(
            context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP);
    logicalQueryPlan = logicalPlanner.plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode instanceof OutputNode);
    assertTrue(rootNode.getChildren().get(0) instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) rootNode.getChildren().get(0);
    assertNotNull(deviceTableScanNode.getPushDownPredicate());
    assertEquals(
        "((\"time\" > 1) OR (\"s1\" > 1) OR (\"time\" < 10) OR (\"s2\" > 2))",
        deviceTableScanNode.getPushDownPredicate().toString());
    assertFalse(deviceTableScanNode.getTimePredicate().isPresent());
    assertEquals(Arrays.asList("tag1", "attr1", "s2"), deviceTableScanNode.getOutputColumnNames());
    assertEquals(
        ImmutableSet.of("time", "tag1", "attr1", "s1", "s2"),
        deviceTableScanNode.getAssignments().keySet().stream()
            .map(Symbol::toString)
            .collect(Collectors.toSet()));
  }

  /*
   * IdentitySinkNode-15
   *   └──OutputNode-3
   *       └──FilterNode-2
   *           └──CollectNode-10
   *               ├──ExchangeNode
   *               ├──ExchangeNode
   *               └──ExchangeNode
   *
   *  3 *
   *  IdentitySinkNode
   *   └──DeviceTableScanNode
   */
  @Test
  public void singleTableWithFilterTest6() {
    // value filter which can not be pushed down
    sql = "SELECT tag1, attr1, s2 FROM table1 where diff(s1) > 1";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    assertEquals(1, analysis.getTables().size());
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalPlanner =
        new TableLogicalPlanner(
            context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP);
    logicalQueryPlan = logicalPlanner.plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode instanceof OutputNode);
    assertTrue(rootNode.getChildren().get(0) instanceof ProjectNode);
    assertTrue(rootNode.getChildren().get(0).getChildren().get(0) instanceof FilterNode);
    assertTrue(
        rootNode.getChildren().get(0).getChildren().get(0).getChildren().get(0)
            instanceof DeviceTableScanNode);
    deviceTableScanNode =
        (DeviceTableScanNode)
            rootNode.getChildren().get(0).getChildren().get(0).getChildren().get(0);
    assertEquals(
        Arrays.asList("tag1", "attr1", "s1", "s2"), deviceTableScanNode.getOutputColumnNames());
    distributionPlanner =
        new TableDistributedPlanner(
            analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    assertEquals(4, distributedQueryPlan.getFragments().size());
    OutputNode outputNode =
        (OutputNode)
            distributedQueryPlan.getFragments().get(0).getPlanNodeTree().getChildren().get(0);
    assertTrue(outputNode.getChildren().get(0) instanceof ProjectNode);
    assertTrue(outputNode.getChildren().get(0).getChildren().get(0) instanceof FilterNode);
    assertTrue(
        outputNode.getChildren().get(0).getChildren().get(0).getChildren().get(0)
            instanceof CollectNode);
    CollectNode collectNode =
        (CollectNode) outputNode.getChildren().get(0).getChildren().get(0).getChildren().get(0);
    assertTrue(
        collectNode.getChildren().get(0) instanceof ExchangeNode
            && collectNode.getChildren().get(2) instanceof ExchangeNode);
    assertTrue(collectNode.getChildren().get(1) instanceof ExchangeNode);
    assertTrue(collectNode.getChildren().get(1) instanceof ExchangeNode);
    for (int i = 1; i < 4; i++) {
      deviceTableScanNode =
          (DeviceTableScanNode)
              distributedQueryPlan.getFragments().get(i).getPlanNodeTree().getChildren().get(0);
      assertTableScanWithoutEntryOrder(
          deviceTableScanNode, DEVICES_REGION_GROUP.get(i - 1), ASC, 0, 0, false, "");
    }

    sql = "SELECT tag1, attr1, s2 FROM table1 where diff(s1) + 1 > 1";
    analysis = analyzeSQL(sql, metadata, context);
    assertEquals(1, analysis.getTables().size());
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    symbolAllocator = new SymbolAllocator();
    logicalPlanner =
        new TableLogicalPlanner(
            context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP);
    logicalQueryPlan = logicalPlanner.plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode instanceof OutputNode);
    assertTrue(rootNode.getChildren().get(0) instanceof ProjectNode);
    assertTrue(rootNode.getChildren().get(0).getChildren().get(0) instanceof FilterNode);
    FilterNode filterNode = (FilterNode) rootNode.getChildren().get(0).getChildren().get(0);
    assertEquals("((diff(\"s1\") + 1) > 1)", filterNode.getPredicate().toString());
    assertTrue(
        rootNode.getChildren().get(0).getChildren().get(0).getChildren().get(0)
            instanceof DeviceTableScanNode);
    deviceTableScanNode =
        (DeviceTableScanNode)
            rootNode.getChildren().get(0).getChildren().get(0).getChildren().get(0);
    assertEquals(
        Arrays.asList("tag1", "attr1", "s1", "s2"), deviceTableScanNode.getOutputColumnNames());
  }

  @Ignore
  @Test
  public void singleTableWithFilterTest00() {
    // TODO(beyyes) fix the CNFs parse error
    sql =
        "SELECT tag1, attr1, s2 FROM table1 where (time > 1 and s1 > 1 or s2 < 7) or (time < 10 and s1 > 4)";
    analysis = analyzeSQL(sql, metadata, context);
  }

  @Test
  public void singleTableProjectTest() {
    // 1. project without filter
    sql = "SELECT time, tag1, attr1, s1 FROM table1";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    assertNotNull(analysis);
    assertEquals(1, analysis.getTables().size());
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalPlanner =
        new TableLogicalPlanner(
            context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP);
    logicalQueryPlan = logicalPlanner.plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode instanceof OutputNode);
    assertTrue(rootNode.getChildren().get(0) instanceof DeviceTableScanNode);
    this.deviceTableScanNode = (DeviceTableScanNode) rootNode.getChildren().get(0);
    assertEquals(
        Arrays.asList("time", "tag1", "attr1", "s1"),
        this.deviceTableScanNode.getOutputColumnNames());

    // 2. project with filter
    sql = "SELECT tag1, attr1, s1 FROM table1 WHERE tag2='A' and s2=8";
    analysis = analyzeSQL(sql, metadata, context);
    assertNotNull(analysis);
    assertEquals(1, analysis.getTables().size());
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    symbolAllocator = new SymbolAllocator();
    logicalPlanner =
        new TableLogicalPlanner(
            context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP);
    logicalQueryPlan = logicalPlanner.plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode instanceof OutputNode);
    assertTrue(rootNode.getChildren().get(0) instanceof DeviceTableScanNode);
    DeviceTableScanNode deviceTableScanNode = (DeviceTableScanNode) rootNode.getChildren().get(0);
    assertFalse(deviceTableScanNode.getTimePredicate().isPresent());
    assertEquals("(\"s2\" = 8)", deviceTableScanNode.getPushDownPredicate().toString());
    deviceTableScanNode = (DeviceTableScanNode) rootNode.getChildren().get(0);
    assertEquals(Arrays.asList("tag1", "attr1", "s1"), deviceTableScanNode.getOutputColumnNames());
    assertEquals(
        ImmutableSet.of("tag1", "attr1", "s1", "s2"),
        deviceTableScanNode.getAssignments().keySet().stream()
            .map(Symbol::toString)
            .collect(Collectors.toSet()));

    // 3. project with filter and function
    sql =
        "SELECT s1+s3, CAST(s2 AS DOUBLE) FROM table1 WHERE REPLACE(tag1, 'low', '!')='!' AND attr2='B'";
    analysis = analyzeSQL(sql, metadata, context);
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode.getChildren().get(0) instanceof ProjectNode);
    assertFalse(rootNode.getChildren().get(0).getChildren().get(0) instanceof FilterNode);
    assertTrue(rootNode.getChildren().get(0).getChildren().get(0) instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) rootNode.getChildren().get(0).getChildren().get(0);
    assertFalse(deviceTableScanNode.getTimePredicate().isPresent());
    assertNull(deviceTableScanNode.getPushDownPredicate());
    assertEquals(Arrays.asList("s1", "s2", "s3"), deviceTableScanNode.getOutputColumnNames());

    // 4. project with not all attributes, to test the rightness of PruneUnUsedColumns
    sql = "SELECT tag2, attr2, s2 FROM table1";
    analysis = analyzeSQL(sql, metadata, context);
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode instanceof OutputNode);
    assertTrue(rootNode.getChildren().get(0) instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) rootNode.getChildren().get(0);
    assertEquals(Arrays.asList("tag2", "attr2", "s2"), deviceTableScanNode.getOutputColumnNames());
    assertEquals(4, deviceTableScanNode.getTagAndAttributeIndexMap().size());
  }

  @Test
  public void expressionTest() {
    // 1. is null / is not null
    sql = "SELECT * FROM table1 WHERE tag1 = 'A' and s1 is null";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode.getChildren().get(0) instanceof FilterNode);
    FilterNode filterNode = (FilterNode) rootNode.getChildren().get(0);

    // Is not null is pushed to schema region
    assertEquals("(\"s1\" IS NULL)", filterNode.getPredicate().toString());
    assertTrue(rootNode.getChildren().get(0).getChildren().get(0) instanceof DeviceTableScanNode);
    DeviceTableScanNode deviceTableScanNode =
        (DeviceTableScanNode) rootNode.getChildren().get(0).getChildren().get(0);
    assertNull(deviceTableScanNode.getPushDownPredicate());
    assertFalse(deviceTableScanNode.getTimePredicate().isPresent());

    // 2. like
    sql = "SELECT * FROM table1 WHERE tag1 like '%m'";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();

    // Like is pushed to schema region
    assertFalse(rootNode.getChildren().get(0) instanceof FilterNode);
    assertTrue(rootNode.getChildren().get(0) instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) rootNode.getChildren().get(0);
    assertNull(deviceTableScanNode.getPushDownPredicate());
    assertFalse(deviceTableScanNode.getTimePredicate().isPresent());

    sql = "SELECT * FROM table1 WHERE tag1 like 'A' || '%'";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();

    // Like with a non-literal pattern is evaluated by the filter operator.
    assertTrue(rootNode.getChildren().get(0) instanceof FilterNode);
    filterNode = (FilterNode) rootNode.getChildren().get(0);
    assertTrue(filterNode.getPredicate().toString().contains("LIKE"));
    assertTrue(rootNode.getChildren().get(0).getChildren().get(0) instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) rootNode.getChildren().get(0).getChildren().get(0);
    assertNull(deviceTableScanNode.getPushDownPredicate());
    assertFalse(deviceTableScanNode.getTimePredicate().isPresent());

    sql = "SELECT * FROM table1 WHERE tag1 like concat('A', '%')";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();

    assertTrue(rootNode.getChildren().get(0) instanceof FilterNode);
    filterNode = (FilterNode) rootNode.getChildren().get(0);
    assertTrue(filterNode.getPredicate().toString().contains("LIKE"));
    assertTrue(rootNode.getChildren().get(0).getChildren().get(0) instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) rootNode.getChildren().get(0).getChildren().get(0);
    assertNull(deviceTableScanNode.getPushDownPredicate());
    assertFalse(deviceTableScanNode.getTimePredicate().isPresent());

    // 3. in / not in
    sql =
        "SELECT *, s1/2, s2+1, s2*3, s1+s2, s2%1 FROM table1 WHERE tag1 in ('A', 'B') and tag2 not in ('A', 'C')";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode.getChildren().get(0) instanceof ProjectNode);

    // In and NotIn are pushed to schema region
    assertFalse(rootNode.getChildren().get(0).getChildren().get(0) instanceof FilterNode);
    assertTrue(rootNode.getChildren().get(0).getChildren().get(0) instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) rootNode.getChildren().get(0).getChildren().get(0);
    assertNull(deviceTableScanNode.getPushDownPredicate());
    assertFalse(deviceTableScanNode.getTimePredicate().isPresent());

    // 4. not
    sql = "SELECT * FROM table1 WHERE tag1 not like '%m'";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();

    // 5. String literal comparisons
    sql = "SELECT * FROM table1 WHERE tag1 <= 's1'";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();

    assertFalse(rootNode.getChildren().get(0) instanceof FilterNode);
    assertTrue(rootNode.getChildren().get(0) instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) rootNode.getChildren().get(0);
    assertNull(deviceTableScanNode.getPushDownPredicate());
    assertFalse(deviceTableScanNode.getTimePredicate().isPresent());

    // 6. String column comparisons
    sql = "SELECT * FROM table1 WHERE tag1 != attr1";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();

    assertFalse(rootNode.getChildren().get(0) instanceof FilterNode);
    assertTrue(rootNode.getChildren().get(0) instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) rootNode.getChildren().get(0);
    assertNull(deviceTableScanNode.getPushDownPredicate());
    assertFalse(deviceTableScanNode.getTimePredicate().isPresent());

    // 7. Between
    sql = "SELECT * FROM table1 WHERE tag1 Between attr1 and '2'";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();

    assertFalse(rootNode.getChildren().get(0) instanceof FilterNode);
    assertTrue(rootNode.getChildren().get(0) instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) rootNode.getChildren().get(0);
    assertNull(deviceTableScanNode.getPushDownPredicate());
    assertFalse(deviceTableScanNode.getTimePredicate().isPresent());
  }

  @Test
  public void functionTest() {
    // 1. cast
    sql = "SELECT CAST(s2 AS DOUBLE) FROM table1 WHERE CAST(s1 AS DOUBLE) > 1.0";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalPlanner =
        new TableLogicalPlanner(
            context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP);
    logicalQueryPlan = logicalPlanner.plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();

    // 2. substring
    sql =
        "SELECT SUBSTRING(tag1, 2), SUBSTRING(tag2, s1) FROM table1 WHERE SUBSTRING(tag2, 1) = 'A'";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    symbolAllocator = new SymbolAllocator();
    logicalPlanner =
        new TableLogicalPlanner(
            context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP);
    logicalQueryPlan = logicalPlanner.plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();

    // 3. round
    sql = "SELECT ROUND(s1, 1) FROM table1 WHERE ROUND(s2, 2) > 1.0";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    symbolAllocator = new SymbolAllocator();
    logicalPlanner =
        new TableLogicalPlanner(
            context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP);
    logicalQueryPlan = logicalPlanner.plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();

    // 4. replace
    sql = "SELECT REPLACE(tag1, 'A', 'B') FROM table1 WHERE REPLACE(attr1, 'C', 'D') = 'D'";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    symbolAllocator = new SymbolAllocator();
    logicalPlanner =
        new TableLogicalPlanner(
            context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP);
    logicalQueryPlan = logicalPlanner.plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
  }

  @Test
  public void diffTest() {
    // 1. only diff
    sql = "SELECT DIFF(s1) FROM table1 WHERE DIFF(s2) > 0";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalPlanner =
        new TableLogicalPlanner(
            context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP);
    logicalQueryPlan = logicalPlanner.plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode.getChildren().get(0) instanceof ProjectNode);
    assertTrue(rootNode.getChildren().get(0).getChildren().get(0) instanceof FilterNode);
    FilterNode filterNode = (FilterNode) rootNode.getChildren().get(0).getChildren().get(0);
    assertEquals("(DIFF(\"s2\") > 0)", filterNode.getPredicate().toString());
    distributedQueryPlan =
        new TableDistributedPlanner(
                analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null)
            .plan();
    assertEquals(4, distributedQueryPlan.getFragments().size());
    OutputNode outputNode =
        (OutputNode)
            distributedQueryPlan.getFragments().get(0).getPlanNodeTree().getChildren().get(0);
    assertTrue(outputNode.getChildren().get(0) instanceof ProjectNode);
    assertTrue(outputNode.getChildren().get(0).getChildren().get(0) instanceof FilterNode);
    assertTrue(
        outputNode.getChildren().get(0).getChildren().get(0).getChildren().get(0)
            instanceof CollectNode);
    CollectNode collectNode =
        (CollectNode) outputNode.getChildren().get(0).getChildren().get(0).getChildren().get(0);
    assertTrue(
        collectNode.getChildren().get(0) instanceof ExchangeNode
            && collectNode.getChildren().get(2) instanceof ExchangeNode);
    assertTrue(collectNode.getChildren().get(1) instanceof ExchangeNode);
    assertTrue(collectNode.getChildren().get(1) instanceof ExchangeNode);
    for (int i = 1; i < 4; i++) {
      deviceTableScanNode =
          (DeviceTableScanNode)
              distributedQueryPlan.getFragments().get(i).getPlanNodeTree().getChildren().get(0);
      assertTableScanWithoutEntryOrder(
          deviceTableScanNode, DEVICES_REGION_GROUP.get(i - 1), ASC, 0, 0, false, "");
    }

    // 2. diff with time filter, tag filter and measurement filter
    sql = "SELECT s1 FROM table1 WHERE DIFF(s2) > 0 and time > 5 and tag1 = 'A' and s1 = 1";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    symbolAllocator = new SymbolAllocator();
    logicalPlanner =
        new TableLogicalPlanner(
            context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP);
    logicalQueryPlan = logicalPlanner.plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode.getChildren().get(0) instanceof ProjectNode);
    assertTrue(rootNode.getChildren().get(0).getChildren().get(0) instanceof FilterNode);
    filterNode = (FilterNode) rootNode.getChildren().get(0).getChildren().get(0);
    assertEquals(
        "((DIFF(\"s2\") > 0) AND (\"time\" > 5) AND (\"tag1\" = 'A') AND (\"s1\" = 1))",
        filterNode.getPredicate().toString());
  }

  @Test
  public void diffWithSubqueryOrderByTest() {
    PlanTester planTester = new PlanTester();
    String sqlWithOuterWhere =
        "SELECT time, tag1, s1 FROM ("
            + "select * from table1 ORDER by time"
            + ") WHERE diff(s1) IS NOT NULL ORDER by time DESC";
    planTester.createPlan(sqlWithOuterWhere);
    assertPlan(
        planTester.getFragmentPlan(0),
        output(sort(filter(mergeSort(exchange(), exchange(), exchange())))));
    assertPlan(planTester.getFragmentPlan(1), sort(tableScan("testdb.table1")));
    assertPlan(planTester.getFragmentPlan(2), sort(tableScan("testdb.table1")));
    assertPlan(planTester.getFragmentPlan(3), sort(tableScan("testdb.table1")));

    String sqlWithOuterHaving =
        "SELECT time, tag1, s1 FROM ("
            + "select * from table1 ORDER by time"
            + ") GROUP BY time, tag1, s1 HAVING diff(s1) IS NOT NULL ORDER by time DESC";
    planTester.createPlan(sqlWithOuterHaving);
    assertPlan(
        planTester.getFragmentPlan(0),
        output(sort(filter(aggregation(mergeSort(exchange(), exchange(), exchange()))))));
    assertPlan(planTester.getFragmentPlan(1), sort(tableScan("testdb.table1")));
    assertPlan(planTester.getFragmentPlan(2), sort(tableScan("testdb.table1")));
    assertPlan(planTester.getFragmentPlan(3), sort(tableScan("testdb.table1")));

    String sqlWithOuterOrderBy =
        "SELECT time, tag1, s1 FROM ("
            + "select * from table1 ORDER by time"
            + ") ORDER by coalesce(diff(s1), -1000.0) DESC, time DESC";
    planTester.createPlan(sqlWithOuterOrderBy);
    assertPlan(
        planTester.getFragmentPlan(0),
        output(project(sort(project(mergeSort(exchange(), exchange(), exchange()))))));
    assertPlan(planTester.getFragmentPlan(1), sort(tableScan("testdb.table1")));
    assertPlan(planTester.getFragmentPlan(2), sort(tableScan("testdb.table1")));
    assertPlan(planTester.getFragmentPlan(3), sort(tableScan("testdb.table1")));
  }

  @Test
  public void predicatePushDownTest() {
    sql =
        "SELECT *, s1/2, s2+1 FROM table1 WHERE tag1 in ('A', 'B') and tag2 = 'C' and tag3 is not null and attr1 like '_'"
            + "and s2 iS NUll and S1 = 6 and s3 < 8.0 and tAG1 LIKE '%m'";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                context, metadata, sessionInfo, symbolAllocator, WarningCollector.NOOP)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode instanceof OutputNode);
    assertTrue(rootNode.getChildren().get(0) instanceof ProjectNode);
    assertTrue(rootNode.getChildren().get(0).getChildren().get(0) instanceof FilterNode);
    FilterNode filterNode = (FilterNode) rootNode.getChildren().get(0).getChildren().get(0);
    // s2 is null
    assertFalse(filterNode.getPredicate() instanceof LogicalExpression);
    assertTrue(
        rootNode.getChildren().get(0).getChildren().get(0).getChildren().get(0)
            instanceof DeviceTableScanNode);
    deviceTableScanNode =
        (DeviceTableScanNode)
            rootNode.getChildren().get(0).getChildren().get(0).getChildren().get(0);
    assertTrue(
        deviceTableScanNode.getPushDownPredicate() != null
            && deviceTableScanNode.getPushDownPredicate() instanceof LogicalExpression);
    assertEquals(
        2, ((LogicalExpression) deviceTableScanNode.getPushDownPredicate()).getTerms().size());
  }

  @Test
  public void limitOffsetTest() {
    sql = "SELECT tag1, attr1, s1 FROM table1 offset 3 limit 5";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(context, metadata, sessionInfo, symbolAllocator, warningCollector)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode.getChildren().get(0) instanceof OffsetNode);
    OffsetNode offsetNode = (OffsetNode) rootNode.getChildren().get(0);
    assertEquals(3, offsetNode.getCount());
    LimitNode limitNode = (LimitNode) offsetNode.getChild();
    assertEquals(8, limitNode.getCount());

    sql =
        "SELECT *, s1/2, s2+1 FROM table1 WHERE tag1 in ('A', 'B') and tag2 = 'C' "
            + "and s2 iS NUll and S1 = 6 and s3 < 8.0 and tAG1 LIKE '%m' offset 3 limit 5";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(context, metadata, sessionInfo, symbolAllocator, warningCollector)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode.getChildren().get(0) instanceof ProjectNode);
    assertTrue(getChildrenNode(rootNode, 2) instanceof OffsetNode);
    offsetNode = (OffsetNode) getChildrenNode(rootNode, 2);
    assertEquals(3, offsetNode.getCount());
    limitNode = (LimitNode) offsetNode.getChild();
    assertEquals(8, limitNode.getCount());
  }

  @Test
  public void predicateCannotNormalizedTest() {
    sql = "SELECT * FROM table1 where (time > 1 and s1 > 1 or s2 < 7) or (time < 10 and s1 > 4)";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(context, metadata, sessionInfo, symbolAllocator, warningCollector)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode instanceof OutputNode);
    assertTrue(getChildrenNode(rootNode, 1) instanceof DeviceTableScanNode);
    assertEquals(
        "(((\"time\" > 1) AND (\"s1\" > 1)) OR (\"s2\" < 7) OR ((\"time\" < 10) AND (\"s1\" > 4)))",
        Objects.requireNonNull(
                ((DeviceTableScanNode) getChildrenNode(rootNode, 1)).getPushDownPredicate())
            .toString());
  }

  @Test
  public void limitEliminationTest() {
    sql = "SELECT s1+s3 FROM table1 limit 10";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(context, metadata, sessionInfo, symbolAllocator, warningCollector)
            .plan(analysis);
    // logical plan: `OutputNode - ProjectNode - LimitNode - DeviceTableScanNode`
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode instanceof OutputNode);
    assertTrue(getChildrenNode(rootNode, 1) instanceof ProjectNode);
    assertTrue(getChildrenNode(rootNode, 2) instanceof LimitNode);
    assertTrue(getChildrenNode(rootNode, 3) instanceof DeviceTableScanNode);
    // distributed plan: `IdentitySink - OutputNode - ProjectNode - LimitNode - CollectNode -
    // Exchange`, `IdentitySink - TableScan`
    distributionPlanner =
        new TableDistributedPlanner(
            analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    assertTrue(
        getChildrenNode(distributedQueryPlan.getFragments().get(0).getPlanNodeTree(), 4)
            instanceof CollectNode);
    final CollectNode collectNode =
        (CollectNode)
            getChildrenNode(distributedQueryPlan.getFragments().get(0).getPlanNodeTree(), 4);
    for (int i = 1; i < 4; i++) {
      DeviceTableScanNode deviceTableScanNode =
          (DeviceTableScanNode)
              distributedQueryPlan.getFragments().get(i).getPlanNodeTree().getChildren().get(0);
      assertTableScanWithoutEntryOrder(
          deviceTableScanNode, DEVICES_REGION_GROUP.get(i - 1), ASC, 10, 0, false, "");
    }
    sql = "SELECT s1,s1+s3 FROM table1 where tag1='beijing' and tag2='A1' limit 10";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(context, metadata, sessionInfo, symbolAllocator, warningCollector)
            .plan(analysis);
    // logical plan: `OutputNode - ProjectNode - LimitNode - DeviceTableScanNode`
    rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode instanceof OutputNode);
    assertTrue(getChildrenNode(rootNode, 1) instanceof ProjectNode);
    assertTrue(getChildrenNode(rootNode, 2) instanceof LimitNode);
    assertTrue(getChildrenNode(rootNode, 3) instanceof DeviceTableScanNode);
    // distributed plan: `IdentitySink - OutputNode - ProjectNode - DeviceTableScanNode`
    distributionPlanner =
        new TableDistributedPlanner(
            analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    assertTrue(
        distributedQueryPlan.getFragments().get(0).getPlanNodeTree() instanceof IdentitySinkNode);
    IdentitySinkNode identitySinkNode =
        (IdentitySinkNode) distributedQueryPlan.getFragments().get(0).getPlanNodeTree();
    assertTrue(getChildrenNode(identitySinkNode, 3) instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) getChildrenNode(identitySinkNode, 3);
    assertEquals(10, deviceTableScanNode.getPushDownLimit());
    assertFalse(deviceTableScanNode.isPushLimitToEachDevice());

    sql = "SELECT diff(s1) FROM table1 where tag1='beijing' and tag2='A1' limit 10";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(context, metadata, sessionInfo, symbolAllocator, warningCollector)
            .plan(analysis);
    // logical plan: `OutputNode - ProjectNode - LimitNode - DeviceTableScanNode`
    rootNode = logicalQueryPlan.getRootNode();
    // distributed plan: `IdentitySink - OutputNode - ProjectNode - LimitNode - DeviceTableScanNode`
    distributionPlanner =
        new TableDistributedPlanner(
            analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    final List<PlanFragment> fragments = distributedQueryPlan.getFragments();
    identitySinkNode = (IdentitySinkNode) fragments.get(0).getPlanNodeTree();
    assertTrue(getChildrenNode(identitySinkNode, 3) instanceof LimitNode);
    assertTrue(getChildrenNode(identitySinkNode, 4) instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) getChildrenNode(identitySinkNode, 4);
    assertEquals(0, deviceTableScanNode.getPushDownLimit());
  }

  @Test
  public void duplicateProjectionsTest() {
    sql = "SELECT Time,time,s1+1,S1+1,tag1,TAG1 FROM table1";
    context = new MPPQueryContext(sql, queryId, sessionInfo, null, null);
    analysis = analyzeSQL(sql, metadata, context);
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(context, metadata, sessionInfo, symbolAllocator, warningCollector)
            .plan(analysis);
    rootNode = logicalQueryPlan.getRootNode();
    distributionPlanner =
        new TableDistributedPlanner(
            analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    assertTrue(analysis.getRespDatasetHeader().getColumnNameIndexMap().containsKey("time"));
    assertTrue(analysis.getRespDatasetHeader().getColumnNameIndexMap().containsKey("Time"));
    assertTrue(analysis.getRespDatasetHeader().getColumnNameIndexMap().containsKey("_col3"));
    assertTrue(analysis.getRespDatasetHeader().getColumnNameIndexMap().containsKey("_col2"));
    assertTrue(analysis.getRespDatasetHeader().getColumnNameIndexMap().containsKey("tag1"));
    assertTrue(analysis.getRespDatasetHeader().getColumnNameIndexMap().containsKey("TAG1"));
    assertEquals(
        analysis.getRespDatasetHeader().getColumnNameIndexMap().get("time").intValue(),
        analysis.getRespDatasetHeader().getColumnNameIndexMap().get("Time").intValue());
    assertEquals(
        analysis.getRespDatasetHeader().getColumnNameIndexMap().get("_col3").intValue(),
        analysis.getRespDatasetHeader().getColumnNameIndexMap().get("_col2").intValue());
    assertEquals(
        analysis.getRespDatasetHeader().getColumnNameIndexMap().get("tag1").intValue(),
        analysis.getRespDatasetHeader().getColumnNameIndexMap().get("TAG1").intValue());
  }

  @Test
  public void testShowDeviceWithWhereCanBeAnalyzedAgain() {
    assertDeviceQueryCanBeAnalyzedAgain("SHOW DEVICES FROM table1 WHERE tag1 = 'shanghai'");
  }

  @Test
  public void testCountDeviceWithWhereCanBeAnalyzedAgain() {
    assertDeviceQueryCanBeAnalyzedAgain("COUNT DEVICES FROM table1 WHERE tag1 = 'shanghai'");
  }

  @Test
  public void testPipeTransferredUpdateRejectsInvalidTarget() {
    final String database = "testdb";
    final TsTable tsTable = new TsTable(table);
    tsTable.addColumnSchema(new TagColumnSchema("tag1", TSDataType.STRING));
    tsTable.addColumnSchema(new AttributeColumnSchema("attr1", TSDataType.STRING));
    tsTable.addColumnSchema(new FieldColumnSchema("s1", TSDataType.INT64));
    DataNodeTableCache.getInstance().preUpdateTable(database, tsTable, null);
    DataNodeTableCache.getInstance().commitUpdateTable(database, table, null, null);

    try {
      final Update statement =
          new Update(
              null,
              new Table(QualifiedName.of(database, table)),
              Collections.singletonList(
                  new UpdateAssignment(new SymbolReference("s1"), new StringLiteral("invalid"))),
              null);
      final SessionInfo session =
          new SessionInfo(0, "test", ZoneId.systemDefault(), database, SqlDialect.TABLE);
      final MPPQueryContext queryContext =
          new MPPQueryContext("", new QueryId("pipe_update_field"), session, null, null);

      final SemanticException exception =
          assertThrows(
              SemanticException.class,
              () ->
                  analyzeStatement(
                      statement, TEST_MATADATA, queryContext, new SqlParser(), session));
      assertEquals(
          "Cannot update FIELD column 's1'. UPDATE can only specify ATTRIBUTE columns.",
          exception.getMessage());

      final Update unknownColumnStatement =
          new Update(
              null,
              new Table(QualifiedName.of(database, table)),
              Collections.singletonList(
                  new UpdateAssignment(
                      new SymbolReference("missing_column"), new StringLiteral("invalid"))),
              null);
      final MPPQueryContext unknownColumnQueryContext =
          new MPPQueryContext("", new QueryId("pipe_update_unknown_column"), session, null, null);

      final SemanticException unknownColumnException =
          assertThrows(
              SemanticException.class,
              () ->
                  analyzeStatement(
                      unknownColumnStatement,
                      TEST_MATADATA,
                      unknownColumnQueryContext,
                      new SqlParser(),
                      session));
      assertEquals(
          "Column 'missing_column' cannot be resolved", unknownColumnException.getMessage());
    } finally {
      DataNodeTableCache.getInstance().invalid(database);
    }
  }

  @Test
  public void testSqlUpdateRejectsInvalidColumnsWithExplicitErrors() {
    final String database = "testdb";
    final TsTable tsTable = new TsTable(table);
    tsTable.addColumnSchema(new TimeColumnSchema("time", TSDataType.TIMESTAMP));
    tsTable.addColumnSchema(new TagColumnSchema("tag1", TSDataType.STRING));
    tsTable.addColumnSchema(new AttributeColumnSchema("attr1", TSDataType.STRING));
    tsTable.addColumnSchema(new FieldColumnSchema("s1", TSDataType.INT64));
    DataNodeTableCache.getInstance().preUpdateTable(database, tsTable, null);
    DataNodeTableCache.getInstance().commitUpdateTable(database, table, null, null);

    try {
      assertUpdateSemanticException(
          "UPDATE table1 SET S1 = 'invalid'",
          "Cannot update FIELD column 's1'. UPDATE can only specify ATTRIBUTE columns.",
          "sql_update_field_target");
      assertUpdateSemanticException(
          "UPDATE table1 SET tag1 = 'invalid'",
          "Cannot update TAG column 'tag1'. UPDATE can only specify ATTRIBUTE columns.",
          "sql_update_tag_target");
      assertUpdateSemanticException(
          "UPDATE table1 SET time = 1",
          "Cannot update TIME column 'time'. UPDATE can only specify ATTRIBUTE columns.",
          "sql_update_time_target");
      assertUpdateSemanticException(
          "UPDATE table1 SET attr1 = s1",
          "Cannot reference FIELD column 's1' in an UPDATE value. UPDATE values can only reference ATTRIBUTE or TAG columns.",
          "sql_update_field_value");
      assertUpdateSemanticException(
          "UPDATE table1 SET attr1 = time",
          "Cannot reference TIME column 'time' in an UPDATE value. UPDATE values can only reference ATTRIBUTE or TAG columns.",
          "sql_update_time_value");
      assertUpdateSemanticExceptionContains(
          "UPDATE table1 SET attr1 = missing_column",
          "Column 'missing_column' is not an attribute or tag column",
          "sql_update_unknown_value");

      final String validSql = "UPDATE table1 SET attr1 = tag1";
      assertNotNull(
          analyzeSQL(
              validSql,
              TEST_MATADATA,
              new MPPQueryContext(
                  validSql, new QueryId("sql_update_tag_value"), sessionInfo, null, null)));
    } finally {
      DataNodeTableCache.getInstance().invalid(database);
    }
  }

  private void assertUpdateSemanticException(
      final String sql, final String expectedMessage, final String queryId) {
    final MPPQueryContext queryContext =
        new MPPQueryContext(sql, new QueryId(queryId), sessionInfo, null, null);
    final SemanticException exception =
        assertThrows(SemanticException.class, () -> analyzeSQL(sql, TEST_MATADATA, queryContext));
    assertEquals(expectedMessage, exception.getMessage());
  }

  private void assertUpdateSemanticExceptionContains(
      final String sql, final String expectedMessage, final String queryId) {
    final MPPQueryContext queryContext =
        new MPPQueryContext(sql, new QueryId(queryId), sessionInfo, null, null);
    final SemanticException exception =
        assertThrows(SemanticException.class, () -> analyzeSQL(sql, TEST_MATADATA, queryContext));
    assertTrue(exception.getMessage(), exception.getMessage().contains(expectedMessage));
  }

  @Test
  public void testInternalShowDeviceKeepsPreparedTraversalState() {
    final String database = "testdb";
    final TsTable tsTable = new TsTable(table);
    tsTable.addColumnSchema(new TagColumnSchema("tag1", TSDataType.STRING));
    tsTable.addColumnSchema(new AttributeColumnSchema("attr1", TSDataType.STRING));
    DataNodeTableCache.getInstance().preUpdateTable(database, tsTable, null);
    DataNodeTableCache.getInstance().commitUpdateTable(database, table, null, null);

    try {
      final ShowDevice statement = new ShowDevice(database, table);
      final List<List<SchemaFilter>> tagFilters =
          Collections.singletonList(Collections.emptyList());
      final List<IDeviceID> partitionKeys =
          Collections.singletonList(
              Factory.DEFAULT_FACTORY.create(new String[] {table, "shanghai"}));
      final List<String> attributeColumns = Collections.singletonList("attr1");
      statement.setTagDeterminedFilterList(tagFilters);
      statement.setPartitionKeyList(partitionKeys);
      statement.setAttributeColumns(attributeColumns);

      final SessionInfo session =
          new SessionInfo(0, "test", ZoneId.systemDefault(), database, SqlDialect.TABLE);
      final MPPQueryContext queryContext =
          new MPPQueryContext("", new QueryId("internal_show_device"), session, null, null);
      final Analysis analysis =
          analyzeStatement(statement, TEST_MATADATA, queryContext, new SqlParser(), session);

      final ShowDevice analyzedStatement = (ShowDevice) analysis.getStatement();
      assertSame(statement, analyzedStatement);
      assertSame(tagFilters, analyzedStatement.getTagDeterminedFilterList());
      assertSame(partitionKeys, analyzedStatement.getPartitionKeyList());
      assertSame(attributeColumns, analyzedStatement.getAttributeColumns());
    } finally {
      DataNodeTableCache.getInstance().invalid(database);
    }
  }

  private void assertDeviceQueryCanBeAnalyzedAgain(final String sql) {
    final String database = "testdb";
    final TsTable tsTable = new TsTable(table);
    tsTable.addColumnSchema(new TagColumnSchema("tag1", TSDataType.STRING));
    tsTable.addColumnSchema(new TagColumnSchema("tag2", TSDataType.STRING));
    tsTable.addColumnSchema(new TagColumnSchema("tag3", TSDataType.STRING));
    tsTable.addColumnSchema(new AttributeColumnSchema("attr1", TSDataType.STRING));
    tsTable.addColumnSchema(new AttributeColumnSchema("attr2", TSDataType.STRING));
    DataNodeTableCache.getInstance().preUpdateTable(database, tsTable, null);
    DataNodeTableCache.getInstance().commitUpdateTable(database, table, null, null);

    try {
      final SqlParser sqlParser = new SqlParser();
      final Statement statement =
          sqlParser.createStatement(
              sql, ZoneId.systemDefault(), new InternalClientSession("testClient"));
      final SessionInfo session =
          new SessionInfo(0, "test", ZoneId.systemDefault(), database, SqlDialect.TABLE);
      final MPPQueryContext queryContext =
          new MPPQueryContext(sql, new QueryId("device_query_retry"), session, null, null);

      final AbstractQueryDeviceWithCache parsedStatement = (AbstractQueryDeviceWithCache) statement;
      final Expression parsedWhere = parsedStatement.getWhere().orElseThrow(AssertionError::new);
      final String parsedStatementText = parsedStatement.toString();
      final long parsedStatementSize = parsedStatement.ramBytesUsed();

      final Analysis firstAnalysis =
          analyzeStatement(statement, TEST_MATADATA, queryContext, sqlParser, session);
      assertParsedDeviceStatementUnchanged(
          parsedStatement, parsedWhere, parsedStatementText, parsedStatementSize);
      assertNotSame(statement, firstAnalysis.getStatement());

      queryContext.prepareForRetry();
      final Analysis retryAnalysis =
          analyzeStatement(statement, TEST_MATADATA, queryContext, sqlParser, session);
      assertParsedDeviceStatementUnchanged(
          parsedStatement, parsedWhere, parsedStatementText, parsedStatementSize);
      assertNotSame(statement, retryAnalysis.getStatement());
      assertNotSame(firstAnalysis.getStatement(), retryAnalysis.getStatement());
    } finally {
      DataNodeTableCache.getInstance().invalid(database);
    }
  }

  private void assertParsedDeviceStatementUnchanged(
      final AbstractQueryDeviceWithCache parsedStatement,
      final Expression parsedWhere,
      final String parsedStatementText,
      final long parsedStatementSize) {
    assertSame(parsedWhere, parsedStatement.getWhere().orElseThrow(AssertionError::new));
    assertEquals(parsedStatementText, parsedStatement.toString());
    assertEquals(parsedStatementSize, parsedStatement.ramBytesUsed());
    assertNull(parsedStatement.getDatabase());
    assertNull(parsedStatement.getTableName());
    assertNull(parsedStatement.getTagFuzzyPredicate());
    assertNull(parsedStatement.getPartitionKeyList());
    assertNull(parsedStatement.getAttributeColumns());
    assertNull(parsedStatement.getColumnHeaderList());
  }

  private Metadata mockMetadataForInsertion() {
    final TsTable tsTable = StatementTestUtils.genTsTable();
    DataNodeTableCache.getInstance().preUpdateTable(database, tsTable, null);
    DataNodeTableCache.getInstance().commitUpdateTable(database, table, null, null);
    return new TestMetadata() {
      @Override
      public Optional<TableSchema> validateTableHeaderSchema4TsFile(
          String database,
          TableSchema schema,
          MPPQueryContext context,
          boolean allowCreateTable,
          boolean isStrictTagColumn,
          final AtomicBoolean needDecode4DifferentTimeColumn) {
        TableSchema tableSchema = StatementTestUtils.genTableSchema();
        assertEquals(tableSchema, schema);
        return Optional.of(tableSchema);
      }

      @Override
      public void validateInsertNodeMeasurements(
          final String database,
          final InsertNodeMeasurementInfo measurementInfo,
          final MPPQueryContext context,
          final boolean allowCreateTable,
          final TableHeaderSchemaValidator.MeasurementValidator measurementValidator,
          final TableHeaderSchemaValidator.TagColumnHandler tagColumnHandler) {
        TableHeaderSchemaValidator.getInstance()
            .validateInsertNodeMeasurements(
                database,
                measurementInfo,
                context,
                allowCreateTable,
                measurementValidator,
                tagColumnHandler);
      }

      @Override
      public void validateDeviceSchema(
          ITableDeviceSchemaValidation schemaValidation, MPPQueryContext context) {
        assertEquals(sessionInfo.getDatabaseName().get(), schemaValidation.getDatabase());
        assertEquals(StatementTestUtils.tableName(), schemaValidation.getTableName());
        Object[] columns = StatementTestUtils.genColumns();
        for (int i = 0; i < schemaValidation.getDeviceIdList().size(); i++) {
          Object[] objects = schemaValidation.getDeviceIdList().get(i);
          assertEquals(objects[0].toString(), ((Binary[]) columns[0])[i].toString());
        }
        List<String> attributeColumnNameList = schemaValidation.getAttributeColumnNameList();
        assertEquals(Collections.singletonList("attr1"), attributeColumnNameList);
        for (int i = 0; i < schemaValidation.getAttributeValueList().size(); i++) {
          assertEquals(
              ((Object[]) columns[1])[i],
              ((Object[]) schemaValidation.getAttributeValueList().get(i))[0]);
        }
      }

      @Override
      public DataPartition getOrCreateDataPartition(
          final List<DataPartitionQueryParam> dataPartitionQueryParams, final String userName) {
        final int seriesSlotNum = StatementTestUtils.TEST_SERIES_SLOT_NUM;
        final String partitionExecutorName = StatementTestUtils.TEST_PARTITION_EXECUTOR;
        final SeriesPartitionExecutor seriesPartitionExecutor =
            SeriesPartitionExecutor.getSeriesPartitionExecutor(
                partitionExecutorName, seriesSlotNum);

        final Map<
                String, Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>>>
            dataPartitionMap = new HashMap<>();

        for (final DataPartitionQueryParam dataPartitionQueryParam : dataPartitionQueryParams) {
          final String databaseName = dataPartitionQueryParam.getDatabaseName();
          assertEquals(sessionInfo.getDatabaseName().get(), databaseName);

          final String tableName = dataPartitionQueryParam.getDeviceID().getTableName();
          assertEquals(StatementTestUtils.tableName(), tableName);

          final TSeriesPartitionSlot partitionSlot =
              seriesPartitionExecutor.getSeriesPartitionSlot(dataPartitionQueryParam.getDeviceID());
          for (final TTimePartitionSlot tTimePartitionSlot :
              dataPartitionQueryParam.getTimePartitionSlotList()) {
            dataPartitionMap
                .computeIfAbsent(databaseName, d -> new HashMap<>())
                .computeIfAbsent(partitionSlot, slot -> new HashMap<>())
                .computeIfAbsent(tTimePartitionSlot, slot -> new ArrayList<>())
                .add(
                    new TRegionReplicaSet(
                        new TConsensusGroupId(TConsensusGroupType.DataRegion, partitionSlot.slotId),
                        Collections.singletonList(
                            new TDataNodeLocation(
                                partitionSlot.slotId, null, null, null, null, null))));
          }
        }
        return new DataPartition(dataPartitionMap, partitionExecutorName, seriesSlotNum);
      }
    };
  }

  @Test
  public void analyzeInsertTablet() {
    Metadata mockMetadata = mockMetadataForInsertion();

    InsertTabletStatement insertTabletStatement = StatementTestUtils.genInsertTabletStatement(true);
    context = new MPPQueryContext("", queryId, sessionInfo, null, null);
    analysis =
        analyzeStatement(
            insertTabletStatement.toRelationalStatement(context),
            mockMetadata,
            context,
            new SqlParser(),
            sessionInfo);
    assertEquals(1, analysis.getDataPartitionInfo().getDataPartitionMap().size());
    Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>>
        partitionSlotMapMap =
            analysis
                .getDataPartitionInfo()
                .getDataPartitionMap()
                .get(sessionInfo.getDatabaseName().orElse(null));
    assertEquals(3, partitionSlotMapMap.size());

    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                context, mockMetadata, sessionInfo, symbolAllocator, WarningCollector.NOOP)
            .plan(analysis);

    RelationalInsertTabletNode insertTabletNode =
        (RelationalInsertTabletNode) logicalQueryPlan.getRootNode();

    assertEquals(insertTabletNode.getTableName(), StatementTestUtils.tableName());
    assertEquals(3, insertTabletNode.getRowCount());
    Object[] columns = StatementTestUtils.genColumns();
    for (int i = 0; i < insertTabletNode.getRowCount(); i++) {
      assertEquals(
          Factory.DEFAULT_FACTORY.create(
              new String[] {StatementTestUtils.tableName(), ((Binary[]) columns[0])[i].toString()}),
          insertTabletNode.getDeviceID(i));
    }

    // attr column should be removed
    columns = new Object[] {columns[0], columns[2]};
    assertArrayEquals(columns, insertTabletNode.getColumns());
    assertArrayEquals(StatementTestUtils.genTimestamps(), insertTabletNode.getTimes());

    distributionPlanner =
        new TableDistributedPlanner(
            analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    assertEquals(3, distributedQueryPlan.getInstances().size());
  }

  @Test
  public void analyzeInsertRow() {
    final Metadata mockMetadata = mockMetadataForInsertion();

    final InsertRowStatement insertStatement = StatementTestUtils.genInsertRowStatement(true);
    context = new MPPQueryContext("", queryId, sessionInfo, null, null);
    analysis =
        analyzeStatement(
            insertStatement.toRelationalStatement(context),
            mockMetadata,
            context,
            new SqlParser(),
            sessionInfo);
    assertEquals(1, analysis.getDataPartitionInfo().getDataPartitionMap().size());
    assertEquals(1, analysis.getDataPartitionInfo().getDataPartitionMap().size());
    final Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>>
        partitionSlotMapMap =
            analysis
                .getDataPartitionInfo()
                .getDataPartitionMap()
                .get(sessionInfo.getDatabaseName().orElse(null));
    assertEquals(1, partitionSlotMapMap.size());

    final SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                context, mockMetadata, sessionInfo, symbolAllocator, WarningCollector.NOOP)
            .plan(analysis);
    final RelationalInsertRowNode insertNode =
        (RelationalInsertRowNode) logicalQueryPlan.getRootNode();

    assertEquals(insertNode.getTableName(), StatementTestUtils.tableName());
    Object[] columns = StatementTestUtils.genValues(0);
    assertEquals(
        Factory.DEFAULT_FACTORY.create(
            new String[] {StatementTestUtils.tableName(), columns[0].toString()}),
        insertNode.getDeviceID());

    // attr column should be removed
    columns = new Object[] {columns[0], columns[2]};
    assertArrayEquals(columns, insertNode.getValues());
    assertEquals(StatementTestUtils.genTimestamps()[0], insertNode.getTime());

    distributionPlanner =
        new TableDistributedPlanner(
            analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    assertEquals(1, distributedQueryPlan.getInstances().size());
  }

  @Test
  public void fromFirstQueryTest() throws OperatorNotFoundException {
    final String sqlSelectFirst = "SELECT * FROM table1";
    final String sqlFromFirst = "FROM table1 SELECT *";

    final Analysis analysisSelectFirst = analyzeSQL(sqlSelectFirst, TEST_MATADATA, QUERY_CONTEXT);
    final SymbolAllocator symbolAllocatorSelectFirst = new SymbolAllocator();
    final LogicalQueryPlan logicalQueryPlanSelectFirst =
        new TableLogicalPlanner(
                QUERY_CONTEXT,
                TEST_MATADATA,
                SESSION_INFO,
                symbolAllocatorSelectFirst,
                DEFAULT_WARNING)
            .plan(analysisSelectFirst);
    final PlanNode rootNodeSelectFirst = logicalQueryPlanSelectFirst.getRootNode();
    final DeviceTableScanNode deviceTableScanNodeSelectFirst =
        (DeviceTableScanNode) ((OutputNode) rootNodeSelectFirst).getChild();

    final Analysis analysisFromFirst = analyzeSQL(sqlFromFirst, TEST_MATADATA, QUERY_CONTEXT);
    final SymbolAllocator symbolAllocatorFromFirst = new SymbolAllocator();
    final LogicalQueryPlan logicalQueryPlanFromFirst =
        new TableLogicalPlanner(
                QUERY_CONTEXT,
                TEST_MATADATA,
                SESSION_INFO,
                symbolAllocatorFromFirst,
                DEFAULT_WARNING)
            .plan(analysisFromFirst);
    final PlanNode rootNodeFromFirst = logicalQueryPlanFromFirst.getRootNode();
    final DeviceTableScanNode deviceTableScanNodeFromFirst =
        (DeviceTableScanNode) ((OutputNode) rootNodeFromFirst).getChild();

    assertEquals(
        deviceTableScanNodeSelectFirst.getOutputColumnNames(),
        deviceTableScanNodeFromFirst.getOutputColumnNames());

    assertEquals(
        deviceTableScanNodeSelectFirst.getQualifiedObjectName(),
        deviceTableScanNodeFromFirst.getQualifiedObjectName());
  }

  @Test
  public void fromFirstImplicitSelectTest() throws OperatorNotFoundException {
    final String sqlFromFirst = "FROM table1";
    final String sqlSelectFirst = "SELECT * FROM table1";

    final Analysis analysisFromFirst = analyzeSQL(sqlFromFirst, TEST_MATADATA, QUERY_CONTEXT);
    final SymbolAllocator symbolAllocatorFromFirst = new SymbolAllocator();
    final LogicalQueryPlan logicalQueryPlanFromFirst =
        new TableLogicalPlanner(
                QUERY_CONTEXT,
                TEST_MATADATA,
                SESSION_INFO,
                symbolAllocatorFromFirst,
                DEFAULT_WARNING)
            .plan(analysisFromFirst);
    final PlanNode rootNodeFromFirst = logicalQueryPlanFromFirst.getRootNode();
    final DeviceTableScanNode deviceTableScanNodeFromFirst =
        (DeviceTableScanNode) ((OutputNode) rootNodeFromFirst).getChild();

    final Analysis analysisSelectFirst = analyzeSQL(sqlSelectFirst, TEST_MATADATA, QUERY_CONTEXT);
    final SymbolAllocator symbolAllocatorSelectFirst = new SymbolAllocator();
    final LogicalQueryPlan logicalQueryPlanSelectFirst =
        new TableLogicalPlanner(
                QUERY_CONTEXT,
                TEST_MATADATA,
                SESSION_INFO,
                symbolAllocatorSelectFirst,
                DEFAULT_WARNING)
            .plan(analysisSelectFirst);
    final PlanNode rootNodeSelectFirst = logicalQueryPlanSelectFirst.getRootNode();
    final DeviceTableScanNode deviceTableScanNodeSelectFirst =
        (DeviceTableScanNode) ((OutputNode) rootNodeSelectFirst).getChild();

    assertEquals(
        deviceTableScanNodeSelectFirst.getOutputColumnNames(),
        deviceTableScanNodeFromFirst.getOutputColumnNames());

    assertEquals(
        Arrays.asList("time", "tag1", "tag2", "tag3", "attr1", "attr2", "s1", "s2", "s3"),
        deviceTableScanNodeFromFirst.getOutputColumnNames());
  }

  @Test
  public void fromFirstWithFilterTest() throws OperatorNotFoundException {
    final String sql = "FROM table1 SELECT tag1, s1 WHERE s1 > 1";

    final Analysis analysis = analyzeSQL(sql, TEST_MATADATA, QUERY_CONTEXT);
    final SymbolAllocator symbolAllocator = new SymbolAllocator();
    final LogicalQueryPlan logicalQueryPlan =
        new TableLogicalPlanner(
                QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
            .plan(analysis);

    final PlanNode rootNode = logicalQueryPlan.getRootNode();
    assertTrue(rootNode instanceof OutputNode);
    assertTrue(rootNode.getChildren().get(0) instanceof DeviceTableScanNode);

    final DeviceTableScanNode deviceTableScanNode =
        (DeviceTableScanNode) rootNode.getChildren().get(0);

    assertEquals(Arrays.asList("tag1", "s1"), deviceTableScanNode.getOutputColumnNames());

    assertNotNull(deviceTableScanNode.getPushDownPredicate());
    assertEquals("(\"s1\" > 1)", deviceTableScanNode.getPushDownPredicate().toString());

    assertEquals(
        ImmutableSet.of("tag1", "s1"),
        deviceTableScanNode.getAssignments().keySet().stream()
            .map(Symbol::toString)
            .collect(Collectors.toSet()));
  }

  @Test
  public void testScopeCopiesNamedQueriesInDeclarationOrder() {
    Query query =
        (Query)
            new SqlParser()
                .createStatement(
                    "WITH z AS (SELECT s1 FROM table1), a AS (SELECT s1 FROM z) SELECT * FROM a",
                    ZoneId.systemDefault(),
                    new InternalClientSession("scope"));
    List<WithQuery> queries = query.getWith().orElseThrow().getQueries();
    Scope.Builder builder = Scope.builder().like(Scope.create());
    Scope empty = builder.build();
    Scope first = builder.withNamedQuery("z", queries.get(0)).build();
    Scope.Builder copy = Scope.builder().like(first);
    copy.withNamedQuery("a", queries.get(1));
    assertTrue(empty.getVisibleWithQueries().isEmpty());
    assertEquals(List.of(queries.get(0)), first.getVisibleWithQueries());
    assertEquals(queries, copy.build().getVisibleWithQueries());
    assertThrows(IllegalArgumentException.class, () -> copy.withNamedQuery("z", queries.get(0)));
  }

  @Test
  public void testPivotDiscoveryOnlyAtDynamicRelation() {
    SqlParser parser = new SqlParser();
    List<String> calls = new ArrayList<>();
    Analyzer analyzer =
        new Analyzer(
            QUERY_CONTEXT,
            SESSION_INFO,
            new StatementAnalyzerFactory(
                TEST_MATADATA, parser, nopAccessControl, new InternalTypeManager()),
            Collections.emptyList(),
            Collections.emptyMap(),
            new StatementRewriteFactory().getStatementRewrite(),
            NOOP,
            (pivot, with, projection, inputType, context, session, parameters, lookup) -> {
              calls.addAll(with.getQueries().stream().map(q -> q.getName().getValue()).toList());
              assertEquals(
                  Arrays.asList("tag1", "s1"),
                  projection.stream()
                      .map(i -> inputType.getFieldByIndex(i).getName().orElseThrow())
                      .toList());
              throw new IllegalStateException("discovery reached");
            });
    for (String sql :
        Arrays.asList(
            "SELECT avg(s1) FROM table1 WHERE time > 123 GROUP BY tag1",
            "SELECT a.s1 FROM table1 a JOIN table1 b ON a.tag1=b.tag1",
            "WITH a AS (SELECT s1 FROM table1) SELECT * FROM a",
            "PIVOT table1 ON tag1 IN ('a') USING SUM(s1) GROUP BY tag2")) {
      analyzer.analyze(
          parser.createStatement(
              sql, ZoneId.systemDefault(), new InternalClientSession("no-discovery")));
    }
    assertTrue(calls.isEmpty());
    Statement dynamic =
        parser.createStatement(
            "WITH x AS (SELECT s1 FROM table1), y AS (SELECT s1 FROM x), "
                + "p AS (WITH x AS (SELECT s1 FROM table1) PIVOT table1 ON CAST(tag1 AS STRING) USING COUNT(TAG1),SUM(s1) GROUP BY tag1), "
                + "later AS (SELECT s1 FROM table1) SELECT * FROM p",
            ZoneId.systemDefault(),
            new InternalClientSession("discovery"));
    assertThrows(IllegalStateException.class, () -> analyzer.analyze(dynamic));
    assertEquals(Arrays.asList("y", "x"), calls);
  }

  @Test
  public void staticPivotAnalysisAndPlanningTest() {
    Analysis analysis =
        analyzeSQL(
            "PIVOT table1 ON tag1 IN ('a' AS north, NULL AS missing) "
                + "USING COUNT(s1) AS count_s1, MAX(s2) AS max_s2 GROUP BY tag2",
            TEST_MATADATA,
            QUERY_CONTEXT);
    PivotRelation pivot = (PivotRelation) ((Query) analysis.getStatement()).getQueryBody();
    assertEquals(
        Arrays.asList(
            "tag2", "north_count_s1", "north_max_s2", "missing_count_s1", "missing_max_s2"),
        analysis.getScope(pivot).getRelationType().getVisibleFields().stream()
            .map(field -> field.getName().orElse(""))
            .collect(Collectors.toList()));
    assertEquals(4, analysis.getPivotBinding(pivot).getOutputs().size());
    assertFalse(analysis.noAggregates());
    SymbolAllocator allocator = new SymbolAllocator();
    LogicalQueryPlan plan =
        new TableLogicalPlanner(
                QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, allocator, DEFAULT_WARNING)
            .plan(analysis);
    assertTrue(plan.getRootNode() instanceof OutputNode);
    AggregationNode aggregation =
        PlanNodeSearcher.searchFrom(plan.getRootNode())
            .whereIsInstanceOfAny(AggregationNode.class)
            .findOnlyElement();
    assertEquals(4, aggregation.getAggregations().size());
    assertTrue(
        aggregation.getAggregations().values().stream()
            .allMatch(AggregationNode.Aggregation::hasMask));
    assertFalse(
        PlanNodeSearcher.searchFrom(plan.getRootNode())
            .whereIsInstanceOfAny(AggregationTableScanNode.class)
            .matches());
    DistributedQueryPlan distributed =
        new TableDistributedPlanner(analysis, allocator, plan, TEST_MATADATA, null).plan();
    assertFalse(distributed.getFragments().isEmpty());
  }

  @Test
  public void staticPivotImplicitGroupingAndNameCollisionTest() {
    Analysis analysis =
        analyzeSQL(
            "PIVOT table1 ON tag1 IN ('a' AS tag2, 'b' AS tag2) USING COUNT(s1)",
            TEST_MATADATA,
            QUERY_CONTEXT);
    PivotRelation pivot = (PivotRelation) ((Query) analysis.getStatement()).getQueryBody();
    List<String> names =
        analysis.getScope(pivot).getRelationType().getVisibleFields().stream()
            .map(field -> field.getName().orElse(""))
            .collect(Collectors.toList());
    assertEquals("tag2_1", names.get(names.size() - 2));
    assertEquals("tag2_2", names.get(names.size() - 1));
    new TableLogicalPlanner(
            QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, new SymbolAllocator(), DEFAULT_WARNING)
        .plan(analysis);
  }

  @Test
  public void staticPivotRejectsInvalidValuesTest() {
    assertThrows(
        SemanticException.class,
        () ->
            analyzeSQL(
                "PIVOT table1 ON tag1 IN ('a', 'a') USING COUNT(s1) GROUP BY tag2",
                TEST_MATADATA,
                QUERY_CONTEXT));
    assertThrows(
        SemanticException.class,
        () ->
            analyzeSQL(
                "PIVOT table1 ON tag1 IN (tag2) USING COUNT(s1) GROUP BY tag2",
                TEST_MATADATA,
                QUERY_CONTEXT));
    assertThrows(
        SemanticException.class,
        () ->
            analyzeSQL(
                "PIVOT table1 ON tag1 IN (CAST(tag2 AS STRING)) USING COUNT(s1) GROUP BY tag2",
                TEST_MATADATA,
                QUERY_CONTEXT));
  }

  @Test
  public void testDistinctPivotPlan() {
    Analysis analysis =
        analyzeSQL(
            "PIVOT table1 ON tag1 IN ('a','b','c') USING COUNT(DISTINCT s1), AVG(DISTINCT s1) GROUP BY tag2",
            TEST_MATADATA,
            QUERY_CONTEXT);
    PivotRelation pivot = (PivotRelation) ((Query) analysis.getStatement()).getQueryBody();
    assertEquals(6, analysis.getPivotBinding(pivot).getOutputs().size());
    LogicalQueryPlan plan =
        new TableLogicalPlanner(
                QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, new SymbolAllocator(), DEFAULT_WARNING)
            .plan(analysis);
    int markers = 0;
    for (PlanNode node = plan.getRootNode();
        !node.getChildren().isEmpty();
        node = node.getChildren().get(0)) {
      assertEquals(1, node.getChildren().size());
      if (node instanceof MarkDistinctNode distinct) {
        assertEquals(
            ImmutableSet.of(Symbol.of("tag2"), Symbol.of("s1"), Symbol.of("tag1")),
            ImmutableSet.copyOf(distinct.getDistinctSymbols()));
        markers++;
      }
    }
    assertEquals(1, markers);
  }

  @Test
  public void testMaterializedCteReusesDynamicDiscovery() {
    SqlParser parser = new SqlParser();
    Statement statement =
        parser.createStatement(
            "WITH p AS MATERIALIZED (PIVOT table1 ON tag1 USING SUM(s1) GROUP BY tag2) SELECT * FROM p",
            ZoneId.systemDefault(),
            new InternalClientSession("pivot-cte"));
    MPPQueryContext owner =
        new MPPQueryContext("pivot", new QueryId("pivot_owner"), SESSION_INFO, null, null);
    MPPQueryContext child =
        new MPPQueryContext("cte", new QueryId("pivot_cte"), SESSION_INFO, null, null);
    AtomicInteger discoveries = new AtomicInteger();
    PivotInputPreparer preparer =
        (pivot, with, projection, inputType, context, session, parameters, lookup) -> {
          discoveries.incrementAndGet();
          List<ColumnSchema> columns = new ArrayList<>();
          List<String> names = new ArrayList<>();
          List<Integer> mapping = new ArrayList<>();
          for (int index : projection) {
            Field field = inputType.getFieldByIndex(index);
            names.add(field.getName().orElseThrow());
            mapping.add(columns.size());
            columns.add(
                new ColumnSchema(
                    field.getName().orElseThrow(),
                    field.getType(),
                    false,
                    TsTableColumnCategory.FIELD));
          }
          CteDataStore data = new CteDataStore(new TableSchema("tbl", columns), mapping, 4096, 100);
          context.addPivotInputStore(
              pivot,
              new PivotInputStore(
                  data,
                  List.of(List.of()),
                  names,
                  projection,
                  Mockito.mock(NotThreadSafeMemoryReservationManager.class)));
        };
    StatementAnalyzerFactory factory =
        new StatementAnalyzerFactory(
            TEST_MATADATA, parser, nopAccessControl, new InternalTypeManager());
    try {
      Analysis parent =
          new Analyzer(
                  owner,
                  SESSION_INFO,
                  factory,
                  List.of(),
                  Map.of(),
                  new StatementRewriteFactory().getStatementRewrite(),
                  NOOP,
                  preparer)
              .analyze(statement);
      Query query =
          ((Query) parent.getStatement()).getWith().orElseThrow().getQueries().get(0).getQuery();
      child.borrowPivotInputStores(owner.getPivotInputStores());
      new Analyzer(
              child,
              SESSION_INFO,
              factory,
              List.of(),
              Map.of(),
              new StatementRewriteFactory().getStatementRewrite(),
              NOOP,
              preparer)
          .analyze(query);
      assertEquals(1, discoveries.get());
    } finally {
      child.releasePivotInputStores();
      owner.releasePivotInputStores();
    }
  }

  @Test
  public void testUnpivotPruningIsQueryLocal() {
    List<PlanOptimizer> optimizers =
        new LogicalOptimizeFactory(new PlannerContext(TEST_MATADATA, new InternalTypeManager()))
            .getPlanOptimizers();
    String ordinary = "SELECT s1 + 1 FROM table1";
    String unpivot = "SELECT metric FROM table1 UNPIVOT (val FOR metric IN (s1,s2))";
    for (String sql : List.of(ordinary, unpivot, ordinary)) {
      Analysis analysis = analyzeSQL(sql, TEST_MATADATA, QUERY_CONTEXT);
      PlanOptimizersStatsCollector stats =
          PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector();
      PlanOptimizer runOptimizers =
          (plan, context) -> {
            for (PlanOptimizer optimizer : optimizers) {
              plan = optimizer.optimize(plan, context);
            }
            stats.add(context.planOptimizersStatsCollector());
            return plan;
          };
      new TableLogicalPlanner(
              QUERY_CONTEXT,
              TEST_MATADATA,
              SESSION_INFO,
              new SymbolAllocator(),
              DEFAULT_WARNING,
              List.of(runOptimizers))
          .plan(analysis);
      assertFalse(stats.getTopRuleStats().isEmpty());
      for (Class<?> rule : List.of(PruneUnpivotColumns.class, PruneUnpivotSourceColumns.class)) {
        assertEquals(
            sql,
            sql.equals(unpivot),
            stats.getTopRuleStats().stream()
                .anyMatch(stat -> stat.rule().equals(rule.getCanonicalName())));
      }
    }
  }

  @Test
  public void testUnpivotPrunesUnusedSourceColumnsWithAllOutputsSelected() {
    for (String sql :
        List.of(
            "SELECT * FROM table1 UNPIVOT (val FOR metric IN (s1 + 1 AS first, s2 + 1 AS second))",
            "SELECT * FROM table1 UNPIVOT (val FOR metric IN (s1, s3))",
            "UNPIVOT (SELECT tag1, s1 FROM table1 ORDER BY s2) ON s1 INTO NAME metric VALUE val")) {
      Analysis analysis = analyzeSQL(sql, TEST_MATADATA, QUERY_CONTEXT);
      PlanNode root =
          new TableLogicalPlanner(
                  QUERY_CONTEXT,
                  TEST_MATADATA,
                  SESSION_INFO,
                  new SymbolAllocator(),
                  DEFAULT_WARNING)
              .plan(analysis)
              .getRootNode();
      UnpivotNode unpivot =
          PlanNodeSearcher.searchFrom(root)
              .whereIsInstanceOfAny(UnpivotNode.class)
              .findOnlyElement();
      ImmutableSet.Builder<Symbol> inputs = ImmutableSet.builder();
      inputs.addAll(unpivot.getRetained());
      unpivot.getSources().forEach(inputs::addAll);
      assertEquals(sql, inputs.build(), ImmutableSet.copyOf(unpivot.getChild().getOutputSymbols()));
    }
  }

  @Test
  public void unpivotPushesRetainedPredicatesAndPrunesInputs() {
    Analysis analysis =
        analyzeSQL(
            "SELECT metric, val FROM table1 UNPIVOT (val FOR metric IN (s1,s2)) "
                + "WHERE time > 123 AND tag1 = 'a' AND metric = 's1'",
            TEST_MATADATA,
            QUERY_CONTEXT);
    PlanNode node =
        new TableLogicalPlanner(
                QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, new SymbolAllocator(), DEFAULT_WARNING)
            .plan(analysis)
            .getRootNode();
    boolean seenUnpivot = false;
    while (!(node instanceof DeviceTableScanNode)) {
      if (node instanceof UnpivotNode unpivot) {
        seenUnpivot = true;
        assertTrue(unpivot.getRetained().isEmpty());
      }
      assertEquals(1, node.getChildren().size());
      node = node.getChildren().get(0);
    }
    assertTrue(seenUnpivot);
    DeviceTableScanNode scan = (DeviceTableScanNode) node;
    assertTrue(scan.getTimePredicate().isPresent());
    assertEquals(ImmutableSet.of("s1", "s2"), ImmutableSet.copyOf(scan.getOutputColumnNames()));
  }

  @Test
  public void unpivotAnalysisAndDistributedPlanTest() {
    Analysis analysis =
        analyzeSQL(
            "SELECT * FROM table1 UNPIVOT INCLUDE NULLS "
                + "(val FOR metric IN (s1 AS first, s2 AS second))",
            TEST_MATADATA,
            QUERY_CONTEXT);
    UnpivotRelation unpivot =
        (UnpivotRelation)
            ((org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.QuerySpecification)
                    ((Query) analysis.getStatement()).getQueryBody())
                .getFrom()
                .orElseThrow();
    assertEquals(INT64, analysis.getUnpivotBinding(unpivot).getValueTypes().get(0));
    assertTrue(unpivot.isIncludeNulls());
    SymbolAllocator allocator = new SymbolAllocator();
    LogicalQueryPlan plan =
        new TableLogicalPlanner(
                QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, allocator, DEFAULT_WARNING)
            .plan(analysis);
    assertFalse(
        new TableDistributedPlanner(analysis, allocator, plan, TEST_MATADATA, null)
            .plan()
            .getFragments()
            .isEmpty());
  }

  @Test
  public void unpivotColumnsAndInvalidSourcesTest() {
    Analysis analysis =
        analyzeSQL(
            "UNPIVOT (SELECT s1,s2 FROM table1) ON COLUMNS(*) INTO NAME metric VALUE val",
            TEST_MATADATA,
            QUERY_CONTEXT);
    UnpivotRelation unpivot = (UnpivotRelation) ((Query) analysis.getStatement()).getQueryBody();
    assertEquals(2, analysis.getUnpivotBinding(unpivot).getSources().size());
    assertThrows(
        SemanticException.class,
        () ->
            analyzeSQL(
                "UNPIVOT table1 ON s1 INTO NAME tag1 VALUE val", TEST_MATADATA, QUERY_CONTEXT));
    assertThrows(
        SemanticException.class,
        () ->
            analyzeSQL(
                "UNPIVOT table1 ON s1,tag1 INTO NAME metric VALUE val",
                TEST_MATADATA,
                QUERY_CONTEXT));
  }

  @Test
  public void unpivotMultiValueQualifiedSourceColumnsTest() {
    Analysis analysis =
        analyzeSQL(
            "UNPIVOT table1 ON (table1.s1, table1.s2) AS g INTO NAME metric VALUES v1, v2",
            TEST_MATADATA,
            QUERY_CONTEXT);
    UnpivotRelation unpivot = (UnpivotRelation) ((Query) analysis.getStatement()).getQueryBody();
    assertEquals(2, analysis.getUnpivotBinding(unpivot).getValueTypes().size());
    assertEquals(1, analysis.getUnpivotBinding(unpivot).getSources().size());
  }

  @Test
  public void unpivotExcludeSourceColumnErrorsTest() {
    SemanticException ambiguous =
        assertThrows(
            SemanticException.class,
            () ->
                analyzeSQL(
                    "UNPIVOT (SELECT * FROM table1 x JOIN table1 y ON x.tag1 = y.tag1) "
                        + "ON COLUMNS(* EXCLUDE (s1)) INTO NAME metric VALUE val",
                    TEST_MATADATA,
                    QUERY_CONTEXT));
    assertEquals("UNPIVOT source column is ambiguous: s1", ambiguous.getMessage());

    SemanticException missing =
        assertThrows(
            SemanticException.class,
            () ->
                analyzeSQL(
                    "UNPIVOT table1 ON COLUMNS(* EXCLUDE (missing)) "
                        + "INTO NAME metric VALUE val",
                    TEST_MATADATA,
                    QUERY_CONTEXT));
    assertEquals("UNPIVOT source column does not exist: missing", missing.getMessage());
  }

  @Test
  public void unpivotAmbiguousSourceExpressionTest() {
    Analysis columnsStar =
        analyzeSQL(
            "UNPIVOT (SELECT * FROM (SELECT s1 FROM table1) x "
                + "JOIN (SELECT s1 FROM table1) y ON x.s1 = y.s1) "
                + "ON COLUMNS(*) INTO NAME metric VALUE val",
            TEST_MATADATA,
            QUERY_CONTEXT);
    UnpivotRelation columnsStarUnpivot =
        (UnpivotRelation) ((Query) columnsStar.getStatement()).getQueryBody();
    UnpivotBinding columnsStarBinding = columnsStar.getUnpivotBinding(columnsStarUnpivot);
    assertEquals(2, columnsStarBinding.getSources().size());
    assertEquals(List.of(0), columnsStarBinding.getSourceFieldIndexes().get(0));
    assertEquals(List.of(1), columnsStarBinding.getSourceFieldIndexes().get(1));

    SemanticException explicit =
        assertThrows(
            SemanticException.class,
            () ->
                analyzeSQL(
                    "UNPIVOT (SELECT * FROM table1 x JOIN table1 y ON x.tag1 = y.tag1) "
                        + "ON s1 INTO NAME metric VALUE val",
                    TEST_MATADATA,
                    QUERY_CONTEXT));
    assertEquals("UNPIVOT source column is ambiguous: s1", explicit.getMessage());
  }

  public static Analysis analyzeSQL(String sql, Metadata metadata, final MPPQueryContext context) {
    SqlParser sqlParser = new SqlParser();
    Statement statement =
        sqlParser.createStatement(
            sql, ZoneId.systemDefault(), new InternalClientSession("testClient"));
    SessionInfo session =
        new SessionInfo(0, "test", ZoneId.systemDefault(), "testdb", SqlDialect.TABLE);
    return analyzeStatement(statement, metadata, context, sqlParser, session);
  }

  public static Analysis analyzeStatement(
      final Statement statement,
      final Metadata metadata,
      final MPPQueryContext context,
      final SqlParser sqlParser,
      final SessionInfo session) {
    try {
      final StatementAnalyzerFactory statementAnalyzerFactory =
          new StatementAnalyzerFactory(
              metadata, sqlParser, nopAccessControl, new InternalTypeManager());

      Analyzer analyzer =
          new Analyzer(
              context,
              session,
              statementAnalyzerFactory,
              Collections.emptyList(),
              Collections.emptyMap(),
              new StatementRewriteFactory().getStatementRewrite(),
              NOOP);
      return analyzer.analyze(statement);
    } catch (final Exception e) {
      throw e;
    }
  }

  public static Analysis analyzeStatementWithException(
      final Statement statement,
      final Metadata metadata,
      final MPPQueryContext context,
      final SqlParser sqlParser,
      final SessionInfo session) {
    final StatementAnalyzerFactory statementAnalyzerFactory =
        new StatementAnalyzerFactory(
            metadata, sqlParser, nopAccessControl, new InternalTypeManager());
    Analyzer analyzer =
        new Analyzer(
            context,
            session,
            statementAnalyzerFactory,
            Collections.emptyList(),
            Collections.emptyMap(),
            new StatementRewriteFactory().getStatementRewrite(),
            NOOP);
    return analyzer.analyze(statement);
  }
}
