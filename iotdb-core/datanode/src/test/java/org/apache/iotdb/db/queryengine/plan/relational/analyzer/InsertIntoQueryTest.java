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

import org.apache.iotdb.calc.execution.operator.Operator;
import org.apache.iotdb.calc.plan.planner.memory.MemoryReservationManager;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ColumnSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.TableSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.LimitNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.OutputNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ProjectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.StreamSortNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TopKNode;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.commons.queryengine.utils.TimestampPrecisionUtils;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.PlanFragmentId;
import org.apache.iotdb.db.queryengine.execution.fragment.DataNodeQueryContext;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceStateMachine;
import org.apache.iotdb.db.queryengine.execution.operator.process.TableIntoOperator;
import org.apache.iotdb.db.queryengine.plan.analyze.TypeProvider;
import org.apache.iotdb.db.queryengine.plan.planner.DataNodeTableOperatorGenerator;
import org.apache.iotdb.db.queryengine.plan.planner.LocalExecutionPlanContext;
import org.apache.iotdb.db.queryengine.plan.planner.plan.DistributedQueryPlan;
import org.apache.iotdb.db.queryengine.plan.planner.plan.LogicalQueryPlan;
import org.apache.iotdb.db.queryengine.plan.planner.plan.PlanFragment;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.sink.IdentitySinkNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.SymbolAllocator;
import org.apache.iotdb.db.queryengine.plan.relational.planner.TableLogicalPlanner;
import org.apache.iotdb.db.queryengine.plan.relational.planner.distribute.TableDistributedPlanner;
import org.apache.iotdb.db.queryengine.plan.relational.planner.distribute.TableModelTypeProviderExtractor;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.DeviceTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.ExchangeNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.IntoNode;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.IntColumn;
import org.apache.tsfile.read.common.block.column.LongColumn;
import org.apache.tsfile.read.common.block.column.NullColumn;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.type.DateType;
import org.apache.tsfile.read.common.type.IntType;
import org.apache.tsfile.read.common.type.LongType;
import org.apache.tsfile.read.common.type.StringType;
import org.apache.tsfile.read.common.type.TimestampType;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.TypeFactory;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.AnalyzerTest.analyzeSQL;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.MockTableModelDataPartition.DEVICES_REGION_GROUP;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.DEFAULT_WARNING;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.QUERY_CONTEXT;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.QUERY_ID;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.SESSION_INFO;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.TEST_MATADATA;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.assertTableScan;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.getChildrenNode;
import static org.apache.iotdb.db.queryengine.plan.statement.component.Ordering.ASC;
import static org.apache.iotdb.db.queryengine.plan.statement.component.Ordering.DESC;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class InsertIntoQueryTest {
  String sql;
  Analysis analysis;
  LogicalQueryPlan logicalQueryPlan;
  PlanNode logicalPlanNode;
  OutputNode outputNode;
  IntoNode intoNode;
  DeviceTableScanNode deviceTableScanNode;
  TableDistributedPlanner distributionPlanner;
  DistributedQueryPlan distributedQueryPlan;

  @BeforeClass
  public static void setUp() {
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(1);
  }

  @Test
  public void simpleInsertIntoQuery() {
    sql =
        "INSERT INTO testdb.table3 SELECT * FROM testdb.table2 order by tag2 desc, time desc limit 10";
    analysis = analyzeSQL(sql, TEST_MATADATA, QUERY_CONTEXT);
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    logicalQueryPlan =
        new TableLogicalPlanner(
                QUERY_CONTEXT, TEST_MATADATA, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
            .plan(analysis);
    logicalPlanNode = logicalQueryPlan.getRootNode();

    // LogicalPlan: `Output-Into-Limit-StreamSort-TableScan
    assertTrue(logicalPlanNode instanceof OutputNode);
    assertTrue(getChildrenNode(logicalPlanNode, 1) instanceof IntoNode);
    intoNode = (IntoNode) getChildrenNode(logicalPlanNode, 1);
    assertEquals(10, intoNode.getColumns().size());
    assertEquals(1, intoNode.getOutputSymbols().size());
    assertEquals("testdb", intoNode.getDatabase());
    assertEquals("table3", intoNode.getTable());
    assertTrue(getChildrenNode(logicalPlanNode, 2) instanceof LimitNode);
    assertTrue(getChildrenNode(logicalPlanNode, 3) instanceof StreamSortNode);
    assertTrue(getChildrenNode(logicalPlanNode, 4) instanceof DeviceTableScanNode);
    deviceTableScanNode = (DeviceTableScanNode) getChildrenNode(logicalPlanNode, 4);
    assertEquals("testdb.table2", deviceTableScanNode.getQualifiedObjectName().toString());
    assertEquals(10, deviceTableScanNode.getAssignments().size());
    assertEquals(6, deviceTableScanNode.getDeviceEntries().size());
    assertEquals(5, deviceTableScanNode.getTagAndAttributeIndexMap().size());
    assertEquals(ASC, deviceTableScanNode.getScanOrder());
    assertEquals(10, deviceTableScanNode.getPushDownLimit());
    assertEquals(0, deviceTableScanNode.getPushDownOffset());
    assertTrue(deviceTableScanNode.isPushLimitToEachDevice());

    // DistributePlan: optimize `Output-Into-TopK-Exchange-Limit-StreamPort-TableScan`
    distributionPlanner =
        new TableDistributedPlanner(
            analysis, symbolAllocator, logicalQueryPlan, TEST_MATADATA, null);
    distributedQueryPlan = distributionPlanner.plan();
    assertEquals(4, distributedQueryPlan.getFragments().size());
    IdentitySinkNode identitySinkNode =
        (IdentitySinkNode) distributedQueryPlan.getFragments().get(0).getPlanNodeTree();
    outputNode = (OutputNode) getChildrenNode(identitySinkNode, 1);
    assertTrue(getChildrenNode(outputNode, 1) instanceof IntoNode);
    assertTrue(getChildrenNode(outputNode, 2) instanceof TopKNode);
    TopKNode topKNode = (TopKNode) getChildrenNode(outputNode, 2);
    assertTrue(topKNode.getChildren().get(0) instanceof ExchangeNode);
    assertTrue(topKNode.getChildren().get(1) instanceof ExchangeNode);
    assertTrue(topKNode.getChildren().get(2) instanceof ExchangeNode);

    for (int i = 1; i <= 3; i++) {
      PlanNode rootOfFI = distributedQueryPlan.getFragments().get(i).getPlanNodeTree();
      assertTrue(rootOfFI instanceof IdentitySinkNode);
      assertTrue(getChildrenNode(rootOfFI, 1) instanceof LimitNode);
      assertTrue(getChildrenNode(rootOfFI, 2) instanceof StreamSortNode);
      assertTrue(getChildrenNode(rootOfFI, 3) instanceof DeviceTableScanNode);
      deviceTableScanNode = (DeviceTableScanNode) getChildrenNode(rootOfFI, 3);
      assertTableScan(deviceTableScanNode, DEVICES_REGION_GROUP.get(i - 1), DESC, 10, 0, true, "");
    }
  }

  @Test
  public void compatibleInsertTypesAreAcceptedWithoutCast() {
    TestMetadata metadata = metadataForInsert(TSDataType.INT32, TSDataType.INT64);
    String insertSql = "INSERT INTO testdb.compat_target SELECT * FROM testdb.compat_source";

    Analysis compatibleAnalysis = analyzeSQL(insertSql, metadata, QUERY_CONTEXT);
    assertNotNull(compatibleAnalysis.getInsert());

    SymbolAllocator symbolAllocator = new SymbolAllocator();
    LogicalQueryPlan compatiblePlan =
        new TableLogicalPlanner(
                QUERY_CONTEXT, metadata, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
            .plan(compatibleAnalysis);
    PlanNode inputNode = getChildrenNode(compatiblePlan.getRootNode(), 2);
    if (inputNode instanceof ProjectNode) {
      assertTrue(
          ((ProjectNode) inputNode)
              .getAssignments().getMap().values().stream()
                  .allMatch(SymbolReference.class::isInstance));
    } else {
      assertTrue(inputNode instanceof DeviceTableScanNode);
    }
  }

  @Test
  public void incompatibleInsertTypesAreRejected() {
    assertIncompatibleInsert(TSDataType.FLOAT, TSDataType.INT64);
    assertIncompatibleInsert(TSDataType.DATE, TSDataType.INT32);
    assertIncompatibleInsert(TSDataType.INT32, TSDataType.DATE);
  }

  @Test
  public void lossyNumericPromotionsAreAcceptedWithoutCast() {
    TSDataType[][] pairs = {
      {TSDataType.INT64, TSDataType.DOUBLE},
      {TSDataType.TIMESTAMP, TSDataType.DOUBLE},
      {TSDataType.INT32, TSDataType.FLOAT},
    };
    String insertSql = "INSERT INTO testdb.compat_target SELECT * FROM testdb.compat_source";
    for (TSDataType[] pair : pairs) {
      TSDataType sourceType = pair[0];
      TSDataType targetType = pair[1];
      TestMetadata metadata = metadataForInsert(sourceType, targetType);
      MPPQueryContext localQueryContext =
          new MPPQueryContext(insertSql, QUERY_ID, SESSION_INFO, null, null);
      Analysis localAnalysis = analyzeSQL(insertSql, metadata, localQueryContext);
      assertNotNull(localAnalysis.getInsert());

      SymbolAllocator symbolAllocator = new SymbolAllocator();
      LogicalQueryPlan plan =
          new TableLogicalPlanner(
                  localQueryContext, metadata, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
              .plan(localAnalysis);
      IntoNode plannedInto = (IntoNode) getChildrenNode(plan.getRootNode(), 1);
      Symbol valueInputSymbol = plannedInto.getNeededInputColumnNames().get(1);
      assertEquals(TypeFactory.getType(targetType), plannedInto.getColumns().get(1).getType());
      assertEquals(
          TypeFactory.getType(sourceType),
          symbolAllocator.getTypes().getTableModelType(valueInputSymbol));
    }
  }

  @Test
  public void blobPromotionToTagColumnIsRejectedWhileFieldIsAllowed() {
    TableSchema blobSource =
        new TableSchema(
            "blob_source",
            Arrays.asList(
                new ColumnSchema(
                    "time",
                    TypeFactory.getType(TSDataType.TIMESTAMP),
                    false,
                    TsTableColumnCategory.TIME),
                new ColumnSchema(
                    "raw_blob",
                    TypeFactory.getType(TSDataType.BLOB),
                    false,
                    TsTableColumnCategory.FIELD),
                new ColumnSchema(
                    "val",
                    TypeFactory.getType(TSDataType.INT32),
                    false,
                    TsTableColumnCategory.FIELD)));
    TableSchema blobTagTarget =
        new TableSchema(
            "blob_tag_target",
            Arrays.asList(
                new ColumnSchema(
                    "time",
                    TypeFactory.getType(TSDataType.TIMESTAMP),
                    false,
                    TsTableColumnCategory.TIME),
                new ColumnSchema("tag_id", StringType.STRING, false, TsTableColumnCategory.TAG),
                new ColumnSchema(
                    "val",
                    TypeFactory.getType(TSDataType.INT32),
                    false,
                    TsTableColumnCategory.FIELD)));
    TableSchema blobFieldTarget =
        new TableSchema(
            "blob_field_target",
            Arrays.asList(
                new ColumnSchema(
                    "time",
                    TypeFactory.getType(TSDataType.TIMESTAMP),
                    false,
                    TsTableColumnCategory.TIME),
                new ColumnSchema(
                    "str_field", StringType.STRING, false, TsTableColumnCategory.FIELD)));

    TestMetadata metadata =
        new TestMetadata() {
          @Override
          public boolean tableExists(QualifiedObjectName name) {
            String objectName = name.getObjectName();
            return objectName.equalsIgnoreCase("blob_source")
                || objectName.equalsIgnoreCase("blob_tag_target")
                || objectName.equalsIgnoreCase("blob_field_target")
                || super.tableExists(name);
          }

          @Override
          public Optional<TableSchema> getTableSchema(
              SessionInfo session, QualifiedObjectName name) {
            if (name.getObjectName().equalsIgnoreCase("blob_source")) {
              return Optional.of(blobSource);
            }
            if (name.getObjectName().equalsIgnoreCase("blob_tag_target")) {
              return Optional.of(blobTagTarget);
            }
            if (name.getObjectName().equalsIgnoreCase("blob_field_target")) {
              return Optional.of(blobFieldTarget);
            }
            return super.getTableSchema(session, name);
          }
        };

    SemanticException exception =
        assertThrows(
            SemanticException.class,
            () ->
                analyzeSQL(
                    "INSERT INTO testdb.blob_tag_target(time, tag_id, val) SELECT time, raw_blob, val FROM testdb.blob_source",
                    metadata,
                    QUERY_CONTEXT));
    assertTrue(
        exception.getMessage(),
        exception.getMessage().contains("Insert query has mismatched column types"));

    Analysis fieldAnalysis =
        analyzeSQL(
            "INSERT INTO testdb.blob_field_target(time, str_field) SELECT time, raw_blob FROM testdb.blob_source",
            metadata,
            QUERY_CONTEXT);
    assertNotNull(fieldAnalysis.getInsert());
  }

  @Test
  public void logicalDateTypeIsPreservedThroughIntoPlanning() {
    TestMetadata metadata = metadataForInsert(TSDataType.DATE, TSDataType.STRING);
    for (String insertSql :
        Arrays.asList(
            "INSERT INTO testdb.compat_target SELECT time, value FROM testdb.compat_source",
            "INSERT INTO testdb.compat_target SELECT time, CAST('2024-01-01' AS DATE) FROM testdb.compat_source")) {
      MPPQueryContext localQueryContext =
          new MPPQueryContext(insertSql, QUERY_ID, SESSION_INFO, null, null);
      Analysis localAnalysis = analyzeSQL(insertSql, metadata, localQueryContext);
      SymbolAllocator symbolAllocator = new SymbolAllocator();
      LogicalQueryPlan plan =
          new TableLogicalPlanner(
                  localQueryContext, metadata, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
              .plan(localAnalysis);

      IntoNode plannedInto = (IntoNode) getChildrenNode(plan.getRootNode(), 1);
      Symbol valueInputSymbol = plannedInto.getNeededInputColumnNames().get(1);
      assertEquals(StringType.STRING, plannedInto.getColumns().get(1).getType());
      assertEquals(DateType.DATE, symbolAllocator.getTypes().getTableModelType(valueInputSymbol));

      DistributedQueryPlan distributedPlan =
          new TableDistributedPlanner(localAnalysis, symbolAllocator, plan, metadata, null).plan();
      int verifiedIntoFragments = 0;
      for (PlanFragment fragment : distributedPlan.getFragments()) {
        PlanNode fragmentTree = fragment.getPlanNodeTree();
        IntoNode distributedInto = findIntoNode(fragmentTree);
        if (distributedInto != null) {
          TypeProvider extractedTypes =
              TableModelTypeProviderExtractor.extractor(
                  fragmentTree, localQueryContext.getTypeProvider());
          assertEquals(
              DateType.DATE,
              extractedTypes.getTableModelType(distributedInto.getNeededInputColumnNames().get(1)));
          verifiedIntoFragments++;
        }
      }
      assertTrue(verifiedIntoFragments > 0);
    }
  }

  private static IntoNode findIntoNode(PlanNode node) {
    if (node instanceof IntoNode) {
      return (IntoNode) node;
    }
    for (PlanNode child : node.getChildren()) {
      IntoNode found = findIntoNode(child);
      if (found != null) {
        return found;
      }
    }
    return null;
  }

  @Test
  public void sharedSourceChannelPlansAndBuildsIntoOperator() {
    TestMetadata metadata = metadataForDuplicateTargets();
    for (String insertSql :
        Arrays.asList(
            "INSERT INTO testdb.dup_target SELECT time, value, value FROM testdb.compat_source",
            "INSERT INTO testdb.dup_target SELECT value, value, value FROM testdb.compat_source")) {
      MPPQueryContext localQueryContext =
          new MPPQueryContext(insertSql, QUERY_ID, SESSION_INFO, null, null);
      Analysis localAnalysis = analyzeSQL(insertSql, metadata, localQueryContext);
      SymbolAllocator symbolAllocator = new SymbolAllocator();
      LogicalQueryPlan plan =
          new TableLogicalPlanner(
                  localQueryContext, metadata, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
              .plan(localAnalysis);

      IntoNode plannedInto = (IntoNode) getChildrenNode(plan.getRootNode(), 1);
      assertEquals(3, plannedInto.getColumns().size());
      assertEquals(3, plannedInto.getNeededInputColumnNames().size());

      TypeProvider typeProvider = new TypeProvider();
      symbolAllocator.getTypes().allTableModelTypes().forEach(typeProvider::putTableModelType);

      PlanNode mockChild = mock(PlanNode.class);
      when(mockChild.getOutputSymbols()).thenReturn(plannedInto.getChild().getOutputSymbols());
      doReturn(mock(Operator.class)).when(mockChild).accept(any(), any());
      IntoNode operatorInto =
          new IntoNode(
              plannedInto.getPlanNodeId(),
              mockChild,
              plannedInto.getDatabase(),
              plannedInto.getTable(),
              plannedInto.getColumns(),
              plannedInto.getNeededInputColumnNames(),
              plannedInto.getRowCountSymbol());

      FragmentInstanceContext fragmentContext =
          FragmentInstanceContext.createFragmentInstanceContext(
              new FragmentInstanceId(new PlanFragmentId(QUERY_ID, 0), "0"),
              mock(FragmentInstanceStateMachine.class),
              mock(MemoryReservationManager.class));
      LocalExecutionPlanContext executionContext =
          new LocalExecutionPlanContext(typeProvider, fragmentContext, (DataNodeQueryContext) null);

      Operator operator =
          new DataNodeTableOperatorGenerator(metadata).visitInto(operatorInto, executionContext);
      assertTrue(operator instanceof TableIntoOperator);
    }
  }

  @Test
  public void timeSourceLogicalTypeIsPreservedAndControlsIntoOperatorPrecisionCheck()
      throws Exception {
    TableSchema timeTypeSrc =
        new TableSchema(
            "time_type_src",
            Arrays.asList(
                new ColumnSchema(
                    "time", TimestampType.TIMESTAMP, false, TsTableColumnCategory.TIME),
                new ColumnSchema("tick", IntType.INT32, false, TsTableColumnCategory.FIELD),
                new ColumnSchema("micro_tick", LongType.INT64, false, TsTableColumnCategory.FIELD),
                new ColumnSchema("v", IntType.INT32, false, TsTableColumnCategory.FIELD)));
    TableSchema timeTypeDst =
        new TableSchema(
            "time_type_dst",
            Arrays.asList(
                new ColumnSchema(
                    "time", TimestampType.TIMESTAMP, false, TsTableColumnCategory.TIME),
                new ColumnSchema("v", IntType.INT32, false, TsTableColumnCategory.FIELD)));

    TestMetadata metadata =
        new TestMetadata() {
          @Override
          public boolean tableExists(QualifiedObjectName name) {
            String objectName = name.getObjectName();
            return objectName.equalsIgnoreCase("time_type_src")
                || objectName.equalsIgnoreCase("time_type_dst")
                || super.tableExists(name);
          }

          @Override
          public Optional<TableSchema> getTableSchema(
              SessionInfo session, QualifiedObjectName name) {
            if (name.getObjectName().equalsIgnoreCase("time_type_src")) {
              return Optional.of(timeTypeSrc);
            }
            if (name.getObjectName().equalsIgnoreCase("time_type_dst")) {
              return Optional.of(timeTypeDst);
            }
            return super.getTableSchema(session, name);
          }
        };

    List<String> sqls =
        Arrays.asList(
            "INSERT INTO testdb.time_type_dst(time, v) SELECT time, v FROM testdb.time_type_src",
            "INSERT INTO testdb.time_type_dst(time, v) SELECT tick, v FROM testdb.time_type_src",
            "INSERT INTO testdb.time_type_dst(time, v) SELECT micro_tick, v FROM testdb.time_type_src");
    List<Type> expectedTypes =
        Arrays.asList(TimestampType.TIMESTAMP, IntType.INT32, LongType.INT64);

    String previousPrecision = TimestampPrecisionUtils.TIMESTAMP_PRECISION;
    boolean previousCheckEnabled =
        CommonDescriptor.getInstance().getConfig().isTimestampPrecisionCheckEnabled();
    TimestampPrecisionUtils.TIMESTAMP_PRECISION = "ms";
    CommonDescriptor.getInstance().getConfig().setTimestampPrecisionCheckEnabled(true);
    try {
      for (int i = 0; i < sqls.size(); i++) {
        String insertSql = sqls.get(i);
        Type expectedTimeSourceType = expectedTypes.get(i);
        MPPQueryContext localQueryContext =
            new MPPQueryContext(insertSql, QUERY_ID, SESSION_INFO, null, null);
        Analysis localAnalysis = analyzeSQL(insertSql, metadata, localQueryContext);
        SymbolAllocator symbolAllocator = new SymbolAllocator();
        LogicalQueryPlan plan =
            new TableLogicalPlanner(
                    localQueryContext, metadata, SESSION_INFO, symbolAllocator, DEFAULT_WARNING)
                .plan(localAnalysis);

        IntoNode plannedInto = (IntoNode) getChildrenNode(plan.getRootNode(), 1);
        Symbol timeInputSymbol = plannedInto.getNeededInputColumnNames().get(0);
        assertEquals(
            expectedTimeSourceType, symbolAllocator.getTypes().getTableModelType(timeInputSymbol));

        DistributedQueryPlan distributedPlan =
            new TableDistributedPlanner(localAnalysis, symbolAllocator, plan, metadata, null)
                .plan();
        int verifiedIntoFragments = 0;
        for (PlanFragment fragment : distributedPlan.getFragments()) {
          PlanNode fragmentTree = fragment.getPlanNodeTree();
          IntoNode distributedInto = findIntoNode(fragmentTree);
          if (distributedInto != null) {
            TypeProvider extractedTypes =
                TableModelTypeProviderExtractor.extractor(
                    fragmentTree, localQueryContext.getTypeProvider());
            assertEquals(
                expectedTimeSourceType,
                extractedTypes.getTableModelType(
                    distributedInto.getNeededInputColumnNames().get(0)));
            verifiedIntoFragments++;
          }
        }
        assertTrue(verifiedIntoFragments > 0);

        if (expectedTimeSourceType == TimestampType.TIMESTAMP
            || expectedTimeSourceType == LongType.INT64) {
          Column plainTimeCol =
              new LongColumn(1, Optional.empty(), new long[] {1_700_000_000_000_000L});
          Column rleTimeCol =
              new RunLengthEncodedColumn(
                  new LongColumn(1, Optional.empty(), new long[] {1_700_000_000_000_000L}), 1);
          for (Column timeCol : Arrays.asList(plainTimeCol, rleTimeCol)) {
            TypeProvider typeProvider = new TypeProvider();
            symbolAllocator
                .getTypes()
                .allTableModelTypes()
                .forEach(typeProvider::putTableModelType);

            List<Symbol> childOutputSymbols = plannedInto.getChild().getOutputSymbols();
            int timeIdx =
                childOutputSymbols.indexOf(plannedInto.getNeededInputColumnNames().get(0));
            int valIdx = childOutputSymbols.indexOf(plannedInto.getNeededInputColumnNames().get(1));
            Column[] valueColumns = new Column[childOutputSymbols.size()];
            Arrays.fill(valueColumns, new NullColumn(1));
            valueColumns[timeIdx] = timeCol;
            valueColumns[valIdx] = new IntColumn(1, Optional.empty(), new int[] {42});
            TsBlock inputBlock =
                new TsBlock(
                    new LongColumn(1, Optional.empty(), new long[] {1_700_000_000_000_000L}),
                    valueColumns);

            Operator mockChildOp = mock(Operator.class);
            when(mockChildOp.hasNextWithTimer()).thenReturn(true);
            when(mockChildOp.nextWithTimer()).thenReturn(inputBlock);

            PlanNode mockChild = mock(PlanNode.class);
            when(mockChild.getOutputSymbols()).thenReturn(childOutputSymbols);
            doReturn(mockChildOp).when(mockChild).accept(any(), any());
            IntoNode operatorInto =
                new IntoNode(
                    plannedInto.getPlanNodeId(),
                    mockChild,
                    plannedInto.getDatabase(),
                    plannedInto.getTable(),
                    plannedInto.getColumns(),
                    plannedInto.getNeededInputColumnNames(),
                    plannedInto.getRowCountSymbol());

            FragmentInstanceContext fragmentContext =
                FragmentInstanceContext.createFragmentInstanceContext(
                    new FragmentInstanceId(new PlanFragmentId(QUERY_ID, 0), "0"),
                    mock(FragmentInstanceStateMachine.class),
                    mock(MemoryReservationManager.class));
            LocalExecutionPlanContext executionContext =
                new LocalExecutionPlanContext(
                    typeProvider, fragmentContext, (DataNodeQueryContext) null);

            Operator operator =
                new DataNodeTableOperatorGenerator(metadata)
                    .visitInto(operatorInto, executionContext);
            assertTrue(operator instanceof TableIntoOperator);

            // Call next() at most once so buffered rows (< maxRowNumberInStatement) do not trigger
            // DataNodeInternalClient submission.
            if (expectedTimeSourceType == TimestampType.TIMESTAMP) {
              assertNull(operator.next());
            } else {
              SemanticException ex = assertThrows(SemanticException.class, operator::next);
              assertTrue(ex.getMessage(), ex.getMessage().contains("1700000000000000"));
            }
            verify(mockChildOp).nextWithTimer();
          }
        }
      }
    } finally {
      TimestampPrecisionUtils.TIMESTAMP_PRECISION = previousPrecision;
      CommonDescriptor.getInstance()
          .getConfig()
          .setTimestampPrecisionCheckEnabled(previousCheckEnabled);
    }
  }

  private static TestMetadata metadataForDuplicateTargets() {
    TableSchema dupTarget =
        new TableSchema(
            "dup_target",
            Arrays.asList(
                new ColumnSchema(
                    "time",
                    TypeFactory.getType(TSDataType.TIMESTAMP),
                    false,
                    TsTableColumnCategory.TIME),
                new ColumnSchema("wide", LongType.INT64, false, TsTableColumnCategory.FIELD),
                new ColumnSchema(
                    "formatted", StringType.STRING, false, TsTableColumnCategory.FIELD)));
    return new TestMetadata() {
      @Override
      public boolean tableExists(QualifiedObjectName name) {
        return name.getObjectName().equalsIgnoreCase("compat_source")
            || name.getObjectName().equalsIgnoreCase("dup_target")
            || super.tableExists(name);
      }

      @Override
      public Optional<TableSchema> getTableSchema(SessionInfo session, QualifiedObjectName name) {
        if (name.getObjectName().equalsIgnoreCase("compat_source")) {
          return Optional.of(tableSchema("compat_source", TSDataType.INT32));
        }
        if (name.getObjectName().equalsIgnoreCase("dup_target")) {
          return Optional.of(dupTarget);
        }
        return super.getTableSchema(session, name);
      }
    };
  }

  private static void assertIncompatibleInsert(TSDataType sourceType, TSDataType targetType) {
    TestMetadata metadata = metadataForInsert(sourceType, targetType);
    SemanticException exception =
        assertThrows(
            SemanticException.class,
            () ->
                analyzeSQL(
                    "INSERT INTO testdb.compat_target SELECT * FROM testdb.compat_source",
                    metadata,
                    QUERY_CONTEXT));
    assertTrue(
        exception.getMessage(),
        exception.getMessage().contains("Insert query has mismatched column types"));
  }

  private static TestMetadata metadataForInsert(TSDataType sourceType, TSDataType targetType) {
    return new TestMetadata() {
      @Override
      public boolean tableExists(QualifiedObjectName name) {
        return name.getObjectName().equalsIgnoreCase("compat_source")
            || name.getObjectName().equalsIgnoreCase("compat_target")
            || super.tableExists(name);
      }

      @Override
      public Optional<TableSchema> getTableSchema(SessionInfo session, QualifiedObjectName name) {
        if (name.getObjectName().equalsIgnoreCase("compat_source")) {
          return Optional.of(tableSchema("compat_source", sourceType));
        }
        if (name.getObjectName().equalsIgnoreCase("compat_target")) {
          return Optional.of(tableSchema("compat_target", targetType));
        }
        return super.getTableSchema(session, name);
      }
    };
  }

  private static TableSchema tableSchema(String tableName, TSDataType fieldType) {
    return new TableSchema(
        tableName,
        Arrays.asList(
            new ColumnSchema(
                "time",
                TypeFactory.getType(TSDataType.TIMESTAMP),
                false,
                TsTableColumnCategory.TIME),
            new ColumnSchema(
                "value", TypeFactory.getType(fieldType), false, TsTableColumnCategory.FIELD)));
  }
}
