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

package org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TSeriesPartitionSlot;
import org.apache.iotdb.commons.partition.SchemaPartition;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.FilterNode;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InListExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IsNullPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LogicalExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NullLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.StringLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.commons.schema.filter.SchemaFilter;
import org.apache.iotdb.commons.schema.filter.impl.DeviceFilterUtil;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.AttributeColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TagColumnSchema;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.warnings.WarningCollector;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.Analysis;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.DeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.Metadata;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.queryengine.plan.relational.planner.SymbolAllocator;
import org.apache.iotdb.db.queryengine.plan.relational.planner.TableLogicalPlanner;
import org.apache.iotdb.db.queryengine.plan.relational.planner.distribute.TableDistributedPlanGenerator;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableDeviceFetchNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableDeviceQueryScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowDevice;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.db.schemaengine.table.ITableCache;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.SESSION_INFO;
import static org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.TableDeviceSchemaFetcher.convertTagValuesToDeviceID;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.ir.IrUtils.and;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.ir.IrUtils.or;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class SchemaPredicateUtilTest {

  private static final String[] PREFIX = new String[] {"root", "db", "table"};

  private static int previousDataNodeId;

  @BeforeClass
  public static void setUpDataNodeId() {
    previousDataNodeId = IoTDBDescriptor.getInstance().getConfig().getDataNodeId();
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(0);
  }

  @AfterClass
  public static void restoreDataNodeId() {
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(previousDataNodeId);
  }

  @Test
  public void testCompactExpandedNonLeadingInAndOr() {
    final TsTable table = createTable();

    final AtomicBoolean inMayContainDuplicate = new AtomicBoolean(false);
    final List<PartialPath> inPatterns =
        convertToDevicePatterns(
            table,
            new InPredicate(
                new SymbolReference("cardno"),
                new InListExpression(
                    Arrays.asList(new StringLiteral("card1"), new StringLiteral("card2")))),
            inMayContainDuplicate);
    Assert.assertFalse(inMayContainDuplicate.get());
    Assert.assertEquals(1, inPatterns.size());

    final AtomicBoolean orMayContainDuplicate = new AtomicBoolean(false);
    final List<PartialPath> orPatterns =
        convertToDevicePatterns(
            table,
            new LogicalExpression(
                LogicalExpression.Operator.OR,
                Arrays.asList(equal("cardno", "card1"), equal("cardno", "card2"))),
            orMayContainDuplicate);
    Assert.assertTrue(orMayContainDuplicate.get());
    Assert.assertEquals(1, orPatterns.size());
  }

  @Test
  public void testKeepExpandedLeadingIn() {
    final TsTable table = createTable();
    final List<PartialPath> patterns =
        convertToDevicePatterns(
            table,
            new InPredicate(
                new SymbolReference("meterinfoid"),
                new InListExpression(
                    Arrays.asList(new StringLiteral("meter1"), new StringLiteral("meter2")))),
            new AtomicBoolean(false));

    Assert.assertEquals(2, patterns.size());
    Assert.assertEquals("root.db.table.meter1.*", patterns.get(0).getFullPath());
    Assert.assertEquals("root.db.table.meter2.*", patterns.get(1).getFullPath());
  }

  @Test
  public void testExactTagDisjunctionWithCommonTag() {
    final TsTable table = createTable();
    table.addColumnSchema(new TagColumnSchema("tenant", TSDataType.STRING));
    final Expression first = and(equal("meterinfoid", "m1"), equal("cardno", "c1"));
    final Expression second = and(equal("cardno", "c2"), equal("meterinfoid", "m2"));
    final Expression repeated = and(equal("cardno", "c1"), equal("meterinfoid", "m1"));
    final List<Expression> predicates =
        Arrays.asList(equal("tenant", "t"), or(first, second, repeated));
    final String database = "exact_tag_disjunction";
    final IDeviceID firstId =
        convertTagValuesToDeviceID(table.getTableName(), new String[] {"m1", "c1", "t"});
    final IDeviceID secondId =
        convertTagValuesToDeviceID(table.getTableName(), new String[] {"m2", "c2", "t"});
    final ITableCache tables = DataNodeTableCache.getInstance();
    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    tables.preUpdateTable(database, table, null);
    tables.commitUpdateTable(database, table.getTableName(), null, null);
    try {
      final List<DeviceEntry> hits = new ArrayList<>();
      ShowDevice statement = new ShowDevice(database, table.getTableName());
      Assert.assertTrue(parseDeviceFilters(table, predicates, statement, hits));
      Assert.assertNull(statement.getTagFuzzyPredicate());
      Assert.assertEquals(Arrays.asList(firstId, secondId), statement.getPartitionKeyList());

      cache.putAttributes(database, firstId, Collections.emptyMap());
      statement = new ShowDevice(database, table.getTableName());
      Assert.assertTrue(parseDeviceFilters(table, predicates, statement, hits));
      Assert.assertEquals(Collections.singletonList(secondId), statement.getPartitionKeyList());
      Assert.assertEquals(1, hits.size());
      Assert.assertEquals(firstId, hits.get(0).getDeviceID());

      hits.clear();
      cache.putAttributes(database, secondId, Collections.emptyMap());
      Assert.assertFalse(
          parseDeviceFilters(
              table, predicates, new ShowDevice(database, table.getTableName()), hits));
      Assert.assertEquals(2, hits.size());
    } finally {
      cache.invalidate(database);
      tables.invalid(database);
    }
  }

  @Test
  public void testExactTagDisjunctionWithNullTag() {
    final TsTable table = createTable();
    final Expression first =
        and(equal("meterinfoid", "m1"), new IsNullPredicate(new SymbolReference("cardno")));
    final Expression second =
        and(
            equal("cardno", "c2"),
            new ComparisonExpression(
                ComparisonExpression.Operator.EQUAL,
                new StringLiteral("m2"),
                new SymbolReference("meterinfoid")));
    final ShowDevice statement = new ShowDevice("nullable_tag_disjunction", table.getTableName());
    Assert.assertTrue(
        parseDeviceFilters(
            table, Collections.singletonList(or(first, second)), statement, new ArrayList<>()));
    Assert.assertNull(statement.getTagFuzzyPredicate());
    Assert.assertEquals(
        Arrays.asList(
            convertTagValuesToDeviceID(table.getTableName(), new String[] {"m1", null}),
            convertTagValuesToDeviceID(table.getTableName(), new String[] {"m2", "c2"})),
        statement.getPartitionKeyList());
  }

  @Test
  public void testMixedDisjunctionKeepsFuzzyPredicate() {
    final TsTable table = createTable();
    table.addColumnSchema(new AttributeColumnSchema("label", TSDataType.STRING));
    final Expression exact = and(equal("meterinfoid", "m1"), equal("cardno", "c1"));
    for (final Expression other :
        Arrays.asList(
            equal("meterinfoid", "m2"),
            and(equal("meterinfoid", "m2"), equal("cardno", "c2"), equal("cardno", "conflict")),
            and(equal("meterinfoid", "m2"), new IsNullPredicate(new StringLiteral("c2"))),
            and(equal("meterinfoid", "m2"), equal("label", "c2")),
            and(
                equal("meterinfoid", "m2"),
                new ComparisonExpression(
                    ComparisonExpression.Operator.EQUAL,
                    new SymbolReference("cardno"),
                    new NullLiteral())))) {
      final Expression predicate = or(exact, other);
      final ShowDevice statement = new ShowDevice("mixed_tag_disjunction", table.getTableName());
      Assert.assertTrue(
          parseDeviceFilters(
              table, Collections.singletonList(predicate), statement, new ArrayList<>()));
      Assert.assertSame(predicate, statement.getTagFuzzyPredicate());
      Assert.assertNull(statement.getPartitionKeyList());
    }
  }

  @Test
  public void testCompactMissingTagKeysAcrossRegions() {
    final String database = "compact_missing_devices";
    final TsTable table = new TsTable("meters");
    for (String tag : List.of("tenant", "gateway", "meter")) {
      table.addColumnSchema(new TagColumnSchema(tag, TSDataType.STRING));
    }
    table.addColumnSchema(new AttributeColumnSchema("label", TSDataType.STRING));
    final ITableCache tables = DataNodeTableCache.getInstance();
    tables.preUpdateTable(database, table, null);
    tables.commitUpdateTable(database, table.getTableName(), null, null);
    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    try {
      List<Expression> arms = new ArrayList<>();
      List<IDeviceID> keys = new ArrayList<>();
      for (int i = 0; i < 4; i++) {
        arms.add(and(equal("gateway", "g" + i), equal("meter", "m" + i)));
        keys.add(convertTagValuesToDeviceID("meters", new String[] {"north", "g" + i, "m" + i}));
      }
      List<Expression> predicates = List.of(equal("tenant", "north"), or(arms));
      cache.putAttributes(database, keys.get(0), Map.of());
      List<DeviceEntry> hits = new ArrayList<>();
      ShowDevice statement = new ShowDevice(database, "meters");
      Assert.assertTrue(parseDeviceFilters(table, predicates, statement, hits));
      Assert.assertEquals(
          List.of(keys.get(0)),
          hits.stream().map(DeviceEntry::getDeviceID).collect(Collectors.toList()));
      Assert.assertEquals(keys.subList(1, 4), statement.getPartitionKeyList());
      Assert.assertEquals(or(arms.subList(1, 4)), statement.getTagFuzzyPredicate());
      Assert.assertEquals(1, statement.getTagDeterminedFilterList().size());
      statement.setColumnHeaderList();
      Assert.assertEquals(3, statement.getColumnHeaderList().size());

      TRegionReplicaSet region1 =
          new TRegionReplicaSet()
              .setRegionId(new TConsensusGroupId(TConsensusGroupType.SchemaRegion, 10));
      TRegionReplicaSet region2 =
          new TRegionReplicaSet()
              .setRegionId(new TConsensusGroupId(TConsensusGroupType.SchemaRegion, 20));
      SchemaPartition partition = mock(SchemaPartition.class);
      when(partition.getSchemaPartitionMap())
          .thenReturn(
              Map.of(
                  database,
                  Map.of(
                      new TSeriesPartitionSlot(1), region1, new TSeriesPartitionSlot(2), region2)));
      when(partition.getSchemaRegionReplicaSet(database, keys.get(1))).thenReturn(region1);
      when(partition.getSchemaRegionReplicaSet(database, keys.get(2))).thenReturn(region2);
      when(partition.getSchemaRegionReplicaSet(database, keys.get(3))).thenReturn(region1);
      Metadata metadata = mock(Metadata.class);
      when(metadata.getSchemaPartition(database, statement.getPartitionKeyList()))
          .thenReturn(partition);
      MPPQueryContext context = new MPPQueryContext(new QueryId("compact_device_test"));
      SymbolAllocator symbols = new SymbolAllocator();
      TableLogicalPlanner planner =
          new TableLogicalPlanner(
              context, metadata, SESSION_INFO, symbols, WarningCollector.NOOP, List.of());
      Analysis analysis = new Analysis(statement, Map.of());
      PlanNode logical = planner.plan(analysis).getRootNode();
      List<PlanNode> distributed =
          logical.accept(
              new TableDistributedPlanGenerator(context, analysis, symbols, null),
              new TableDistributedPlanGenerator.PlanContext());
      Assert.assertEquals(2, distributed.size());
      Map<TRegionReplicaSet, Expression> expected =
          Map.of(region1, or(arms.get(1), arms.get(3)), region2, arms.get(2));
      for (PlanNode node : distributed) {
        FilterNode filter = (FilterNode) node;
        TableDeviceQueryScanNode scan = (TableDeviceQueryScanNode) filter.getChild();
        Assert.assertEquals(expected.get(scan.getRegionReplicaSet()), filter.getPredicate());
        Assert.assertEquals(
            statement.getTagDeterminedFilterList(), scan.getTagDeterminedFilterList());
      }

      cache.putAttributes(database, keys.get(1), Map.of());
      cache.putAttributes(database, keys.get(3), Map.of());
      statement = new ShowDevice(database, "meters");
      hits.clear();
      Assert.assertTrue(parseDeviceFilters(table, predicates, statement, hits));
      Assert.assertEquals(3, hits.size());
      Assert.assertEquals(List.of(keys.get(2)), statement.getPartitionKeyList());
      statement.setColumnHeaderList();
      when(metadata.getSchemaPartition(database, statement.getPartitionKeyList()))
          .thenReturn(partition);
      TableDeviceFetchNode fetch =
          (TableDeviceFetchNode) planner.plan(new Analysis(statement, Map.of())).getRootNode();
      Assert.assertEquals(1, fetch.getDeviceIdList().size());
      Assert.assertArrayEquals(new Object[] {"north", "g2", "m2"}, fetch.getDeviceIdList().get(0));
    } finally {
      cache.invalidate(database);
      tables.invalid(database);
    }
  }

  @Test
  public void testIncompleteKeyAtEitherEndOfLargeDisjunction() {
    TsTable table = createTable();
    List<Expression> arms = new ArrayList<>();
    for (int i = 0; i < 492; i++) {
      arms.add(and(equal("meterinfoid", "m" + i), equal("cardno", "c" + i)));
    }
    for (int index : List.of(0, arms.size() - 1)) {
      Expression original = arms.set(index, equal("cardno", "only"));
      Expression predicate = or(arms);
      ShowDevice statement = new ShowDevice("incomplete_keys", table.getTableName());
      List<DeviceEntry> hits = new ArrayList<>();
      Assert.assertTrue(parseDeviceFilters(table, List.of(predicate), statement, hits));
      Assert.assertSame(predicate, statement.getTagFuzzyPredicate());
      Assert.assertNull(statement.getPartitionKeyList());
      Assert.assertTrue(hits.isEmpty());
      arms.set(index, original);
    }
  }

  private static boolean parseDeviceFilters(
      final TsTable table,
      final List<Expression> predicates,
      final ShowDevice statement,
      final List<DeviceEntry> hits) {
    return TableDeviceSchemaFetcher.getInstance()
        .parseFilter4TraverseDevice(
            table,
            predicates,
            statement,
            Collections.singletonMap(statement.getDatabase(), hits),
            Collections.emptyList(),
            new DeviceEntryFetchContext(null, null),
            false);
  }

  private static List<PartialPath> convertToDevicePatterns(
      final TsTable table,
      final Expression expression,
      final AtomicBoolean mayContainDuplicateDevice) {
    final List<Map<Integer, List<SchemaFilter>>> filterMaps =
        SchemaPredicateUtil.convertTagPredicateToOrConcatList(
            Collections.singletonList(expression), table, mayContainDuplicateDevice);
    Assert.assertEquals(2, filterMaps.size());

    final List<List<SchemaFilter>> filterBranches = new ArrayList<>(filterMaps.size());
    for (final Map<Integer, List<SchemaFilter>> filterMap : filterMaps) {
      final List<SchemaFilter> branch = new ArrayList<>();
      filterMap.values().forEach(branch::addAll);
      filterBranches.add(branch);
    }
    return DeviceFilterUtil.convertToDevicePattern(
        PREFIX, table.getTagNum(), filterBranches, false);
  }

  private static ComparisonExpression equal(final String column, final String value) {
    return new ComparisonExpression(
        ComparisonExpression.Operator.EQUAL, new SymbolReference(column), new StringLiteral(value));
  }

  private static TsTable createTable() {
    final TsTable table = new TsTable("table");
    table.addColumnSchema(new TagColumnSchema("meterinfoid", TSDataType.STRING));
    table.addColumnSchema(new TagColumnSchema("cardno", TSDataType.STRING));
    return table;
  }
}
