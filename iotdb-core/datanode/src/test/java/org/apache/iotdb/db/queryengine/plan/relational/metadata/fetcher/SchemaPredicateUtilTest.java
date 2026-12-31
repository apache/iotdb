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

import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.FilterNode;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BetweenPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Identifier;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InListExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IsNotNullPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IsNullPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LikePredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LogicalExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NullLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Row;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement;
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
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestMetadata;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.DeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryDataSet;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryDataSetResult;
import org.apache.iotdb.db.queryengine.plan.relational.planner.ExpressionSymbolInliner;
import org.apache.iotdb.db.queryengine.plan.relational.planner.PlanTester;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.DeviceTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.FetchDevice;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowDevice;
import org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.db.schemaengine.table.ITableCache;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.Binary;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.IOException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.TableDeviceSchemaFetcher.convertTagValuesToDeviceID;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.PlanNodeSearcher.searchFrom;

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
  public void testTupleInReachesDeviceLookupWithoutExpansion() {
    List<Expression> pushed = new ArrayList<>();
    PlanTester tester =
        new PlanTester(
            new TestMetadata() {
              @Override
              public DeviceEntryDataSetResult indexScan(
                  QualifiedObjectName name,
                  List<Expression> expressions,
                  List<String> attributes,
                  List<String> variantColumns,
                  MPPQueryContext context,
                  PlanNodeId planNodeId) {
                pushed.addAll(expressions);
                return super.indexScan(
                    name, List.of(), attributes, variantColumns, context, planNodeId);
              }
            });
    SqlParser parser = new SqlParser();
    // Only a positive conjunct on every TAG can restrict the device lookup.
    for (String predicate :
        List.of(
            "(tag1,tag2) IN (('a','b'))",
            "(tag1,tag2,tag1) IN (('a','b','a'))",
            "(tag1,tag2,attr1) IN (('a','b','c'))",
            "(tag1,tag2,tag3) NOT IN (('a','b','c'))",
            "(tag1,tag2,tag3) IN (('a','b','c')) OR s1 > 1")) {
      PlanNode plan =
          tester.createPlan("select s1 from testdb.table1 where " + predicate).getRootNode();
      Assert.assertTrue(predicate, pushed.isEmpty());
      FilterNode filter = searchFrom(plan).whereIsInstanceOfAny(FilterNode.class).findOnlyElement();
      Assert.assertEquals(
          predicate,
          parser.createExpression(predicate, ZoneId.systemDefault()),
          ExpressionSymbolInliner.inlineSymbols(
              symbol -> new Identifier(symbol.getName()), filter.getPredicate()));
    }

    String query = "select s1 from testdb.table1 t where (t.tag3, t.tag1, t.tag2) in ";
    String first = "('c','a','b')";
    PlanNode root = tester.createPlan(query + "(" + first + ")").getRootNode();
    Assert.assertTrue(searchFrom(root).whereIsInstanceOfAny(DeviceTableScanNode.class).matches());
    Assert.assertFalse(searchFrom(root).whereIsInstanceOfAny(FilterNode.class).matches());
    Assert.assertEquals(1, pushed.size());
    Assert.assertTrue(((InPredicate) pushed.get(0)).getValue() instanceof Row);
    pushed.clear();
    tester.createPlan(
        query + "(" + first + ",('e','a','f')," + first + ") and time > 1 and s1 > 1");
    Assert.assertEquals(1, pushed.size());
    InPredicate tuple = (InPredicate) pushed.get(0);
    Assert.assertTrue(tuple.getValue() instanceof Row);
    Assert.assertEquals(3, ((InListExpression) tuple.getValueList()).getValues().size());

    String database = "tuple_in_lookup";
    TsTable table = new TsTable("table1");
    for (String name : List.of("tag1", "tag2", "tag3")) {
      table.addColumnSchema(new TagColumnSchema(name, TSDataType.STRING));
    }
    IDeviceID one = convertTagValuesToDeviceID("table1", new String[] {"a", "b", "c"});
    IDeviceID two = convertTagValuesToDeviceID("table1", new String[] {"a", "f", "e"});
    ITableCache tables = DataNodeTableCache.getInstance();
    TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    tables.preUpdateTable(database, table, null);
    tables.commitUpdateTable(database, table.getTableName(), null, null);
    try {
      List<DeviceEntry> hits = new ArrayList<>();
      FetchDevice cold = (FetchDevice) prepareDeviceQuery(table, pushed, database, hits);
      Assert.assertEquals(List.of(one, two), cold.getPartitionKeyList());
      Assert.assertTrue(hits.isEmpty());

      cache.putAttributes(database, one, Map.of());
      FetchDevice partial = (FetchDevice) prepareDeviceQuery(table, pushed, database, hits);
      Assert.assertEquals(List.of(two), partial.getPartitionKeyList());
      Assert.assertEquals(List.of(one), hits.stream().map(DeviceEntry::getDeviceID).toList());

      cache.putAttributes(database, two, Map.of());
      hits.clear();
      Assert.assertNull(prepareDeviceQuery(table, pushed, database, hits));
      Assert.assertEquals(List.of(one, two), hits.stream().map(DeviceEntry::getDeviceID).toList());
    } finally {
      cache.invalidate(database);
      tables.invalid(database);
    }
  }

  @Test
  public void testTupleInWithAttributeFilterAndProjection() throws IOException {
    String database = "tuple_in_attributes";
    TsTable table = createTable();
    table.addColumnSchema(new AttributeColumnSchema("label", TSDataType.STRING));
    table.addColumnSchema(new AttributeColumnSchema("city", TSDataType.STRING));
    List<String> attributes = List.of("city", "label");
    Row columns =
        new Row(List.of(new SymbolReference("meterinfoid"), new SymbolReference("cardno")));
    InPredicate tuple =
        new InPredicate(
            columns,
            new InListExpression(
                List.of(
                    new Row(List.of(new StringLiteral("a"), new StringLiteral("1"))),
                    new Row(List.of(new StringLiteral("b"), new StringLiteral("2"))))));
    List<Expression> filtered = List.of(equal("label", "A"), tuple);
    IDeviceID one = convertTagValuesToDeviceID("table", new String[] {"a", "1"});
    IDeviceID two = convertTagValuesToDeviceID("table", new String[] {"b", "2"});
    Binary label = new Binary("A", TSFileConfig.STRING_CHARSET);
    Binary city = new Binary("Paris", TSFileConfig.STRING_CHARSET);
    ITableCache tables = DataNodeTableCache.getInstance();
    TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    MPPQueryContext context = new MPPQueryContext(new QueryId(database));
    tables.preUpdateTable(database, table, null);
    tables.commitUpdateTable(database, table.getTableName(), null, null);
    try {
      cache.putAttributes(database, two, Map.of("city", city));
      // Reject a cached device with a missing label without fetching it again.
      List<DeviceEntry> hits = new ArrayList<>();
      Statement partial = prepareDeviceQuery(table, filtered, database, hits, attributes);
      Assert.assertTrue(partial instanceof FetchDevice);
      Assert.assertEquals(List.of(one), ((FetchDevice) partial).getPartitionKeyList());
      Assert.assertTrue(hits.isEmpty());

      cache.putAttributes(database, one, Map.of("label", label, "city", city));
      List<DeviceEntry> entries =
          fetchEntries(database, table, List.of(tuple), attributes, context);
      Assert.assertEquals(2, entries.size());
      Assert.assertArrayEquals(
          new Binary[] {city, label}, entries.get(0).getAttributeColumnValues());
      Assert.assertArrayEquals(
          new Binary[] {city, null}, entries.get(1).getAttributeColumnValues());
      List<DeviceEntry> matching = fetchEntries(database, table, filtered, attributes, context);
      Assert.assertEquals(List.of(one), matching.stream().map(DeviceEntry::getDeviceID).toList());

      SymbolReference labelColumn = new SymbolReference("label");
      List<Expression> mixed =
          List.of(
              tuple,
              LogicalExpression.or(new IsNullPredicate(labelColumn), equal("label", "other")),
              new IsNotNullPredicate(new SymbolReference("city")),
              new LikePredicate(new SymbolReference("city"), new StringLiteral("Pa%"), null),
              new BetweenPredicate(
                  new SymbolReference("cardno"), new StringLiteral("1"), new StringLiteral("2")),
              new InPredicate(
                  new SymbolReference("meterinfoid"),
                  new InListExpression(List.of(new StringLiteral("a"), new StringLiteral("b")))));
      Assert.assertNull(prepareDeviceQuery(table, mixed, database, hits, attributes));
      Assert.assertEquals(List.of(two), hits.stream().map(DeviceEntry::getDeviceID).toList());

      // Without the predicate attribute, the cache cannot distinguish NULL from an unprojected
      // value.
      hits.clear();
      Assert.assertTrue(prepareDeviceQuery(table, filtered, database, hits) instanceof ShowDevice);
      Assert.assertTrue(hits.isEmpty());
    } finally {
      context.releaseAllMemoryReservedForFrontEnd();
      cache.invalidate(database);
      tables.invalid(database);
    }
  }

  private static List<DeviceEntry> fetchEntries(
      String database,
      TsTable table,
      List<Expression> predicates,
      List<String> attributes,
      MPPQueryContext context)
      throws IOException {
    try (DeviceEntryDataSet data =
        TableDeviceSchemaFetcher.getInstance()
            .fetchDeviceSchemaForDataQueryAsDataSet(
                database,
                table.getTableName(),
                predicates,
                attributes,
                Collections.emptyList(),
                context,
                context.getQueryId().genPlanNodeId())
            .getDataSet()) {
      return data.getInlineEntries();
    }
  }

  @Test
  public void testTupleResidualsRequiringSchemaRegion() {
    TsTable table = createTable();
    SymbolReference tag = new SymbolReference("meterinfoid");
    SymbolReference other = new SymbolReference("cardno");
    StringLiteral value = new StringLiteral("m");
    for (Expression predicate :
        List.of(
            new ComparisonExpression(ComparisonExpression.Operator.IS_DISTINCT_FROM, tag, value),
            new InPredicate(tag, new InListExpression(List.of(value, new NullLiteral()))),
            new BetweenPredicate(tag, other, value),
            new BetweenPredicate(tag, value, other),
            new LikePredicate(tag, other, null))) {
      Assert.assertFalse(
          predicate.toString(), SchemaPredicateUtil.canFilterDevice(predicate, table, List.of()));
    }
  }

  @Test
  public void testIncompleteKeyAtEitherEndOfLargeDisjunction() {
    TsTable table = createTable();
    List<Expression> arms = new ArrayList<>();
    for (int i = 0; i < 492; i++) {
      arms.add(LogicalExpression.and(equal("meterinfoid", "m" + i), equal("cardno", "c" + i)));
    }
    Expression complete = new LogicalExpression(LogicalExpression.Operator.OR, arms);
    FetchDevice request =
        (FetchDevice)
            prepareDeviceQuery(table, List.of(complete), "complete_keys", new ArrayList<>());
    Assert.assertEquals(arms.size(), request.getPartitionKeyList().size());
    for (int index : List.of(0, arms.size() - 1)) {
      Expression original = arms.set(index, equal("cardno", "only"));
      Expression predicate = new LogicalExpression(LogicalExpression.Operator.OR, arms);
      List<DeviceEntry> hits = new ArrayList<>();
      ShowDevice statement =
          (ShowDevice) prepareDeviceQuery(table, List.of(predicate), "incomplete_keys", hits);
      Assert.assertSame(predicate, statement.getTagFuzzyPredicate());
      Assert.assertNull(statement.getPartitionKeyList());
      Assert.assertTrue(hits.isEmpty());
      arms.set(index, original);
    }
  }

  @Test
  public void testDisjunctionPreservesTagPairsAndNulls() {
    TsTable table = createTable();
    Expression first = LogicalExpression.and(equal("cardno", "1"), equal("meterinfoid", "a"));
    Expression second =
        LogicalExpression.and(
            new ComparisonExpression(
                ComparisonExpression.Operator.EQUAL,
                new StringLiteral("b"),
                new SymbolReference("meterinfoid")),
            new IsNullPredicate(new SymbolReference("cardno")));
    Expression or = LogicalExpression.or(first, LogicalExpression.or(second, first));
    List<DeviceEntry> hits = new ArrayList<>();
    FetchDevice cold = (FetchDevice) prepareDeviceQuery(table, List.of(or), "paired_tags", hits);
    Assert.assertEquals(
        List.of(
            convertTagValuesToDeviceID("table", new String[] {"a", "1"}),
            convertTagValuesToDeviceID("table", new String[] {"b", null})),
        cold.getPartitionKeyList());
    Assert.assertTrue(hits.isEmpty());
  }

  @Test
  public void testDisjunctionRequiresExactTagsInEveryArm() {
    TsTable table = createTable();
    table.addColumnSchema(new AttributeColumnSchema("label", TSDataType.STRING));
    Expression valid = LogicalExpression.and(equal("cardno", "1"), equal("meterinfoid", "a"));
    for (Expression invalid :
        List.of(
            equal("cardno", "1"),
            LogicalExpression.and(valid, equal("label", "l")),
            LogicalExpression.and(valid, equal("cardno", "2")),
            LogicalExpression.and(valid, new IsNullPredicate(new SymbolReference("cardno"))),
            LogicalExpression.and(valid, new IsNotNullPredicate(new SymbolReference("cardno"))),
            LogicalExpression.and(
                valid,
                new ComparisonExpression(
                    ComparisonExpression.Operator.EQUAL,
                    new SymbolReference("cardno"),
                    new NullLiteral())))) {
      LogicalExpression or = LogicalExpression.or(valid, invalid);
      Assert.assertTrue(
          new SchemaPredicateUtil.ExactTagTuple(table, List.of(or)).getDeviceIds(or).isEmpty());
    }
  }

  @Test
  public void testTupleInRequiresCompleteTagKeys() {
    TsTable table = createTable();
    table.addColumnSchema(new AttributeColumnSchema("label", TSDataType.STRING));
    SymbolReference meter = new SymbolReference("meterinfoid");
    SymbolReference card = new SymbolReference("cardno");
    Row values = new Row(List.of(new StringLiteral("m"), new StringLiteral("c")));
    InListExpression list = new InListExpression(List.of(values));
    for (Row columns :
        List.of(
            new Row(List.of(meter)),
            new Row(List.of(meter, meter)),
            new Row(List.of(meter, new StringLiteral("cardno"))),
            new Row(List.of(meter, new SymbolReference("label"))))) {
      Assert.assertTrue(
          SchemaPredicateUtil.getTupleDeviceIds(new InPredicate(columns, list), table).isEmpty());
    }
    Row columns = new Row(List.of(meter, card));
    for (Expression invalid :
        List.of(
            new StringLiteral("m"),
            new Row(List.of(new StringLiteral("m"))),
            new Row(List.of(new StringLiteral("m"), new NullLiteral())),
            new Row(List.of(meter, card)))) {
      InPredicate in = new InPredicate(columns, new InListExpression(List.of(values, invalid)));
      Assert.assertTrue(SchemaPredicateUtil.getTupleDeviceIds(in, table).isEmpty());
    }
  }

  private static Statement prepareDeviceQuery(
      TsTable table, List<Expression> predicates, String database, List<DeviceEntry> hits) {
    return prepareDeviceQuery(table, predicates, database, hits, List.of());
  }

  private static Statement prepareDeviceQuery(
      TsTable table,
      List<Expression> predicates,
      String database,
      List<DeviceEntry> hits,
      List<String> attributes) {
    return TableDeviceSchemaFetcher.getInstance()
        .prepareDeviceQuery(
            database,
            table,
            predicates,
            Map.of(database, hits),
            attributes,
            new DeviceEntryFetchContext(null, null));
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
