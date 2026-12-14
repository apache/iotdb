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
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InListExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InPredicate;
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
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestMetadata;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.DeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryDataSetResult;
import org.apache.iotdb.db.queryengine.plan.relational.planner.PlanTester;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.FetchDevice;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.db.schemaengine.table.ITableCache;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.TableDeviceSchemaFetcher.convertTagValuesToDeviceID;

public class SchemaPredicateUtilTest {

  private static final String[] PREFIX = new String[] {"root", "db", "table"};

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
    int previousId = IoTDBDescriptor.getInstance().getConfig().getDataNodeId();
    try {
      assertTupleDeviceLookup();
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setDataNodeId(previousId);
    }
  }

  private static void assertTupleDeviceLookup() {
    List<Expression> pushed = new ArrayList<>();
    PlanTester tester =
        new PlanTester(
            new TestMetadata() {
              @Override
              public DeviceEntryDataSetResult indexScan(
                  QualifiedObjectName name,
                  List<Expression> expressions,
                  List<String> attributes,
                  MPPQueryContext context,
                  PlanNodeId planNodeId) {
                pushed.addAll(expressions);
                return super.indexScan(name, List.of(), attributes, context, planNodeId);
              }
            });
    String query = "select s1 from testdb.table1 t where (t.tag3, t.tag1, t.tag2) in ";
    String first = "('c','a','b')";
    tester.createPlan(query + "(" + first + ")");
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
            new Row(List.of(meter, new SymbolReference("label"))))) {
      Assert.assertTrue(
          SchemaPredicateUtil.getTupleDeviceIds(new InPredicate(columns, list), table).isEmpty());
    }
    Row columns = new Row(List.of(meter, card));
    for (Expression invalid :
        List.of(
            new Row(List.of(new StringLiteral("m"))),
            new Row(List.of(new StringLiteral("m"), new NullLiteral())),
            new Row(List.of(meter, card)))) {
      InPredicate in = new InPredicate(columns, new InListExpression(List.of(values, invalid)));
      Assert.assertTrue(SchemaPredicateUtil.getTupleDeviceIds(in, table).isEmpty());
    }
  }

  private static Statement prepareDeviceQuery(
      TsTable table, List<Expression> predicates, String database, List<DeviceEntry> hits) {
    return TableDeviceSchemaFetcher.getInstance()
        .prepareDeviceQuery(
            database,
            table,
            predicates,
            Map.of(database, hits),
            List.of(),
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
