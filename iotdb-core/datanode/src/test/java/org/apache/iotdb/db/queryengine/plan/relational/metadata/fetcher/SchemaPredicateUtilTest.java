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
import org.apache.iotdb.db.queryengine.plan.relational.metadata.DeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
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

import static org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.TableDeviceSchemaFetcher.convertTagValuesToDeviceID;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.ir.IrUtils.and;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.ir.IrUtils.or;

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
