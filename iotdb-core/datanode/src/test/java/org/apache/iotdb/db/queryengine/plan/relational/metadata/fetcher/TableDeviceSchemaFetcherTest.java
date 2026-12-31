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

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.VariantColumnSummary;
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
import org.apache.iotdb.commons.schema.column.ColumnHeader;
import org.apache.iotdb.commons.schema.filter.SchemaFilter;
import org.apache.iotdb.commons.schema.filter.impl.singlechild.TagFilter;
import org.apache.iotdb.commons.schema.filter.impl.values.PreciseFilter;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.AttributeColumnSchema;
import org.apache.iotdb.commons.schema.table.column.FieldColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TagColumnSchema;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeader;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.execution.ExecutionResult;
import org.apache.iotdb.db.queryengine.plan.execution.IQueryExecution;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.DeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryDataSet;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryDataSetResult;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.FetchDevice;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowDevice;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.db.schemaengine.table.ITableCache;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.utils.Binary;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression.Operator.EQUAL;
import static org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression.Operator.GREATER_THAN;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@RunWith(PowerMockRunner.class)
@PrepareForTest(Coordinator.class)
public class TableDeviceSchemaFetcherTest {
  private static final String DATABASE = "tuple_in_fetch";
  private static final String TABLE = "meters";
  private static final List<String> COLUMNS = List.of("site", "id", "label", "city");
  private static int previousId;
  private static Coordinator coordinator;
  private static TableDeviceSchemaFetcher fetcher;

  private final ITableCache tables = DataNodeTableCache.getInstance();
  private final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
  private final MPPQueryContext context = new MPPQueryContext(new QueryId(DATABASE));

  @BeforeClass
  public static void initFetcher() {
    previousId = IoTDBDescriptor.getInstance().getConfig().getDataNodeId();
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(1);
    mockStatic(Coordinator.class);
    coordinator = mock(Coordinator.class);
    when(Coordinator.getInstance()).thenReturn(coordinator);
    fetcher = TableDeviceSchemaFetcher.getInstance();
  }

  @AfterClass
  public static void restoreNodeId() {
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(previousId);
  }

  @Before
  public void setUp() {
    TsTable table = new TsTable(TABLE);
    table.addColumnSchema(new TagColumnSchema("site", TSDataType.STRING));
    table.addColumnSchema(new TagColumnSchema("id", TSDataType.STRING));
    table.addColumnSchema(new AttributeColumnSchema("label", TSDataType.STRING));
    table.addColumnSchema(new AttributeColumnSchema("city", TSDataType.STRING));
    tables.preUpdateTable(DATABASE, table, null);
    tables.commitUpdateTable(DATABASE, TABLE, null, null);
    context.setStartTime(System.currentTimeMillis());
    context.setTimeOut(60_000L);
  }

  @After
  public void tearDown() {
    context.releaseAllMemoryReservedForFrontEnd();
    cache.invalidate(DATABASE);
    tables.invalid(DATABASE);
    reset(coordinator);
  }

  @Test
  public void testFetchOnlyMissingTuplesAndCacheRejectedDevices()
      throws IoTDBException, IOException {
    cache.putAttributes(DATABASE, device("1"), Map.of("label", binary("keep")));
    mockDevices(new String[] {"s", "2", "keep", "Paris"}, new String[] {"s", "3", "drop", "Rome"});
    Expression filter =
        new ComparisonExpression(EQUAL, new StringLiteral("keep"), new SymbolReference("label"));
    try (DeviceEntryDataSet data =
        fetcher
            .fetchDeviceSchemaForDataQueryAsDataSet(
                DATABASE,
                TABLE,
                List.of(tupleIn("1", "2", "3", "2"), filter),
                List.of("label"),
                List.of(),
                context,
                context.getQueryId().genPlanNodeId())
            .getDataSet()) {
      assertEquals(
          List.of(device("1"), device("2")),
          data.getInlineEntries().stream().map(DeviceEntry::getDeviceID).toList());
    }

    // The first query neither projected city nor returned device 3.
    List<DeviceEntry> entries = fetch(List.of(tupleIn("3")), "city", "label");
    assertEquals(1, entries.size());
    assertEquals(device("3"), entries.get(0).getDeviceID());
    assertArrayEquals(
        new Binary[] {binary("Rome"), binary("drop")}, entries.get(0).getAttributeColumnValues());
    FetchDevice request = onlyRequest(FetchDevice.class);
    assertEquals(List.of(device("2"), device("3")), request.getPartitionKeyList());
  }

  @Test
  public void testVariantColumnSummariesFoldProducedDevices() throws IoTDBException, IOException {
    commitVariantTable();
    mockDevices(new String[] {"s", "1", "keep", "Paris"}, new String[] {"s", "2", "keep", "Paris"});
    DeviceEntryDataSetResult result =
        fetcher.fetchDeviceSchemaForDataQueryAsDataSet(
            DATABASE,
            TABLE,
            List.of(tupleIn("1", "2")),
            List.of("label"),
            List.of("v1", "v2"),
            context,
            context.getQueryId().genPlanNodeId());
    try (DeviceEntryDataSet data = result.getDataSet()) {
      assertEquals(2, data.getEntryCount());
    }
    // the mocked FetchDevice result carries no variant column value, so every produced device
    // reports UNKNOWN for both columns: the superType stays unresolved (null) while the UNKNOWN
    // type is recorded in actualTypes
    List<VariantColumnSummary> summaries = result.getVariantColumnSummaries();
    assertEquals(2, summaries.size());
    assertEquals("v1", summaries.get(0).getColumnName());
    assertEquals("v2", summaries.get(1).getColumnName());
    for (VariantColumnSummary summary : summaries) {
      assertNull(summary.getSuperType());
      assertEquals(Set.of(TSDataType.UNKNOWN), summary.getActualTypes());
    }
  }

  private void commitVariantTable() {
    TsTable table = new TsTable(TABLE);
    table.addColumnSchema(new TagColumnSchema("site", TSDataType.STRING));
    table.addColumnSchema(new TagColumnSchema("id", TSDataType.STRING));
    table.addColumnSchema(new AttributeColumnSchema("label", TSDataType.STRING));
    table.addColumnSchema(new AttributeColumnSchema("city", TSDataType.STRING));
    table.addColumnSchema(new FieldColumnSchema("v1", TSDataType.VARIANT));
    table.addColumnSchema(new FieldColumnSchema("v2", TSDataType.VARIANT));
    tables.preUpdateTable(DATABASE, table, null);
    tables.commitUpdateTable(DATABASE, TABLE, null, null);
  }

  @Test
  public void testNoVariantSummariesWithoutVariantColumns() throws IoTDBException, IOException {
    cache.putAttributes(DATABASE, device("1"), Map.of("label", binary("keep")));
    mockDevices();
    DeviceEntryDataSetResult result =
        fetcher.fetchDeviceSchemaForDataQueryAsDataSet(
            DATABASE,
            TABLE,
            List.of(tupleIn("1")),
            List.of("label"),
            List.of(),
            context,
            context.getQueryId().genPlanNodeId());
    try (DeviceEntryDataSet data = result.getDataSet()) {
      assertEquals(1, data.getEntryCount());
    }
    assertTrue(result.getVariantColumnSummaries().isEmpty());
  }

  @Test
  public void testDisjunctionFetchesOnlyMissingKeysAndFiltersHitsAndMisses() throws IoTDBException {
    cache.putAttributes(DATABASE, device("1"), Map.of("label", binary("drop")));
    mockDevices(new String[] {"s", "2", "keep", "Paris"}, new String[] {"s", "3", "drop", "Rome"});
    Expression arms =
        new LogicalExpression(
            LogicalExpression.Operator.OR,
            List.of(equal("id", "1"), equal("id", "2"), equal("id", "3"), equal("id", "2")));
    Expression filter = LogicalExpression.or(equal("label", "keep"), equal("label", "other"));
    List<Expression> conditions = List.of(equal("site", "s"), arms, filter);
    for (int i = 0; i < 2; i++) {
      List<DeviceEntry> entries = fetch(conditions, "label");
      assertEquals(List.of(device("2")), entries.stream().map(DeviceEntry::getDeviceID).toList());
    }
    assertEquals(
        List.of(device("2"), device("3")), onlyRequest(FetchDevice.class).getPartitionKeyList());
  }

  @Test
  public void testDisjunctionComparesAttributeRangesOnHitsAndMisses() throws IoTDBException {
    cache.putAttributes(DATABASE, device("1"), Map.of("label", binary("😀")));
    mockDevices(new String[] {"s", "2", "😀", "Paris"}, new String[] {"s", "3", "Ａ", "Rome"});
    Expression arms =
        new LogicalExpression(
            LogicalExpression.Operator.OR,
            List.of(equal("id", "1"), equal("id", "2"), equal("id", "3")));
    Expression range =
        new ComparisonExpression(
            GREATER_THAN, new SymbolReference("label"), new StringLiteral("Ａ"));
    List<Expression> conditions = List.of(equal("site", "s"), arms, range);
    for (int i = 0; i < 2; i++) {
      List<DeviceEntry> entries = fetch(conditions, "label");
      assertEquals(
          List.of(device("1"), device("2")),
          entries.stream().map(DeviceEntry::getDeviceID).toList());
    }
    assertEquals(
        List.of(device("2"), device("3")), onlyRequest(FetchDevice.class).getPartitionKeyList());
  }

  @Test
  public void testExactTagLookupReusesShowDeviceResult() throws IoTDBException {
    mockDevices(new String[] {"s", "1", "keep", "Paris"});
    List<Expression> predicates = List.of(equal("site", "s"), equal("id", "1"));
    for (int i = 0; i < 2; i++) {
      List<DeviceEntry> entries = fetch(predicates, "label");
      assertEquals(1, entries.size());
      assertEquals(device("1"), entries.get(0).getDeviceID());
      assertArrayEquals(new Binary[] {binary("keep")}, entries.get(0).getAttributeColumnValues());
    }
    assertExactShowDeviceRequest(null);
  }

  @Test
  public void testColumnComparisonFallsBackToUncachedScan() throws IoTDBException {
    mockDevices(new String[] {"s", "1", "Paris", "Paris"});
    Expression filter =
        new ComparisonExpression(EQUAL, new SymbolReference("label"), new SymbolReference("city"));
    InPredicate tuple = tupleIn("1", "2");
    List<DeviceEntry> entries = fetch(List.of(tuple, filter), "label", "city");
    assertEquals(1, entries.size());
    assertEquals(device("1"), entries.get(0).getDeviceID());
    ShowDevice request = onlyRequest(ShowDevice.class);
    assertNull(request.getPartitionKeyList());
    assertEquals(LogicalExpression.and(tuple, filter), request.getTagFuzzyPredicate());
    assertNull(cache.getDeviceAttribute(DATABASE, device("1")));
  }

  @Test
  public void testExactTagLookupDefersNullableTupleToSchemaRegion() throws IoTDBException {
    cache.putAttributes(
        DATABASE, device("1"), Map.of("label", binary("keep"), "city", binary("Paris")));
    mockDevices();
    // ('s', '1') IN (('s', '2'), ('s', NULL)) is UNKNOWN even on a cache hit.
    InPredicate filter = tupleIn("2", null);
    List<DeviceEntry> entries =
        fetch(List.of(equal("site", "s"), equal("id", "1"), filter), "label", "city");
    assertTrue(entries.isEmpty());
    assertExactShowDeviceRequest(filter);
  }

  private void assertExactShowDeviceRequest(Expression fuzzyPredicate) {
    ShowDevice request = onlyRequest(ShowDevice.class);
    assertEquals(List.of(device("1")), request.getPartitionKeyList());
    assertEquals(fuzzyPredicate, request.getTagFuzzyPredicate());
    assertNull(request.getAttributeColumns());
    List<List<SchemaFilter>> branches = request.getTagDeterminedFilterList();
    assertEquals(1, branches.size());
    assertEquals(2, branches.get(0).size());
    assertEquals(
        Set.of(new TagFilter(new PreciseFilter("s"), 0), new TagFilter(new PreciseFilter("1"), 1)),
        Set.copyOf(branches.get(0)));
  }

  private List<DeviceEntry> fetch(List<Expression> predicates, String... attributes) {
    return fetcher
        .fetchDeviceSchemaForDataQuery(DATABASE, TABLE, predicates, List.of(attributes), context)
        .get(DATABASE);
  }

  private void mockDevices(String[]... rows) throws IoTDBException {
    TsBlockBuilder builder =
        new TsBlockBuilder(Collections.nCopies(COLUMNS.size(), TSDataType.STRING));
    for (String[] row : rows) {
      builder.getTimeColumnBuilder().writeLong(0);
      for (int i = 0; i < row.length; i++) {
        builder.getColumnBuilder(i).writeBinary(binary(row[i]));
      }
      builder.declarePosition();
    }
    IQueryExecution execution = mock(IQueryExecution.class);
    when(execution.getDatasetHeader())
        .thenReturn(
            new DatasetHeader(
                COLUMNS.stream().map(name -> new ColumnHeader(name, TSDataType.STRING)).toList(),
                true));
    when(execution.hasNextResult()).thenReturn(true, false);
    when(execution.getBatchResult()).thenReturn(Optional.of(builder.build()));
    when(coordinator.executeForTableModel(
            any(),
            any(),
            any(),
            anyLong(),
            any(),
            any(),
            any(),
            anyLong(),
            anyBoolean(),
            anyBoolean()))
        .thenReturn(
            new ExecutionResult(
                context.getQueryId(), new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode())));
    when(coordinator.getQueryExecution(anyLong())).thenReturn(execution);
  }

  private <T extends Statement> T onlyRequest(Class<T> type) {
    ArgumentCaptor<Statement> request = ArgumentCaptor.forClass(Statement.class);
    verify(coordinator)
        .executeForTableModel(
            request.capture(),
            any(),
            any(),
            anyLong(),
            any(),
            any(),
            any(),
            anyLong(),
            anyBoolean(),
            anyBoolean());
    assertTrue(type.isInstance(request.getValue()));
    return type.cast(request.getValue());
  }

  private static InPredicate tupleIn(String... ids) {
    List<Expression> rows = new ArrayList<>();
    for (String id : ids) {
      rows.add(
          new Row(
              List.of(
                  new StringLiteral("s"), id == null ? new NullLiteral() : new StringLiteral(id))));
    }
    return new InPredicate(
        new Row(List.of(new SymbolReference("site"), new SymbolReference("id"))),
        new InListExpression(rows));
  }

  private static Expression equal(String name, String value) {
    return new ComparisonExpression(EQUAL, new SymbolReference(name), new StringLiteral(value));
  }

  private static IDeviceID device(String id) {
    return IDeviceID.Factory.DEFAULT_FACTORY.create(new String[] {TABLE, "s", id});
  }

  private static Binary binary(String value) {
    return new Binary(value, TSFileConfig.STRING_CHARSET);
  }
}
