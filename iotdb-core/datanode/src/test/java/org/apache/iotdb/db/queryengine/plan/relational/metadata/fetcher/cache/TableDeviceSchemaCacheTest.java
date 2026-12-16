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

package org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache;

import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.schema.column.ColumnHeader;
import org.apache.iotdb.commons.schema.filter.impl.DeviceFilterUtil;
import org.apache.iotdb.commons.schema.filter.impl.singlechild.TagFilter;
import org.apache.iotdb.commons.schema.filter.impl.values.LikeFilter;
import org.apache.iotdb.commons.schema.filter.impl.values.PreciseFilter;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.AttributeColumnSchema;
import org.apache.iotdb.commons.schema.table.column.FieldColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TagColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TimeColumnSchema;
import org.apache.iotdb.confignode.rpc.thrift.TDatabaseSchema;
import org.apache.iotdb.db.queryengine.plan.analyze.cache.partition.PartitionCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.TableDeviceCacheAttributeGuard;
import org.apache.iotdb.db.schemaengine.schemaregion.attribute.update.UpdateDetailContainer;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.mpp.rpc.thrift.TAttributeUpdateReq;
import org.apache.iotdb.mpp.rpc.thrift.TSchemaRegionAttributeInfo;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.TableDeviceSchemaFetcher.convertTagValuesToDeviceID;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TableDeviceSchemaCacheTest {

  private static final String database1 = "sg1";
  private static final String database2 = "sg2";
  private static final String databaseWithoutAttributes = "sg0";
  private static final String table1 = "t1";
  private static final String table2 = "t2";
  private static final String tableNeedLastCacheDisabled = "t_need_last_cache_disabled";
  private static final String attributeName1 = "type";
  private static final String attributeName2 = "cycle";
  private static final String measurement1 = "s0";
  private static final String measurement2 = "s1";
  private static final String measurement3 = "s2";
  private static final String measurement4 = "s3";
  private static final String measurement5 = "s4";
  private static final String measurement6 = "s5";

  @BeforeClass
  public static void prepareEnvironment() {
    final List<ColumnHeader> columnHeaderList =
        Arrays.asList(
            new ColumnHeader("hebei", TSDataType.STRING),
            new ColumnHeader("p_1", TSDataType.STRING),
            new ColumnHeader("d_1", TSDataType.STRING));

    // Prepare tables
    final TsTable testTable1 = new TsTable(table1);
    columnHeaderList.forEach(
        columnHeader ->
            testTable1.addColumnSchema(
                new TagColumnSchema(columnHeader.getColumnName(), columnHeader.getColumnType())));
    testTable1.addColumnSchema(new AttributeColumnSchema(attributeName1, TSDataType.STRING));
    testTable1.addColumnSchema(new AttributeColumnSchema(attributeName2, TSDataType.STRING));
    testTable1.addColumnSchema(new TimeColumnSchema("time", TSDataType.INT64));
    testTable1.addColumnSchema(
        new FieldColumnSchema(
            measurement1, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    testTable1.addColumnSchema(
        new FieldColumnSchema(
            measurement2, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    testTable1.addColumnSchema(
        new FieldColumnSchema(
            measurement3, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    testTable1.addColumnSchema(
        new FieldColumnSchema(
            measurement4, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    testTable1.addColumnSchema(
        new FieldColumnSchema(
            measurement5, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    testTable1.addColumnSchema(
        new FieldColumnSchema(
            measurement6, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    DataNodeTableCache.getInstance().preUpdateTable(database1, testTable1, null);
    DataNodeTableCache.getInstance().commitUpdateTable(database1, table1, null, null);

    DataNodeTableCache.getInstance().preUpdateTable(database2, testTable1, null);
    DataNodeTableCache.getInstance().commitUpdateTable(database2, table1, null, null);

    final TsTable tableWithoutAttributes = new TsTable(testTable1);
    tableWithoutAttributes.removeColumnSchema(attributeName1);
    tableWithoutAttributes.removeColumnSchema(attributeName2);
    DataNodeTableCache.getInstance()
        .preUpdateTable(databaseWithoutAttributes, tableWithoutAttributes, null);
    DataNodeTableCache.getInstance()
        .commitUpdateTable(databaseWithoutAttributes, table1, null, null);

    final TsTable testTable2 = new TsTable(table2);
    columnHeaderList.forEach(
        columnHeader ->
            testTable2.addColumnSchema(
                new TagColumnSchema(columnHeader.getColumnName(), columnHeader.getColumnType())));
    testTable2.addColumnSchema(new AttributeColumnSchema(attributeName1, TSDataType.STRING));
    testTable2.addColumnSchema(new AttributeColumnSchema(attributeName2, TSDataType.STRING));
    testTable2.addColumnSchema(new TimeColumnSchema("time", TSDataType.INT64));
    testTable2.addColumnSchema(
        new FieldColumnSchema(
            measurement1, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    testTable2.addColumnSchema(
        new FieldColumnSchema(
            measurement2, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    testTable2.addColumnSchema(
        new FieldColumnSchema(
            measurement3, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    testTable2.addColumnSchema(
        new FieldColumnSchema(
            measurement4, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    testTable2.addColumnSchema(
        new FieldColumnSchema(
            measurement5, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    testTable2.addColumnSchema(
        new FieldColumnSchema(
            measurement6, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    DataNodeTableCache.getInstance().preUpdateTable(database1, testTable2, null);
    DataNodeTableCache.getInstance().commitUpdateTable(database1, table2, null, null);

    final TsTable testTableNeedLastCacheDisabled = new TsTable(tableNeedLastCacheDisabled);
    columnHeaderList.forEach(
        columnHeader ->
            testTableNeedLastCacheDisabled.addColumnSchema(
                new TagColumnSchema(columnHeader.getColumnName(), columnHeader.getColumnType())));
    testTableNeedLastCacheDisabled.addColumnSchema(
        new AttributeColumnSchema(attributeName1, TSDataType.STRING));
    testTableNeedLastCacheDisabled.addColumnSchema(
        new AttributeColumnSchema(attributeName2, TSDataType.STRING));
    testTableNeedLastCacheDisabled.addColumnSchema(new TimeColumnSchema("time", TSDataType.INT64));
    testTableNeedLastCacheDisabled.addColumnSchema(
        new FieldColumnSchema(
            measurement1, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    testTableNeedLastCacheDisabled.addColumnSchema(
        new FieldColumnSchema(
            measurement2, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    testTableNeedLastCacheDisabled.addColumnSchema(
        new FieldColumnSchema(
            measurement3, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    testTableNeedLastCacheDisabled.addColumnSchema(
        new FieldColumnSchema(
            measurement4, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    testTableNeedLastCacheDisabled.addColumnSchema(
        new FieldColumnSchema(
            measurement5, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    testTableNeedLastCacheDisabled.addColumnSchema(
        new FieldColumnSchema(
            measurement6, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    testTableNeedLastCacheDisabled.addProp(
        TsTable.NEED_LAST_CACHE_PROPERTY, Boolean.FALSE.toString());
    DataNodeTableCache.getInstance()
        .preUpdateTable(database1, testTableNeedLastCacheDisabled, null);
    DataNodeTableCache.getInstance()
        .commitUpdateTable(database1, tableNeedLastCacheDisabled, null, null);
  }

  @AfterClass
  public static void clearEnvironment() {
    DataNodeTableCache.getInstance().invalid(database1);
    DataNodeTableCache.getInstance().invalid(database2);
    DataNodeTableCache.getInstance().invalid(databaseWithoutAttributes);
  }

  @After
  public void rollback() {
    TableDeviceSchemaCache.getInstance().invalidateAll();
  }

  private TableDeviceSchemaCache createTestCache() {
    return TableDeviceSchemaCache.createForTest(1300L);
  }

  // The shared marker keeps a device cache hit at zero per-device schema cost and can be promoted
  // to an attribute snapshot when a complete snapshot is available.
  @Test
  public void testEmptyAttributeSchemaMarkerHasZeroPerDeviceCostAndCanBePromoted() {
    final TableDeviceCacheEntry entry = new TableDeviceCacheEntry();
    final int initialEntrySize = entry.estimateSize();

    Assert.assertEquals(0, entry.setNoAttributeSchema());
    Assert.assertEquals(initialEntrySize, entry.estimateSize());
    Assert.assertEquals(0, entry.setNoAttributeSchema());
    Assert.assertEquals(initialEntrySize, entry.estimateSize());
    Assert.assertEquals(Collections.emptyMap(), entry.getAttributeMap(false));
    Assert.assertNull(entry.getAttributeMap(true));

    Assert.assertTrue(
        entry.setAttribute(databaseWithoutAttributes, table1, Collections.emptyMap()) > 0);
    Assert.assertNotNull(entry.getAttributeMap(true));
    Assert.assertTrue(entry.invalidateAttribute() > 0);
    Assert.assertNull(entry.getAttributeMap(false));
  }

  // A device in a table without ATTRIBUTE columns remains a cache hit without allocating an empty
  // attribute map for every device.
  @Test
  public void testNoAttributeTableUsesSharedSchemaMarker() {
    final IDeviceID device =
        convertTagValuesToDeviceID(table1, new String[] {"hebei", "p_1", "d_0"});
    final TableDeviceSchemaCache noAttributeCache = createTestCache();
    noAttributeCache.putAttributes(databaseWithoutAttributes, device, Collections.emptyMap());

    final TableDeviceSchemaCache attributeCache = createTestCache();
    attributeCache.putAttributes(database1, device, Collections.emptyMap());

    Assert.assertFalse(noAttributeCache.hasAttributeColumns(databaseWithoutAttributes, table1));
    Assert.assertTrue(attributeCache.hasAttributeColumns(database1, table1));
    Assert.assertEquals(
        Collections.emptyMap(),
        noAttributeCache.getDeviceAttribute(databaseWithoutAttributes, device));
    Assert.assertTrue(noAttributeCache.getMemoryUsage() < attributeCache.getMemoryUsage());

    final long memoryUsage = noAttributeCache.getMemoryUsage();
    noAttributeCache.putAttributes(databaseWithoutAttributes, device, Collections.emptyMap());
    Assert.assertEquals(memoryUsage, noAttributeCache.getMemoryUsage());

    noAttributeCache.invalidateAttributes(databaseWithoutAttributes, device);
    Assert.assertNull(noAttributeCache.getDeviceAttribute(databaseWithoutAttributes, device));
  }

  // A no-attribute marker can only be installed while table metadata confirms that the table
  // exists and has no ATTRIBUTE columns.
  @Test
  public void testNoAttributeMarkerRequiresKnownAttributeFreeTable() {
    final IDeviceID device =
        convertTagValuesToDeviceID(table1, new String[] {"hebei", "p_1", "d_0"});
    final TableDeviceSchemaCache cache = createTestCache();
    final String databaseWithoutTable = "sg_without_cached_table";

    cache.putNoAttributeSchema(database1, device);
    cache.putNoAttributeSchema(databaseWithoutTable, device);

    Assert.assertNull(cache.getDeviceAttribute(database1, device, true));
    Assert.assertNull(cache.getDeviceAttribute(databaseWithoutTable, device, false));
  }

  // A delayed attribute cache update can reach an entry after its table has no ATTRIBUTE columns.
  @Test
  public void testReplacingStaleAttributeSchemaReleasesMemory() {
    final IDeviceID device =
        convertTagValuesToDeviceID(table1, new String[] {"hebei", "p_1", "d_0"});
    final TableDeviceSchemaCache cache = createTestCache();
    final TsTable tableWithoutAttributes =
        DataNodeTableCache.getInstance().getTable(databaseWithoutAttributes, table1);
    final TsTable tableWithAttribute = new TsTable(tableWithoutAttributes);
    tableWithAttribute.addColumnSchema(
        new AttributeColumnSchema(attributeName1, TSDataType.STRING));
    DataNodeTableCache.getInstance()
        .preUpdateTable(databaseWithoutAttributes, tableWithAttribute, null);
    DataNodeTableCache.getInstance()
        .commitUpdateTable(databaseWithoutAttributes, table1, null, null);

    try {
      cache.putAttributes(
          databaseWithoutAttributes,
          device,
          Collections.singletonMap(
              attributeName1, new Binary("stale", TSFileConfig.STRING_CHARSET)));
      final long memoryWithStaleAttribute = cache.getMemoryUsage();

      DataNodeTableCache.getInstance()
          .preUpdateTable(databaseWithoutAttributes, tableWithoutAttributes, null);
      DataNodeTableCache.getInstance()
          .commitUpdateTable(databaseWithoutAttributes, table1, null, null);
      cache.putNoAttributeSchema(databaseWithoutAttributes, device);

      Assert.assertTrue(cache.getMemoryUsage() < memoryWithStaleAttribute);
      Assert.assertEquals(
          Collections.emptyMap(), cache.getDeviceAttribute(databaseWithoutAttributes, device));
    } finally {
      DataNodeTableCache.getInstance()
          .preUpdateTable(databaseWithoutAttributes, tableWithoutAttributes, null);
      DataNodeTableCache.getInstance()
          .commitUpdateTable(databaseWithoutAttributes, table1, null, null);
    }
  }

  // A schema marker is a miss after ATTRIBUTE columns are added, allowing a fetch to promote it.
  @Test
  public void testNoAttributeSchemaMarkerPromotesWhenAttributesAreFetched() {
    final IDeviceID device =
        convertTagValuesToDeviceID(table1, new String[] {"hebei", "p_1", "d_0"});
    final TableDeviceSchemaCache cache = createTestCache();
    cache.putNoAttributeSchema(databaseWithoutAttributes, device);

    final TsTable oldTable =
        new TsTable(DataNodeTableCache.getInstance().getTable(databaseWithoutAttributes, table1));
    final TsTable tableWithAttribute = new TsTable(oldTable);
    tableWithAttribute.addColumnSchema(
        new AttributeColumnSchema(attributeName1, TSDataType.STRING));
    DataNodeTableCache.getInstance()
        .preUpdateTable(databaseWithoutAttributes, tableWithAttribute, null);
    DataNodeTableCache.getInstance()
        .commitUpdateTable(databaseWithoutAttributes, table1, null, null);

    try {
      Assert.assertNull(cache.getDeviceAttribute(databaseWithoutAttributes, device, true));
      cache.updateAttributes(
          databaseWithoutAttributes,
          device,
          Collections.singletonMap(
              attributeName1, new Binary("incremental", TSFileConfig.STRING_CHARSET)));
      Assert.assertNull(cache.getDeviceAttribute(databaseWithoutAttributes, device, true));

      final Map<String, Binary> attributeMap =
          Collections.singletonMap(attributeName1, new Binary("new", TSFileConfig.STRING_CHARSET));
      cache.putAttributes(databaseWithoutAttributes, device, attributeMap);

      Assert.assertEquals(
          attributeMap, cache.getDeviceAttribute(databaseWithoutAttributes, device));
    } finally {
      DataNodeTableCache.getInstance().preUpdateTable(databaseWithoutAttributes, oldTable, null);
      DataNodeTableCache.getInstance()
          .commitUpdateTable(databaseWithoutAttributes, table1, null, null);
    }
  }

  // Dropping the last ATTRIBUTE must leave a last-cache-only entry as a device-schema cache miss.
  @Test
  public void testDroppingLastAttributeDoesNotMarkLastCacheOnlyEntryAsExisting() {
    final IDeviceID device =
        convertTagValuesToDeviceID(table1, new String[] {"hebei", "p_1", "d_0"});
    final TableDeviceSchemaCache cache = createTestCache();
    final TsTable tableWithAttributes =
        new TsTable(DataNodeTableCache.getInstance().getTable(database1, table1));

    try {
      cache.declareLastCache(database1, device, new String[] {measurement1}, true);
      Assert.assertNull(cache.getDeviceAttribute(database1, device));

      cache.invalidate(database1, table1, attributeName1, true);
      cache.invalidate(database1, table1, attributeName2, true);

      Assert.assertNull(cache.getDeviceAttribute(database1, device));
    } finally {
      DataNodeTableCache.getInstance().preUpdateTable(database1, tableWithAttributes, null);
      DataNodeTableCache.getInstance().commitUpdateTable(database1, table1, null, null);
    }
  }

  // Dropping the final ATTRIBUTE replaces a cached attribute snapshot with the shared empty marker.
  @Test
  public void testDroppingLastAttributeReleasesCachedAttributeSchema() {
    final IDeviceID device =
        convertTagValuesToDeviceID(table1, new String[] {"hebei", "p_1", "d_0"});
    final TableDeviceSchemaCache cache = createTestCache();
    final TsTable tableWithAttributes =
        new TsTable(DataNodeTableCache.getInstance().getTable(database1, table1));

    try {
      cache.putAttributes(
          database1,
          device,
          Collections.singletonMap(
              attributeName1, new Binary("value", TSFileConfig.STRING_CHARSET)));
      final long memoryWithAttributes = cache.getMemoryUsage();
      Assert.assertFalse(cache.getDeviceAttribute(database1, device).isEmpty());

      cache.invalidate(database1, table1, attributeName1, true);
      cache.invalidate(database1, table1, attributeName2, true);

      Assert.assertTrue(cache.getMemoryUsage() < memoryWithAttributes);
      Assert.assertEquals(Collections.emptyMap(), cache.getDeviceAttribute(database1, device));
    } finally {
      DataNodeTableCache.getInstance().preUpdateTable(database1, tableWithAttributes, null);
      DataNodeTableCache.getInstance().commitUpdateTable(database1, table1, null, null);
    }
  }

  @Test
  public void testAttributeFillAfterLocalWrite() {
    TableDeviceSchemaCache cache = TableDeviceSchemaCache.createForTest(100_000L);
    TsTable table = DataNodeTableCache.getInstance().getTable(database1, table1);
    IDeviceID changed = convertTagValuesToDeviceID(table1, new String[] {"changed"});
    IDeviceID untouched = convertTagValuesToDeviceID(table1, new String[] {"untouched"});
    Map<String, Binary> value =
        Map.of(attributeName1, new Binary("new", TSFileConfig.STRING_CHARSET));
    try (TableDeviceSchemaCache.AttributeFetch first =
            cache.beginAttributeFetch(database1, table, List.of(changed, untouched));
        TableDeviceSchemaCache.AttributeFetch second =
            cache.beginAttributeFetch(database1, table, List.of(changed))) {
      // The device need not have a cache entry when the update happens.
      cache.updateAttributes(database1, changed, value);
      try (TableDeviceSchemaCache.AttributeFetch newer =
          cache.beginAttributeFetch(database1, table, List.of(changed))) {
        newer.cacheAttributes(changed, value);
      }
      first.cacheAttributes(changed, Map.of());
      second.cacheAttributes(
          changed, Map.of(attributeName1, new Binary("old", TSFileConfig.STRING_CHARSET)));
      first.cacheAttributes(untouched, Map.of());
      Assert.assertEquals(value, cache.getDeviceAttribute(database1, changed));
      Assert.assertNotNull(cache.getDeviceAttribute(database1, untouched));
    }
  }

  @Test
  public void testDeleteRevokesColdAttributeFetches() {
    String[] prefix = {"root", database1, table1};
    List<PartialPath> exact =
        List.of(new PartialPath(new String[] {"root", database1, table1, "a", "rack-1", "z"}));
    List<PartialPath> wildcard =
        DeviceFilterUtil.convertToDevicePattern(
            prefix,
            3,
            List.of(List.of(new TagFilter(new LikeFilter("rack-%", Optional.empty()), 1))),
            true);
    List<PartialPath> allTags =
        DeviceFilterUtil.convertToDevicePattern(prefix, 3, List.of(List.of()), true);
    assertDeleteRevokesColdAttributeFetches(exact, false);
    assertDeleteRevokesColdAttributeFetches(wildcard, false);
    assertDeleteRevokesColdAttributeFetches(allTags, true);
    assertDeleteRevokesColdAttributeFetches(List.of(), true);
  }

  private static void assertDeleteRevokesColdAttributeFetches(
      List<PartialPath> patterns, boolean deletesAll) {
    IDeviceID deleted = convertTagValuesToDeviceID(table1, new String[] {"a", "rack-1", "z"});
    IDeviceID kept = convertTagValuesToDeviceID(table1, new String[] {"b", "plain", "z"});
    TableDeviceSchemaCache cache = TableDeviceSchemaCache.createForTest(100_000L);
    TsTable table = DataNodeTableCache.getInstance().getTable(database1, table1);
    TsTable otherTable = DataNodeTableCache.getInstance().getTable(database2, table1);
    try (TableDeviceSchemaCache.AttributeFetch old =
            cache.beginAttributeFetch(database1, table, List.of(deleted, kept));
        TableDeviceSchemaCache.AttributeFetch other =
            cache.beginAttributeFetch(database2, otherTable, List.of(deleted))) {
      cache.invalidate(database1, table1, patterns);
      old.cacheAttributes(deleted, Map.of());
      old.cacheAttributes(kept, Map.of());
      other.cacheAttributes(deleted, Map.of());
      Assert.assertNull(cache.getDeviceAttribute(database1, deleted));
      Assert.assertEquals(deletesAll, cache.getDeviceAttribute(database1, kept) == null);
      Assert.assertNotNull(cache.getDeviceAttribute(database2, deleted));
    }
  }

  @Test
  public void testDeferredUpdateCannotOverwriteNewDevice() {
    TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    String[] tags = {"site", "rack", "reused"};
    IDeviceID device = convertTagValuesToDeviceID(table1, tags);
    Map<String, Binary> old =
        Map.of(attributeName1, new Binary("old", TSFileConfig.STRING_CHARSET));
    for (boolean registered : List.of(true, false)) {
      TableDeviceCacheAttributeGuard guard = new TableDeviceCacheAttributeGuard();
      if (registered) {
        guard.addFetchedRegion(1);
      }
      Set<Long> fetches = guard.addFetchQueryId(42L);
      guard.handleAttributeUpdate(attributeBatch(tags, old));
      Assert.assertEquals(registered, guard.isRegionFetched(1));
      guard.addFetchedRegion(1);
      // A new generation can be filled while an unrelated lookup blocks the queue.
      cache.putAttributes(database1, device, Map.of());
      Assert.assertEquals(Map.of(), cache.getDeviceAttribute(database1, device));
      fetches.remove(42L);
      guard.tryUpdateCache();
      Assert.assertNull(cache.getDeviceAttribute(database1, device));
    }
  }

  @Test
  public void testDelayedDetailsAfterDeletionAndNewerIncrementalUpdate() {
    TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    TableDeviceCacheAttributeGuard guard = new TableDeviceCacheAttributeGuard();
    guard.addFetchedRegion(1, 4L);
    // An older callback must not move the deletion boundary backwards.
    guard.addFetchedRegion(1, 2L);
    guard.addFetchedRegion(2, 7L);
    String[] tags = {"site", "rack", "delayed"};
    IDeviceID device = convertTagValuesToDeviceID(table1, tags);
    Map<String, Binary> delta =
        Map.of(attributeName1, new Binary("updated", TSFileConfig.STRING_CHARSET));
    Map<String, Binary> snapshot =
        Map.of(attributeName2, new Binary("retained", TSFileConfig.STRING_CHARSET));
    for (long version : new long[] {3, 4, 5}) {
      cache.putAttributes(database1, device, snapshot);
      TAttributeUpdateReq request = attributeBatch(tags, delta);
      request.getAttributeUpdateMap().get(1).setVersion(version);
      guard.handleAttributeUpdate(request);
      if (version <= 4) {
        // The read did not acknowledge these batches. We must invalidate, not ignore them.
        Assert.assertNull(cache.getDeviceAttribute(database1, device));
      } else {
        Map<String, Binary> expected = new HashMap<>(snapshot);
        expected.putAll(delta);
        Assert.assertEquals(expected, cache.getDeviceAttribute(database1, device));
      }
    }
  }

  @Test
  public void testDifferentAttributeBatchesAtTheSameVersion() {
    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    final TableDeviceCacheAttributeGuard guard = new TableDeviceCacheAttributeGuard();
    guard.addFetchedRegion(1);
    final String[] firstTags = {"hebei", "p_1", "d_0"};
    final String[] secondTags = {"hebei", "p_1", "d_1"};
    final IDeviceID first = convertTagValuesToDeviceID(table1, firstTags);
    final IDeviceID second = convertTagValuesToDeviceID(table1, secondTags);
    final Map<String, Binary> oldValue =
        Collections.singletonMap(attributeName1, new Binary("old", TSFileConfig.STRING_CHARSET));
    final Map<String, Binary> newValue =
        Collections.singletonMap(attributeName1, new Binary("new", TSFileConfig.STRING_CHARSET));
    cache.putAttributes(database1, first, oldValue);
    cache.putAttributes(database1, second, oldValue);

    guard.handleAttributeUpdate(attributeBatch(firstTags, newValue));
    Assert.assertEquals(newValue, cache.getDeviceAttribute(database1, first));
    final Set<Long> fetches = guard.addFetchQueryId(42);
    guard.handleAttributeUpdate(attributeBatch(secondTags, newValue));
    // A fetch already in progress can still install its old result.
    cache.putAttributes(database1, second, oldValue);
    fetches.remove(42L);
    guard.tryUpdateCache();
    Assert.assertNull(cache.getDeviceAttribute(database1, second));
    Assert.assertEquals(newValue, cache.getDeviceAttribute(database1, first));
  }

  private static TAttributeUpdateReq attributeBatch(String[] tags, Map<String, Binary> values) {
    final UpdateDetailContainer container = new UpdateDetailContainer();
    container.updateAttribute(table1, tags, values);
    final byte[] body = container.getUpdateContent(new AtomicInteger(4096), new AtomicBoolean());
    final Map<Integer, TSchemaRegionAttributeInfo> updates = new HashMap<>();
    updates.put(1, new TSchemaRegionAttributeInfo(3L, database1, ByteBuffer.wrap(body)));
    return new TAttributeUpdateReq(updates);
  }

  @Test
  public void testDeviceCache() {
    final TableDeviceSchemaCache cache = createTestCache();

    final Map<String, Binary> attributeMap = new HashMap<>();
    attributeMap.put(attributeName1, new Binary("new", TSFileConfig.STRING_CHARSET));
    attributeMap.put(attributeName2, new Binary("monthly", TSFileConfig.STRING_CHARSET));
    cache.putAttributes(
        database1,
        convertTagValuesToDeviceID(table1, new String[] {"hebei", "p_1", "d_0"}),
        new ConcurrentHashMap<>(attributeMap));
    Assert.assertEquals(
        attributeMap,
        cache.getDeviceAttribute(
            database1, convertTagValuesToDeviceID(table1, new String[] {"hebei", "p_1", "d_0"})));
    Assert.assertNull(
        cache.getDeviceAttribute(
            database1, convertTagValuesToDeviceID(table1, new String[] {"hebei", "p_1", "d_1"})));

    attributeMap.put(attributeName1, new Binary("old", TSFileConfig.STRING_CHARSET));
    cache.putAttributes(
        database1,
        convertTagValuesToDeviceID(table1, new String[] {"hebei", "p_1", "d_1"}),
        new HashMap<>(attributeMap));
    Assert.assertEquals(
        attributeMap,
        cache.getDeviceAttribute(
            database1, convertTagValuesToDeviceID(table1, new String[] {"hebei", "p_1", "d_1"})));

    attributeMap.put(attributeName2, new Binary("daily", TSFileConfig.STRING_CHARSET));
    cache.putAttributes(
        database1,
        convertTagValuesToDeviceID(table1, new String[] {"shandong", "p_1", "d_1"}),
        new ConcurrentHashMap<>(attributeMap));
    Assert.assertNull(
        cache.getDeviceAttribute(
            database1, convertTagValuesToDeviceID(table1, new String[] {"hebei", "p_1", "d_0"})));
    Assert.assertEquals(
        attributeMap,
        cache.getDeviceAttribute(
            database1,
            convertTagValuesToDeviceID(table1, new String[] {"shandong", "p_1", "d_1"})));

    final String table2 = "t2";
    attributeMap.put(attributeName1, new Binary("new", TSFileConfig.STRING_CHARSET));
    attributeMap.put(attributeName2, new Binary("monthly", TSFileConfig.STRING_CHARSET));
    cache.putAttributes(
        database1,
        convertTagValuesToDeviceID(table2, new String[] {"hebei", "p_1", "d_0"}),
        new ConcurrentHashMap<>(attributeMap));
    Assert.assertEquals(
        attributeMap,
        cache.getDeviceAttribute(
            database1, convertTagValuesToDeviceID(table2, new String[] {"hebei", "p_1", "d_0"})));
    Assert.assertNull(
        cache.getDeviceAttribute(
            database1, convertTagValuesToDeviceID(table1, new String[] {"hebei", "p_1", "d_1"})));

    attributeMap.put("type", new Binary("old", TSFileConfig.STRING_CHARSET));
    cache.putAttributes(
        database1,
        convertTagValuesToDeviceID(table2, new String[] {"hebei", "p_1", "d_1"}),
        new ConcurrentHashMap<>(attributeMap));
    Assert.assertEquals(
        attributeMap,
        cache.getDeviceAttribute(
            database1, convertTagValuesToDeviceID(table2, new String[] {"hebei", "p_1", "d_1"})));
    Assert.assertNull(
        cache.getDeviceAttribute(
            database1,
            convertTagValuesToDeviceID(table1, new String[] {"shandong", "p_1", "d_1"})));

    cache.invalidateAttributes(
        database1, convertTagValuesToDeviceID(table2, new String[] {"hebei", "p_1", "d_1"}));
    Assert.assertNull(
        cache.getDeviceAttribute(
            database1, convertTagValuesToDeviceID(table2, new String[] {"hebei", "p_1", "d_1"})));

    Assert.assertTrue(cache.getMemoryUsage() > 0);

    cache.invalidateAll();
    Assert.assertEquals(0, cache.getMemoryUsage());
  }

  @Test
  public void testInvalidateAllDevicesWithoutReadingTags() {
    final TableDeviceSchemaCache cache = createTestCache();
    final IDeviceID device = mock(IDeviceID.class);
    when(device.getTableName()).thenReturn(table1);
    cache.putAttributes(database1, device, Collections.emptyMap());
    cache.putAttributes(database2, device, Collections.emptyMap());
    Assert.assertNotNull(cache.getDeviceAttribute(database1, device));

    cache.invalidate(
        database1,
        table1,
        DeviceFilterUtil.convertToDevicePattern(
            new String[] {"root", database1, table1},
            3,
            Collections.singletonList(Collections.emptyList()),
            true));

    verify(device, never()).segment(anyInt());
    Assert.assertNull(cache.getDeviceAttribute(database1, device));
    Assert.assertNotNull(cache.getDeviceAttribute(database2, device));
  }

  @Test
  public void testInvalidateDevicesWithSparseTagPredicates() {
    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.createForTest(10_000L);
    final IDeviceID literalStar = mock(IDeviceID.class);
    when(literalStar.getTableName()).thenReturn(table1);
    when(literalStar.segment(2)).thenReturn("*");
    final IDeviceID otherValue = convertTagValuesToDeviceID(table1, new String[] {"a", "plain"});
    final IDeviceID nonNullTail =
        convertTagValuesToDeviceID(table1, new String[] {"b", "*", "zone"});
    final IDeviceID likeMatch = convertTagValuesToDeviceID(table1, new String[] {"c", "rack-1"});
    for (final IDeviceID device : Arrays.asList(literalStar, otherValue, nonNullTail, likeMatch)) {
      cache.putAttributes(database1, device, Collections.emptyMap());
      Assert.assertNotNull(cache.getDeviceAttribute(database1, device));
    }

    cache.invalidate(
        database1,
        table1,
        DeviceFilterUtil.convertToDevicePattern(
            new String[] {"root", database1, table1},
            3,
            Arrays.asList(
                Arrays.asList(
                    new TagFilter(new PreciseFilter("*"), 1),
                    new TagFilter(new PreciseFilter((String) null), 2)),
                Collections.singletonList(
                    new TagFilter(new LikeFilter("rack-%", Optional.empty()), 1))),
            true));

    verify(literalStar, never()).segment(1);
    Assert.assertNull(cache.getDeviceAttribute(database1, literalStar));
    Assert.assertNull(cache.getDeviceAttribute(database1, likeMatch));
    Assert.assertNotNull(cache.getDeviceAttribute(database1, otherValue));
    Assert.assertNotNull(cache.getDeviceAttribute(database1, nonNullTail));
  }

  @Test
  public void testLastCache() {
    final TableDeviceSchemaCache cache = createTestCache();

    final String[] device0 = new String[] {"hebei", "p_1", "d_0"};

    // Test get from empty cache
    Assert.assertNull(
        cache.getLastEntry(database1, convertTagValuesToDeviceID(table1, device0), "s0"));
    Assert.assertFalse(
        cache
            .getLastRow(
                database1,
                convertTagValuesToDeviceID(table1, device0),
                "s0",
                Collections.singletonList("s1"))
            .isPresent());
    Assert.assertFalse(
        cache
            .getLastRow(
                database1,
                convertTagValuesToDeviceID(table1, device0),
                "",
                Collections.singletonList("s1"))
            .isPresent());

    // Query update

    final TimeValuePair tv0 = new TimeValuePair(0L, new TsPrimitiveType.TsInt(0));
    final TimeValuePair tv1 = new TimeValuePair(1L, new TsPrimitiveType.TsInt(1));
    final TimeValuePair tv2 = new TimeValuePair(2L, new TsPrimitiveType.TsInt(2));

    updateLastCache4Query(
        cache,
        database1,
        convertTagValuesToDeviceID(table1, device0),
        new String[] {"s0", "s1", "s2"},
        new TimeValuePair[] {tv0, tv1, tv2});

    Assert.assertEquals(
        tv0, cache.getLastEntry(database1, convertTagValuesToDeviceID(table1, device0), "s0"));
    Assert.assertEquals(
        tv1, cache.getLastEntry(database1, convertTagValuesToDeviceID(table1, device0), "s1"));
    Assert.assertEquals(
        tv2, cache.getLastEntry(database1, convertTagValuesToDeviceID(table1, device0), "s2"));

    // Write update existing
    final TimeValuePair tv3 = new TimeValuePair(1L, new TsPrimitiveType.TsInt(3));

    cache.updateLastCacheIfExists(
        database1,
        convertTagValuesToDeviceID(table1, device0),
        new String[] {"s0", "s1", "s2", "s3"},
        new TimeValuePair[] {tv3, tv3, tv3, tv3});

    Assert.assertEquals(
        tv3, cache.getLastEntry(database1, convertTagValuesToDeviceID(table1, device0), "s0"));
    Assert.assertEquals(
        tv3, cache.getLastEntry(database1, convertTagValuesToDeviceID(table1, device0), "s1"));
    Assert.assertEquals(
        tv2, cache.getLastEntry(database1, convertTagValuesToDeviceID(table1, device0), "s2"));
    Assert.assertNull(
        cache.getLastEntry(database1, convertTagValuesToDeviceID(table1, device0), "s3"));

    // Test null hit measurements
    cache.declareLastCache(
        database1, convertTagValuesToDeviceID(table1, device0), new String[] {"s4"}, true);

    // Miss if the "null" time value pair is not in cache, meaning that the
    // entry is evicted
    Assert.assertNull(
        cache.getLastEntry(database1, convertTagValuesToDeviceID(table1, device0), "s4"));

    // Common query
    updateLastCache4Query(
        cache,
        database1,
        convertTagValuesToDeviceID(table1, device0),
        new String[] {"s4"},
        new TimeValuePair[] {TableDeviceLastCache.PLACEHOLDER_EMPTY_COLUMN});

    Assert.assertSame(
        TableDeviceLastCache.PLACEHOLDER_EMPTY_COLUMN,
        cache.getLastEntry(database1, convertTagValuesToDeviceID(table1, device0), "s4"));

    // Test null miss measurements
    Assert.assertNull(
        cache.getLastEntry(database1, convertTagValuesToDeviceID(table1, device0), "s5"));

    // Test lastRow
    Optional<Pair<OptionalLong, TsPrimitiveType[]>> result =
        cache.getLastRow(
            database1,
            convertTagValuesToDeviceID(table1, device0),
            "",
            Collections.singletonList("s2"));
    Assert.assertFalse(result.isPresent());

    updateLastCache4Query(
        cache,
        database1,
        convertTagValuesToDeviceID(table1, device0),
        new String[] {""},
        new TimeValuePair[] {new TimeValuePair(2L, TableDeviceLastCache.PLACEHOLDER_NO_VALUE)});

    updateLastCache4Query(
        cache,
        database1,
        convertTagValuesToDeviceID(table1, device0),
        new String[] {"s1"},
        new TimeValuePair[] {
          new TimeValuePair(2L, TableDeviceLastCache.PLACEHOLDER_NO_VALUE),
        });

    Assert.assertEquals(
        tv3, cache.getLastEntry(database1, convertTagValuesToDeviceID(table1, device0), "s1"));

    result =
        cache.getLastRow(
            database1, convertTagValuesToDeviceID(table1, device0), "", Arrays.asList("s2", "s1"));
    Assert.assertTrue(result.isPresent());
    Assert.assertTrue(result.get().getLeft().isPresent());
    Assert.assertEquals(OptionalLong.of(2L), result.get().getLeft());
    Assert.assertArrayEquals(
        new TsPrimitiveType[] {
          new TsPrimitiveType.TsInt(2), TableDeviceLastCache.PLACEHOLDER_NO_VALUE,
        },
        result.get().getRight());

    cache.declareLastCache(
        database1, convertTagValuesToDeviceID(table1, device0), new String[] {"s5"}, true);

    result =
        cache.getLastRow(
            database1,
            convertTagValuesToDeviceID(table1, device0),
            "s2",
            Arrays.asList("s0", "s1", "s4", "s5"));
    Assert.assertTrue(result.isPresent());
    Assert.assertTrue(result.get().getLeft().isPresent());
    Assert.assertEquals(OptionalLong.of(2L), result.get().getLeft());
    Assert.assertArrayEquals(
        new TsPrimitiveType[] {
          TableDeviceLastCache.PLACEHOLDER_STALE_VALUE,
          TableDeviceLastCache.PLACEHOLDER_NO_VALUE,
          TableDeviceLastCache.PLACEHOLDER_NO_VALUE,
          null
        },
        result.get().getRight());

    result =
        cache.getLastRow(
            database1,
            convertTagValuesToDeviceID(table1, device0),
            "s0",
            Arrays.asList("s0", "", "s1", "s4", "s5"));
    Assert.assertTrue(result.isPresent());
    Assert.assertTrue(result.get().getLeft().isPresent());
    Assert.assertEquals(OptionalLong.of(1L), result.get().getLeft());
    Assert.assertArrayEquals(
        new TsPrimitiveType[] {
          new TsPrimitiveType.TsInt(3),
          new TsPrimitiveType.TsLong(1),
          new TsPrimitiveType.TsInt(3),
          TableDeviceLastCache.PLACEHOLDER_NO_VALUE,
          null
        },
        result.get().getRight());

    // Test null source measurements
    result =
        cache.getLastRow(
            database1,
            convertTagValuesToDeviceID(table1, device0),
            "s4",
            Arrays.asList("s0", "s1", "s5"));
    Assert.assertTrue(result.isPresent());
    Assert.assertFalse(result.get().getLeft().isPresent());

    Assert.assertFalse(
        cache
            .getLastRow(
                database1,
                convertTagValuesToDeviceID(table1, device0),
                "s5",
                Arrays.asList("s0", "s1", "s5"))
            .isPresent());

    final String table2 = "t2";
    cache.invalidateLastCache(database1, convertTagValuesToDeviceID(table1, device0));
    cache.invalidate(database1);
    Assert.assertNull(
        cache.getLastEntry(database1, convertTagValuesToDeviceID(table1, device0), "s2"));

    // Invalidate table
    final String[] device1 = new String[] {"hebei", "p_1", "d_1"};
    final String[] device2 = new String[] {"hebei", "p_1", "d_2"};

    final String[] tempMeasurements = new String[] {"s0", "s1", "s2", "s3", "s4"};
    final TimeValuePair[] tempTimeValuePairs = new TimeValuePair[] {tv0, tv0, tv0, tv0, tv0};

    updateLastCache4Query(
        cache,
        database1,
        convertTagValuesToDeviceID(table2, device0),
        tempMeasurements,
        tempTimeValuePairs);
    updateLastCache4Query(
        cache,
        database1,
        convertTagValuesToDeviceID(table2, device1),
        tempMeasurements,
        tempTimeValuePairs);
    updateLastCache4Query(
        cache,
        database1,
        convertTagValuesToDeviceID(table2, device2),
        tempMeasurements,
        tempTimeValuePairs);

    // Test cache eviction
    Assert.assertNull(
        cache.getLastEntry(database1, convertTagValuesToDeviceID(table2, device0), "s2"));

    cache.invalidateLastCache(database1, table2);

    Assert.assertNull(
        cache.getLastEntry(database1, convertTagValuesToDeviceID(table2, device1), "s2"));
    Assert.assertNull(
        cache.getLastEntry(database1, convertTagValuesToDeviceID(table2, device2), "s2"));

    // Test Long.MIN_VALUE
    updateLastCache4Query(
        cache,
        database1,
        convertTagValuesToDeviceID(table2, device0),
        new String[] {"", "s2"},
        new TimeValuePair[] {
          new TimeValuePair(Long.MIN_VALUE, TableDeviceLastCache.PLACEHOLDER_NO_VALUE),
          TableDeviceLastCache.PLACEHOLDER_EMPTY_COLUMN
        });

    result =
        cache.getLastRow(
            database1, convertTagValuesToDeviceID(table2, device0), "", Arrays.asList("s2", "s3"));
    Assert.assertTrue(result.isPresent());
    Assert.assertTrue(result.get().getLeft().isPresent());
    Assert.assertEquals(OptionalLong.of(Long.MIN_VALUE), result.get().getLeft());
    Assert.assertArrayEquals(
        new TsPrimitiveType[] {TableDeviceLastCache.PLACEHOLDER_NO_VALUE, null},
        result.get().getRight());

    updateLastCache4Query(
        cache,
        database1,
        convertTagValuesToDeviceID(table2, device0),
        new String[] {"s3"},
        new TimeValuePair[] {new TimeValuePair(Long.MIN_VALUE, new TsPrimitiveType.TsInt(3))});

    result =
        cache.getLastRow(
            database1,
            convertTagValuesToDeviceID(table2, device0),
            "s3",
            Arrays.asList("s2", "s3"));
    Assert.assertTrue(result.isPresent());
    Assert.assertTrue(result.get().getLeft().isPresent());
    Assert.assertEquals(OptionalLong.of(Long.MIN_VALUE), result.get().getLeft());
    Assert.assertArrayEquals(
        new TsPrimitiveType[] {
          TableDeviceLastCache.PLACEHOLDER_NO_VALUE, new TsPrimitiveType.TsInt(3),
        },
        result.get().getRight());

    result =
        cache.getLastRow(
            database1, convertTagValuesToDeviceID(table2, device0), "", Arrays.asList("s2", "s3"));
    Assert.assertTrue(result.isPresent());
    Assert.assertTrue(result.get().getLeft().isPresent());
    Assert.assertEquals(OptionalLong.of(Long.MIN_VALUE), result.get().getLeft());
    Assert.assertArrayEquals(
        new TsPrimitiveType[] {
          TableDeviceLastCache.PLACEHOLDER_NO_VALUE, new TsPrimitiveType.TsInt(3),
        },
        result.get().getRight());

    cache.invalidateLastCache();
    cache.invalidateLastCache();
    Assert.assertTrue(cache.getMemoryUsage() > 0);
  }

  @Test
  public void testUpdateNonExistWhenWriting() {
    final String[] device0 = new String[] {"hebei", "p_1", "d_0"};

    final TimeValuePair tv3 = new TimeValuePair(1L, new TsPrimitiveType.TsInt(3));

    final String[] testMeasurements = new String[] {"s0", "s1", "s2", "s3"};
    final TimeValuePair[] testTimeValuePairs = new TimeValuePair[] {tv3, tv3, tv3, tv3};

    // Test disable put cache by writing
    final TableDeviceSchemaCache cache = createTestCache();

    cache.updateLastCacheIfExists(
        database1,
        convertTagValuesToDeviceID(table2, device0),
        testMeasurements,
        testTimeValuePairs);
    cache.updateLastCacheIfExists(
        database2,
        convertTagValuesToDeviceID(table1, device0),
        testMeasurements,
        testTimeValuePairs);

    Assert.assertNull(
        cache.getLastEntry(database1, convertTagValuesToDeviceID(table2, device0), "s2"));
    Assert.assertNull(
        cache.getLastEntry(database2, convertTagValuesToDeviceID(table1, device0), "s2"));

    updateLastCache4Query(
        cache,
        database1,
        convertTagValuesToDeviceID(table1, device0),
        new String[] {"s0"},
        new TimeValuePair[] {new TimeValuePair(0L, new TsPrimitiveType.TsInt(2))});
    cache.updateLastCacheIfExists(
        database1,
        convertTagValuesToDeviceID(table1, device0),
        testMeasurements,
        testTimeValuePairs);

    Assert.assertEquals(
        tv3, cache.getLastEntry(database1, convertTagValuesToDeviceID(table1, device0), "s0"));
    Assert.assertNull(
        cache.getLastEntry(database1, convertTagValuesToDeviceID(table1, device0), "s2"));
  }

  @Test
  public void testLastCacheIsInvalidatedWhenTableNeedLastCacheTurnsFalse() {
    final String[] device0 = new String[] {"hebei", "p_1", "d_0"};
    final IDeviceID deviceID = convertTagValuesToDeviceID(table1, device0);
    final String[] measurements = new String[] {measurement1};
    final TimeValuePair[] values =
        new TimeValuePair[] {new TimeValuePair(1L, new TsPrimitiveType.TsInt(1))};

    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    updateLastCache4Query(cache, database1, deviceID, measurements, values);
    Assert.assertEquals(values[0], cache.getLastEntry(database1, deviceID, measurement1));

    final TsTable disabledTable =
        new TsTable(DataNodeTableCache.getInstance().getTable(database1, table1));
    disabledTable.addProp(TsTable.NEED_LAST_CACHE_PROPERTY, Boolean.FALSE.toString());
    DataNodeTableCache.getInstance().preUpdateTable(database1, disabledTable, null);
    DataNodeTableCache.getInstance().commitUpdateTable(database1, table1, null, null);

    try {
      Assert.assertNull(cache.getLastEntry(database1, deviceID, measurement1));
    } finally {
      final TsTable enabledTable = new TsTable(disabledTable);
      enabledTable.removeProp(TsTable.NEED_LAST_CACHE_PROPERTY);
      DataNodeTableCache.getInstance().preUpdateTable(database1, enabledTable, null);
      DataNodeTableCache.getInstance().commitUpdateTable(database1, table1, null, null);
    }
  }

  @Test
  public void testLastCacheIsInvalidatedWhenTableNeedLastCacheSetFalseWithoutCachedTable() {
    final String database = "sg_missing_table_cache";
    final String tableName = "t_missing_table_cache";
    final String[] device0 = new String[] {"hebei", "p_1", "d_0"};
    final IDeviceID deviceID = convertTagValuesToDeviceID(tableName, device0);
    final String[] measurements = new String[] {measurement1};
    final TimeValuePair[] values =
        new TimeValuePair[] {new TimeValuePair(1L, new TsPrimitiveType.TsInt(1))};

    final TsTable enabledTable =
        new TsTable(DataNodeTableCache.getInstance().getTable(database1, table1));
    enabledTable.renameTable(tableName);
    DataNodeTableCache.getInstance().preUpdateTable(database, enabledTable, null);
    DataNodeTableCache.getInstance().commitUpdateTable(database, tableName, null, null);

    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    updateLastCache4Query(cache, database, deviceID, measurements, values);
    Assert.assertEquals(values[0], cache.getLastEntry(database, deviceID, measurement1));

    try {
      DataNodeTableCache.getInstance().invalid(database);
      final TsTable disabledTable = new TsTable(enabledTable);
      disabledTable.addProp(TsTable.NEED_LAST_CACHE_PROPERTY, Boolean.FALSE.toString());
      DataNodeTableCache.getInstance().preUpdateTable(database, disabledTable, null);

      Assert.assertNull(cache.getLastEntry(database, deviceID, measurement1));
    } finally {
      DataNodeTableCache.getInstance().invalid(database);
    }
  }

  @Test
  public void testLastCacheIsInvalidatedWhenDatabaseNeedLastCacheTurnsFalse() {
    final String[] device0 = new String[] {"hebei", "p_1", "d_0"};
    final IDeviceID deviceInDatabase1 = convertTagValuesToDeviceID(table1, device0);
    final IDeviceID deviceInDatabase2 = convertTagValuesToDeviceID(table1, device0);
    final String[] measurements = new String[] {measurement1};
    final TimeValuePair[] values =
        new TimeValuePair[] {new TimeValuePair(1L, new TsPrimitiveType.TsInt(1))};

    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    updateLastCache4Query(cache, database1, deviceInDatabase1, measurements, values);
    updateLastCache4Query(cache, database2, deviceInDatabase2, measurements, values);
    Assert.assertEquals(values[0], cache.getLastEntry(database1, deviceInDatabase1, measurement1));
    Assert.assertEquals(values[0], cache.getLastEntry(database2, deviceInDatabase2, measurement1));

    final PartitionCache partitionCache = new PartitionCache();
    try {
      final TDatabaseSchema enabledSchema = new TDatabaseSchema();
      enabledSchema.setNeedLastCache(true);
      partitionCache.updateDatabaseCache(Collections.singletonMap(database1, enabledSchema));
      Assert.assertEquals(
          values[0], cache.getLastEntry(database1, deviceInDatabase1, measurement1));

      final TDatabaseSchema disabledSchema = new TDatabaseSchema();
      disabledSchema.setNeedLastCache(false);
      partitionCache.updateDatabaseCache(Collections.singletonMap(database1, disabledSchema));

      Assert.assertNull(cache.getLastEntry(database1, deviceInDatabase1, measurement1));
      Assert.assertEquals(
          values[0], cache.getLastEntry(database2, deviceInDatabase2, measurement1));
    } finally {
      partitionCache.invalidAllCache();
    }
  }

  @Test
  public void testNeedLastCacheFalseSkipsInitLastCache() {
    final String[] device0 = new String[] {"hebei", "p_1", "d_0"};
    final String[] measurements = new String[] {measurement1};
    final TimeValuePair[] values =
        new TimeValuePair[] {new TimeValuePair(1L, new TsPrimitiveType.TsInt(1))};

    final TableDeviceSchemaCache cache = createTestCache();
    final IDeviceID disabledDevice =
        convertTagValuesToDeviceID(tableNeedLastCacheDisabled, device0);

    cache.declareLastCache(database1, disabledDevice, measurements, true);
    cache.updateLastCacheIfExists(database1, disabledDevice, measurements, values);

    Assert.assertNull(cache.getLastEntry(database1, disabledDevice, measurement1));

    final IDeviceID enabledDevice = convertTagValuesToDeviceID(table1, device0);
    cache.declareLastCache(database1, enabledDevice, measurements, true);
    cache.updateLastCacheIfExists(database1, enabledDevice, measurements, values);

    Assert.assertEquals(values[0], cache.getLastEntry(database1, enabledDevice, measurement1));
  }

  private void updateLastCache4Query(
      final TableDeviceSchemaCache cache,
      final String database,
      final IDeviceID deviceID,
      final String[] measurement,
      final TimeValuePair[] data) {
    cache.declareLastCache(database, deviceID, measurement, true);
    cache.putBackLastCache(database, deviceID, measurement, null, data, true);
  }

  @Test
  public void testIntern() {
    final String a = "s1";
    // Different from "a"
    final String b = new String(a.getBytes());

    Assert.assertSame(
        DataNodeTableCache.getInstance().tryGetInternColumnName(database1, table1, a),
        DataNodeTableCache.getInstance().tryGetInternColumnName(database1, table1, b));
  }
}
