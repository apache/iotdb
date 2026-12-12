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

package org.apache.iotdb.db.queryengine.execution.fragment;

import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.FieldColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TimeColumnSchema;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.DeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.NonAlignedDeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceLastCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableId;
import org.apache.iotdb.db.schemaengine.lease.MetadataLeaseManager;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.StringArrayDeviceID;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class DataNodeQueryContextTest {

  private static final String TEST_DATABASE = "query_context_test_db";
  private static final String TEST_TABLE = "t1";
  private static final String TEST_MEASUREMENT = "s10";

  @Test
  public void testInvalidateDeclaredLastCachesOnFailure() {
    MetadataLeaseManager.getInstance().recoveryLeaseForTest(true);
    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    final IDeviceID device = new StringArrayDeviceID("root.__query_context_test_db.d1");
    final String database = "root.__query_context_test_db";
    final TimeValuePair value = new TimeValuePair(10L, new TsPrimitiveType.TsInt(10));
    final DataNodeQueryContext context = new DataNodeQueryContext();

    try {
      cache.declareLastCache(database, device, new String[] {"s1"}, false);
      cache.putBackLastCache(
          database, device, new String[] {"s1"}, null, new TimeValuePair[] {value}, false);
      Assert.assertEquals(value, cache.getLastEntry(null, device, "s1"));

      context.registerDeviceAndDeclareLastCache(null, device, () -> {});
      context.invalidateDeclaredLastCaches();

      Assert.assertTrue(context.isLastCacheInvalidationStarted());
      Assert.assertNull(cache.getLastEntry(null, device, "s1"));
    } finally {
      cache.invalidateDeviceEntries(
          Collections.singletonMap(
              new TableId(null, device.getTableName()), Collections.singleton(device)));
    }
  }

  @Test
  public void testCacheHitRegionNeverPutsBackPartialLastCache() {
    MetadataLeaseManager.getInstance().recoveryLeaseForTest(true);
    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    registerTable();
    final IDeviceID device = new StringArrayDeviceID(TEST_TABLE, "d1");
    final TimeValuePair cachedValue = new TimeValuePair(10L, new TsPrimitiveType.TsInt(20240924));

    try {
      // A previous query has put back the complete last value of the device.
      cache.declareLastCache(TEST_DATABASE, device, new String[] {TEST_MEASUREMENT}, true);
      cache.putBackLastCache(
          TEST_DATABASE,
          device,
          new String[] {TEST_MEASUREMENT},
          null,
          new TimeValuePair[] {cachedValue},
          true);
      Assert.assertEquals(cachedValue, cache.getLastEntry(TEST_DATABASE, device, TEST_MEASUREMENT));

      final DataNodeQueryContext context = new DataNodeQueryContext();
      final QualifiedObjectName tableName = new QualifiedObjectName(TEST_DATABASE, TEST_TABLE);
      final DeviceEntry deviceEntry = new NonAlignedDeviceEntry(device, new Binary[0]);
      // The device spans two regions on this DataNode. One region is served by the cache hit and
      // contributes nothing; the other one is scanned and gets all nulls.
      context.addUnCachedDeviceIfAbsent(tableName, deviceEntry, 2);
      context.mergeScannedValuesAndDecreaseScanCount(
          tableName,
          deviceEntry,
          Collections.singletonList(TEST_MEASUREMENT),
          Collections.singletonList(TableDeviceLastCache.PLACEHOLDER_EMPTY_COLUMN));

      Assert.assertEquals(1, context.getDeviceInfo(tableName, deviceEntry).left.intValue());
      // The partial scan result must never delete the value cached by the complete scan.
      Assert.assertEquals(cachedValue, cache.getLastEntry(TEST_DATABASE, device, TEST_MEASUREMENT));
    } finally {
      cache.invalidateAll();
      DataNodeTableCache.getInstance().invalid(TEST_DATABASE);
    }
  }

  @Test
  public void testLastCacheUpdatedOnlyAfterAllRegionsScanned() {
    MetadataLeaseManager.getInstance().recoveryLeaseForTest(true);
    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    registerTable();
    final IDeviceID device = new StringArrayDeviceID(TEST_TABLE, "d2");
    final TimeValuePair value = new TimeValuePair(10L, new TsPrimitiveType.TsInt(20240924));

    try {
      final DataNodeQueryContext context = new DataNodeQueryContext();
      final QualifiedObjectName tableName = new QualifiedObjectName(TEST_DATABASE, TEST_TABLE);
      final DeviceEntry deviceEntry = new NonAlignedDeviceEntry(device, new Binary[0]);
      // Cold cache: both regions of the device miss and are registered for scanning.
      cache.declareLastCache(TEST_DATABASE, device, new String[] {TEST_MEASUREMENT}, true);
      context.addUnCachedDeviceIfAbsent(tableName, deviceEntry, 2);

      context.mergeScannedValuesAndDecreaseScanCount(
          tableName,
          deviceEntry,
          Collections.singletonList(TEST_MEASUREMENT),
          Collections.singletonList(TableDeviceLastCache.PLACEHOLDER_EMPTY_COLUMN));
      Assert.assertNull(cache.getLastEntry(TEST_DATABASE, device, TEST_MEASUREMENT));

      context.mergeScannedValuesAndDecreaseScanCount(
          tableName,
          deviceEntry,
          Collections.singletonList(TEST_MEASUREMENT),
          Collections.singletonList(value));
      Assert.assertEquals(value, cache.getLastEntry(TEST_DATABASE, device, TEST_MEASUREMENT));
    } finally {
      cache.invalidateAll();
      DataNodeTableCache.getInstance().invalid(TEST_DATABASE);
    }
  }

  @Test
  public void testSiblingMissAfterCacheHitNeverTouchesTheCache() {
    MetadataLeaseManager.getInstance().recoveryLeaseForTest(true);
    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    registerTable();
    final IDeviceID device = new StringArrayDeviceID(TEST_TABLE, "d3");
    final QualifiedObjectName tableName = new QualifiedObjectName(TEST_DATABASE, TEST_TABLE);
    final DeviceEntry deviceEntry = new NonAlignedDeviceEntry(device, new Binary[0]);
    final TimeValuePair cachedValue = new TimeValuePair(10L, new TsPrimitiveType.TsInt(1));

    try {
      // A previous attempt has put back the complete last value of the device.
      cache.declareLastCache(TEST_DATABASE, device, new String[] {TEST_MEASUREMENT}, true);
      cache.putBackLastCache(
          TEST_DATABASE,
          device,
          new String[] {TEST_MEASUREMENT},
          null,
          new TimeValuePair[] {cachedValue},
          true);

      final DataNodeQueryContext context = new DataNodeQueryContext();
      final AtomicBoolean declarationRan = new AtomicBoolean();
      // The first fragment instance hits the cache and fixes this attempt in CACHE_HIT mode.
      final Optional<TimeValuePair> hit =
          context.accessDeviceLastCache(
              tableName,
              deviceEntry,
              2,
              () ->
                  Optional.ofNullable(cache.getLastEntry(TEST_DATABASE, device, TEST_MEASUREMENT)),
              () -> declarationRan.set(true));
      Assert.assertTrue(hit.isPresent());
      Assert.assertEquals(cachedValue, hit.get());
      Assert.assertFalse(declarationRan.get());

      // The entry is evicted before a sibling instance reaches the device.
      cache.invalidateLastCache(TEST_DATABASE, device);
      Assert.assertNull(cache.getLastEntry(TEST_DATABASE, device, TEST_MEASUREMENT));

      // The sibling misses, so it only scans: no registration, no declaration, no cache write.
      final Optional<TimeValuePair> siblingMiss =
          context.accessDeviceLastCache(
              tableName,
              deviceEntry,
              2,
              () ->
                  Optional.ofNullable(cache.getLastEntry(TEST_DATABASE, device, TEST_MEASUREMENT)),
              () -> declarationRan.set(true));
      Assert.assertFalse(siblingMiss.isPresent());
      Assert.assertFalse(declarationRan.get());
      Assert.assertNull(context.getDeviceInfo(tableName, deviceEntry));
      Assert.assertNull(cache.getLastEntry(TEST_DATABASE, device, TEST_MEASUREMENT));

      // The scan result of the sibling neither merges nor writes the cache back.
      context.mergeScannedValuesAndDecreaseScanCount(
          tableName,
          deviceEntry,
          Collections.singletonList(TEST_MEASUREMENT),
          Collections.singletonList(cachedValue));
      Assert.assertNull(cache.getLastEntry(TEST_DATABASE, device, TEST_MEASUREMENT));
    } finally {
      cache.invalidateAll();
      DataNodeTableCache.getInstance().invalid(TEST_DATABASE);
    }
  }

  @Test
  public void testFirstMissRegistersScanAndSiblingsSkipLookup() {
    MetadataLeaseManager.getInstance().recoveryLeaseForTest(true);
    final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();
    registerTable();
    final IDeviceID device = new StringArrayDeviceID(TEST_TABLE, "d4");
    final QualifiedObjectName tableName = new QualifiedObjectName(TEST_DATABASE, TEST_TABLE);
    final DeviceEntry deviceEntry = new NonAlignedDeviceEntry(device, new Binary[0]);
    final TimeValuePair firstRegionValue = new TimeValuePair(10L, new TsPrimitiveType.TsInt(1));
    final TimeValuePair secondRegionValue = new TimeValuePair(20L, new TsPrimitiveType.TsInt(2));

    try {
      final DataNodeQueryContext context = new DataNodeQueryContext();
      final AtomicInteger declarationCount = new AtomicInteger();
      final Runnable registerAndDeclare =
          () -> {
            declarationCount.incrementAndGet();
            cache.declareLastCache(TEST_DATABASE, device, new String[] {TEST_MEASUREMENT}, true);
          };

      // The first fragment instance misses: it registers the device for scanning and declares the
      // placeholder of this attempt.
      final Optional<TimeValuePair> first =
          context.accessDeviceLastCache(
              tableName,
              deviceEntry,
              2,
              () ->
                  Optional.ofNullable(cache.getLastEntry(TEST_DATABASE, device, TEST_MEASUREMENT)),
              registerAndDeclare);
      Assert.assertFalse(first.isPresent());
      Assert.assertEquals(1, declarationCount.get());
      Assert.assertEquals(2, context.getDeviceInfo(tableName, deviceEntry).left.intValue());

      // A sibling instance of the scanning device skips the cache lookup.
      final Optional<TimeValuePair> sibling =
          context.accessDeviceLastCache(
              tableName,
              deviceEntry,
              2,
              () -> {
                Assert.fail("the cache lookup must be skipped once a sibling is scanning");
                return Optional.empty();
              },
              registerAndDeclare);
      Assert.assertFalse(sibling.isPresent());
      Assert.assertEquals(1, declarationCount.get());

      // Only the complete merge of all the regions is put back.
      context.mergeScannedValuesAndDecreaseScanCount(
          tableName,
          deviceEntry,
          Collections.singletonList(TEST_MEASUREMENT),
          Collections.singletonList(firstRegionValue));
      Assert.assertNull(cache.getLastEntry(TEST_DATABASE, device, TEST_MEASUREMENT));

      context.mergeScannedValuesAndDecreaseScanCount(
          tableName,
          deviceEntry,
          Collections.singletonList(TEST_MEASUREMENT),
          Collections.singletonList(secondRegionValue));
      Assert.assertEquals(
          secondRegionValue, cache.getLastEntry(TEST_DATABASE, device, TEST_MEASUREMENT));
    } finally {
      cache.invalidateAll();
      DataNodeTableCache.getInstance().invalid(TEST_DATABASE);
    }
  }

  private static void registerTable() {
    final TsTable table = new TsTable(TEST_TABLE);
    table.addColumnSchema(new TimeColumnSchema("time", TSDataType.INT64));
    table.addColumnSchema(
        new FieldColumnSchema(
            TEST_MEASUREMENT, TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    DataNodeTableCache.getInstance().preUpdateTable(TEST_DATABASE, table, null);
    DataNodeTableCache.getInstance().commitUpdateTable(TEST_DATABASE, TEST_TABLE, null, null);
  }
}
