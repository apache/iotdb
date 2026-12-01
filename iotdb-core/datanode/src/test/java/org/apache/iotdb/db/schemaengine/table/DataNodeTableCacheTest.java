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

package org.apache.iotdb.db.schemaengine.table;

import org.apache.iotdb.commons.exception.MetadataLeaseFencedException.LeaseFencedRetryPolicy;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.schema.table.NonCommittableTsTable;
import org.apache.iotdb.commons.schema.table.PreDeleteTsTable;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.TsTableInternalRPCUtil;
import org.apache.iotdb.commons.schema.table.column.FieldColumnSchema;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.Pair;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Semaphore;

public class DataNodeTableCacheTest {

  private static final String DATABASE = "interrupted_fetch_database";
  private static final String TABLE_CACHE_TEST_DATABASE = "root.table_cache_test";
  private static final String TABLE_NAME = "table1";

  @Test
  public void localReadUsesCommittedSchemaWithoutResolvingPendingUpdates() {
    final ITableCache cache = DataNodeTableCache.getInstance();
    cache.invalid(TABLE_CACHE_TEST_DATABASE);
    try {
      final TsTable initial = createTable(TABLE_NAME);
      cache.preUpdateTable(TABLE_CACHE_TEST_DATABASE, initial, null);
      Assert.assertNull(cache.getTableInCache(TABLE_CACHE_TEST_DATABASE, TABLE_NAME));
      cache.commitUpdateTable(TABLE_CACHE_TEST_DATABASE, TABLE_NAME, null, null);
      Assert.assertSame(initial, cache.getTableInCache(TABLE_CACHE_TEST_DATABASE, TABLE_NAME));
      final TsTable updated = new TsTable(initial);
      cache.preUpdateTable(TABLE_CACHE_TEST_DATABASE, updated, null);
      Assert.assertSame(initial, cache.getTableInCache(TABLE_CACHE_TEST_DATABASE, TABLE_NAME));
      cache.commitUpdateTable(TABLE_CACHE_TEST_DATABASE, TABLE_NAME, null, null);
      Assert.assertSame(updated, cache.getTableInCache(TABLE_CACHE_TEST_DATABASE, TABLE_NAME));
    } finally {
      cache.invalid(TABLE_CACHE_TEST_DATABASE);
    }
  }

  @Test
  public void preDeleteInvalidatesTableSchemaVersionOnlyOnce() {
    final ITableCache cache = DataNodeTableCache.getInstance();
    cache.invalid(TABLE_CACHE_TEST_DATABASE);
    try {
      cache.preUpdateTable(TABLE_CACHE_TEST_DATABASE, createTable(TABLE_NAME), null);
      cache.commitUpdateTable(TABLE_CACHE_TEST_DATABASE, TABLE_NAME, null, null);
      final long versionBeforePreDelete = cache.getInstanceVersion();

      cache.preUpdateTable(TABLE_CACHE_TEST_DATABASE, new PreDeleteTsTable(TABLE_NAME), null);
      final long versionAfterPreDelete = cache.getInstanceVersion();

      Assert.assertTrue(versionAfterPreDelete > versionBeforePreDelete);
      Assert.assertNull(cache.getTableInCache(TABLE_CACHE_TEST_DATABASE, TABLE_NAME));

      cache.preUpdateTable(TABLE_CACHE_TEST_DATABASE, new PreDeleteTsTable(TABLE_NAME), null);

      Assert.assertEquals(versionAfterPreDelete, cache.getInstanceVersion());
    } finally {
      cache.invalid(TABLE_CACHE_TEST_DATABASE);
    }
  }

  @Test
  public void interruptedFetchDoesNotLeakSemaphorePermit() throws Exception {
    final ITableCache cache = DataNodeTableCache.getInstance();
    cache.invalid(DATABASE);
    try {
      final Semaphore fetchTableSemaphore = getFetchTableSemaphore(cache);
      final int permitsBeforeFetch = fetchTableSemaphore.availablePermits();

      Thread.currentThread().interrupt();
      try {
        Assert.assertFalse(cache.isDatabaseExist(DATABASE));
      } finally {
        Thread.interrupted();
      }

      Assert.assertEquals(permitsBeforeFetch, fetchTableSemaphore.availablePermits());
    } finally {
      cache.invalid(DATABASE);
    }
  }

  @Test
  public void commitUpdateTableIsIdempotent() {
    final ITableCache cache = DataNodeTableCache.getInstance();
    cache.invalid(TABLE_CACHE_TEST_DATABASE);
    try {
      cache.preUpdateTable(TABLE_CACHE_TEST_DATABASE, createTable(TABLE_NAME), null);

      cache.commitUpdateTable(TABLE_CACHE_TEST_DATABASE, TABLE_NAME, null, null);
      cache.commitUpdateTable(TABLE_CACHE_TEST_DATABASE, TABLE_NAME, null, null);

      Assert.assertEquals(
          TABLE_NAME, cache.getTable(TABLE_CACHE_TEST_DATABASE, TABLE_NAME).getTableName());
    } finally {
      cache.invalid(TABLE_CACHE_TEST_DATABASE);
    }
  }

  @Test
  public void commitAfterRollbackUpdateTableIsIgnored() {
    final ITableCache cache = DataNodeTableCache.getInstance();
    cache.invalid(TABLE_CACHE_TEST_DATABASE);
    try {
      cache.preUpdateTable(TABLE_CACHE_TEST_DATABASE, createTable(TABLE_NAME), null);

      cache.rollbackUpdateTable(TABLE_CACHE_TEST_DATABASE, TABLE_NAME, null, null);
      cache.commitUpdateTable(TABLE_CACHE_TEST_DATABASE, TABLE_NAME, null, null);

      Assert.assertNull(cache.getTable(TABLE_CACHE_TEST_DATABASE, TABLE_NAME, false));
    } finally {
      cache.invalid(TABLE_CACHE_TEST_DATABASE);
    }
  }

  @Test
  public void rollbackRenameTableRestoresOldName() {
    final ITableCache cache = DataNodeTableCache.getInstance();
    final String newTableName = "table2";
    cache.invalid(TABLE_CACHE_TEST_DATABASE);
    try {
      cache.preUpdateTable(TABLE_CACHE_TEST_DATABASE, createTable(TABLE_NAME), null);
      cache.commitUpdateTable(TABLE_CACHE_TEST_DATABASE, TABLE_NAME, null, null);

      cache.preUpdateTable(TABLE_CACHE_TEST_DATABASE, createTable(newTableName), TABLE_NAME);
      cache.rollbackUpdateTable(TABLE_CACHE_TEST_DATABASE, newTableName, TABLE_NAME, null);

      Assert.assertEquals(
          TABLE_NAME, cache.getTable(TABLE_CACHE_TEST_DATABASE, TABLE_NAME).getTableName());
      Assert.assertNull(cache.getTable(TABLE_CACHE_TEST_DATABASE, newTableName, false));
    } finally {
      cache.invalid(TABLE_CACHE_TEST_DATABASE);
    }
  }

  @Test
  public void commitRenameRepairsCacheWhenPreReleaseWasMissed() throws Exception {
    final ITableCache cache = DataNodeTableCache.getInstance();
    final String oldName = "table1";
    final String newName = "table2";
    cache.invalid(TABLE_CACHE_TEST_DATABASE);
    try {
      // The activation snapshot of a DataNode that started during the pre-release: the old name is
      // a using table, and it is also marked as NonCommittable.
      final Map<String, List<TsTable>> usingTables = new HashMap<>();
      usingTables.put(TABLE_CACHE_TEST_DATABASE, Collections.singletonList(createTable(oldName)));
      final Map<String, List<TsTable>> specialTables = new HashMap<>();
      specialTables.put(
          TABLE_CACHE_TEST_DATABASE, Collections.singletonList(new NonCommittableTsTable(oldName)));
      cache.init(
          TsTableInternalRPCUtil.serializeTableInitializationInfo(usingTables, specialTables));

      // The commit is the only sign of the rename, and the HA broadcast may send it more than once.
      cache.commitUpdateTable(TABLE_CACHE_TEST_DATABASE, newName, oldName, null);
      assertRenameRepaired(cache, oldName, newName);
      cache.commitUpdateTable(TABLE_CACHE_TEST_DATABASE, newName, oldName, null);
      assertRenameRepaired(cache, oldName, newName);
    } finally {
      cache.invalid(TABLE_CACHE_TEST_DATABASE);
    }
  }

  @Test
  public void fetchingPreDeleteTableReportsDedicatedStatusCode() throws Exception {
    final ITableCache cache = DataNodeTableCache.getInstance();
    cache.invalid(DATABASE);
    try {
      // Hold the table as pending-delete, which is what makes the fetch below conclude that the
      // table is still being deleted.
      cache.preUpdateTable(DATABASE, new PreDeleteTsTable(TABLE_NAME), null);

      final Map<String, Map<String, TsTable>> fetchedTables = new HashMap<>();
      fetchedTables.put(
          DATABASE, Collections.singletonMap(TABLE_NAME, new PreDeleteTsTable(TABLE_NAME)));

      final InvocationTargetException thrown =
          Assert.assertThrows(
              InvocationTargetException.class,
              () -> updateDeleteTable(cache, fetchedTables, TABLE_NAME));

      final SemanticException cause = (SemanticException) thrown.getCause();
      Assert.assertEquals(TSStatusCode.TABLE_IN_PRE_DELETE.getStatusCode(), cause.getErrorCode());
    } finally {
      cache.invalid(DATABASE);
    }
  }

  @Test
  public void fetchingMissingPreDeleteEntryReportsDedicatedStatusCode() throws Exception {
    final ITableCache cache = DataNodeTableCache.getInstance();
    cache.invalid(DATABASE);
    try {
      cache.preUpdateTable(DATABASE, createTable(TABLE_NAME), null);
      cache.commitUpdateTable(DATABASE, TABLE_NAME, null, null);
      cache.preUpdateTable(DATABASE, new PreDeleteTsTable(TABLE_NAME), null);

      final InvocationTargetException thrown =
          Assert.assertThrows(
              InvocationTargetException.class,
              () -> updateDeleteTable(cache, Collections.emptyMap(), TABLE_NAME));

      final SemanticException cause = (SemanticException) thrown.getCause();
      Assert.assertEquals(TSStatusCode.TABLE_IN_PRE_DELETE.getStatusCode(), cause.getErrorCode());
      Assert.assertNull(cache.getTableInCache(DATABASE, TABLE_NAME));
      Assert.assertTrue(
          getSpecialStatusTable(cache, DATABASE, TABLE_NAME) instanceof PreDeleteTsTable);
    } finally {
      cache.invalid(DATABASE);
    }
  }

  @Test
  public void stalePreDeleteFetchDoesNotClearUpdatedPreDeleteMarker() throws Exception {
    final ITableCache cache = DataNodeTableCache.getInstance();
    cache.invalid(DATABASE);
    try {
      cache.preUpdateTable(DATABASE, createTable(TABLE_NAME), null);
      cache.commitUpdateTable(DATABASE, TABLE_NAME, null, null);
      cache.preUpdateTable(DATABASE, new PreDeleteTsTable(TABLE_NAME), null);
      final Map<String, Map<String, Long>> previousVersions =
          getSpecialStatusVersions(cache, DATABASE, TABLE_NAME);

      cache.preUpdateTable(DATABASE, new PreDeleteTsTable(TABLE_NAME), null);

      final Map<String, Map<String, TsTable>> fetchedTables = new HashMap<>();
      fetchedTables.put(DATABASE, Collections.singletonMap(TABLE_NAME, createTable(TABLE_NAME)));
      final InvocationTargetException thrown =
          Assert.assertThrows(
              InvocationTargetException.class,
              () -> updateDeleteTable(cache, fetchedTables, TABLE_NAME, previousVersions));

      final SemanticException cause = (SemanticException) thrown.getCause();
      Assert.assertEquals(TSStatusCode.TABLE_IN_PRE_DELETE.getStatusCode(), cause.getErrorCode());
      Assert.assertNull(cache.getTableInCache(DATABASE, TABLE_NAME));
      Assert.assertTrue(
          getSpecialStatusTable(cache, DATABASE, TABLE_NAME) instanceof PreDeleteTsTable);
    } finally {
      cache.invalid(DATABASE);
    }
  }

  @Test
  public void stalePreDeleteFetchDoesNotClearMarkerAfterCacheReset() throws Exception {
    final ITableCache cache = DataNodeTableCache.getInstance();
    cache.invalid(DATABASE);
    try {
      cache.preUpdateTable(DATABASE, new PreDeleteTsTable(TABLE_NAME), null);
      final Map<String, Map<String, Long>> previousVersions =
          getSpecialStatusVersions(cache, DATABASE, TABLE_NAME);

      cache.invalid(DATABASE);
      cache.preUpdateTable(DATABASE, new PreDeleteTsTable(TABLE_NAME), null);

      final Map<String, Map<String, TsTable>> fetchedTables = new HashMap<>();
      fetchedTables.put(DATABASE, Collections.singletonMap(TABLE_NAME, createTable(TABLE_NAME)));
      final InvocationTargetException thrown =
          Assert.assertThrows(
              InvocationTargetException.class,
              () -> updateDeleteTable(cache, fetchedTables, TABLE_NAME, previousVersions));

      final SemanticException cause = (SemanticException) thrown.getCause();
      Assert.assertEquals(TSStatusCode.TABLE_IN_PRE_DELETE.getStatusCode(), cause.getErrorCode());
      Assert.assertNull(cache.getTableInCache(DATABASE, TABLE_NAME));
      Assert.assertTrue(
          getSpecialStatusTable(cache, DATABASE, TABLE_NAME) instanceof PreDeleteTsTable);
    } finally {
      cache.invalid(DATABASE);
    }
  }

  /**
   * The pre-delete branch lives in the private {@code updateDeleteTable}, which is only reachable
   * through a ConfigNode fetch, so invoke it directly.
   */
  private static void updateDeleteTable(
      final ITableCache cache,
      final Map<String, Map<String, TsTable>> fetchedTables,
      final String tableName)
      throws Exception {
    updateDeleteTable(
        cache, fetchedTables, tableName, getSpecialStatusVersions(cache, DATABASE, tableName));
  }

  private static void updateDeleteTable(
      final ITableCache cache,
      final Map<String, Map<String, TsTable>> fetchedTables,
      final String tableName,
      final Map<String, Map<String, Long>> previousVersions)
      throws Exception {
    final Method method =
        DataNodeTableCache.class.getDeclaredMethod(
            "updateDeleteTable",
            Map.class,
            Map.class,
            String.class,
            String.class,
            LeaseFencedRetryPolicy.class);
    method.setAccessible(true);
    method.invoke(
        cache,
        fetchedTables,
        previousVersions,
        DATABASE,
        tableName,
        LeaseFencedRetryPolicy.RETRY_UNTIL_SUCCESS);
  }

  /** The old name must be gone, and the new name left as a placeholder to be re-fetched. */
  private static void assertRenameRepaired(
      final ITableCache cache, final String oldName, final String newName) throws Exception {
    Assert.assertNull(cache.getTable(TABLE_CACHE_TEST_DATABASE, oldName, false));
    Assert.assertTrue(
        getSpecialStatusTable(cache, TABLE_CACHE_TEST_DATABASE, newName)
            instanceof NonCommittableTsTable);
  }

  /** A placeholder for a table to be re-fetched only shows up in the private specialStatusMap. */
  @SuppressWarnings("unchecked")
  private static TsTable getSpecialStatusTable(
      final ITableCache cache, final String database, final String tableName) throws Exception {
    final Field field = DataNodeTableCache.class.getDeclaredField("specialStatusMap");
    field.setAccessible(true);
    final Map<String, Map<String, Pair<TsTable, Long>>> specialStatusMap =
        (Map<String, Map<String, Pair<TsTable, Long>>>) field.get(cache);
    final Map<String, Pair<TsTable, Long>> tableMap =
        specialStatusMap.get(PathUtils.unQualifyDatabaseName(database));
    if (Objects.isNull(tableMap)) {
      return null;
    }
    final Pair<TsTable, Long> tablePair = tableMap.get(tableName);
    return Objects.isNull(tablePair) ? null : tablePair.getLeft();
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Map<String, Long>> getSpecialStatusVersions(
      final ITableCache cache, final String database, final String tableName) throws Exception {
    final Field field = DataNodeTableCache.class.getDeclaredField("specialStatusMap");
    field.setAccessible(true);
    final Map<String, Map<String, Pair<TsTable, Long>>> specialStatusMap =
        (Map<String, Map<String, Pair<TsTable, Long>>>) field.get(cache);
    final String unqualifiedDatabase = PathUtils.unQualifyDatabaseName(database);
    final Pair<TsTable, Long> tablePair = specialStatusMap.get(unqualifiedDatabase).get(tableName);
    return Collections.singletonMap(
        unqualifiedDatabase, Collections.singletonMap(tableName, tablePair.getRight()));
  }

  private Semaphore getFetchTableSemaphore(final ITableCache cache) throws Exception {
    final Field field = DataNodeTableCache.class.getDeclaredField("fetchTableSemaphore");
    field.setAccessible(true);
    return (Semaphore) field.get(cache);
  }

  private TsTable createTable(final String tableName) {
    final TsTable table = new TsTable(tableName);
    table.addColumnSchema(
        new FieldColumnSchema("s1", TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    return table;
  }
}
