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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.db.storageengine.dataregion;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.exception.MetadataLeaseFencedException;
import org.apache.iotdb.commons.exception.MetadataLeaseFencedException.LeaseFencedRetryPolicy;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.FieldColumnSchema;
import org.apache.iotdb.confignode.rpc.thrift.TDescTableResp;
import org.apache.iotdb.db.exception.runtime.TableLostRuntimeException;
import org.apache.iotdb.db.schemaengine.table.ITableCache;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.utils.Pair;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DataRegionSchemaResolutionTest {

  @Test
  public void testCacheMissFetchesSchemaFromConfigNode() {
    final String database = "schema_resolution_db";
    final String tableName = "schema_resolution_table";
    final DataRegion dataRegion = Mockito.mock(DataRegion.class, Mockito.CALLS_REAL_METHODS);
    final ITableCache tableCache = Mockito.mock(ITableCache.class);
    final TableSchema fetchedSchema = Mockito.mock(TableSchema.class);
    when(tableCache.getTable(anyString(), anyString(), anyBoolean(), any())).thenReturn(null);
    doReturn(fetchedSchema)
        .when(dataRegion)
        .fetchTableSchemaFromConfigNode(database, tableName, false);

    final TableSchema schema =
        dataRegion.resolveTableSchemaForTsFileWrite(database, tableName, tableCache, false);

    Assert.assertSame(fetchedSchema, schema);
    verify(tableCache)
        .getTable(database, tableName, false, LeaseFencedRetryPolicy.RETRY_UNTIL_SUCCESS);
    verify(dataRegion).fetchTableSchemaFromConfigNode(database, tableName, false);
  }

  @Test
  public void testCacheMissDoesNotRetryWhenGlobalCacheVersionChanges() {
    final String database = "schema_resolution_db";
    final String tableName = "schema_resolution_table";
    final DataRegion dataRegion = Mockito.mock(DataRegion.class, Mockito.CALLS_REAL_METHODS);
    final ITableCache tableCache = Mockito.mock(ITableCache.class);
    final TableSchema fetchedSchema = Mockito.mock(TableSchema.class);
    when(tableCache.getTable(anyString(), anyString(), anyBoolean(), any())).thenReturn(null);
    when(tableCache.getInstanceVersion()).thenReturn(0L, 1L);
    when(tableCache.getTableInCache(database, tableName)).thenReturn(null);
    doReturn(fetchedSchema)
        .when(dataRegion)
        .fetchTableSchemaFromConfigNode(database, tableName, false);

    final TableSchema schema =
        dataRegion.resolveTableSchemaForTsFileWrite(database, tableName, tableCache, false);

    Assert.assertSame(fetchedSchema, schema);
    verify(dataRegion).fetchTableSchemaFromConfigNode(database, tableName, false);
    verify(tableCache, Mockito.never()).getInstanceVersion();
  }

  @Test
  public void testCacheMissPreservesConfigNodeErrorWhenGlobalCacheVersionChanges() {
    final String database = "schema_resolution_db";
    final String tableName = "schema_resolution_table";
    final DataRegion dataRegion = Mockito.mock(DataRegion.class, Mockito.CALLS_REAL_METHODS);
    final ITableCache tableCache = Mockito.mock(ITableCache.class);
    final SemanticException failure = new SemanticException("ConfigNode unavailable");

    when(tableCache.getTable(anyString(), anyString(), anyBoolean(), any())).thenReturn(null);
    when(tableCache.getInstanceVersion()).thenReturn(0L, 1L);
    when(tableCache.getTableInCache(database, tableName)).thenReturn(null);
    Mockito.doThrow(failure)
        .when(dataRegion)
        .fetchTableSchemaFromConfigNode(database, tableName, false);

    try {
      dataRegion.resolveTableSchemaForTsFileWrite(database, tableName, tableCache, false);
      Assert.fail("Expected the ConfigNode error to be preserved");
    } catch (SemanticException e) {
      Assert.assertSame(failure, e);
    }
    verify(dataRegion).fetchTableSchemaFromConfigNode(database, tableName, false);
  }

  @Test
  public void testReplacedTableUsesUpdatedCachedSchema() {
    final String database = "schema_resolution_db";
    final String tableName = "schema_resolution_table";
    final DataRegion dataRegion = Mockito.mock(DataRegion.class, Mockito.CALLS_REAL_METHODS);
    final ITableCache tableCache = Mockito.mock(ITableCache.class);
    final TsTable staleTable = Mockito.mock(TsTable.class);
    final TsTable updatedTable = Mockito.mock(TsTable.class);
    final TableSchema staleSchema = Mockito.mock(TableSchema.class);
    final TableSchema updatedSchema = Mockito.mock(TableSchema.class);
    final AtomicInteger tableLookups = new AtomicInteger();

    Mockito.doAnswer(invocation -> tableLookups.getAndIncrement() == 0 ? staleTable : updatedTable)
        .when(tableCache)
        .getTable(anyString(), anyString(), anyBoolean(), any());
    when(tableCache.getTableInCache(database, tableName)).thenReturn(updatedTable);
    when(staleTable.getInstanceVersion()).thenReturn(new Pair<>(1L, 1L));
    when(updatedTable.getInstanceVersion()).thenReturn(new Pair<>(1L, 1L));
    doReturn(staleSchema).when(dataRegion).resolveSchemaFromCache(database, tableName, staleTable);
    doReturn(updatedSchema)
        .when(dataRegion)
        .resolveSchemaFromCache(database, tableName, updatedTable);

    final TableSchema schema =
        dataRegion.resolveTableSchemaForTsFileWrite(database, tableName, tableCache, false);

    Assert.assertSame(updatedSchema, schema);
    verify(dataRegion).resolveSchemaFromCache(database, tableName, staleTable);
    verify(dataRegion).resolveSchemaFromCache(database, tableName, updatedTable);
    verify(dataRegion, Mockito.never()).fetchTableSchemaFromConfigNode(database, tableName, false);
  }

  @Test
  public void testCacheMissUsesTableInstalledWhileConfigNodeFetchFails() {
    final String database = "schema_resolution_db";
    final String tableName = "schema_resolution_table";
    final DataRegion dataRegion = Mockito.mock(DataRegion.class, Mockito.CALLS_REAL_METHODS);
    final ITableCache tableCache = Mockito.mock(ITableCache.class);
    final TsTable updatedTable = Mockito.mock(TsTable.class);
    final TableSchema updatedSchema = Mockito.mock(TableSchema.class);
    final AtomicInteger tableLookups = new AtomicInteger();

    Mockito.doAnswer(invocation -> tableLookups.getAndIncrement() == 0 ? null : updatedTable)
        .when(tableCache)
        .getTable(anyString(), anyString(), anyBoolean(), any());
    when(tableCache.getTableInCache(database, tableName)).thenReturn(updatedTable);
    when(updatedTable.getInstanceVersion()).thenReturn(new Pair<>(1L, 1L));
    doReturn(updatedSchema)
        .when(dataRegion)
        .resolveSchemaFromCache(database, tableName, updatedTable);
    Mockito.doThrow(new SemanticException("ConfigNode unavailable"))
        .when(dataRegion)
        .fetchTableSchemaFromConfigNode(database, tableName, false);

    final TableSchema schema =
        dataRegion.resolveTableSchemaForTsFileWrite(database, tableName, tableCache, false);

    Assert.assertSame(updatedSchema, schema);
    verify(dataRegion).fetchTableSchemaFromConfigNode(database, tableName, false);
  }

  @Test
  public void testSchemaCacheHitIsInvalidatedWhenTableVersionChanges() {
    final String database = "schema_resolution_cache_db";
    final String tableName = "schema_resolution_cache_table";
    final DataRegion dataRegion = Mockito.mock(DataRegion.class, Mockito.CALLS_REAL_METHODS);
    final TsTable tsTable = new TsTable(tableName);
    tsTable.addColumnSchema(new FieldColumnSchema("field_1", TSDataType.INT32));

    final TableSchema originalSchema =
        dataRegion.resolveSchemaFromCache(database, tableName, tsTable);
    Assert.assertSame(
        originalSchema, dataRegion.resolveSchemaFromCache(database, tableName, tsTable));

    tsTable.addColumnSchema(new FieldColumnSchema("field_2", TSDataType.INT64));
    final TableSchema updatedSchema =
        dataRegion.resolveSchemaFromCache(database, tableName, tsTable);

    Assert.assertNotSame(originalSchema, updatedSchema);
    Assert.assertEquals(2, updatedSchema.getColumnTypes().size());
  }

  @Test
  public void testRepeatedSchemaVersionChangesAreBoundedAndRetried() {
    final String database = "schema_resolution_unstable_db";
    final String tableName = "schema_resolution_unstable_table";
    final DataRegion dataRegion = Mockito.mock(DataRegion.class, Mockito.CALLS_REAL_METHODS);
    final ITableCache tableCache = Mockito.mock(ITableCache.class);
    final TsTable tsTable = Mockito.mock(TsTable.class);
    final AtomicLong version = new AtomicLong();

    when(tableCache.getTable(anyString(), anyString(), anyBoolean(), any())).thenReturn(tsTable);
    when(tableCache.getTableInCache(database, tableName)).thenReturn(tsTable);
    when(tsTable.getInstanceVersion())
        .thenAnswer(invocation -> new Pair<>(1L, version.getAndIncrement()));
    when(tsTable.getTableName()).thenReturn(tableName);
    when(tsTable.getColumnList()).thenReturn(java.util.Collections.emptyList());

    try {
      dataRegion.resolveTableSchemaForTsFileWrite(database, tableName, tableCache, false);
      Assert.fail("Expected a retry when the table schema keeps changing");
    } catch (MetadataLeaseFencedException e) {
      Assert.assertEquals(
          TSStatusCode.METADATA_LEASE_FENCED_RETRY_REQUIRED.getStatusCode(), e.getErrorCode());
    }
    verify(tableCache, Mockito.times(3))
        .getTable(database, tableName, false, LeaseFencedRetryPolicy.RETRY_UNTIL_SUCCESS);
    verify(tsTable, Mockito.times(9)).getColumnList();
  }

  @Test
  public void testConfigNodeErrorStatusIsNotReportedAsMissingTable() {
    final String database = "schema_resolution_db";
    final String tableName = "schema_resolution_table";
    final DataRegion dataRegion = Mockito.mock(DataRegion.class, Mockito.CALLS_REAL_METHODS);
    final TDescTableResp response =
        new TDescTableResp(
            new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode())
                .setMessage("ConfigNode schema read failed"));

    try {
      dataRegion.tableSchemaFromConfigNodeResponse(database, tableName, response);
      Assert.fail("Expected the ConfigNode error status to be preserved");
    } catch (SemanticException e) {
      Assert.assertEquals(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode(), e.getErrorCode());
      Assert.assertEquals("ConfigNode schema read failed", e.getMessage());
    }
  }

  @Test
  public void testMissingTableRemainsSemanticError() {
    final String database = "schema_resolution_db";
    final String tableName = "schema_resolution_table";
    final DataRegion dataRegion = Mockito.mock(DataRegion.class, Mockito.CALLS_REAL_METHODS);
    final TDescTableResp response =
        new TDescTableResp(new TSStatus(TSStatusCode.TABLE_NOT_EXISTS.getStatusCode()));

    try {
      dataRegion.tableSchemaFromConfigNodeResponse(database, tableName, response);
      Assert.fail("Expected a missing-table error");
    } catch (SemanticException e) {
      Assert.assertEquals(TSStatusCode.SEMANTIC_ERROR.getStatusCode(), e.getErrorCode());
    }
  }

  @Test
  public void testMissingTableRemainsTableLostForLocalWrite() {
    final String database = "schema_resolution_db";
    final String tableName = "schema_resolution_table";
    final DataRegion dataRegion = Mockito.mock(DataRegion.class, Mockito.CALLS_REAL_METHODS);
    final TDescTableResp response =
        new TDescTableResp(new TSStatus(TSStatusCode.TABLE_NOT_EXISTS.getStatusCode()));

    try {
      dataRegion.tableSchemaFromConfigNodeResponse(database, tableName, response, false);
      Assert.fail("Expected a table-lost error");
    } catch (TableLostRuntimeException e) {
      Assert.assertEquals(TSStatusCode.TABLE_IS_LOST.getStatusCode(), e.getErrorCode());
    }
  }

  @Test
  public void testSuccessfulResponseWithoutTableInfoIsNotReportedAsMissingTable() {
    final String database = "schema_resolution_db";
    final String tableName = "schema_resolution_table";
    final DataRegion dataRegion = Mockito.mock(DataRegion.class, Mockito.CALLS_REAL_METHODS);
    final TDescTableResp response =
        new TDescTableResp(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));

    try {
      dataRegion.tableSchemaFromConfigNodeResponse(database, tableName, response);
      Assert.fail("Expected an invalid ConfigNode response error");
    } catch (SemanticException e) {
      Assert.assertEquals(TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode(), e.getErrorCode());
    }
  }
}
