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

package org.apache.iotdb.db.queryengine.plan.analyze;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.common.rpc.thrift.TTimePartitionSlot;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.partition.DataPartition;
import org.apache.iotdb.commons.partition.DataPartitionQueryParam;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Identifier;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LongLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.QualifiedName;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Table;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.TimeColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.confignode.rpc.thrift.TGetRegionGroupsByTimeReq;
import org.apache.iotdb.confignode.rpc.thrift.TGetRegionGroupsByTimeResp;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.protocol.client.ConfigNodeClient;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.DataNodeSchemaLockManager;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.SchemaLockType;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.TableMetadataImpl;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TreeDeviceNormalSchema;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.Delete;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertBaseStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertMultiTabletsStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowsOfOneDeviceStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowsStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertTabletStatement;
import org.apache.iotdb.db.storageengine.dataregion.modification.DeletionPredicate;
import org.apache.iotdb.db.storageengine.dataregion.modification.TableDeletionEntry;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class AnalyzeUtilsTest {

  @Test
  public void testTableMetadataPartitionQueryFuncForwardsCacheGeneration() {
    final TableMetadataImpl metadata = new TableMetadataImpl();

    assertEquals(
        ClusterPartitionFetcher.getInstance().getDataPartitionCacheGeneration(),
        metadata.getOrCreateDataPartitionQueryFunc().getPartitionCacheGeneration());
  }

  @Test
  public void testSchemaFailureIsNotOverwrittenByPartialInsertError() {
    final InsertRowStatement row = new InsertRowStatement();
    row.setMeasurements(new String[] {"field"});
    row.setDataTypes(new TSDataType[] {TSDataType.INT64});
    row.setValues(new Object[] {1L});
    final Analysis analysis = new Analysis();

    AnalyzeUtils.validateSchema(
        analysis,
        row,
        () -> {
          row.markFailedMeasurement(0, new IllegalArgumentException("type mismatch"));
          throw new SemanticException(
              DataNodeQueryMessages.NO_COLUMN_OTHER_THAN_TIME_PRESENT_PLEASE_CHECK);
        });

    assertTrue(analysis.isFinishQueryAfterAnalyze());
    assertEquals(TSStatusCode.METADATA_ERROR.getStatusCode(), analysis.getFailStatus().getCode());
    assertEquals(
        DataNodeQueryMessages.NO_COLUMN_OTHER_THAN_TIME_PRESENT_PLEASE_CHECK,
        analysis.getFailStatus().getMessage());
  }

  @Test
  public void testRejectedOnlyFieldStillLooksUpRowAndTabletPartition() throws Exception {
    final InsertRowStatement row = new InsertRowStatement();
    row.setDevicePath(new PartialPath("root.sg.d1"));
    row.setMeasurements(new String[] {"tag", "field"});
    row.setDataTypes(new TSDataType[] {TSDataType.STRING, TSDataType.INT64});
    row.setValues(new Object[] {"device", 1L});
    row.setTime(1L);
    assertRejectedFieldStillLooksUpPartition(row);

    final InsertTabletStatement tablet = new InsertTabletStatement();
    tablet.setDevicePath(new PartialPath("root.sg.d1"));
    tablet.setMeasurements(new String[] {"tag", "field"});
    tablet.setDataTypes(new TSDataType[] {TSDataType.STRING, TSDataType.INT64});
    tablet.setColumns(new Object[] {new String[] {"device"}, new long[] {1L}});
    tablet.setTimes(new long[] {1L});
    tablet.setRowCount(1);
    assertRejectedFieldStillLooksUpPartition(tablet);
  }

  private static void assertRejectedFieldStillLooksUpPartition(InsertBaseStatement statement) {
    statement.setColumnCategories(
        new TsTableColumnCategory[] {TsTableColumnCategory.TAG, TsTableColumnCategory.FIELD});
    statement.setMeasurementSchemas(
        new MeasurementSchema[] {
          new MeasurementSchema("tag", TSDataType.STRING),
          new MeasurementSchema("field", TSDataType.INT64)
        });
    final Analysis analysis = new Analysis();
    final MPPQueryContext context = new MPPQueryContext(new QueryId("rejected_field"));
    context.setSession(Mockito.mock(SessionInfo.class));
    final DataPartition partition = Mockito.mock(DataPartition.class);
    final AtomicBoolean partitionQueried = new AtomicBoolean();

    AnalyzeUtils.analyzeInsert(
        context,
        statement,
        () -> statement.markFailedMeasurement(1, new IllegalArgumentException("type mismatch")),
        (params, userName) -> {
          partitionQueried.set(true);
          return partition;
        },
        AnalyzeUtils::computeTableDataPartitionParams,
        analysis,
        false);

    assertTrue(partitionQueried.get());
    assertFalse(analysis.isFinishQueryAfterAnalyze());
    assertEquals(TSStatusCode.METADATA_ERROR.getStatusCode(), analysis.getFailStatus().getCode());
    assertTrue(analysis.getFailStatus().getMessage().contains("field"));
    assertSame(partition, analysis.getDataPartitionInfo());
  }

  @Test
  public void testRejectedFieldsInEveryRowStillLookUpPartition() throws Exception {
    final InsertRowsStatement rows = createRowsWithRejectedFields(2);
    final Analysis analysis = new Analysis();
    final MPPQueryContext context = new MPPQueryContext(new QueryId("all_rows_rejected"));
    context.setSession(Mockito.mock(SessionInfo.class));
    final DataPartition partition = Mockito.mock(DataPartition.class);
    final AtomicBoolean partitionQueried = new AtomicBoolean();

    AnalyzeUtils.analyzeInsert(
        context,
        rows,
        () -> {},
        (params, userName) -> {
          partitionQueried.set(true);
          return partition;
        },
        AnalyzeUtils::computeTableDataPartitionParams,
        analysis,
        false);

    assertTrue(partitionQueried.get());
    assertFalse(analysis.isFinishQueryAfterAnalyze());
    assertEquals(TSStatusCode.METADATA_ERROR.getStatusCode(), analysis.getFailStatus().getCode());
    assertTrue(analysis.getFailStatus().getMessage().contains("field"));
    assertSame(partition, analysis.getDataPartitionInfo());
  }

  @Test
  public void testValidFieldInAnotherRowContinuesPartitionLookup() throws Exception {
    final InsertRowsStatement rows = createRowsWithRejectedFields(1);
    final Analysis analysis = new Analysis();
    final MPPQueryContext context = new MPPQueryContext(new QueryId("one_valid_row"));
    context.setSession(Mockito.mock(SessionInfo.class));
    final DataPartition partition = Mockito.mock(DataPartition.class);
    final AtomicBoolean partitionQueried = new AtomicBoolean();

    AnalyzeUtils.analyzeInsert(
        context,
        rows,
        () -> {},
        (params, userName) -> {
          partitionQueried.set(true);
          return partition;
        },
        AnalyzeUtils::computeTableDataPartitionParams,
        analysis,
        false);

    assertTrue(partitionQueried.get());
    assertFalse(analysis.isFinishQueryAfterAnalyze());
    assertEquals(TSStatusCode.METADATA_ERROR.getStatusCode(), analysis.getFailStatus().getCode());
    assertSame(partition, analysis.getDataPartitionInfo());
  }

  @Test
  public void testMissingPartitionLookupReleasesAndReacquiresSchemaReadLock() throws Exception {
    final MPPQueryContext context = new MPPQueryContext(new QueryId("partition_lock_release"));
    final DataNodeSchemaLockManager lockManager = DataNodeSchemaLockManager.getInstance();
    final SchemaLockType lockType = SchemaLockType.VALIDATE_VS_DELETION_TREE;
    final CountDownLatch writeLockAcquired = new CountDownLatch(1);
    final AtomicBoolean schemaRevalidated = new AtomicBoolean();
    final DataPartition partition = Mockito.mock(DataPartition.class);
    final AnalyzeUtils.DataPartitionQueryFunc partitionQueryFunc =
        new AnalyzeUtils.DataPartitionQueryFunc() {
          @Override
          public DataPartition queryDataPartition(
              List<DataPartitionQueryParam> params, String userName) {
            final Thread cacheInvalidationThread =
                new Thread(
                    () -> {
                      lockManager.takeWriteLock(lockType);
                      try {
                        writeLockAcquired.countDown();
                      } finally {
                        lockManager.releaseWriteLock(lockType);
                      }
                    });
            cacheInvalidationThread.setDaemon(true);
            cacheInvalidationThread.start();
            try {
              assertTrue(writeLockAcquired.await(5, TimeUnit.SECONDS));
              cacheInvalidationThread.join(5000);
              assertFalse(cacheInvalidationThread.isAlive());
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new AssertionError(e);
            }
            return partition;
          }
        };
    final Analysis analysis = new Analysis();

    lockManager.takeReadLock(context, lockType);
    try {
      AnalyzeUtils.analyzeDataPartition(
          analysis,
          Collections.emptyList(),
          "user",
          partitionQueryFunc,
          context,
          () -> {
            schemaRevalidated.set(true);
            return Collections.emptyList();
          });

      assertEquals(0, writeLockAcquired.getCount());
      assertTrue(schemaRevalidated.get());
      assertTrue(context.getAcquiredLocks().contains(lockType));
      assertSame(partition, analysis.getDataPartitionInfo());
    } finally {
      lockManager.releaseReadLock(context);
    }
  }

  @Test
  public void testPartitionCacheInvalidationDuringRpcRetriesWithUnchangedParams() throws Exception {
    final MPPQueryContext context = new MPPQueryContext(new QueryId("partition_cache_generation"));
    final DataNodeSchemaLockManager lockManager = DataNodeSchemaLockManager.getInstance();
    final DataPartition stalePartition = Mockito.mock(DataPartition.class);
    final DataPartition currentPartition = Mockito.mock(DataPartition.class);
    final AtomicLong cacheGeneration = new AtomicLong();
    final AtomicInteger queryCount = new AtomicInteger();
    final List<DataPartitionQueryParam> queryParams =
        Collections.singletonList(
            new DataPartitionQueryParam(
                IDeviceID.Factory.DEFAULT_FACTORY.create("root.sg.d1"),
                Collections.singletonList(new TTimePartitionSlot(1))));
    queryParams.get(0).setDatabaseName("root.sg");
    final AnalyzeUtils.DataPartitionQueryFunc partitionQueryFunc =
        new AnalyzeUtils.DataPartitionQueryFunc() {
          @Override
          public DataPartition queryDataPartition(
              List<DataPartitionQueryParam> params, String userName) {
            return queryCount.getAndIncrement() == 0
                ? invalidateCacheAndReturnStalePartition(cacheGeneration, stalePartition)
                : currentPartition;
          }

          @Override
          public long getPartitionCacheGeneration() {
            return cacheGeneration.get();
          }
        };
    final Analysis analysis = new Analysis();
    final AtomicInteger revalidationCount = new AtomicInteger();
    final SchemaLockType lockType = SchemaLockType.VALIDATE_VS_DELETION_TREE;

    lockManager.takeReadLock(context, lockType);
    try {
      AnalyzeUtils.analyzeDataPartition(
          analysis,
          queryParams,
          "user",
          partitionQueryFunc,
          context,
          () -> {
            revalidationCount.incrementAndGet();
            return queryParams;
          });
    } finally {
      lockManager.releaseReadLock(context);
    }

    assertEquals(2, queryCount.get());
    assertEquals(2, revalidationCount.get());
    assertSame(currentPartition, analysis.getDataPartitionInfo());
  }

  @Test
  public void testPartitionRevalidationRetriesWithChangedParams() throws Exception {
    final MPPQueryContext context = new MPPQueryContext(new QueryId("changed_partition_params"));
    final DataNodeSchemaLockManager lockManager = DataNodeSchemaLockManager.getInstance();
    final List<DataPartitionQueryParam> initialQueryParams =
        Collections.singletonList(
            new DataPartitionQueryParam(
                IDeviceID.Factory.DEFAULT_FACTORY.create("root.old.d1"),
                Collections.singletonList(new TTimePartitionSlot(1))));
    initialQueryParams.get(0).setDatabaseName("root.old");
    final List<DataPartitionQueryParam> revalidatedQueryParams =
        Collections.singletonList(
            new DataPartitionQueryParam(
                IDeviceID.Factory.DEFAULT_FACTORY.create("root.new.d1"),
                Collections.singletonList(new TTimePartitionSlot(1))));
    revalidatedQueryParams.get(0).setDatabaseName("root.new");
    final DataPartition stalePartition = Mockito.mock(DataPartition.class);
    final DataPartition revalidatedPartition = Mockito.mock(DataPartition.class);
    final AtomicInteger cacheProbeCount = new AtomicInteger();
    final AtomicInteger queryCount = new AtomicInteger();
    final AnalyzeUtils.DataPartitionQueryFunc partitionQueryFunc =
        new AnalyzeUtils.DataPartitionQueryFunc() {
          @Override
          public DataPartition queryDataPartition(
              List<DataPartitionQueryParam> params, String userName) {
            assertSame(initialQueryParams, params);
            queryCount.incrementAndGet();
            return stalePartition;
          }

          @Override
          public DataPartition getCachedDataPartition(
              List<DataPartitionQueryParam> params, String userName) {
            cacheProbeCount.incrementAndGet();
            return "root.new".equals(params.get(0).getDatabaseName()) ? revalidatedPartition : null;
          }
        };
    final Analysis analysis = new Analysis();
    final SchemaLockType lockType = SchemaLockType.VALIDATE_VS_DELETION_TREE;

    lockManager.takeReadLock(context, lockType);
    try {
      AnalyzeUtils.analyzeDataPartition(
          analysis,
          initialQueryParams,
          "user",
          partitionQueryFunc,
          context,
          () -> revalidatedQueryParams);
    } finally {
      lockManager.releaseReadLock(context);
    }

    assertEquals(1, queryCount.get());
    assertEquals(2, cacheProbeCount.get());
    assertSame(revalidatedPartition, analysis.getDataPartitionInfo());
  }

  @Test
  public void testSchemaRevalidationRunsAfterTableAutoCreateLockReleaseOnCacheHit()
      throws Exception {
    final MPPQueryContext context = new MPPQueryContext(new QueryId("auto_create_table_cache_hit"));
    final DataNodeSchemaLockManager lockManager = DataNodeSchemaLockManager.getInstance();
    final List<DataPartitionQueryParam> initialQueryParams =
        Collections.singletonList(
            new DataPartitionQueryParam(
                IDeviceID.Factory.DEFAULT_FACTORY.create("root.old.d1"),
                Collections.singletonList(new TTimePartitionSlot(1))));
    initialQueryParams.get(0).setDatabaseName("root.old");
    final List<DataPartitionQueryParam> revalidatedQueryParams =
        Collections.singletonList(
            new DataPartitionQueryParam(
                IDeviceID.Factory.DEFAULT_FACTORY.create("root.new.d1"),
                Collections.singletonList(new TTimePartitionSlot(1))));
    revalidatedQueryParams.get(0).setDatabaseName("root.new");
    final DataPartition initialPartition = Mockito.mock(DataPartition.class);
    final DataPartition revalidatedPartition = Mockito.mock(DataPartition.class);
    final AtomicInteger cacheProbeCount = new AtomicInteger();
    final AtomicInteger queryCount = new AtomicInteger();
    final AtomicInteger restoreCount = new AtomicInteger();
    final AtomicInteger revalidationCount = new AtomicInteger();
    final AnalyzeUtils.DataPartitionQueryFunc partitionQueryFunc =
        new AnalyzeUtils.DataPartitionQueryFunc() {
          @Override
          public DataPartition queryDataPartition(
              List<DataPartitionQueryParam> params, String userName) {
            queryCount.incrementAndGet();
            return initialPartition;
          }

          @Override
          public DataPartition getCachedDataPartition(
              List<DataPartitionQueryParam> params, String userName) {
            cacheProbeCount.incrementAndGet();
            return "root.new".equals(params.get(0).getDatabaseName())
                ? revalidatedPartition
                : initialPartition;
          }
        };
    final Analysis analysis = new Analysis();

    lockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TABLE);
    context.markSchemaValidationLockReleased();
    try {
      AnalyzeUtils.analyzeDataPartition(
          analysis,
          initialQueryParams,
          "user",
          partitionQueryFunc,
          context,
          restoreCount::incrementAndGet,
          () -> {
            revalidationCount.incrementAndGet();
            return revalidatedQueryParams;
          });
    } finally {
      lockManager.releaseReadLock(context);
    }

    assertEquals(1, cacheProbeCount.get());
    assertEquals(0, queryCount.get());
    assertEquals(1, restoreCount.get());
    assertEquals(1, revalidationCount.get());
    assertFalse(context.consumeSchemaValidationLockReleased());
    assertSame(revalidatedPartition, analysis.getDataPartitionInfo());
  }

  @Test
  public void testSchemaRevalidationDoesNotRepeatForLockReleaseDuringValidation() throws Exception {
    final MPPQueryContext context = new MPPQueryContext(new QueryId("auto_create_revalidation"));
    final DataNodeSchemaLockManager lockManager = DataNodeSchemaLockManager.getInstance();
    final List<DataPartitionQueryParam> queryParams =
        Collections.singletonList(
            new DataPartitionQueryParam(
                IDeviceID.Factory.DEFAULT_FACTORY.create("root.sg.d1"),
                Collections.singletonList(new TTimePartitionSlot(1))));
    final DataPartition partition = Mockito.mock(DataPartition.class);
    final AtomicInteger revalidationCount = new AtomicInteger();
    final AnalyzeUtils.DataPartitionQueryFunc partitionQueryFunc =
        new AnalyzeUtils.DataPartitionQueryFunc() {
          @Override
          public DataPartition queryDataPartition(
              List<DataPartitionQueryParam> params, String userName) {
            throw new AssertionError("The cached data partition should be used");
          }

          @Override
          public DataPartition getCachedDataPartition(
              List<DataPartitionQueryParam> params, String userName) {
            return partition;
          }
        };
    final Analysis analysis = new Analysis();

    lockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TREE);
    context.markSchemaValidationLockReleased();
    try {
      AnalyzeUtils.analyzeDataPartition(
          analysis,
          queryParams,
          "user",
          partitionQueryFunc,
          context,
          () -> {
            if (revalidationCount.incrementAndGet() == 1) {
              context.markSchemaValidationLockReleased();
            }
            return queryParams;
          });
    } finally {
      lockManager.releaseReadLock(context);
    }

    assertEquals(1, revalidationCount.get());
    assertFalse(context.consumeSchemaValidationLockReleased());
    assertSame(partition, analysis.getDataPartitionInfo());
  }

  private static DataPartition invalidateCacheAndReturnStalePartition(
      AtomicLong cacheGeneration, DataPartition stalePartition) {
    cacheGeneration.incrementAndGet();
    return stalePartition;
  }

  @Test
  public void testPartitionRevalidationUpdatesRealStatement() throws Exception {
    final InsertRowStatement revalidatedStatement = new InsertRowStatement();
    revalidatedStatement.setDevicePath(new PartialPath("root.sg.d1"));
    revalidatedStatement.setMeasurements(new String[] {"s1"});
    revalidatedStatement.setDataTypes(new TSDataType[] {TSDataType.INT64});
    revalidatedStatement.setValues(new Object[] {1L});
    revalidatedStatement.setTime(1L);

    final AtomicBoolean firstLogicalViewRemoval = new AtomicBoolean(true);
    final InsertRowStatement inputStatement =
        new InsertRowStatement() {
          @Override
          public InsertBaseStatement removeLogicalView() {
            return firstLogicalViewRemoval.getAndSet(false) ? this : revalidatedStatement;
          }
        };
    inputStatement.setDevicePath(new PartialPath("root.sg.d1"));
    inputStatement.setMeasurements(new String[] {"s1"});
    inputStatement.setDataTypes(new TSDataType[] {TSDataType.INT64});
    inputStatement.setValues(new Object[] {1L});
    inputStatement.setTime(1L);

    final MPPQueryContext context = new MPPQueryContext(new QueryId("real_statement_revalidation"));
    context.setSession(Mockito.mock(SessionInfo.class));
    final DataNodeSchemaLockManager lockManager = DataNodeSchemaLockManager.getInstance();
    final SchemaLockType lockType = SchemaLockType.VALIDATE_VS_DELETION_TREE;
    final DataPartition partition = Mockito.mock(DataPartition.class);
    final Analysis analysis = new Analysis();

    lockManager.takeReadLock(context, lockType);
    try {
      final InsertBaseStatement realStatement =
          AnalyzeUtils.analyzeInsert(
              context,
              inputStatement,
              () -> {},
              (params, userName) -> partition,
              AnalyzeUtils::computeTreeDataPartitionParams,
              analysis,
              true);

      assertSame(revalidatedStatement, realStatement);
      assertSame(revalidatedStatement, analysis.getTreeStatement());
    } finally {
      lockManager.releaseReadLock(context);
    }
  }

  @Test
  public void testPartitionRevalidationRestoresPartialInsertInput() throws Exception {
    final InsertRowStatement row = new InsertRowStatement();
    row.setDevicePath(new PartialPath("root.sg.d1"));
    row.setMeasurements(new String[] {"s1"});
    row.setDataTypes(new TSDataType[] {TSDataType.INT64});
    row.setValues(new Object[] {1L});
    row.setTime(1L);
    final InsertBaseStatement.SchemaValidationState initialState =
        row.captureSchemaValidationState();
    row.markFailedMeasurement(0, new IllegalArgumentException("type mismatch"));

    final MPPQueryContext context = new MPPQueryContext(new QueryId("partial_insert_revalidation"));
    final DataNodeSchemaLockManager lockManager = DataNodeSchemaLockManager.getInstance();
    final SchemaLockType lockType = SchemaLockType.VALIDATE_VS_DELETION_TREE;
    final DataPartition partition = Mockito.mock(DataPartition.class);
    final AtomicBoolean restoredBeforeRevalidation = new AtomicBoolean();
    lockManager.takeReadLock(context, lockType);
    try {
      AnalyzeUtils.analyzeDataPartition(
          new Analysis(),
          Collections.emptyList(),
          "user",
          (params, userName) -> partition,
          context,
          () -> row.restoreSchemaValidationState(initialState),
          () -> {
            assertEquals("s1", row.getMeasurements()[0]);
            assertEquals(1L, row.getValues()[0]);
            restoredBeforeRevalidation.set(true);
            row.markFailedMeasurement(0, new IllegalArgumentException("type mismatch"));
            return Collections.emptyList();
          });
    } finally {
      lockManager.releaseReadLock(context);
    }

    assertTrue(restoredBeforeRevalidation.get());
    assertFalse(row.isColumnPresent(0));
    assertTrue(row.hasFailedMeasurements());
  }

  @Test
  public void testPartitionRevalidationRestoresPartialTabletInput() throws Exception {
    final InsertTabletStatement tablet = new InsertTabletStatement();
    tablet.setDevicePath(new PartialPath("root.sg.d1"));
    tablet.setMeasurements(new String[] {"s1"});
    tablet.setDataTypes(new TSDataType[] {TSDataType.INT64});
    tablet.setColumns(new Object[] {new long[] {1L}});
    final long[] times = new long[] {1L};
    tablet.setTimes(times);
    tablet.setRowCount(1);
    final InsertBaseStatement.SchemaValidationState initialState =
        tablet.captureSchemaValidationState();
    tablet.markFailedMeasurement(0, new IllegalArgumentException("type mismatch"));

    final MPPQueryContext context = new MPPQueryContext(new QueryId("partial_tablet_revalidation"));
    final DataNodeSchemaLockManager lockManager = DataNodeSchemaLockManager.getInstance();
    final SchemaLockType lockType = SchemaLockType.VALIDATE_VS_DELETION_TREE;
    final DataPartition partition = Mockito.mock(DataPartition.class);
    final AtomicBoolean restoredBeforeRevalidation = new AtomicBoolean();
    lockManager.takeReadLock(context, lockType);
    try {
      AnalyzeUtils.analyzeDataPartition(
          new Analysis(),
          Collections.emptyList(),
          "user",
          (params, userName) -> partition,
          context,
          () -> tablet.restoreSchemaValidationState(initialState),
          () -> {
            assertEquals("s1", tablet.getMeasurements()[0]);
            assertEquals(1L, ((long[]) tablet.getColumns()[0])[0]);
            assertSame(times, tablet.getTimes());
            restoredBeforeRevalidation.set(true);
            tablet.markFailedMeasurement(0, new IllegalArgumentException("type mismatch"));
            return Collections.emptyList();
          });
    } finally {
      lockManager.releaseReadLock(context);
    }

    assertTrue(restoredBeforeRevalidation.get());
    assertFalse(tablet.isColumnPresent(0));
    assertTrue(tablet.hasFailedMeasurements());
  }

  @Test
  public void testPartitionRevalidationRestoresTableAttributeInput() throws Exception {
    final InsertRowStatement row = new InsertRowStatement();
    row.setDevicePath(new PartialPath("table1"));
    row.setMeasurements(new String[] {"attr1", "field1"});
    row.setDataTypes(new TSDataType[] {TSDataType.STRING, TSDataType.INT64});
    row.setColumnCategories(
        new TsTableColumnCategory[] {TsTableColumnCategory.ATTRIBUTE, TsTableColumnCategory.FIELD});
    row.setValues(new Object[] {"value", 1L});
    row.setTime(1L);
    row.setWriteToTable(true);
    final InsertBaseStatement.SchemaValidationState initialState =
        row.captureSchemaValidationState();
    row.removeAttributeColumns();

    final MPPQueryContext context = new MPPQueryContext(new QueryId("attribute_revalidation"));
    final DataNodeSchemaLockManager lockManager = DataNodeSchemaLockManager.getInstance();
    final SchemaLockType lockType = SchemaLockType.VALIDATE_VS_DELETION_TABLE;
    final DataPartition partition = Mockito.mock(DataPartition.class);
    final AtomicBoolean restoredBeforeRevalidation = new AtomicBoolean();
    lockManager.takeReadLock(context, lockType);
    try {
      AnalyzeUtils.analyzeDataPartition(
          new Analysis(),
          Collections.emptyList(),
          "user",
          (params, userName) -> partition,
          context,
          () -> row.restoreSchemaValidationState(initialState),
          () -> {
            assertTrue(Arrays.equals(new String[] {"attr1", "field1"}, row.getMeasurements()));
            assertTrue(Arrays.equals(new Object[] {"value", 1L}, row.getValues()));
            restoredBeforeRevalidation.set(true);
            row.removeAttributeColumns();
            return Collections.emptyList();
          });
    } finally {
      lockManager.releaseReadLock(context);
    }

    assertTrue(restoredBeforeRevalidation.get());
    assertTrue(Arrays.equals(new String[] {"field1"}, row.getMeasurements()));
    assertTrue(Arrays.equals(new Object[] {1L}, row.getValues()));
  }

  @Test
  public void testPartitionRevalidationClearsPreviousFailureStatus() {
    final MPPQueryContext context = new MPPQueryContext(new QueryId("failure_status_revalidation"));
    final DataNodeSchemaLockManager lockManager = DataNodeSchemaLockManager.getInstance();
    final Analysis analysis = new Analysis();
    analysis.setFailStatus(new TSStatus(TSStatusCode.METADATA_ERROR.getStatusCode()));

    lockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TREE);
    try {
      AnalyzeUtils.analyzeDataPartition(
          analysis,
          Collections.emptyList(),
          "user",
          (params, userName) -> Mockito.mock(DataPartition.class),
          context,
          () -> {
            assertNull(analysis.getFailStatus());
            return Collections.emptyList();
          });
    } finally {
      lockManager.releaseReadLock(context);
    }

    assertNull(analysis.getFailStatus());
  }

  @Test
  public void testNullMeasurementIsATreeSchemaCacheMiss() {
    assertNull(new TreeDeviceNormalSchema("root.sg", false).getSchemaCacheEntry(null));
  }

  @Test
  public void testTreePartitionParamsSupportRowStatements() throws Exception {
    final MPPQueryContext context = new MPPQueryContext(new QueryId("row_partition_params"));
    final SessionInfo session = Mockito.mock(SessionInfo.class);
    Mockito.when(session.getDatabaseName()).thenReturn(Optional.of("root.other"));
    context.setSession(session);

    final InsertRowStatement row = new InsertRowStatement();
    row.setDevicePath(new PartialPath("root.sg.d1"));
    row.setTime(1L);

    final List<DataPartitionQueryParam> rowParams =
        AnalyzeUtils.computeTreeDataPartitionParams(row, context);
    assertEquals(1, rowParams.size());
    assertEquals(row.getDevicePath().getIDeviceIDAsFullDevice(), rowParams.get(0).getDeviceID());
    assertNull(rowParams.get(0).getDatabaseName());
    assertEquals(
        Collections.singletonList(row.getTimePartitionSlot()),
        rowParams.get(0).getTimePartitionSlotList());

    final InsertRowsOfOneDeviceStatement rowsOfOneDevice = new InsertRowsOfOneDeviceStatement();
    rowsOfOneDevice.setInsertRowStatementList(Collections.singletonList(row));
    final List<DataPartitionQueryParam> rowsParams =
        AnalyzeUtils.computeTreeDataPartitionParams(rowsOfOneDevice, context);
    assertEquals(1, rowsParams.size());
    assertEquals(row.getDevicePath().getIDeviceIDAsFullDevice(), rowsParams.get(0).getDeviceID());
    assertNull(rowsParams.get(0).getDatabaseName());
    assertEquals(
        Collections.singletonList(row.getTimePartitionSlot()),
        rowsParams.get(0).getTimePartitionSlotList());
  }

  @Test
  public void testTreePartitionParamsKeepOnlyExplicitPipeDatabase() throws Exception {
    final MPPQueryContext context = new MPPQueryContext(new QueryId("pipe_partition_params"));
    final SessionInfo session = Mockito.mock(SessionInfo.class);
    Mockito.when(session.getDatabaseName()).thenReturn(Optional.of("root.other"));
    context.setSession(session);
    final PartialPath device = new PartialPath("root.test.sg.`a*().b`");
    final InsertRowStatement row = new InsertRowStatement();
    row.setDevicePath(device);
    row.setTime(1L);
    final InsertRowsStatement rows = new InsertRowsStatement();
    rows.setInsertRowStatementList(Collections.singletonList(row));
    final InsertTabletStatement tablet = new InsertTabletStatement();
    tablet.setDevicePath(device);
    tablet.setTimes(new long[] {1L});
    tablet.setRowCount(1);
    final InsertMultiTabletsStatement tablets = new InsertMultiTabletsStatement();
    tablets.setInsertTabletStatementList(Collections.singletonList(tablet));

    row.setDatabaseName("root.test.sg");
    tablet.setDatabaseName("root.test.sg");
    for (InsertBaseStatement statement : Arrays.asList(rows, tablet, tablets)) {
      assertEquals(
          "root.test.sg",
          AnalyzeUtils.computeTreeDataPartitionParams(statement, context).get(0).getDatabaseName());
    }
    row.setDatabaseName(null);
    tablet.setDatabaseName(null);
    for (InsertBaseStatement statement : Arrays.asList(rows, tablet, tablets)) {
      assertNull(
          AnalyzeUtils.computeTreeDataPartitionParams(statement, context).get(0).getDatabaseName());
    }
  }

  private static InsertRowsStatement createRowsWithRejectedFields(int rejectedRows)
      throws Exception {
    final List<InsertRowStatement> rowStatements = new ArrayList<>();
    for (int i = 0; i < 2; i++) {
      final InsertRowStatement row = new InsertRowStatement();
      row.setDevicePath(new PartialPath("root.sg.d1"));
      row.setMeasurements(new String[] {"tag", "field"});
      row.setDataTypes(new TSDataType[] {TSDataType.STRING, TSDataType.INT64});
      row.setColumnCategories(
          new TsTableColumnCategory[] {TsTableColumnCategory.TAG, TsTableColumnCategory.FIELD});
      row.setMeasurementSchemas(
          new MeasurementSchema[] {
            new MeasurementSchema("tag", TSDataType.STRING),
            new MeasurementSchema("field", TSDataType.INT64)
          });
      row.setValues(new Object[] {"device" + i, 1L});
      row.setTime(i);
      if (i < rejectedRows) {
        row.markFailedMeasurement(1, new IllegalArgumentException("type mismatch"));
      }
      rowStatements.add(row);
    }
    final InsertRowsStatement rows = new InsertRowsStatement();
    rows.setInsertRowStatementList(rowStatements);
    rows.updateAfterSchemaValidation(null);
    return rows;
  }

  @Test
  public void testParseDeletePredicateWithRenamedTimeColumn() {
    TsTable table = new TsTable("table1");
    table.addColumnSchema(new TimeColumnSchema("ts", TSDataType.TIMESTAMP));
    Expression expression =
        new ComparisonExpression(
            ComparisonExpression.Operator.LESS_THAN_OR_EQUAL,
            new Identifier("ts"),
            new LongLiteral("100"));

    List<TableDeletionEntry> entries = parseExpressions2ModEntries(expression, table);

    assertEquals(1, entries.size());
    assertEquals(Long.MIN_VALUE, entries.get(0).getStartTime());
    assertEquals(100, entries.get(0).getEndTime());
  }

  @Test
  public void testParseDeleteTimePredicateWithBoundary() {
    TsTable table = new TsTable("table1");
    table.addColumnSchema(new TimeColumnSchema("time", TSDataType.TIMESTAMP));

    Expression expression =
        new ComparisonExpression(
            ComparisonExpression.Operator.GREATER_THAN,
            new Identifier("time"),
            new LongLiteral(String.valueOf(Long.MAX_VALUE - 1)));
    List<TableDeletionEntry> entries = parseExpressions2ModEntries(expression, table);
    assertEquals(1, entries.size());
    assertEquals(Long.MAX_VALUE, entries.get(0).getStartTime());
    assertEquals(Long.MAX_VALUE, entries.get(0).getEndTime());

    expression =
        new ComparisonExpression(
            ComparisonExpression.Operator.LESS_THAN,
            new Identifier("time"),
            new LongLiteral(String.valueOf(Long.MIN_VALUE + 1)));
    entries = parseExpressions2ModEntries(expression, table);
    assertEquals(1, entries.size());
    assertEquals(Long.MIN_VALUE, entries.get(0).getStartTime());
    assertEquals(Long.MIN_VALUE, entries.get(0).getEndTime());
  }

  @Test
  public void testParseDeleteTimePredicateWithEmptyBoundary() {
    TsTable table = new TsTable("table1");
    table.addColumnSchema(new TimeColumnSchema("time", TSDataType.TIMESTAMP));

    assertThrows(
        SemanticException.class,
        () ->
            parseExpressions2ModEntries(
                new ComparisonExpression(
                    ComparisonExpression.Operator.GREATER_THAN,
                    new Identifier("time"),
                    new LongLiteral(String.valueOf(Long.MAX_VALUE))),
                table));
    assertThrows(
        SemanticException.class,
        () ->
            parseExpressions2ModEntries(
                new ComparisonExpression(
                    ComparisonExpression.Operator.LESS_THAN,
                    new Identifier("time"),
                    new LongLiteral(String.valueOf(Long.MIN_VALUE))),
                table));
  }

  @Test
  public void testFetchDeleteReplicaSetsOnlyQueriesTargetDatabaseRegions() throws Exception {
    final Delete delete = new Delete(new Table(QualifiedName.of("table1")));
    delete.setDatabaseName("root.db1");
    delete.setTableDeletionEntries(
        Arrays.asList(
            new TableDeletionEntry(new DeletionPredicate("table1"), new TimeRange(10, 20)),
            new TableDeletionEntry(new DeletionPredicate("table1"), new TimeRange(30, 40))));

    final TRegionReplicaSet regionReplicaSet1 = dataRegionReplicaSet(1);
    final TRegionReplicaSet regionReplicaSet2 = dataRegionReplicaSet(2);
    final TGetRegionGroupsByTimeResp resp1 =
        successRegionGroupsResp(Collections.singleton(regionReplicaSet1));
    final TGetRegionGroupsByTimeResp resp2 =
        successRegionGroupsResp(new HashSet<>(Arrays.asList(regionReplicaSet1, regionReplicaSet2)));
    final ConfigNodeClient configNodeClient = Mockito.mock(ConfigNodeClient.class);
    Mockito.when(
            configNodeClient.getRegionGroupsByTime(Mockito.any(TGetRegionGroupsByTimeReq.class)))
        .thenReturn(resp1, resp2);

    final Set<TRegionReplicaSet> result =
        AnalyzeUtils.fetchDeleteReplicaSets(configNodeClient, delete);

    assertEquals(2, result.size());
    assertTrue(result.contains(regionReplicaSet1));
    assertTrue(result.contains(regionReplicaSet2));

    final ArgumentCaptor<TGetRegionGroupsByTimeReq> reqCaptor =
        ArgumentCaptor.forClass(TGetRegionGroupsByTimeReq.class);
    Mockito.verify(configNodeClient, Mockito.times(2)).getRegionGroupsByTime(reqCaptor.capture());
    Mockito.verify(configNodeClient, Mockito.never()).getLatestRegionRouteMap();

    final List<TGetRegionGroupsByTimeReq> requests = reqCaptor.getAllValues();
    assertEquals("root.db1", requests.get(0).getDatabase());
    assertEquals(10, requests.get(0).getStartTime());
    assertEquals(20, requests.get(0).getEndTime());
    assertEquals("root.db1", requests.get(1).getDatabase());
    assertEquals(30, requests.get(1).getStartTime());
    assertEquals(40, requests.get(1).getEndTime());
  }

  private static TGetRegionGroupsByTimeResp successRegionGroupsResp(
      final Set<TRegionReplicaSet> replicaSets) {
    final TGetRegionGroupsByTimeResp resp =
        new TGetRegionGroupsByTimeResp(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    resp.setRegionReplicaSets(replicaSets);
    return resp;
  }

  private static TRegionReplicaSet dataRegionReplicaSet(final int regionId) {
    return new TRegionReplicaSet(
        new TConsensusGroupId(TConsensusGroupType.DataRegion, regionId), Collections.emptyList());
  }

  private static List<TableDeletionEntry> parseExpressions2ModEntries(
      final Expression expression, final TsTable table) {
    return AnalyzeUtils.parseExpressions2ModEntries(
        expression, table, "db", new MPPQueryContext(new QueryId("test_query")));
  }
}
