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

package org.apache.iotdb.db.queryengine.plan.analyze.schema;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.analyze.IPartitionFetcher;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.DataNodeSchemaLockManager;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.SchemaLockType;
import org.apache.iotdb.db.queryengine.plan.execution.ExecutionResult;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TreeDeviceSchemaCacheManager;
import org.apache.iotdb.db.queryengine.plan.statement.Statement;
import org.apache.iotdb.db.schemaengine.template.ITemplateManager;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.same;

public class AutoCreateSchemaExecutorLockTest {

  private static int previousDataNodeId;

  @BeforeClass
  public static void setUp() {
    previousDataNodeId = IoTDBDescriptor.getInstance().getConfig().getDataNodeId();
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(0);
  }

  @AfterClass
  public static void tearDown() {
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(previousDataNodeId);
  }

  @Test
  public void testExecuteStatementReleasesAndRestoresValidationLocks() {
    final Coordinator coordinator = mock(Coordinator.class);
    final ISchemaFetcher schemaFetcher = mock(ISchemaFetcher.class);
    final AutoCreateSchemaExecutor executor =
        new AutoCreateSchemaExecutor(coordinator, mock(ITemplateManager.class), schemaFetcher);
    final MPPQueryContext context = new MPPQueryContext(new QueryId("auto_create_locks"));
    final DataNodeSchemaLockManager schemaLockManager = DataNodeSchemaLockManager.getInstance();
    final TreeDeviceSchemaCacheManager schemaCache = TreeDeviceSchemaCacheManager.getInstance();
    final ExecutionResult expected =
        new ExecutionResult(
            context.getQueryId(), new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));

    doAnswer(
            invocation -> {
              assertEquals(0, schemaCache.getReadHoldCount());
              assertFalse(
                  context.getAcquiredLocks().contains(SchemaLockType.VALIDATE_VS_DELETION_TREE));
              assertFalse(
                  context.getAcquiredLocks().contains(SchemaLockType.VALIDATE_VS_DELETION_TABLE));
              return expected;
            })
        .when(coordinator)
        .executeForTreeModel(
            any(Statement.class),
            anyLong(),
            nullable(SessionInfo.class),
            anyString(),
            any(IPartitionFetcher.class),
            same(schemaFetcher),
            eq(Long.MAX_VALUE),
            eq(false),
            eq(false));

    schemaLockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TREE);
    schemaLockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TABLE);
    schemaCache.takeReadLock();
    schemaCache.takeReadLock();
    try {
      assertSame(expected, executor.executeStatement(mock(Statement.class), context));
      assertTrue(context.consumeSchemaValidationLockReleased());
      assertFalse(context.consumeSchemaValidationLockReleased());
      assertEquals(2, schemaCache.getReadHoldCount());
      assertTrue(context.getAcquiredLocks().contains(SchemaLockType.VALIDATE_VS_DELETION_TREE));
      assertTrue(context.getAcquiredLocks().contains(SchemaLockType.VALIDATE_VS_DELETION_TABLE));
    } finally {
      schemaCache.releaseReadLock();
      schemaCache.releaseReadLock();
      schemaLockManager.releaseReadLock(context);
    }
  }

  @Test
  public void testExecuteStatementRestoresValidationLocksAfterFailure() {
    final Coordinator coordinator = mock(Coordinator.class);
    final ISchemaFetcher schemaFetcher = mock(ISchemaFetcher.class);
    final AutoCreateSchemaExecutor executor =
        new AutoCreateSchemaExecutor(coordinator, mock(ITemplateManager.class), schemaFetcher);
    final MPPQueryContext context = new MPPQueryContext(new QueryId("auto_create_lock_failure"));
    final DataNodeSchemaLockManager schemaLockManager = DataNodeSchemaLockManager.getInstance();
    final TreeDeviceSchemaCacheManager schemaCache = TreeDeviceSchemaCacheManager.getInstance();

    doThrow(new IllegalStateException("execution failed"))
        .when(coordinator)
        .executeForTreeModel(
            any(Statement.class),
            anyLong(),
            nullable(SessionInfo.class),
            anyString(),
            any(IPartitionFetcher.class),
            same(schemaFetcher),
            eq(Long.MAX_VALUE),
            eq(false),
            eq(false));

    schemaLockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TREE);
    schemaLockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TABLE);
    schemaCache.takeReadLock();
    try {
      assertThrows(
          IllegalStateException.class,
          () -> executor.executeStatement(mock(Statement.class), context));
      assertEquals(1, schemaCache.getReadHoldCount());
      assertTrue(context.getAcquiredLocks().contains(SchemaLockType.VALIDATE_VS_DELETION_TREE));
      assertTrue(context.getAcquiredLocks().contains(SchemaLockType.VALIDATE_VS_DELETION_TABLE));
    } finally {
      schemaCache.releaseReadLock();
      schemaLockManager.releaseReadLock(context);
    }
  }
}
