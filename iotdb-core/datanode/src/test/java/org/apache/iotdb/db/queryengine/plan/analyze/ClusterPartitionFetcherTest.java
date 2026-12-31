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

package org.apache.iotdb.db.queryengine.plan.analyze;

import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.DataNodeSchemaLockManager;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.SchemaLockType;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Assert;
import org.junit.Test;

public class ClusterPartitionFetcherTest {

  @Test
  public void testValidationReadLocksAreRestoredAfterPartitionFetch() {
    final MPPQueryContext context = new MPPQueryContext(new QueryId("partition_fetcher_lock"));
    final DataNodeSchemaLockManager schemaLockManager = DataNodeSchemaLockManager.getInstance();
    schemaLockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TREE);
    schemaLockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TABLE);

    try {
      final String result =
          ClusterPartitionFetcher.withValidationReadLocksReleasedAndCheckForSchemaChanges(
              context,
              () -> {
                Assert.assertFalse(
                    context.getAcquiredLocks().contains(SchemaLockType.VALIDATE_VS_DELETION_TREE));
                Assert.assertFalse(
                    context.getAcquiredLocks().contains(SchemaLockType.VALIDATE_VS_DELETION_TABLE));
                return "partition fetched";
              });

      Assert.assertEquals("partition fetched", result);
      Assert.assertTrue(
          context.getAcquiredLocks().contains(SchemaLockType.VALIDATE_VS_DELETION_TREE));
      Assert.assertTrue(
          context.getAcquiredLocks().contains(SchemaLockType.VALIDATE_VS_DELETION_TABLE));
    } finally {
      schemaLockManager.releaseReadLock(context);
    }
  }

  @Test
  public void testLoadPartitionFetchFailsWhenSchemaChangesDuringLockRelease() {
    final DataNodeSchemaLockManager schemaLockManager = DataNodeSchemaLockManager.getInstance();
    for (final SchemaLockType writeLockType :
        new SchemaLockType[] {
          SchemaLockType.VALIDATE_VS_DELETION_TREE, SchemaLockType.VALIDATE_VS_DELETION_TABLE
        }) {
      final String queryId =
          writeLockType == SchemaLockType.VALIDATE_VS_DELETION_TREE
              ? "load_partition_lock_change_tree"
              : "load_partition_lock_change_table";
      final MPPQueryContext context = new MPPQueryContext(new QueryId(queryId));
      schemaLockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TREE);
      schemaLockManager.takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION_TABLE);

      try {
        final IoTDBRuntimeException exception =
            Assert.assertThrows(
                IoTDBRuntimeException.class,
                () ->
                    ClusterPartitionFetcher.withValidationReadLocksReleasedAndCheckForSchemaChanges(
                        context,
                        () -> {
                          schemaLockManager.takeWriteLock(writeLockType);
                          schemaLockManager.releaseWriteLock(writeLockType);
                          return "partition fetched";
                        }));

        Assert.assertEquals(TSStatusCode.LOAD_FILE_ERROR.getStatusCode(), exception.getErrorCode());
        Assert.assertTrue(
            context.getAcquiredLocks().contains(SchemaLockType.VALIDATE_VS_DELETION_TREE));
        Assert.assertTrue(
            context.getAcquiredLocks().contains(SchemaLockType.VALIDATE_VS_DELETION_TABLE));
      } finally {
        schemaLockManager.releaseReadLock(context);
      }
    }
  }
}
