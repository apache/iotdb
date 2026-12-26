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

package org.apache.iotdb.confignode.manager;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.schema.table.AlterOrDropTableOperationType;
import org.apache.iotdb.commons.schema.table.TableNodeStatus;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnSchemaUtil;
import org.apache.iotdb.commons.utils.StatusUtils;
import org.apache.iotdb.confignode.manager.schema.ClusterSchemaManager;
import org.apache.iotdb.confignode.persistence.ProcedureInfo;
import org.apache.iotdb.confignode.procedure.Procedure;
import org.apache.iotdb.confignode.procedure.ProcedureExecutor;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;
import org.apache.iotdb.confignode.procedure.impl.schema.table.AddTableColumnProcedure;
import org.apache.iotdb.confignode.procedure.impl.schema.table.DropTableProcedure;
import org.apache.iotdb.confignode.rpc.thrift.TAlterOrDropTableReq;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.utils.Pair;
import org.junit.Before;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ProcedureManagerSubmissionTrackerTest {

  private ProcedureExecutor<ConfigNodeProcedureEnv> executor;
  private ConcurrentHashMap<Long, Procedure<ConfigNodeProcedureEnv>> procedures;
  private ClusterSchemaManager schemaManager;
  private ProcedureManager procedureManager;

  @Before
  @SuppressWarnings("unchecked")
  public void setUp() {
    executor = mock(ProcedureExecutor.class);
    procedures = new ConcurrentHashMap<>();
    schemaManager = mock(ClusterSchemaManager.class);
    final ConfigManager configManager = mock(ConfigManager.class);
    when(configManager.getClusterSchemaManager()).thenReturn(schemaManager);
    when(executor.getProcedures()).thenReturn(procedures);
    when(executor.isRunning()).thenReturn(true);
    procedureManager = spy(new ProcedureManager(configManager, mock(ProcedureInfo.class)));
    procedureManager.setExecutor(executor);
    doReturn(StatusUtils.OK).when(procedureManager).waitingProcedureFinished(any());
    doReturn(StatusUtils.OK).when(procedureManager).waitForSchemaDeletionIfEnabled(any(), any());
  }

  @Test
  public void newProcedureSubmissionIsTracked() {
    final ProcedureManager.ProcedureSubmissionTracker tracker =
        new ProcedureManager.ProcedureSubmissionTracker();

    final TSStatus status =
        procedureManager.alterTableAddColumn(addColumnRequest("query-new"), tracker);

    assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
    assertTrue(tracker.isSubmitted());
    verify(executor).submitProcedure(any(AddTableColumnProcedure.class));
  }

  @Test
  public void reusedDuplicateProcedureIsTrackedWithoutResubmission() {
    final AddTableColumnProcedure existing =
        new AddTableColumnProcedure(
            "database", "table", "query-duplicate", Collections.emptyList(), false);
    existing.setProcId(1L);
    procedures.put(1L, existing);
    final ProcedureManager.ProcedureSubmissionTracker tracker =
        new ProcedureManager.ProcedureSubmissionTracker();

    final TSStatus status =
        procedureManager.alterTableAddColumn(addColumnRequest("query-duplicate"), tracker);

    assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
    assertTrue(tracker.isSubmitted());
    verify(executor, never()).submitProcedure(any());
  }

  @Test
  public void overlappingTaskDoesNotTrackProcedureSubmission() {
    final DropTableProcedure running =
        new DropTableProcedure("database", "table", "other-query", false);
    running.setProcId(2L);
    procedures.put(2L, running);
    final ProcedureManager.ProcedureSubmissionTracker tracker =
        new ProcedureManager.ProcedureSubmissionTracker();

    final TSStatus status =
        procedureManager.alterTableAddColumn(addColumnRequest("query-overlap"), tracker);

    assertEquals(TSStatusCode.OVERLAP_WITH_EXISTING_TASK.getStatusCode(), status.getCode());
    assertFalse(tracker.isSubmitted());
    verify(executor, never()).submitProcedure(any());
  }

  @Test
  public void failedSubmissionDoesNotTrackProcedureSubmission() {
    doThrow(new IllegalStateException("submit failed")).when(executor).submitProcedure(any());
    final ProcedureManager.ProcedureSubmissionTracker tracker =
        new ProcedureManager.ProcedureSubmissionTracker();

    try {
      procedureManager.alterTableAddColumn(addColumnRequest("query-failed"), tracker);
      fail("Expected submission failure to propagate");
    } catch (final IllegalStateException e) {
      assertEquals("submit failed", e.getMessage());
    }
    assertFalse(tracker.isSubmitted());
  }

  @Test
  public void persistedDropTableProcedureIsTracked() throws Exception {
    when(schemaManager.getTableAndStatusIfExists("database", "table"))
        .thenReturn(Optional.of(new Pair<>(new TsTable("table"), TableNodeStatus.USING)));
    final ProcedureManager.ProcedureSubmissionTracker tracker =
        new ProcedureManager.ProcedureSubmissionTracker();

    final TSStatus status = procedureManager.dropTable(dropTableRequest("query-drop"), tracker);

    assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
    assertTrue(tracker.isSubmitted());
    verify(executor).submitProcedureAndPersist(any(DropTableProcedure.class));
  }

  @Test
  public void rejectedDropTablePrecheckDoesNotTrackProcedureSubmission() throws Exception {
    when(schemaManager.getTableAndStatusIfExists("database", "missing"))
        .thenReturn(Optional.empty());
    final ProcedureManager.ProcedureSubmissionTracker tracker =
        new ProcedureManager.ProcedureSubmissionTracker();

    final TSStatus status = procedureManager.dropTable(dropTableRequest("query-missing"), tracker);

    assertEquals(TSStatusCode.TABLE_NOT_EXISTS.getStatusCode(), status.getCode());
    assertFalse(tracker.isSubmitted());
    verify(executor, never()).submitProcedureAndPersist(any());
  }

  private static TAlterOrDropTableReq addColumnRequest(final String queryId) {
    return new TAlterOrDropTableReq()
        .setDatabase("database")
        .setTableName("table")
        .setQueryId(queryId)
        .setOperationType(AlterOrDropTableOperationType.ADD_COLUMN.getTypeValue())
        .setUpdateInfo(ByteBuffer.wrap(TsTableColumnSchemaUtil.serialize(Collections.emptyList())));
  }

  private static TAlterOrDropTableReq dropTableRequest(final String queryId) {
    return new TAlterOrDropTableReq()
        .setDatabase("database")
        .setTableName("table")
        .setQueryId(queryId)
        .setOperationType(AlterOrDropTableOperationType.DROP_TABLE.getTypeValue())
        .setIsView(false);
  }
}
