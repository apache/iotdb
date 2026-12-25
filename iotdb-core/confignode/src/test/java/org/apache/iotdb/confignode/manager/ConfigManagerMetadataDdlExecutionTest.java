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
import org.apache.iotdb.confignode.i18n.ManagerMessages;
import org.apache.iotdb.confignode.manager.ConfigManager.MetadataDdlExecutionResult;
import org.apache.iotdb.confignode.rpc.thrift.TAlterOrDropTableReq;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;

import java.lang.reflect.Field;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ConfigManagerMetadataDdlExecutionTest {

  @Test
  public void testExecutionResultReportsSubmittedProcedure() throws Exception {
    final ConfigManager manager = mock(ConfigManager.class);
    final ProcedureManager procedureManager = mock(ProcedureManager.class);
    setProcedureManager(manager, procedureManager);
    final TAlterOrDropTableReq request = request("query-success");
    final TSStatus success = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    when(procedureManager.alterTableAddColumn(
            eq(request), any(ProcedureManager.ProcedureSubmissionTracker.class)))
        .thenAnswer(
            invocation -> {
              invocation
                  .<ProcedureManager.ProcedureSubmissionTracker>getArgument(1)
                  .markSubmitted();
              return success;
            });
    doCallRealMethod()
        .when(manager)
        .executeAlterOrDropTable(
            eq(request), any(ProcedureManager.ProcedureSubmissionTracker.class));
    when(manager.executeMetadataAlterOrDropTable(request)).thenCallRealMethod();

    final MetadataDdlExecutionResult result = manager.executeMetadataAlterOrDropTable(request);

    assertEquals(success, result.status());
    assertTrue(result.procedureSubmitted());
  }

  @Test
  public void testRuntimeFailurePreservesSubmissionStateAndQueryContext() throws Exception {
    final ConfigManager manager = mock(ConfigManager.class);
    final ProcedureManager procedureManager = mock(ProcedureManager.class);
    setProcedureManager(manager, procedureManager);
    final TAlterOrDropTableReq request = request("query-failed");
    when(procedureManager.alterTableAddColumn(
            eq(request), any(ProcedureManager.ProcedureSubmissionTracker.class)))
        .thenAnswer(
            invocation -> {
              invocation
                  .<ProcedureManager.ProcedureSubmissionTracker>getArgument(1)
                  .markSubmitted();
              throw new IllegalStateException("boom");
            });
    doCallRealMethod()
        .when(manager)
        .executeAlterOrDropTable(
            eq(request), any(ProcedureManager.ProcedureSubmissionTracker.class));
    when(manager.executeMetadataAlterOrDropTable(request)).thenCallRealMethod();

    final MetadataDdlExecutionResult result = manager.executeMetadataAlterOrDropTable(request);

    assertEquals(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode(), result.status().getCode());
    assertEquals(
        String.format(
            ManagerMessages.EXCEPTION_METADATA_DDL_EXECUTION_FAILED_FOR_QUERY_ARG_E4E7C88D,
            "query-failed"),
        result.status().getMessage());
    assertTrue(result.procedureSubmitted());
  }

  @Test
  public void testRuntimeFailureWithoutSubmissionReportsNotSubmitted() throws Exception {
    final ConfigManager manager = mock(ConfigManager.class);
    final ProcedureManager procedureManager = mock(ProcedureManager.class);
    setProcedureManager(manager, procedureManager);
    final TAlterOrDropTableReq request = request("query-pre-submit");
    when(procedureManager.alterTableAddColumn(
            eq(request), any(ProcedureManager.ProcedureSubmissionTracker.class)))
        .thenThrow(new IllegalArgumentException("bad request"));
    doCallRealMethod()
        .when(manager)
        .executeAlterOrDropTable(
            eq(request), any(ProcedureManager.ProcedureSubmissionTracker.class));
    when(manager.executeMetadataAlterOrDropTable(request)).thenCallRealMethod();

    final MetadataDdlExecutionResult result = manager.executeMetadataAlterOrDropTable(request);

    assertEquals(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode(), result.status().getCode());
    assertFalse(result.procedureSubmitted());
  }

  private static TAlterOrDropTableReq request(final String queryId) {
    return new TAlterOrDropTableReq()
        .setDatabase("database")
        .setTableName("table")
        .setQueryId(queryId)
        .setOperationType(AlterOrDropTableOperationType.ADD_COLUMN.getTypeValue());
  }

  private static void setProcedureManager(
      final ConfigManager manager, final ProcedureManager procedureManager) throws Exception {
    final Field field = ConfigManager.class.getDeclaredField("procedureManager");
    field.setAccessible(true);
    field.set(manager, procedureManager);
  }
}
