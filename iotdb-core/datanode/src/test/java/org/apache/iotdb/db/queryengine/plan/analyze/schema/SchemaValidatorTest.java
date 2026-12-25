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

import org.apache.iotdb.commons.exception.auth.AccessDeniedException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.common.SqlDialect;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.Metadata;
import org.apache.iotdb.db.queryengine.plan.relational.security.AccessControl;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.InsertRows;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.InsertTablet;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowsStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertTabletStatement;

import org.apache.tsfile.enums.TSDataType;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.time.ZoneId;
import java.util.Arrays;

import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.verifyZeroInteractions;

public class SchemaValidatorTest {

  private static final String USER = "pipe-user";

  @Test
  public void testAllInsertRowsTablesCheckedBeforeSchemaValidation() {
    final MPPQueryContext context =
        new MPPQueryContext(
            "",
            new QueryId("check_all_insert_rows_tables"),
            new SessionInfo(1L, USER, ZoneId.systemDefault(), "db1", SqlDialect.TABLE),
            null,
            null);
    final InsertRowsStatement statement = new InsertRowsStatement();
    statement.setWriteToTable(true);
    statement.setInsertRowStatementList(
        Arrays.asList(
            createInsertRowStatement("db1", "table1"),
            createInsertRowStatement("db1", "table2"),
            createInsertRowStatement("db1", "table1")));

    final Metadata metadata = Mockito.mock(Metadata.class);
    final AccessControl accessControl = Mockito.mock(AccessControl.class);
    final QualifiedObjectName table1 = new QualifiedObjectName("db1", "table1");
    final QualifiedObjectName table2 = new QualifiedObjectName("db1", "table2");
    Mockito.doThrow(new AccessDeniedException("denied"))
        .when(accessControl)
        .checkCanInsertIntoTable(eq(USER), eq(table2), same(context));

    Assert.assertThrows(
        AccessDeniedException.class,
        () ->
            SchemaValidator.validate(
                metadata, new InsertRows(statement, context), context, accessControl));

    final InOrder inOrder = Mockito.inOrder(accessControl);
    inOrder.verify(accessControl).checkCanInsertIntoTable(eq(USER), eq(table1), same(context));
    inOrder.verify(accessControl).checkCanInsertIntoTable(eq(USER), eq(table2), same(context));
    verify(accessControl, times(1)).checkCanInsertIntoTable(eq(USER), eq(table1), same(context));
    verifyNoMoreInteractions(accessControl);
    verifyZeroInteractions(metadata);
  }

  // A tablet authorized by the RPC handler must skip the repeated table check during analysis.
  @Test
  public void testPreDecodedTabletSkipsTableAuthorization() {
    final MPPQueryContext context = createContext("pre_decoded_tablet");
    final InsertTabletStatement innerStatement = createInsertTabletStatement();
    innerStatement.setTableModelAuthorizedBeforeDecoding(true);
    final InsertTablet insertTablet = Mockito.spy(new InsertTablet(innerStatement, context));
    Mockito.doReturn("db1").when(insertTablet).getDatabase();
    Mockito.doReturn("table1").when(insertTablet).getTableName();
    Mockito.doNothing().when(insertTablet).validateTableSchema(Mockito.any(), same(context));
    Mockito.doNothing().when(insertTablet).validateDeviceSchema(Mockito.any(), same(context));

    final AccessControl accessControl = Mockito.mock(AccessControl.class);
    SchemaValidator.validate(Mockito.mock(Metadata.class), insertTablet, context, accessControl);

    verifyNoMoreInteractions(accessControl);
  }

  // A tablet without the pre-decode authorization marker must still be checked during analysis.
  @Test
  public void testNonPreDecodedTabletStillRequiresTableAuthorization() {
    final MPPQueryContext context = createContext("non_pre_decoded_tablet");
    final InsertTabletStatement innerStatement = createInsertTabletStatement();
    final InsertTablet insertTablet = Mockito.spy(new InsertTablet(innerStatement, context));
    Mockito.doReturn("db1").when(insertTablet).getDatabase();
    Mockito.doReturn("table1").when(insertTablet).getTableName();
    final AccessControl accessControl = Mockito.mock(AccessControl.class);
    Mockito.doThrow(new AccessDeniedException("denied"))
        .when(accessControl)
        .checkCanInsertIntoTable(
            eq(USER), eq(new QualifiedObjectName("db1", "table1")), same(context));

    Assert.assertThrows(
        AccessDeniedException.class,
        () ->
            SchemaValidator.validate(
                Mockito.mock(Metadata.class), insertTablet, context, accessControl));
    verify(accessControl)
        .checkCanInsertIntoTable(
            eq(USER), eq(new QualifiedObjectName("db1", "table1")), same(context));
  }

  private static MPPQueryContext createContext(String queryId) {
    return new MPPQueryContext(
        "",
        new QueryId(queryId),
        new SessionInfo(1L, USER, ZoneId.systemDefault(), "db1", SqlDialect.TABLE),
        null,
        null);
  }

  private static InsertTabletStatement createInsertTabletStatement() {
    final InsertTabletStatement statement = new InsertTabletStatement();
    statement.setWriteToTable(true);
    statement.setDatabaseName("db1");
    statement.setDevicePath(new PartialPath("table1", false));
    statement.setMeasurements(new String[] {"s1"});
    statement.setDataTypes(new TSDataType[] {TSDataType.INT64});
    return statement;
  }

  private static InsertRowStatement createInsertRowStatement(
      final String database, final String table) {
    final InsertRowStatement statement = new InsertRowStatement();
    statement.setWriteToTable(true);
    statement.setDatabaseName(database);
    statement.setDevicePath(new PartialPath(table, false));
    return statement;
  }
}
