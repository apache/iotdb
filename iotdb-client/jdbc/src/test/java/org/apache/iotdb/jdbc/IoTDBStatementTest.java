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

package org.apache.iotdb.jdbc;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.IClientRPCService.Iface;
import org.apache.iotdb.service.rpc.thrift.TSCancelOperationReq;
import org.apache.iotdb.service.rpc.thrift.TSCloseOperationReq;
import org.apache.iotdb.service.rpc.thrift.TSExecuteStatementReq;
import org.apache.iotdb.service.rpc.thrift.TSExecuteStatementResp;
import org.apache.iotdb.service.rpc.thrift.TSFetchMetadataReq;
import org.apache.iotdb.service.rpc.thrift.TSFetchMetadataResp;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.nio.ByteBuffer;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.ZoneId;
import java.util.Collections;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class IoTDBStatementTest {

  @Mock private IoTDBConnection connection;

  @Mock private Iface client;

  private long sessionId;

  @Mock private TSFetchMetadataResp fetchMetadataResp;

  private ZoneId zoneID = ZoneId.systemDefault();

  @Before
  public void setUp() throws Exception {
    MockitoAnnotations.initMocks(this);
    when(connection.getMetaData())
        .thenReturn(new IoTDBDatabaseMetadata(connection, client, sessionId, zoneID));
    when(connection.isClosed()).thenReturn(false);
    when(client.fetchMetadata(any(TSFetchMetadataReq.class))).thenReturn(fetchMetadataResp);
    when(fetchMetadataResp.getStatus()).thenReturn(RpcUtils.SUCCESS_STATUS);
  }

  @After
  public void tearDown() {}

  @SuppressWarnings("resource")
  @Test
  public void testSetFetchSize1() throws SQLException {
    IoTDBStatement stmt = new IoTDBStatement(connection, client, sessionId, zoneID);
    stmt.setFetchSize(123);
    assertEquals(123, stmt.getFetchSize());
  }

  @SuppressWarnings("resource")
  @Test
  public void testSetFetchSize2() throws SQLException {
    IoTDBStatement stmt = new IoTDBStatement(connection, client, sessionId, zoneID);
    int initial = stmt.getFetchSize();
    stmt.setFetchSize(0);
    assertEquals(initial, stmt.getFetchSize());
  }

  @SuppressWarnings("resource")
  @Test
  public void testSetFetchSize3() throws SQLException {
    final int fetchSize = 10000;
    IoTDBStatement stmt =
        new IoTDBStatement(
            connection, client, sessionId, fetchSize, zoneID, TSFileConfig.STRING_CHARSET, 0);
    assertEquals(fetchSize, stmt.getFetchSize());
  }

  @SuppressWarnings("resource")
  @Test(expected = SQLException.class)
  public void testSetFetchSize4() throws SQLException {
    IoTDBStatement stmt = new IoTDBStatement(connection, client, sessionId, zoneID);
    stmt.setFetchSize(-1);
  }

  @Test
  public void setTimeoutTest() throws SQLException {
    IoTDBStatement statement =
        new IoTDBStatement(connection, client, sessionId, zoneID, TSFileConfig.STRING_CHARSET, 60);
    Assert.assertEquals(60, statement.getQueryTimeout());
    statement.setQueryTimeout(100);
    Assert.assertEquals(100, statement.getQueryTimeout());
  }

  @SuppressWarnings("resource")
  @Test
  public void regionValidationErrorsArePropagatedByExecuteAndExecuteUpdate() throws Exception {
    String[] statements = {
      "MIGRATE REGION 1,1 FROM 2 TO 3",
      "RECONSTRUCT REGION 1,1 ON 2",
      "EXTEND REGION 1,1 TO 2",
      "REMOVE REGION 1,1 FROM 2"
    };
    TSStatusCode[] codes = {
      TSStatusCode.MIGRATE_REGION_ERROR,
      TSStatusCode.RECONSTRUCT_REGION_ERROR,
      TSStatusCode.EXTEND_REGION_ERROR,
      TSStatusCode.REMOVE_REGION_PEER_ERROR
    };
    for (int i = 0; i < statements.length; i++) {
      final String sql = statements[i];
      TSStatus status =
          new TSStatus(codes[i].getStatusCode()).setMessage("Duplicate Region ID 1 in the request");
      TSExecuteStatementResp response = new TSExecuteStatementResp().setStatus(status);
      when(client.executeStatementV2(any())).thenReturn(response);
      when(client.executeUpdateStatement(any())).thenReturn(response);
      IoTDBStatement statement = new IoTDBStatement(connection, client, sessionId, zoneID, 0, 1L);

      SQLException executeError =
          Assert.assertThrows(SQLException.class, () -> statement.execute(sql));
      assertEquals(status.getCode(), executeError.getErrorCode());
      Assert.assertTrue(executeError.getMessage().contains(status.getMessage()));
      SQLException updateError =
          Assert.assertThrows(SQLException.class, () -> statement.executeUpdate(sql));
      assertEquals(status.getCode(), updateError.getErrorCode());
      Assert.assertTrue(updateError.getMessage().contains(status.getMessage()));
      Assert.assertNull(statement.getWarnings());
    }
  }

  @Test
  public void executeCapturesAndClearsServerStatementMessage() throws Exception {
    String message = "Table deletion task 123 has been submitted for asynchronous execution.";
    TSExecuteStatementResp responseWithMessage =
        new TSExecuteStatementResp()
            .setStatus(
                new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()).setMessage(message));
    TSExecuteStatementResp responseWithoutMessage =
        new TSExecuteStatementResp()
            .setStatus(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    when(client.executeStatementV2(any(TSExecuteStatementReq.class)))
        .thenReturn(responseWithMessage, responseWithoutMessage);
    IoTDBStatement statement = new IoTDBStatement(connection, client, sessionId, zoneID, 0, 1L);

    assertFalse(statement.execute("DROP TABLE test_table"));
    verify(connection).setLastStatementMessage(message);

    assertFalse(statement.execute("DROP TABLE another_table"));
    verify(connection).setLastStatementMessage(null);
  }

  @Test(expected = SQLException.class)
  public void testSetQueryTimeoutRejectsNegativeValue() throws SQLException {
    IoTDBStatement statement = new IoTDBStatement(connection, client, sessionId, zoneID);
    statement.setQueryTimeout(-1);
  }

  @Test
  public void testWrapperMethods() throws SQLException {
    IoTDBStatement statement = new IoTDBStatement(connection, client, sessionId, zoneID);

    assertTrue(statement.isWrapperFor(IoTDBStatement.class));
    assertTrue(statement.isWrapperFor(Statement.class));
    assertFalse(statement.isWrapperFor(String.class));
    assertFalse(statement.isWrapperFor(null));
    assertSame(statement, statement.unwrap(IoTDBStatement.class));
    assertSame(statement, statement.unwrap(Statement.class));
  }

  @Test
  public void testStandardResultSetHoldability() throws SQLException {
    IoTDBStatement statement = new IoTDBStatement(connection, client, sessionId, zoneID);

    assertEquals(ResultSet.HOLD_CURSORS_OVER_COMMIT, statement.getResultSetHoldability());
  }

  @Test
  public void testClosedStatementRejectsOperations() throws SQLException {
    IoTDBStatement statement = new IoTDBStatement(connection, client, sessionId, zoneID, 0, -1L);

    statement.close();

    assertTrue(statement.isClosed());
    assertThrows(SQLException.class, () -> statement.execute("select 1"));
    assertThrows(SQLException.class, () -> statement.executeQuery("select 1"));
    assertThrows(
        SQLException.class,
        () -> statement.executeUpdate("insert into root.sg.d(time,s) values(1,1)"));
    assertThrows(SQLException.class, () -> statement.executeBatch());
    assertThrows(SQLException.class, () -> statement.addBatch("select 1"));
    assertThrows(SQLException.class, () -> statement.clearBatch());
    assertThrows(SQLException.class, () -> statement.isWrapperFor(Statement.class));
    assertThrows(SQLException.class, () -> statement.unwrap(Statement.class));
    assertThrows(SQLException.class, () -> statement.getFetchSize());
    assertThrows(SQLException.class, () -> statement.getWarnings());

    SQLException unsupportedException =
        assertThrows(
            SQLException.class,
            () -> statement.execute("select 1", Statement.RETURN_GENERATED_KEYS));
    assertTrue(unsupportedException.getMessage().contains("statement has been closed"));
    unsupportedException = assertThrows(SQLException.class, () -> statement.getGeneratedKeys());
    assertTrue(unsupportedException.getMessage().contains("statement has been closed"));
    unsupportedException = assertThrows(SQLException.class, statement::closeOnCompletion);
    assertTrue(unsupportedException.getMessage().contains("statement has been closed"));
  }

  @Test
  public void testCloseStillClosesOperationWhenResultSetCloseFails() throws Exception {
    when(client.closeOperation(any())).thenReturn(RpcUtils.SUCCESS_STATUS);
    IoTDBStatement statement = new IoTDBStatement(connection, client, sessionId, zoneID, 0, 1L);
    ResultSet resultSet = mock(ResultSet.class);
    doThrow(new SQLException("result set close failed")).when(resultSet).close();
    statement.resultSet = resultSet;

    SQLException closeException = assertThrows(SQLException.class, statement::close);

    assertEquals("result set close failed", closeException.getMessage());
    assertTrue(statement.isClosed());
    assertNull(statement.resultSet);
    verify(client).closeOperation(any());
  }

  @Test
  public void testExecuteClosesQueryOperationWhenResultSetCreationFails() throws Exception {
    long queryId = 10L;
    IoTDBStatement statement = new IoTDBStatement(connection, client, sessionId, zoneID, 0, 1L);
    TSExecuteStatementResp resp = malformedQueryResponse(queryId);
    when(client.executeStatementV2(any(TSExecuteStatementReq.class))).thenReturn(resp);
    when(client.closeOperation(any(TSCloseOperationReq.class))).thenReturn(RpcUtils.SUCCESS_STATUS);

    assertThrows(SQLException.class, () -> statement.execute("select s1 from root.sg.d"));

    ArgumentCaptor<TSCloseOperationReq> closeReq =
        ArgumentCaptor.forClass(TSCloseOperationReq.class);
    verify(client).closeOperation(closeReq.capture());
    assertEquals(1L, closeReq.getValue().getStatementId());
    assertEquals(queryId, closeReq.getValue().getQueryId());
    assertNull(statement.resultSet);
  }

  @Test
  public void testExecuteQueryClosesQueryOperationWhenResultSetCreationFails() throws Exception {
    long queryId = 11L;
    IoTDBStatement statement = new IoTDBStatement(connection, client, sessionId, zoneID, 0, 2L);
    TSExecuteStatementResp resp = malformedQueryResponse(queryId);
    when(client.executeQueryStatementV2(any(TSExecuteStatementReq.class))).thenReturn(resp);
    when(client.closeOperation(any(TSCloseOperationReq.class))).thenReturn(RpcUtils.SUCCESS_STATUS);

    assertThrows(SQLException.class, () -> statement.executeQuery("select s1 from root.sg.d"));

    ArgumentCaptor<TSCloseOperationReq> closeReq =
        ArgumentCaptor.forClass(TSCloseOperationReq.class);
    verify(client).closeOperation(closeReq.capture());
    assertEquals(2L, closeReq.getValue().getStatementId());
    assertEquals(queryId, closeReq.getValue().getQueryId());
    assertNull(statement.resultSet);
  }

  @Test
  public void testExecuteRetriesQueryCleanupAfterResultSetCreationFailure() throws Exception {
    IoTDBStatement statement = new IoTDBStatement(connection, client, sessionId, zoneID, 0, 1L);
    TSExecuteStatementResp nextResponse = new TSExecuteStatementResp(RpcUtils.SUCCESS_STATUS);
    when(client.executeStatementV2(any(TSExecuteStatementReq.class)))
        .thenReturn(malformedQueryResponse(10L), nextResponse);
    when(client.closeOperation(any(TSCloseOperationReq.class)))
        .thenReturn(
            new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode()),
            RpcUtils.SUCCESS_STATUS);

    SQLException failure =
        assertThrows(SQLException.class, () -> statement.execute("select s1 from root.sg.d"));
    assertEquals(1, failure.getSuppressed().length);
    assertFalse(statement.execute("flush"));

    ArgumentCaptor<TSCloseOperationReq> closeReq =
        ArgumentCaptor.forClass(TSCloseOperationReq.class);
    verify(client, times(2)).closeOperation(closeReq.capture());
    for (TSCloseOperationReq request : closeReq.getAllValues()) {
      assertEquals(10L, request.getQueryId());
    }
    statement.cancel();
    verify(client, never()).cancelOperation(any(TSCancelOperationReq.class));
  }

  @Test
  public void testExecuteClosesUnexpectedQueryOperationForNonResultResponse() throws Exception {
    long statementId = 3L;
    long queryId = 12L;
    IoTDBStatement statement =
        new IoTDBStatement(connection, client, sessionId, zoneID, 0, statementId);
    TSExecuteStatementResp resp = new TSExecuteStatementResp();
    resp.setStatus(RpcUtils.SUCCESS_STATUS);
    resp.setQueryId(queryId);
    when(client.executeStatementV2(any(TSExecuteStatementReq.class))).thenReturn(resp);
    when(client.closeOperation(any(TSCloseOperationReq.class))).thenReturn(RpcUtils.SUCCESS_STATUS);

    assertFalse(statement.execute("insert into root.sg.d(time,s) values(1,1)"));

    ArgumentCaptor<TSCloseOperationReq> closeReq =
        ArgumentCaptor.forClass(TSCloseOperationReq.class);
    verify(client).closeOperation(closeReq.capture());
    assertEquals(statementId, closeReq.getValue().getStatementId());
    assertEquals(queryId, closeReq.getValue().getQueryId());

    statement.cancel();

    verify(client, never()).cancelOperation(any(TSCancelOperationReq.class));
  }

  @Test
  public void testExecuteUpdateClosesUnexpectedQueryOperation() throws Exception {
    long statementId = 4L;
    long queryId = 13L;
    IoTDBStatement statement =
        new IoTDBStatement(connection, client, sessionId, zoneID, 0, statementId);
    TSExecuteStatementResp resp = new TSExecuteStatementResp();
    resp.setStatus(RpcUtils.SUCCESS_STATUS);
    resp.setQueryId(queryId);
    when(client.executeUpdateStatement(any(TSExecuteStatementReq.class))).thenReturn(resp);
    when(client.closeOperation(any(TSCloseOperationReq.class))).thenReturn(RpcUtils.SUCCESS_STATUS);

    assertEquals(0, statement.executeUpdate("insert into root.sg.d(time,s) values(1,1)"));

    ArgumentCaptor<TSCloseOperationReq> closeReq =
        ArgumentCaptor.forClass(TSCloseOperationReq.class);
    verify(client).closeOperation(closeReq.capture());
    assertEquals(statementId, closeReq.getValue().getStatementId());
    assertEquals(queryId, closeReq.getValue().getQueryId());

    statement.cancel();

    verify(client, never()).cancelOperation(any(TSCancelOperationReq.class));
  }

  @Test(expected = SQLException.class)
  public void testUnwrapRejectsUnsupportedClass() throws SQLException {
    new IoTDBStatement(connection, client, sessionId, zoneID).unwrap(String.class);
  }

  private TSExecuteStatementResp malformedQueryResponse(long queryId) {
    TSExecuteStatementResp resp = new TSExecuteStatementResp();
    resp.setStatus(RpcUtils.SUCCESS_STATUS);
    resp.setQueryId(queryId);
    resp.setColumns(Collections.singletonList("s1"));
    resp.setDataTypeList(Collections.emptyList());
    resp.setQueryResult(Collections.<ByteBuffer>emptyList());
    resp.setIgnoreTimeStamp(true);
    return resp;
  }
}
