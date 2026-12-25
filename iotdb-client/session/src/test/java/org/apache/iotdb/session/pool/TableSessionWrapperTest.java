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

package org.apache.iotdb.session.pool;

import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.IClientRPCService;
import org.apache.iotdb.service.rpc.thrift.TestInsertStage;
import org.apache.iotdb.session.Session;

import org.apache.thrift.TException;
import org.apache.tsfile.write.record.Tablet;
import org.junit.Test;
import org.mockito.InOrder;

import java.time.ZoneId;
import java.util.Collections;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TableSessionWrapperTest {
  private static final String QUERY = "select * from sensors";

  private final Session querySession = mock(Session.class);
  private final SessionPool queryPool = mock(SessionPool.class);
  private final IClientRPCService.Iface client = mock(IClientRPCService.Iface.class);

  private SessionDataSet newCursor(long queryId) {
    return new SessionDataSet(
        QUERY,
        Collections.singletonList("temperature"),
        Collections.singletonList("DOUBLE"),
        null,
        queryId,
        1L,
        client,
        2L,
        Collections.emptyList(),
        true,
        true,
        ZoneId.systemDefault(),
        1000,
        true,
        null);
  }

  @Test
  public void testFailedFetchDiscardsSessionEvenIfCursorClosesSuccessfully() throws Exception {
    when(querySession.executeQueryStatement(QUERY, 1000L)).thenReturn(newCursor(1L));
    when(client.fetchResultsV2(any())).thenThrow(new TException("disconnected"));
    when(client.closeOperation(any())).thenReturn(RpcUtils.SUCCESS_STATUS);

    try (ITableSession session = new TableSessionWrapper(querySession, queryPool);
        SessionDataSet dataSet = session.executeQueryStatement(QUERY, 1000L)) {
      assertThrows(IoTDBConnectionException.class, dataSet::hasNext);
    }

    verify(client).closeOperation(any());
    verify(queryPool).releaseSession(querySession, false);
    verify(queryPool, never()).releaseSession(querySession, true);
  }

  @Test
  public void testFailedCursorPreventsFurtherRequestsOnTheSameSession() throws Exception {
    when(querySession.executeQueryStatement(QUERY)).thenReturn(newCursor(1L));
    when(client.fetchResultsV2(any())).thenThrow(new TException("disconnected"));
    when(client.closeOperation(any())).thenReturn(RpcUtils.SUCCESS_STATUS);

    try (ITableSession session = new TableSessionWrapper(querySession, queryPool)) {
      try (SessionDataSet dataSet = session.executeQueryStatement(QUERY)) {
        assertThrows(IoTDBConnectionException.class, dataSet::next);
      }
      assertThrows(IoTDBConnectionException.class, () -> session.executeNonQueryStatement("flush"));
    }

    verify(querySession, never()).executeNonQueryStatement(any());
    verify(queryPool).releaseSession(querySession, false);
    verify(queryPool, never()).releaseSession(querySession, true);
  }

  @Test
  public void testCloseOutstandingCursorsBeforeReturningSession() throws Exception {
    when(querySession.executeQueryStatement(QUERY)).thenReturn(newCursor(1L), newCursor(2L));
    when(client.closeOperation(any())).thenReturn(RpcUtils.SUCCESS_STATUS);

    try (ITableSession session = new TableSessionWrapper(querySession, queryPool)) {
      session.executeQueryStatement(QUERY);
      session.executeQueryStatement(QUERY);
    }

    InOrder order = inOrder(client, queryPool);
    order.verify(client, times(2)).closeOperation(any());
    order.verify(queryPool).releaseSession(querySession, true);
  }

  @Test
  public void testFailedCursorCloseDiscardsSessionWithoutRetrying() throws Exception {
    when(querySession.executeQueryStatement(QUERY)).thenReturn(newCursor(1L));
    when(client.closeOperation(any())).thenThrow(new TException("disconnected"));

    try (ITableSession session = new TableSessionWrapper(querySession, queryPool)) {
      SessionDataSet dataSet = session.executeQueryStatement(QUERY);
      assertThrows(IoTDBConnectionException.class, dataSet::close);
    }

    verify(client).closeOperation(any());
    verify(queryPool).releaseSession(querySession, false);
    verify(queryPool, never()).releaseSession(querySession, true);
  }

  @Test
  public void testFailedCleanupPreventsReuse() throws Exception {
    when(querySession.executeQueryStatement(QUERY)).thenReturn(newCursor(1L));
    when(client.closeOperation(any()))
        .thenReturn(RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR));

    try (ITableSession session = new TableSessionWrapper(querySession, queryPool)) {
      session.executeQueryStatement(QUERY);
    }

    verify(client).closeOperation(any());
    verify(queryPool).releaseSession(querySession, false);
    verify(queryPool, never()).releaseSession(querySession, true);
  }

  @Test
  public void testReadingClosedCursorDoesNotDiscardHealthySession() throws Exception {
    when(querySession.executeQueryStatement(QUERY)).thenReturn(newCursor(1L));
    when(client.closeOperation(any())).thenReturn(RpcUtils.SUCCESS_STATUS);

    try (ITableSession session = new TableSessionWrapper(querySession, queryPool)) {
      SessionDataSet dataSet = session.executeQueryStatement(QUERY);
      dataSet.close();
      assertThrows(IoTDBConnectionException.class, dataSet::hasNext);
      session.executeNonQueryStatement("flush");
    }

    verify(client).closeOperation(any());
    verify(queryPool).releaseSession(querySession, true);
  }

  @Test
  public void testDefaultAndExplicitStagesReturnConnectionOnlyOnce() throws Exception {
    Session delegate = mock(Session.class);
    SessionPool pool = mock(SessionPool.class);
    Tablet tablet = mock(Tablet.class);
    ITableSession session = new TableSessionWrapper(delegate, pool);
    session.testInsert(tablet);
    session.testInsert(tablet, TestInsertStage.UNTIL_PLANNED);
    session.close();
    session.close();
    assertThrows(IoTDBConnectionException.class, () -> session.testInsert(tablet));
    verify(delegate).testInsertRelationalTablet(tablet, TestInsertStage.UNTIL_RPC_PROCESSED);
    verify(delegate).testInsertRelationalTablet(tablet, TestInsertStage.UNTIL_PLANNED);
    verify(delegate, never()).insertRelationalTablet(any());
    verify(pool).releaseSession(delegate, true);
    verify(pool, never()).releaseSession(any(), eq(false));
  }

  @Test
  public void testConnectionFailureDiscardsSessionWithoutMaskingTheErrorOnClose() throws Exception {
    Session delegate = mock(Session.class);
    SessionPool pool = mock(SessionPool.class);
    Tablet tablet = mock(Tablet.class);
    IoTDBConnectionException failure = new IoTDBConnectionException("disconnected");
    doThrow(failure)
        .when(delegate)
        .testInsertRelationalTablet(tablet, TestInsertStage.UNTIL_PLANNED);
    IoTDBConnectionException actual =
        assertThrows(
            IoTDBConnectionException.class,
            () -> {
              try (ITableSession session = new TableSessionWrapper(delegate, pool)) {
                session.testInsert(tablet, TestInsertStage.UNTIL_PLANNED);
              }
            });
    assertSame(failure, actual);
    assertEquals(0, actual.getSuppressed().length);
    verify(pool).releaseSession(delegate, false);
    verify(pool, never()).releaseSession(any(), eq(true));
  }

  @Test
  public void testStatementFailurePreservesConnectionForReuse() throws Exception {
    Session delegate = mock(Session.class);
    SessionPool pool = mock(SessionPool.class);
    Tablet tablet = mock(Tablet.class);
    StatementExecutionException failure = new StatementExecutionException("missing partition");
    doThrow(failure)
        .when(delegate)
        .testInsertRelationalTablet(tablet, TestInsertStage.UNTIL_ANALYZED);
    try (ITableSession session = new TableSessionWrapper(delegate, pool)) {
      assertSame(
          failure,
          assertThrows(
              StatementExecutionException.class,
              () -> session.testInsert(tablet, TestInsertStage.UNTIL_ANALYZED)));
      session.testInsert(tablet);
    }
    verify(delegate).testInsertRelationalTablet(tablet, TestInsertStage.UNTIL_RPC_PROCESSED);
    verify(pool, never()).releaseSession(any(), eq(false));
    verify(pool).releaseSession(delegate, true);
  }
}
