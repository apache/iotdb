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

package org.apache.iotdb.db.queryengine.plan.execution.config.session;

import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.memory.IMemoryBlock;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Query;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.parser.ParsingException;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.protocol.session.ClientSession;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.protocol.session.InternalClientSession;
import org.apache.iotdb.db.protocol.session.PreparedStatementInfo;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.protocol.thrift.impl.ClientRPCServiceImpl;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.execution.config.ConfigTaskResult;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.Prepare;
import org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TSDeallocatePreparedReq;
import org.apache.iotdb.service.rpc.thrift.TSPrepareReq;
import org.apache.iotdb.service.rpc.thrift.TSPrepareResp;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.net.Socket;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class PreparedStatementHelperTest {

  private static final List<String> NON_QUERY_STATEMENTS =
      Arrays.asList(
          "INSERT INTO sensor_data (time, device_id, temperature, humidity) VALUES (1735660950000, 'd022', 1.0, 1.0)",
          "INSERT INTO sensor_data (time, device_id, temperature, humidity) VALUES (?, ?, ?, ?)",
          "INSERT INTO sensor_data SELECT * FROM other_table",
          "UPDATE sensor_data SET temperature = 2.0 WHERE device_id = 'd022'",
          "DELETE FROM sensor_data WHERE time < 100",
          "CREATE TABLE t2 (device_id STRING TAG, s1 FLOAT FIELD)",
          "DROP TABLE sensor_data",
          "SHOW TABLES",
          "USE testdb",
          "FLUSH",
          "SHOW CONFIGURATION",
          "LOAD CONFIGURATION",
          "SET CONFIGURATION \"enable_seq_space_compaction\"='true'",
          "SET SYSTEM TO READONLY",
          "START REPAIR DATA",
          "STOP REPAIR DATA",
          "EXPLAIN SELECT * FROM sensor_data",
          "EXPLAIN ANALYZE SELECT * FROM sensor_data",
          "PREPARE nested FROM SELECT * FROM sensor_data",
          "EXECUTE nested",
          "DEALLOCATE PREPARE nested");

  private SqlParser sqlParser;
  private IClientSession sessionWithDb;
  private IClientSession sessionWithoutDb;

  @Before
  public void setUp() {
    sqlParser = new SqlParser();
    sessionWithDb = new InternalClientSession("test_with_db");
    sessionWithDb.setDatabaseName("testdb");
    sessionWithoutDb = new InternalClientSession("test_without_db");
  }

  @Test
  public void testPrepareAllowsQueryStatements() {
    List<String> validQueries =
        Arrays.asList(
            "PREPARE q1 FROM SELECT * FROM sensor_data WHERE device_id = ?",
            "PREPARE q2 FROM WITH cte AS (SELECT * FROM sensor_data) SELECT * FROM cte WHERE device_id = ?",
            "PREPARE q3 FROM SELECT * FROM t1 UNION SELECT * FROM t2");
    for (String sql : validQueries) {
      Statement stmt = sqlParser.createStatement(sql, ZoneId.systemDefault(), sessionWithDb);
      assertTrue(sql, stmt instanceof Prepare);
      assertTrue(sql, ((Prepare) stmt).getSql() instanceof Query);
    }
  }

  @Test
  public void testPrepareSqlRejectsNonQueryStatements() {
    for (IClientSession session : Arrays.asList(sessionWithDb, sessionWithoutDb)) {
      for (String targetSql : NON_QUERY_STATEMENTS) {
        String prepareSql = "PREPARE p_non_query FROM " + targetSql;
        SemanticException ex =
            assertThrows(
                prepareSql,
                SemanticException.class,
                () -> sqlParser.createStatement(prepareSql, ZoneId.systemDefault(), session));
        assertEquals(TSStatusCode.SEMANTIC_ERROR.getStatusCode(), ex.getErrorCode());
        assertEquals(
            DataNodeQueryMessages.EXCEPTION_PREPARE_ONLY_SUPPORTS_QUERY_STATEMENTS_ED0809F1,
            ex.getMessage());
      }
    }
  }

  @Test
  public void testCreateQueryStatementAcceptsQueriesAndRejectsNonQueries() {
    Query selectQuery =
        sqlParser.createQueryStatement(
            "SELECT * FROM sensor_data WHERE device_id = ?",
            ZoneId.systemDefault(),
            sessionWithoutDb,
            DataNodeQueryMessages
                .EXCEPTION_EXECUTE_IMMEDIATE_ONLY_SUPPORTS_QUERY_STATEMENTS_8AB6F313);
    assertNotNull(selectQuery);

    Query debugQuery =
        sqlParser.createQueryStatement(
            "DEBUG WITH cte AS (SELECT 1) SELECT * FROM cte",
            ZoneId.systemDefault(),
            sessionWithoutDb,
            DataNodeQueryMessages
                .EXCEPTION_EXECUTE_IMMEDIATE_ONLY_SUPPORTS_QUERY_STATEMENTS_8AB6F313);
    assertTrue(debugQuery.isDebug());

    for (IClientSession session : Arrays.asList(sessionWithDb, sessionWithoutDb)) {
      for (String targetSql : NON_QUERY_STATEMENTS) {
        SemanticException ex =
            assertThrows(
                targetSql,
                SemanticException.class,
                () ->
                    sqlParser.createQueryStatement(
                        targetSql,
                        ZoneId.systemDefault(),
                        session,
                        DataNodeQueryMessages
                            .EXCEPTION_EXECUTE_IMMEDIATE_ONLY_SUPPORTS_QUERY_STATEMENTS_8AB6F313));
        assertEquals(TSStatusCode.SEMANTIC_ERROR.getStatusCode(), ex.getErrorCode());
        assertEquals(
            DataNodeQueryMessages
                .EXCEPTION_EXECUTE_IMMEDIATE_ONLY_SUPPORTS_QUERY_STATEMENTS_8AB6F313,
            ex.getMessage());
      }
    }

    assertThrows(
        ParsingException.class,
        () ->
            sqlParser.createQueryStatement(
                "SELEC * FROM sensor_data",
                ZoneId.systemDefault(),
                sessionWithDb,
                DataNodeQueryMessages
                    .EXCEPTION_EXECUTE_IMMEDIATE_ONLY_SUPPORTS_QUERY_STATEMENTS_8AB6F313));
  }

  @Test
  public void testRegisterRejectsNonQueryStatementsWithoutAllocatingMemory() {
    ClientSession session = new ClientSession(null);
    IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
    int originalDataNodeId = config.getDataNodeId();
    config.setDataNodeId(0);
    try {
      IMemoryBlock memory = Coordinator.getCoordinatorMemoryBlock();
      long initialUsage = memory.getUsedMemoryInBytes();

      for (String targetSql :
          Arrays.asList(
              "INSERT INTO sensor_data (time, device_id, temperature) VALUES (1, 'd1', 1.0)",
              "FLUSH",
              "SHOW CONFIGURATION",
              "LOAD CONFIGURATION",
              "SET CONFIGURATION \"enable_seq_space_compaction\"='true'",
              "SET SYSTEM TO READONLY",
              "START REPAIR DATA",
              "STOP REPAIR DATA",
              "CREATE TABLE t2 (a INT32 FIELD)",
              "DELETE FROM sensor_data WHERE time < 100",
              "EXPLAIN SELECT * FROM sensor_data")) {
        Statement nonQuery =
            sqlParser.createStatement(targetSql, ZoneId.systemDefault(), sessionWithDb);
        SemanticException ex =
            assertThrows(
                targetSql,
                SemanticException.class,
                () -> PreparedStatementHelper.register(session, "stmt_reject", nonQuery));
        assertEquals(TSStatusCode.SEMANTIC_ERROR.getStatusCode(), ex.getErrorCode());
        assertEquals(
            DataNodeQueryMessages.EXCEPTION_PREPARE_ONLY_SUPPORTS_QUERY_STATEMENTS_ED0809F1,
            ex.getMessage());
        assertNull(session.getPreparedStatement("stmt_reject"));
        assertEquals(initialUsage, memory.getUsedMemoryInBytes());
      }

      SemanticException nullEx =
          assertThrows(
              SemanticException.class,
              () -> PreparedStatementHelper.register(session, "stmt_null", null));
      assertEquals(TSStatusCode.SEMANTIC_ERROR.getStatusCode(), nullEx.getErrorCode());
      assertEquals(
          DataNodeQueryMessages.EXCEPTION_PREPARE_ONLY_SUPPORTS_QUERY_STATEMENTS_ED0809F1,
          nullEx.getMessage());

      Statement query =
          sqlParser.createStatement(
              "SELECT * FROM sensor_data WHERE device_id = ?",
              ZoneId.systemDefault(),
              sessionWithDb);
      PreparedStatementInfo info = PreparedStatementHelper.register(session, "stmt_ok", query);
      assertSame(query, info.getSql());
      assertEquals(initialUsage + query.ramBytesUsed(), memory.getUsedMemoryInBytes());
      PreparedStatementHelper.unregister(session, "stmt_ok");
      assertEquals(initialUsage, memory.getUsedMemoryInBytes());
    } finally {
      if (session.getPreparedStatement("stmt_ok") != null) {
        PreparedStatementHelper.unregister(session, "stmt_ok");
      }
      config.setDataNodeId(originalDataNodeId);
    }
  }

  @Test
  public void testPrepareTaskRejectsNonQueryStatementWithSemanticException() throws Exception {
    ClientSession session = new ClientSession(null);
    SessionManager sessionManager = SessionManager.getInstance();
    IClientSession previous = sessionManager.getCurrSession();
    sessionManager.setCurrSession(session);
    try {
      Statement flush = sqlParser.createStatement("FLUSH", ZoneId.systemDefault(), sessionWithDb);
      ListenableFuture<ConfigTaskResult> future =
          new PrepareTask("flush_stmt", flush).execute(null);
      ExecutionException ex = assertThrows(ExecutionException.class, future::get);
      assertTrue(ex.getCause() instanceof SemanticException);
      SemanticException cause = (SemanticException) ex.getCause();
      assertEquals(TSStatusCode.SEMANTIC_ERROR.getStatusCode(), cause.getErrorCode());
      assertEquals(
          DataNodeQueryMessages.EXCEPTION_PREPARE_ONLY_SUPPORTS_QUERY_STATEMENTS_ED0809F1,
          cause.getMessage());
      assertNull(session.getPreparedStatement("flush_stmt"));
    } finally {
      sessionManager.restoreSession(previous, session);
    }
  }

  @Test
  public void testRpcPrepareStatementAllowsOnlyQueries() {
    IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
    int originalDataNodeId = config.getDataNodeId();
    config.setDataNodeId(0);
    ClientSession session = new ClientSession(Mockito.mock(Socket.class));
    session.setUsername("root");
    session.setLogin(true);
    session.setZoneId(ZoneId.systemDefault());
    SessionManager sessionManager = SessionManager.getInstance();
    IClientSession previous = sessionManager.getCurrSession();
    sessionManager.setCurrSession(session);
    try {
      ClientRPCServiceImpl service = new ClientRPCServiceImpl();
      IMemoryBlock memory = Coordinator.getCoordinatorMemoryBlock();
      long initialUsage = memory.getUsedMemoryInBytes();

      TSPrepareResp validResp =
          service.prepareStatement(
              new TSPrepareReq()
                  .setSessionId(session.getId())
                  .setStatementName("rpc_q1")
                  .setSql("SELECT * FROM sensor_data WHERE device_id = ? AND temperature > ?"));
      assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), validResp.getStatus().getCode());
      assertEquals(2, validResp.getParameterCount());
      assertNotNull(session.getPreparedStatement("rpc_q1"));
      assertTrue(memory.getUsedMemoryInBytes() > initialUsage);
      assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          service
              .deallocatePreparedStatement(
                  new TSDeallocatePreparedReq()
                      .setSessionId(session.getId())
                      .setStatementName("rpc_q1"))
              .getCode());
      assertEquals(initialUsage, memory.getUsedMemoryInBytes());

      for (String dbName : new String[] {null, "testdb"}) {
        session.setDatabaseName(dbName);
        for (String nonQuerySql :
            Arrays.asList(
                "INSERT INTO sensor_data (time, device_id, temperature) VALUES (1, 'd1', 1.0)",
                "FLUSH",
                "SHOW CONFIGURATION",
                "CREATE TABLE t2 (a INT32 FIELD)",
                "EXPLAIN SELECT * FROM sensor_data")) {
          TSPrepareResp rejectResp =
              service.prepareStatement(
                  new TSPrepareReq()
                      .setSessionId(session.getId())
                      .setStatementName("rpc_reject")
                      .setSql(nonQuerySql));
          assertEquals(
              nonQuerySql,
              TSStatusCode.SEMANTIC_ERROR.getStatusCode(),
              rejectResp.getStatus().getCode());
          assertTrue(
              nonQuerySql + " -> " + rejectResp.getStatus().getMessage(),
              rejectResp
                  .getStatus()
                  .getMessage()
                  .contains(
                      DataNodeQueryMessages
                          .EXCEPTION_PREPARE_ONLY_SUPPORTS_QUERY_STATEMENTS_ED0809F1));
          assertNull(session.getPreparedStatement("rpc_reject"));
          assertEquals(initialUsage, memory.getUsedMemoryInBytes());
        }
      }
    } finally {
      if (session.getPreparedStatement("rpc_q1") != null) {
        PreparedStatementHelper.unregister(session, "rpc_q1");
      }
      sessionManager.restoreSession(previous, session);
      config.setDataNodeId(originalDataNodeId);
    }
  }
}
