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

package org.apache.iotdb.db.queryengine.plan;

import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.common.SqlDialect;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement;
import org.apache.iotdb.commons.udf.service.UDFClassLoaderManager;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.protocol.session.ClientSession;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.protocol.session.PreparedStatementInfo;
import org.apache.iotdb.db.protocol.thrift.impl.DataNodeInternalRPCServiceImpl;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.plan.analyze.IAnalysis;
import org.apache.iotdb.db.queryengine.plan.analyze.QueryType;
import org.apache.iotdb.db.queryengine.plan.execution.ExecutionResult;
import org.apache.iotdb.db.queryengine.plan.execution.IQueryExecution;
import org.apache.iotdb.db.queryengine.plan.execution.QueryExecution;
import org.apache.iotdb.db.queryengine.plan.execution.config.session.PreparedStatementHelper;
import org.apache.iotdb.db.queryengine.plan.planner.IPlanner;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.Metadata;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.WrappedInsertStatement;
import org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser;
import org.apache.iotdb.mpp.rpc.thrift.TKillQueryInstanceReq;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.read.common.block.TsBlock;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class CoordinatorTest {

  private static final long QUERY_ID = 10_000L;
  // A query id is never reused, as a terminated query releases itself asynchronously by its id
  private static final AtomicLong NEXT_QUERY_ID = new AtomicLong(QUERY_ID + 1);

  private static final long QUERY_TIMEOUT_IN_MS = 2_000L;
  // Coordinator.cleanUpStaleQueries spares a query until it exceeds its timeout by this long
  private static final long STALE_QUERY_GRACE_PERIOD_IN_MS = 60_000L;

  private static int previousDataNodeId;
  private static ExecutorService stateMachineExecutor;

  private final List<Long> executedQueryIds = new ArrayList<>();

  @BeforeClass
  public static void setUp() throws Exception {
    // the coordinator builds its query id generator from the data node id of this node
    previousDataNodeId = IoTDBDescriptor.getInstance().getConfig().getDataNodeId();
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(0);
    UDFClassLoaderManager.setupAndGetInstance();
    stateMachineExecutor = Executors.newSingleThreadExecutor();
  }

  @AfterClass
  public static void tearDown() {
    stateMachineExecutor.shutdownNow();
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(previousDataNodeId);
  }

  @After
  public void releaseExecutedQueries() {
    // a query that had to be left alone is still registered
    executedQueryIds.forEach(Coordinator.getInstance()::cleanupQueryExecution);
  }

  @Test
  public void testCleanupWithoutNativeRequestPreservesFailure() {
    Coordinator coordinator = Coordinator.getInstance();
    long id = NEXT_QUERY_ID.getAndIncrement();
    executedQueryIds.add(id);
    IQueryExecution execution = mock(IQueryExecution.class);
    when(execution.getQueryId()).thenReturn("rest_query");
    coordinator.registerQueryExecution(id, execution);
    Exception failure = new IllegalStateException("fetch failed");

    coordinator.cleanupQueryExecution(id, failure);

    verify(execution).stopAndCleanup(failure);
    assertNull(coordinator.getQueryExecution(id));
  }

  @Test
  public void testKillAllExcludesConfigurationAndCancelsDiscovery() throws Throwable {
    Coordinator coordinator = Coordinator.getInstance();
    DataNodeInternalRPCServiceImpl service = mock(DataNodeInternalRPCServiceImpl.class);
    when(service.killQueryInstance(any(TKillQueryInstanceReq.class))).thenCallRealMethod();
    IQueryExecution config = mock(IQueryExecution.class);
    IQueryExecution discovery = mock(IQueryExecution.class);
    when(discovery.isQuery()).thenReturn(true);
    when(config.getStatus())
        .thenReturn(new ExecutionResult(null, RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS)));
    long id = NEXT_QUERY_ID.getAndIncrement();
    executedQueryIds.add(id);
    execute(
        id,
        "PIVOT t ON k USING SUM(v)",
        false,
        (context, start) -> {
          String globalId = context.getQueryId().getId();
          when(discovery.getQueryId()).thenReturn(globalId);
          assertNull(coordinator.getPivotDiscoveryContext(globalId));
          coordinator.registerPivotDiscovery(context);
          assertSame(context, coordinator.getPivotDiscoveryContext(globalId));
          try {
            execute(
                QUERY_ID,
                "KILL ALL QUERIES",
                false,
                (other, ignored) -> {
                  other.setQueryType(QueryType.OTHER);
                  assertNull(coordinator.getPivotDiscoveryContext(other.getQueryId().getId()));
                  assertEquals(
                      TSStatusCode.SUCCESS_STATUS.getStatusCode(),
                      service.killQueryInstance(new TKillQueryInstanceReq()).getCode());
                  return config;
                });
          } catch (Throwable failure) {
            throw new AssertionError(failure);
          }
          return discovery;
        });
    verify(config, never()).cancel();
    verify(discovery).cancel();
    assertSame(discovery, coordinator.getQueryExecution(id));
    assertEquals(0, coordinator.getPivotDiscoveryContexts().size());
  }

  @Test
  public void testKillAllCancelsPublishedDiscoveryChildOnce() throws Throwable {
    long parentId = NEXT_QUERY_ID.getAndIncrement();
    executedQueryIds.add(parentId);
    IQueryExecution parentExecution = mock(IQueryExecution.class);
    when(parentExecution.isQuery()).thenReturn(true);
    execute(
        parentId,
        "PIVOT t ON k USING SUM(v)",
        false,
        (parent, start) -> {
          Coordinator.getInstance().registerPivotDiscovery(parent);
          when(parentExecution.getQueryId()).thenReturn(parent.getQueryId().getId());
          assertChildCancelledOnce(parent);
          return parentExecution;
        });
    verify(parentExecution).cancel();
  }

  @Test
  public void testKillAllCancelsExecutionOnceDuringDiscoveryHandoff() throws Throwable {
    long id = NEXT_QUERY_ID.getAndIncrement();
    executedQueryIds.add(id);
    IQueryExecution execution = mock(IQueryExecution.class);
    execute(
        id,
        "PIVOT t ON k USING SUM(v)",
        false,
        (parent, start) -> {
          Coordinator coordinator = Coordinator.getInstance();
          coordinator.registerPivotDiscovery(parent);
          when(execution.getQueryId()).thenReturn(parent.getQueryId().getId());
          // At this point in Coordinator.execution the context will have its execution set.
          // Simulate the overlap between publishing it and retiring the discovery handle.
          when(execution.isQuery())
              .thenAnswer(
                  invocation -> {
                    coordinator.registerQueryExecution(id, execution);
                    killAll();
                    return true;
                  })
              .thenReturn(true);
          return execution;
        });
    verify(execution).cancel();
  }

  @Test
  public void testKillAllCancelsPublishedDiscoveryChildOnceDuringRetry() throws Throwable {
    QueryExecution execution = executeQuery(QUERY_TIMEOUT_IN_MS);
    MPPQueryContext parent = execution.getContext();
    parent.prepareForRetry();
    assertChildCancelledOnce(parent);
    assertEquals(TSStatusCode.QUERY_WAS_KILLED.getStatusCode(), statusCodeOf(execution));
  }

  private void assertChildCancelledOnce(MPPQueryContext parent) {
    MPPQueryContext child = newTableQueryContext("SELECT k, v FROM t");
    child.setParentQueryContext(parent);
    IQueryExecution discovery = mock(IQueryExecution.class);
    when(discovery.isQuery()).thenReturn(true);
    when(discovery.getQueryId()).thenReturn(child.getQueryId().getId());
    child.setQueryExecution(discovery);
    executedQueryIds.add(child.getLocalQueryId());
    Coordinator.getInstance().registerQueryExecution(child.getLocalQueryId(), discovery);
    killAll();
    verify(discovery).cancel();
  }

  private static void killAll() {
    DataNodeInternalRPCServiceImpl service = mock(DataNodeInternalRPCServiceImpl.class);
    when(service.killQueryInstance(any(TKillQueryInstanceReq.class))).thenCallRealMethod();
    assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        service.killQueryInstance(new TKillQueryInstanceReq()).getCode());
  }

  @Test
  public void testKillPublishedQueryDuringDiscoveryRetry() throws Throwable {
    QueryExecution execution = executeQuery(QUERY_TIMEOUT_IN_MS);
    MPPQueryContext parent = execution.getContext();
    parent.prepareForRetry();
    Coordinator coordinator = Coordinator.getInstance();
    coordinator.registerPivotDiscovery(parent);
    assertNull(coordinator.getPivotDiscoveryContext(execution.getQueryId()));
    MPPQueryContext child = new MPPQueryContext(new QueryId("retry_discovery"));
    child.setParentQueryContext(parent);
    IQueryExecution discovery = mock(IQueryExecution.class);
    child.setQueryExecution(discovery);
    DataNodeInternalRPCServiceImpl service = mock(DataNodeInternalRPCServiceImpl.class);
    when(service.killQueryInstance(any(TKillQueryInstanceReq.class))).thenCallRealMethod();
    TKillQueryInstanceReq request = new TKillQueryInstanceReq().setQueryId(execution.getQueryId());
    assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(), service.killQueryInstance(request).getCode());
    verify(discovery).cancel();
    assertEquals(TSStatusCode.QUERY_WAS_KILLED.getStatusCode(), statusCodeOf(execution));
  }

  @Test
  public void testFailedDiscoveryRemovesCancellationHandle() {
    Coordinator coordinator = Coordinator.getInstance();
    assertThrows(
        IllegalStateException.class,
        () ->
            execute(
                QUERY_ID,
                "PIVOT t ON k USING SUM(v)",
                false,
                (context, start) -> {
                  coordinator.registerPivotDiscovery(context);
                  assertSame(
                      context, coordinator.getPivotDiscoveryContext(context.getQueryId().getId()));
                  throw new IllegalStateException("discovery failed");
                }));
    assertEquals(0, coordinator.getPivotDiscoveryContexts().size());
  }

  @Test
  public void testRejectedReadOnlyInternalQueryClosesUDFQueryScope() throws Exception {
    // Only the analysis tells that an IoTDBLocal statement is not a query. By then it may have
    // pinned the class loaders of the UDFs it uses in the query scope of the execution.
    IPlanner planner = mock(IPlanner.class);
    when(planner.analyze(any(MPPQueryContext.class)))
        .thenAnswer(
            invocation -> {
              MPPQueryContext queryContext = invocation.getArgument(0);
              queryContext.setQueryType(QueryType.WRITE);
              return mock(IAnalysis.class);
            });
    QueryExecution[] createdExecution = new QueryExecution[1];

    SemanticException thrown =
        assertThrows(
            SemanticException.class,
            () ->
                executeReadOnlyInternalQuery(
                    (queryContext, startTime) -> {
                      createdExecution[0] =
                          new QueryExecution(planner, queryContext, stateMachineExecutor);
                      return createdExecution[0];
                    }));

    assertEquals(
        DataNodeQueryMessages
            .EXCEPTION_ONLY_QUERY_IS_SUPPORTED_FOR_IOTDBLOCAL_QUERY_INTERFACE_09195570,
        thrown.getMessage());
    // the rejected execution is never registered, so no later cleanup can find it
    assertNull(Coordinator.getInstance().getQueryExecution(QUERY_ID));
    assertUDFQueryScopeClosed(createdExecution[0]);
  }

  @Test
  public void testStaleQueryWithoutRpcInProgressIsCleanedUp() throws Throwable {
    QueryExecution execution = executeQuery(QUERY_TIMEOUT_IN_MS);
    // the RPC that executed the statement returns, and the client never fetches the result
    finishRpc(execution);
    setElapsedTime(execution, QUERY_TIMEOUT_IN_MS + STALE_QUERY_GRACE_PERIOD_IN_MS + 1_000L);

    Coordinator.getInstance().cleanUpStaleQueries();

    assertNull(Coordinator.getInstance().getQueryExecution(queryIdOf(execution)));
    assertEquals(TSStatusCode.QUERY_TIMEOUT.getStatusCode(), statusCodeOf(execution));
    assertUDFQueryScopeClosed(execution);
  }

  @Test
  public void testStaleQueryWithRpcInProgressIsCleanedUp() throws Throwable {
    // the RPC that executed the statement has not returned yet, or its caller never reports that
    // it returned
    QueryExecution executing = executeQuery(QUERY_TIMEOUT_IN_MS);
    // that RPC returned, and a later RPC is fetching the result
    QueryExecution fetching = executeQuery(QUERY_TIMEOUT_IN_MS);
    finishRpc(fetching);
    fetching.updateCurrentRpcStartTime(System.nanoTime());
    long elapsedTime = QUERY_TIMEOUT_IN_MS + STALE_QUERY_GRACE_PERIOD_IN_MS + 1_000L;
    setElapsedTime(executing, elapsedTime);
    setElapsedTime(fetching, elapsedTime);

    Coordinator.getInstance().cleanUpStaleQueries();

    // an RPC still in progress that long after the timeout is stuck, and stopping the query is
    // what unblocks it
    for (QueryExecution execution : new QueryExecution[] {executing, fetching}) {
      assertNull(Coordinator.getInstance().getQueryExecution(queryIdOf(execution)));
      assertEquals(TSStatusCode.QUERY_TIMEOUT.getStatusCode(), statusCodeOf(execution));
      assertUDFQueryScopeClosed(execution);
    }
  }

  @Test
  public void testQueryWithRpcInProgressWithinGracePeriodIsLeftAlone() throws Throwable {
    QueryExecution execution = executeQuery(QUERY_TIMEOUT_IN_MS);
    // timed out, but not yet by more than the grace period
    setElapsedTime(execution, QUERY_TIMEOUT_IN_MS + STALE_QUERY_GRACE_PERIOD_IN_MS / 2);

    Coordinator.getInstance().cleanUpStaleQueries();

    assertLeftAlone(execution);
  }

  @Test
  public void testIdleQueryWithinGracePeriodIsLeftAlone() throws Throwable {
    QueryExecution execution = executeQuery(QUERY_TIMEOUT_IN_MS);
    finishRpc(execution);
    // timed out, but not yet by more than the grace period
    setElapsedTime(execution, QUERY_TIMEOUT_IN_MS + STALE_QUERY_GRACE_PERIOD_IN_MS / 2);

    Coordinator.getInstance().cleanUpStaleQueries();

    assertLeftAlone(execution);
  }

  @Test
  public void testIdleQueryWithoutPositiveTimeoutIsLeftAlone() throws Throwable {
    QueryExecution zeroTimeout = executeQuery(0L);
    QueryExecution negativeTimeout = executeQuery(-1L);
    finishRpc(zeroTimeout);
    finishRpc(negativeTimeout);
    setElapsedTime(zeroTimeout, 10 * STALE_QUERY_GRACE_PERIOD_IN_MS);
    setElapsedTime(negativeTimeout, 10 * STALE_QUERY_GRACE_PERIOD_IN_MS);

    Coordinator.getInstance().cleanUpStaleQueries();

    assertLeftAlone(zeroTimeout);
    assertLeftAlone(negativeTimeout);
  }

  @Test
  public void testKilledQueryIsReleasedUnlessAnRpcIsInProgress() throws Throwable {
    // the RPC that executed the statement has not returned yet
    QueryExecution executing = executeQuery(QUERY_TIMEOUT_IN_MS);
    // that RPC returned, and the client has not fetched the result yet
    QueryExecution idle = executeQuery(QUERY_TIMEOUT_IN_MS);
    finishRpc(idle);

    executing.cancel();
    idle.cancel();

    // the state machine thread answers getStatus after it has run the cleanup of the killed query
    assertEquals(TSStatusCode.QUERY_WAS_KILLED.getStatusCode(), statusCodeOf(executing));
    assertEquals(TSStatusCode.QUERY_WAS_KILLED.getStatusCode(), statusCodeOf(idle));
    // the RPC in progress releases its query when it returns, nothing would release the idle one
    assertSame(executing, Coordinator.getInstance().getQueryExecution(queryIdOf(executing)));
    assertNull(Coordinator.getInstance().getQueryExecution(queryIdOf(idle)));
  }

  @Test
  public void testCreateQueryExecutionForTableModelValidatesExecuteStatement() throws Throwable {
    SqlParser sqlParser = new SqlParser();
    ClientSession clientSession = new ClientSession(null);
    clientSession.setZoneId(ZoneId.systemDefault());
    clientSession.setDatabaseName("testdb");

    Statement query = sqlParser.createStatement("SELECT ?", ZoneId.systemDefault(), clientSession);
    PreparedStatementHelper.register(clientSession, "q_exec", query);
    IQueryExecution execution = null;
    try {
      Statement executeStmt =
          sqlParser.createStatement(
              "EXECUTE q_exec USING 1", ZoneId.systemDefault(), clientSession);
      execution =
          createTableQueryExecution(
              executeStmt,
              sqlParser,
              clientSession,
              newTableQueryContext("EXECUTE q_exec USING 1"),
              mock(Metadata.class));
      assertNotNull(execution);

      Statement flushStmt =
          sqlParser.createStatement("FLUSH", ZoneId.systemDefault(), clientSession);
      clientSession.addPreparedStatement(
          "bad_exec", new PreparedStatementInfo("bad_exec", flushStmt, 0L));
      Statement badExecuteStmt =
          sqlParser.createStatement("EXECUTE bad_exec", ZoneId.systemDefault(), clientSession);
      SemanticException ex =
          assertThrows(
              SemanticException.class,
              () ->
                  createTableQueryExecution(
                      badExecuteStmt,
                      sqlParser,
                      clientSession,
                      newTableQueryContext("EXECUTE bad_exec"),
                      mock(Metadata.class)));
      assertEquals(TSStatusCode.SEMANTIC_ERROR.getStatusCode(), ex.getErrorCode());
      assertEquals(
          DataNodeQueryMessages.EXCEPTION_PREPARE_ONLY_SUPPORTS_QUERY_STATEMENTS_ED0809F1,
          ex.getMessage());
    } finally {
      if (execution != null) {
        execution.stopAndCleanup(null);
      }
      clientSession.removePreparedStatement("bad_exec");
      if (clientSession.getPreparedStatement("q_exec") != null) {
        PreparedStatementHelper.unregister(clientSession, "q_exec");
      }
    }
  }

  @Test
  public void testCreateQueryExecutionForTableModelValidatesExecuteImmediateStatement()
      throws Throwable {
    SqlParser sqlParser = new SqlParser();
    ClientSession clientSession = new ClientSession(null);
    clientSession.setZoneId(ZoneId.systemDefault());

    IQueryExecution execution = null;
    try {
      Statement validImmediate =
          sqlParser.createStatement(
              "EXECUTE IMMEDIATE 'SELECT ?' USING 1", ZoneId.systemDefault(), clientSession);
      execution =
          createTableQueryExecution(
              validImmediate,
              sqlParser,
              clientSession,
              newTableQueryContext("EXECUTE IMMEDIATE 'SELECT ?' USING 1"),
              mock(Metadata.class));
      assertNotNull(execution);

      for (String sql :
          new String[] {
            "EXECUTE IMMEDIATE 'FLUSH'",
            "EXECUTE IMMEDIATE 'INSERT INTO t (time, s) VALUES (1, 1)'",
            "EXECUTE IMMEDIATE 'CREATE TABLE t (s INT32 FIELD)'"
          }) {
        Statement immediateStmt =
            sqlParser.createStatement(sql, ZoneId.systemDefault(), clientSession);
        SemanticException ex =
            assertThrows(
                sql,
                SemanticException.class,
                () ->
                    createTableQueryExecution(
                        immediateStmt,
                        sqlParser,
                        clientSession,
                        newTableQueryContext(sql),
                        mock(Metadata.class)));
        assertEquals(TSStatusCode.SEMANTIC_ERROR.getStatusCode(), ex.getErrorCode());
        assertEquals(
            DataNodeQueryMessages
                .EXCEPTION_EXECUTE_IMMEDIATE_ONLY_SUPPORTS_QUERY_STATEMENTS_8AB6F313,
            ex.getMessage());
      }
    } finally {
      if (execution != null) {
        execution.stopAndCleanup(null);
      }
    }
  }

  @Test
  public void testCreateQueryExecutionForTableModelSetsContextOnWrappedInsertStatement() {
    SqlParser sqlParser = new SqlParser();
    ClientSession clientSession = new ClientSession(null);
    clientSession.setZoneId(ZoneId.systemDefault());
    clientSession.setDatabaseName("testdb");

    WrappedInsertStatement insert =
        (WrappedInsertStatement)
            sqlParser.createStatement(
                "INSERT INTO missing_table (time, s) VALUES (1, 1)",
                ZoneId.systemDefault(),
                clientSession);
    MPPQueryContext queryContext =
        newTableQueryContext("INSERT INTO missing_table (time, s) VALUES (1, 1)");
    assertThrows(
        SemanticException.class,
        () ->
            createTableQueryExecution(
                insert, sqlParser, clientSession, queryContext, mock(Metadata.class)));
    assertSame(queryContext, insert.getContext());
  }

  private static MPPQueryContext newTableQueryContext(String sql) {
    long queryId = NEXT_QUERY_ID.getAndIncrement();
    return new MPPQueryContext(
        sql,
        new QueryId("table_test_" + queryId),
        queryId,
        new SessionInfo(0, "root", ZoneId.systemDefault(), "testdb", SqlDialect.TABLE),
        null,
        null);
  }

  private static IQueryExecution createTableQueryExecution(
      Statement statement,
      SqlParser sqlParser,
      IClientSession clientSession,
      MPPQueryContext queryContext,
      Metadata metadata)
      throws Throwable {
    Method method =
        Coordinator.class.getDeclaredMethod(
            "createQueryExecutionForTableModel",
            Statement.class,
            SqlParser.class,
            IClientSession.class,
            MPPQueryContext.class,
            Metadata.class,
            long.class,
            long.class);
    method.setAccessible(true);
    try {
      return (IQueryExecution)
          method.invoke(
              Coordinator.getInstance(),
              statement,
              sqlParser,
              clientSession,
              queryContext,
              metadata,
              QUERY_TIMEOUT_IN_MS,
              System.currentTimeMillis());
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }

  /**
   * Executes a query the way a client RPC does. When this method returns the query is RUNNING and
   * registered in the coordinator, and the RPC that created it is still in progress. The result of
   * the query is already in memory, so no fragment instance is dispatched.
   */
  private QueryExecution executeQuery(long timeout) throws Throwable {
    long queryId = NEXT_QUERY_ID.getAndIncrement();
    executedQueryIds.add(queryId);
    IAnalysis analysis = mock(IAnalysis.class);
    when(analysis.canSkipExecute(any(MPPQueryContext.class))).thenReturn(true);
    when(analysis.constructResultForMemorySource(any(MPPQueryContext.class)))
        .thenReturn(new TsBlock(0));
    IPlanner planner = mock(IPlanner.class);
    when(planner.analyze(any(MPPQueryContext.class))).thenReturn(analysis);
    QueryExecution[] createdExecution = new QueryExecution[1];
    execute(
        queryId,
        "SELECT s FROM t1",
        false,
        (queryContext, startTime) -> {
          queryContext.setTimeOut(timeout);
          queryContext.setStartTime(startTime);
          createdExecution[0] = new QueryExecution(planner, queryContext, stateMachineExecutor);
          return createdExecution[0];
        });
    return createdExecution[0];
  }

  /** What the RPC in progress does when it returns to the client. */
  private static void finishRpc(QueryExecution execution) {
    Coordinator.getInstance().recordExecutionTime(queryIdOf(execution), 1L);
  }

  /** Makes the query look as if it had been started {@code elapsedTimeInMs} ago. */
  private static void setElapsedTime(QueryExecution execution, long elapsedTimeInMs) {
    execution.getContext().setStartTime(System.currentTimeMillis() - elapsedTimeInMs);
  }

  private static long queryIdOf(QueryExecution execution) {
    return execution.getContext().getLocalQueryId();
  }

  private static int statusCodeOf(QueryExecution execution) {
    return execution.getStatus().status.getCode();
  }

  private static void assertLeftAlone(QueryExecution execution) {
    assertSame(execution, Coordinator.getInstance().getQueryExecution(queryIdOf(execution)));
    // still running, so its result can still be fetched
    assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), statusCodeOf(execution));
  }

  @Test
  public void testBeforeDispatchCallbackIsForwardedToExecution() throws Throwable {
    IQueryExecution execution = mock(IQueryExecution.class);
    when(execution.getStatus())
        .thenReturn(new ExecutionResult(null, RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS)));
    Runnable beforeDispatch = mock(Runnable.class);
    Method method =
        Coordinator.class.getDeclaredMethod(
            "execution",
            long.class,
            SessionInfo.class,
            String.class,
            boolean.class,
            boolean.class,
            boolean.class,
            MPPQueryContext.class,
            Runnable.class,
            BiFunction.class);
    method.setAccessible(true);
    try {
      method.invoke(
          Coordinator.getInstance(),
          NEXT_QUERY_ID.getAndIncrement(),
          new SessionInfo(0, "test", ZoneId.systemDefault()),
          "SELECT 1",
          false,
          false,
          false,
          null,
          beforeDispatch,
          (BiFunction<MPPQueryContext, Long, IQueryExecution>) (context, startTime) -> execution);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }

    verify(execution).startWithPreDispatch(beforeDispatch);
  }

  private static void executeReadOnlyInternalQuery(
      BiFunction<MPPQueryContext, Long, IQueryExecution> queryExecutionFactory) throws Throwable {
    execute(
        QUERY_ID, "INSERT INTO t2(time, s) SELECT time, f(s) FROM t1", true, queryExecutionFactory);
  }

  private static void execute(
      long queryId,
      String sql,
      boolean readOnlyInternalQuery,
      BiFunction<MPPQueryContext, Long, IQueryExecution> queryExecutionFactory)
      throws Throwable {
    Method execution =
        Coordinator.class.getDeclaredMethod(
            "execution",
            long.class,
            SessionInfo.class,
            String.class,
            boolean.class,
            boolean.class,
            boolean.class,
            BiFunction.class);
    execution.setAccessible(true);
    try {
      execution.invoke(
          Coordinator.getInstance(),
          queryId,
          new SessionInfo(0, "test", ZoneId.systemDefault()),
          sql,
          false,
          false,
          readOnlyInternalQuery,
          queryExecutionFactory);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }

  private static void assertUDFQueryScopeClosed(QueryExecution execution) throws Exception {
    assertNotNull(execution);
    Field queryScopeField = QueryExecution.class.getDeclaredField("udfQueryScope");
    queryScopeField.setAccessible(true);
    UDFClassLoaderManager.QueryScope queryScope =
        (UDFClassLoaderManager.QueryScope) queryScopeField.get(execution);
    assertNotNull(queryScope);
    assertThrows(
        IllegalStateException.class,
        () -> UDFClassLoaderManager.getInstance().withQueryScope(queryScope, () -> null));
  }
}
