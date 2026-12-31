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
import org.apache.iotdb.jdbc.i18n.JdbcMessages;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.IClientRPCService;
import org.apache.iotdb.service.rpc.thrift.TSCancelOperationReq;
import org.apache.iotdb.service.rpc.thrift.TSCloseOperationReq;
import org.apache.iotdb.service.rpc.thrift.TSExecuteBatchStatementReq;
import org.apache.iotdb.service.rpc.thrift.TSExecuteStatementReq;
import org.apache.iotdb.service.rpc.thrift.TSExecuteStatementResp;

import org.apache.thrift.TException;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.external.commons.lang3.StringUtils;

import java.nio.charset.Charset;
import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.apache.iotdb.jdbc.Constant.TABLE;
import static org.apache.iotdb.jdbc.Constant.TREE;

public class IoTDBStatement implements Statement {

  private final IoTDBConnection connection;

  protected ResultSet resultSet = null;
  private int fetchSize;
  private int maxRows = 0;

  protected final ZoneId zoneId;
  protected final Charset charset;

  /**
   * Timeout of query can be set by users. Unit: s. A negative number means using the default
   * configuration of server. And value 0 will disable the function of query timeout.
   */
  protected int queryTimeout = -1;

  protected IClientRPCService.Iface client;
  private List<String> batchSQLList;
  private static final String NOT_SUPPORT_EXECUTE =
      JdbcMessages.EXCEPTION_NOT_SUPPORT_EXECUTE_24A68DC9;
  private static final String NOT_SUPPORT_EXECUTE_UPDATE =
      JdbcMessages.EXCEPTION_NOT_SUPPORT_EXECUTEUPDATE_157D0E87;

  /** Keep state so we can fail certain calls made after close(). */
  private boolean isClosed = false;

  /** Keep state so we can fail certain calls made after cancel(). */
  private boolean isCancelled = false;

  /** Add SQLWarnings to the warningChain if needed. */
  private SQLWarning warningChain = null;

  protected long sessionId;
  private long stmtId = -1;
  private long queryId = -1;

  /** Constructor of IoTDBStatement. */
  IoTDBStatement(
      IoTDBConnection connection,
      IClientRPCService.Iface client,
      long sessionId,
      int fetchSize,
      ZoneId zoneId,
      Charset charset,
      int seconds)
      throws SQLException {
    this.connection = connection;
    this.client = client;
    this.sessionId = sessionId;
    this.fetchSize = fetchSize;
    this.batchSQLList = new ArrayList<>();
    this.zoneId = zoneId;
    this.charset = charset;
    this.queryTimeout = seconds;
    requestStmtId();
  }

  IoTDBStatement(
      IoTDBConnection connection,
      IClientRPCService.Iface client,
      long sessionId,
      ZoneId zoneId,
      Charset charset,
      int seconds)
      throws SQLException {
    this(connection, client, sessionId, Config.DEFAULT_FETCH_SIZE, zoneId, charset, seconds);
  }

  IoTDBStatement(
      IoTDBConnection connection,
      IClientRPCService.Iface client,
      long sessionId,
      ZoneId zoneId,
      Charset charset)
      throws SQLException {
    this(connection, client, sessionId, Config.DEFAULT_FETCH_SIZE, zoneId, charset, 0);
  }

  // Only for tests
  IoTDBStatement(
      IoTDBConnection connection,
      IClientRPCService.Iface client,
      long sessionId,
      ZoneId zoneId,
      int seconds)
      throws SQLException {
    this(
        connection,
        client,
        sessionId,
        Config.DEFAULT_FETCH_SIZE,
        zoneId,
        TSFileConfig.STRING_CHARSET,
        seconds);
  }

  // Only for tests
  IoTDBStatement(
      IoTDBConnection connection,
      IClientRPCService.Iface client,
      long sessionId,
      ZoneId zoneId,
      int seconds,
      long statementId) {
    this.connection = connection;
    this.client = client;
    this.sessionId = sessionId;
    this.fetchSize = Config.DEFAULT_FETCH_SIZE;
    this.batchSQLList = new ArrayList<>();
    this.zoneId = zoneId;
    this.charset = TSFileConfig.STRING_CHARSET;
    this.queryTimeout = seconds;
    this.stmtId = statementId;
  }

  // Only for tests
  IoTDBStatement(
      IoTDBConnection connection, IClientRPCService.Iface client, long sessionId, ZoneId zoneId)
      throws SQLException {
    this(
        connection,
        client,
        sessionId,
        Config.DEFAULT_FETCH_SIZE,
        zoneId,
        TSFileConfig.STRING_CHARSET,
        0);
  }

  @Override
  public boolean isWrapperFor(Class<?> iface) throws SQLException {
    checkConnection("isWrapperFor");
    return JdbcWrapperUtils.isWrapperFor(this, iface);
  }

  @Override
  public <T> T unwrap(Class<T> iface) throws SQLException {
    checkConnection("unwrap");
    return JdbcWrapperUtils.unwrap(this, iface);
  }

  @Override
  public void addBatch(String sql) throws SQLException {
    checkConnection("addBatch");
    if (batchSQLList == null) {
      batchSQLList = new ArrayList<>();
    }
    batchSQLList.add(sql);
  }

  @Override
  public void cancel() throws SQLException {
    checkConnection("cancel");
    if (isCancelled) {
      return;
    }
    try {
      if (queryId != -1) {
        TSCancelOperationReq closeReq = new TSCancelOperationReq(sessionId, queryId);
        TSStatus closeResp = client.cancelOperation(closeReq);
        RpcUtils.verifySuccess(closeResp);
      }
    } catch (Exception e) {
      throw new SQLException(JdbcMessages.CANCEL_STATEMENT_ERROR, e);
    }
    isCancelled = true;
  }

  @Override
  public void clearBatch() throws SQLException {
    checkConnection("clearBatch");
    clearBatchInternal();
  }

  private void clearBatchInternal() {
    if (batchSQLList == null) {
      batchSQLList = new ArrayList<>();
    }
    batchSQLList.clear();
  }

  @Override
  public void clearWarnings() throws SQLException {
    checkConnection("clearWarnings");
    warningChain = null;
  }

  protected void closeClientOperation() throws SQLException {
    try {
      if (stmtId != -1) {
        TSCloseOperationReq closeReq = new TSCloseOperationReq(sessionId);
        closeReq.setStatementId(stmtId);
        TSStatus closeResp = client.closeOperation(closeReq);
        RpcUtils.verifySuccess(closeResp);
        stmtId = -1;
      }
    } catch (Exception e) {
      throw new SQLException(JdbcMessages.CLOSE_STATEMENT_ERROR, e);
    }
  }

  protected void closeQueryOperation(long queryIdToClose) throws SQLException {
    try {
      if (queryIdToClose != -1) {
        TSCloseOperationReq closeReq = new TSCloseOperationReq(sessionId);
        closeReq.setStatementId(stmtId);
        closeReq.setQueryId(queryIdToClose);
        TSStatus closeResp = client.closeOperation(closeReq);
        RpcUtils.verifySuccess(closeResp);
        if (queryId == queryIdToClose) {
          queryId = -1;
        }
      }
    } catch (Exception e) {
      throw new SQLException(JdbcMessages.CLOSE_STATEMENT_ERROR, e);
    }
  }

  protected void clearQueryId(long closedQueryId) {
    if (queryId == closedQueryId) {
      queryId = -1;
    }
  }

  @Override
  public void close() throws SQLException {
    if (isClosed()) {
      unregisterStatement();
      return;
    }

    SQLException closeException = null;
    try {
      closeCurrentResultSet();
    } catch (SQLException e) {
      closeException = mergeSQLException(closeException, e);
    }

    boolean clientOperationClosed = false;
    try {
      closeClientOperation();
      clientOperationClosed = true;
    } catch (SQLException e) {
      closeException = mergeSQLException(closeException, e);
    }

    if (clientOperationClosed) {
      isClosed = true;
      resultSet = null;
    }
    if (isClosed) {
      unregisterStatement();
    }

    if (closeException != null) {
      throw closeException;
    }
  }

  @Override
  public void closeOnCompletion() throws SQLException {
    throw unsupportedOperation("closeOnCompletion", JdbcMessages.NOT_SUPPORT_CLOSE_ON_COMPLETION);
  }

  /**
   * Execute a SQL encoded in bytes with {@link IoTDBStatement#charset}.
   *
   * @param sql raw sql in bytes encoded with {@link IoTDBStatement#charset}
   * @return true if the first result is a {@link ResultSet} object; false if the first result is an
   *     update count or there is no result
   * @throws SQLException if a database access error occurs
   */
  public boolean execute(byte[] sql) throws SQLException {
    return execute(new String(sql, charset));
  }

  @Override
  public boolean execute(String sql) throws SQLException {
    checkConnection("execute");
    closeCurrentResultSet();
    try {
      return executeSQL(sql);
    } catch (TException e) {
      throw new SQLException(
          String.format(
              JdbcMessages
                  .EXCEPTION_FAIL_RECONNECT_SERVER_EXECUTING_ARG_PLEASE_CHECK_SERVER_STATUS_34668040,
              sql),
          e);
    }
  }

  @Override
  public boolean execute(String arg0, int arg1) throws SQLException {
    throw unsupportedOperation("execute", NOT_SUPPORT_EXECUTE);
  }

  @Override
  public boolean execute(String arg0, int[] arg1) throws SQLException {
    throw unsupportedOperation("execute", NOT_SUPPORT_EXECUTE);
  }

  @Override
  public boolean execute(String arg0, String[] arg1) throws SQLException {
    throw unsupportedOperation("execute", NOT_SUPPORT_EXECUTE);
  }

  private interface TFunction<T> {
    T run() throws TException;
  }

  private <T> T callWithRetryAndReconnect(TFunction<T> rpc, Function<T, TSStatus> statusGetter)
      throws SQLException, TException {
    TException lastTException = null;
    T result = null;
    int retryAttempt;
    int maxRetryCount = 5;
    int retryIntervalInMs = 1000;
    for (retryAttempt = 0; retryAttempt <= maxRetryCount; retryAttempt++) {
      // 1. try to execute the rpc
      try {
        result = rpc.run();
        lastTException = null;
      } catch (TException e) {
        result = null;
        lastTException = e;
      }

      TSStatus status = null;
      if (result != null) {
        status = statusGetter.apply(result);
      }
      // success, return immediately
      if (status != null && !(status.isSetNeedRetry() && status.isNeedRetry())) {
        return result;
      }

      // prepare for the next retry
      if (lastTException != null) {
        reConnect();
      }
      try {
        TimeUnit.MILLISECONDS.sleep(retryIntervalInMs);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }

    if (result == null && lastTException != null) {
      throw lastTException;
    }
    return result;
  }

  /**
   * There are two kinds of sql here: (1) query sql (2) update sql.
   *
   * <p>(1) return IoTDBJDBCResultSet or IoTDBNonAlignJDBCResultSet (2) simply get executed
   */
  private boolean executeSQL(String sql) throws TException, SQLException {
    isCancelled = false;
    TSExecuteStatementReq execReq = new TSExecuteStatementReq(sessionId, sql, stmtId);
    execReq.setFetchSize(getRequestFetchSize());
    execReq.setTimeout((long) queryTimeout * 1000);
    TSExecuteStatementResp execResp =
        callWithRetryAndReconnect(
            () -> {
              // reConnect() may have replaced the session/statement id, so refresh them on every
              // attempt; otherwise the server reports "StatementId doesn't exist in this session".
              execReq.setSessionId(sessionId);
              execReq.setStatementId(stmtId);
              return client.executeStatementV2(execReq);
            },
            TSExecuteStatementResp::getStatus);

    if (execResp.isSetOperationType() && execResp.getOperationType().equals("dropDB")) {
      connection.changeDefaultDatabase(null);
    }
    try {
      RpcUtils.verifySuccess(execResp.getStatus());
    } catch (StatementExecutionException e) {
      throw new IoTDBSQLException(e.getMessage(), execResp.getStatus());
    }

    connection.setLastStatementMessage(
        execResp.getStatus() == null ? null : execResp.getStatus().getMessage());

    if (execResp.isSetDatabase()) {
      connection.changeDefaultDatabase(execResp.getDatabase());
    }

    if (execResp.isSetTableModel()) {
      connection.mayChangeDefaultSqlDialect(execResp.tableModel ? TABLE : TREE);
    }

    if (execResp.isSetColumns()) {
      queryId = execResp.isSetQueryId() ? execResp.getQueryId() : -1;
      if (execResp.queryResult == null) {
        SQLException exception = new SQLException(JdbcMessages.QUERY_RESULT_SHOULD_NOT_BE_NULL);
        throw closeQueryOperationOnResultSetCreationFailure(queryId, exception);
      } else {
        try {
          this.resultSet =
              new IoTDBJDBCResultSet(
                  this,
                  execResp.getColumns(),
                  execResp.getDataTypeList(),
                  execResp.columnNameIndexMap,
                  execResp.isIgnoreTimeStamp(),
                  client,
                  sql,
                  queryId,
                  sessionId,
                  execResp.queryResult,
                  execResp.tracingInfo,
                  execReq.timeout,
                  execResp.moreData,
                  getResultTimeZone(execResp),
                  charset,
                  execResp.isSetTableModel() && execResp.isTableModel(),
                  execResp.getColumnIndex2TsBlockColumnIndexList(),
                  execResp.isSetOffset(),
                  execResp.offset,
                  execResp.totalLength);
        } catch (SQLException | RuntimeException e) {
          throw closeQueryOperationOnResultSetCreationFailure(queryId, e);
        }
      }
      return true;
    }
    if (execResp.isSetQueryId()) {
      queryId = execResp.getQueryId();
      closeQueryOperation(queryId);
    }
    return false;
  }

  @Override
  public int[] executeBatch() throws SQLException {
    checkConnection("executeBatch");
    closeCurrentResultSet();
    try {
      return executeBatchSQL();
    } catch (TException e) {
      throw new SQLException(
          JdbcMessages
              .EXCEPTION_FAIL_RECONNECT_SERVER_EXECUTING_BATCH_SQLS_PLEASE_CHECK_SERVER_STATUS_1E4C0C24,
          e);
    } finally {
      clearBatchInternal();
    }
  }

  private int[] executeBatchSQL() throws TException, BatchUpdateException, SQLException {
    isCancelled = false;
    TSExecuteBatchStatementReq execReq = new TSExecuteBatchStatementReq(sessionId, batchSQLList);
    TSStatus execResp =
        callWithRetryAndReconnect(
            () -> {
              // reConnect() may have replaced the session id, so refresh it on every attempt.
              execReq.setSessionId(sessionId);
              return client.executeBatchStatement(execReq);
            },
            status -> status);
    int[] result = new int[batchSQLList.size()];
    boolean allSuccess = true;
    StringBuilder message = new StringBuilder(System.lineSeparator());
    for (int i = 0; i < result.length; i++) {
      if (execResp.getCode() == TSStatusCode.MULTIPLE_ERROR.getStatusCode()) {
        result[i] = execResp.getSubStatus().get(i).code;
        if (result[i] != TSStatusCode.SUCCESS_STATUS.getStatusCode()
            && result[i] != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
          allSuccess = false;
          message
              .append(execResp.getSubStatus().get(i).message)
              .append(JdbcMessages.EXCEPTION_FOR_SQL_86DB3FB4)
              .append(batchSQLList.get(i))
              .append("\"")
              .append(System.lineSeparator());
        }
      } else {
        allSuccess =
            allSuccess
                && (execResp.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
                    || execResp.getCode() == TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode());
        result[i] = execResp.getCode();
        message.setLength(0);
        message.append(execResp.getMessage());
      }
    }
    if (execResp.isSetSubStatus() && execResp.getSubStatus() != null) {
      for (TSStatus status : execResp.getSubStatus()) {
        if (status.getCode() == TSStatusCode.USE_OR_DROP_DB.getStatusCode()) {
          connection.changeDefaultDatabase(status.getMessage());
          break;
        }
      }
    }
    if (!allSuccess) {
      throw new BatchUpdateException(message.toString(), result);
    }
    return result;
  }

  @Override
  public ResultSet executeQuery(String sql) throws SQLException {
    return this.executeQuery(sql, (long) queryTimeout * 1000);
  }

  public ResultSet executeQuery(String sql, long timeoutInMS) throws SQLException {
    checkConnection(JdbcMessages.EXCEPTION_EXECUTE_QUERY_F033E009);
    closeCurrentResultSet();
    try {
      return executeQuerySQL(sql, timeoutInMS);
    } catch (TException e) {
      throw new SQLException(
          JdbcMessages.EXCEPTION_FAIL_RECONNECT_SERVER_EXECUTE_QUERY_B6F770F5
              + sql
              + JdbcMessages.EXCEPTION_PLEASE_CHECK_SERVER_STATUS_DA9E1E33,
          e);
    }
  }

  private ResultSet executeQuerySQL(String sql, long timeoutInMS) throws TException, SQLException {
    isCancelled = false;
    TSExecuteStatementReq execReq = new TSExecuteStatementReq(sessionId, sql, stmtId);
    execReq.setFetchSize(getRequestFetchSize());
    execReq.setTimeout(timeoutInMS);
    execReq.setJdbcQuery(true);
    TSExecuteStatementResp execResp =
        callWithRetryAndReconnect(
            () -> {
              // reConnect() may have replaced the session/statement id, so refresh them on every
              // attempt; otherwise the server reports "StatementId doesn't exist in this session".
              execReq.setSessionId(sessionId);
              execReq.setStatementId(stmtId);
              return client.executeQueryStatementV2(execReq);
            },
            TSExecuteStatementResp::getStatus);
    queryId = execResp.isSetQueryId() ? execResp.getQueryId() : -1;
    try {
      RpcUtils.verifySuccess(execResp.getStatus());
    } catch (StatementExecutionException e) {
      throw new IoTDBSQLException(e.getMessage(), execResp.getStatus());
    }

    if (!execResp.isSetQueryResult()) {
      SQLException exception = new SQLException(JdbcMessages.QUERY_RESULT_SHOULD_NOT_BE_NULL);
      throw closeQueryOperationOnResultSetCreationFailure(queryId, exception);
    } else {
      try {
        this.resultSet =
            new IoTDBJDBCResultSet(
                this,
                execResp.getColumns(),
                execResp.getDataTypeList(),
                execResp.columnNameIndexMap,
                execResp.isIgnoreTimeStamp(),
                client,
                sql,
                queryId,
                sessionId,
                execResp.getQueryResult(),
                execResp.tracingInfo,
                execReq.timeout,
                execResp.moreData,
                getResultTimeZone(execResp),
                charset,
                execResp.isSetTableModel() && execResp.isTableModel(),
                execResp.getColumnIndex2TsBlockColumnIndexList(),
                execResp.isSetOffset(),
                execResp.offset,
                execResp.totalLength);
      } catch (SQLException | RuntimeException e) {
        throw closeQueryOperationOnResultSetCreationFailure(queryId, e);
      }
    }
    return resultSet;
  }

  /**
   * TZ() of the query overrides the session time zone when rendering timestamp columns; the server
   * only sets it when the query actually carries a TZ() clause.
   */
  protected ZoneId getResultTimeZone(TSExecuteStatementResp execResp) {
    return execResp.isSetTimeZoneInSql() ? ZoneId.of(execResp.getTimeZoneInSql()) : zoneId;
  }

  private BitSet listToBitSet(List<Byte> listAlias) {
    byte[] byteAlias = new byte[listAlias.size()];
    for (int i = 0; i < listAlias.size(); i++) {
      byteAlias[i] = listAlias.get(i);
    }
    return BitSet.valueOf(byteAlias);
  }

  @Override
  public int executeUpdate(String sql) throws SQLException {
    checkConnection(JdbcMessages.EXCEPTION_EXECUTE_UPDATE_0E5C5873);
    closeCurrentResultSet();
    try {
      return executeUpdateSQL(sql);
    } catch (TException e) {
      throw new SQLException(
          JdbcMessages.EXCEPTION_FAIL_RECONNECT_SERVER_EXECUTE_UPDATE_7F009AA4
              + sql
              + JdbcMessages.EXCEPTION_PLEASE_CHECK_SERVER_STATUS_DA9E1E33,
          e);
    }
  }

  @Override
  public int executeUpdate(String arg0, int arg1) throws SQLException {
    throw unsupportedOperation("executeUpdate", NOT_SUPPORT_EXECUTE_UPDATE);
  }

  @Override
  public int executeUpdate(String arg0, int[] arg1) throws SQLException {
    throw unsupportedOperation("executeUpdate", NOT_SUPPORT_EXECUTE_UPDATE);
  }

  @Override
  public int executeUpdate(String arg0, String[] arg1) throws SQLException {
    throw unsupportedOperation("executeUpdate", NOT_SUPPORT_EXECUTE_UPDATE);
  }

  private int executeUpdateSQL(final String sql)
      throws TException, IoTDBSQLException, SQLException {
    final TSExecuteStatementReq execReq = new TSExecuteStatementReq(sessionId, sql, stmtId);
    final TSExecuteStatementResp execResp =
        callWithRetryAndReconnect(
            () -> {
              // reConnect() may have replaced the session/statement id, so refresh them on every
              // attempt; otherwise the server reports "StatementId doesn't exist in this session".
              execReq.setSessionId(sessionId);
              execReq.setStatementId(stmtId);
              return client.executeUpdateStatement(execReq);
            },
            TSExecuteStatementResp::getStatus);
    try {
      RpcUtils.verifySuccess(execResp.getStatus());
    } catch (final StatementExecutionException e) {
      throw new IoTDBSQLException(e.getMessage(), execResp.getStatus());
    }
    if (execResp.isSetQueryId()) {
      queryId = execResp.getQueryId();
      closeQueryOperation(queryId);
    }
    return 0;
  }

  @Override
  public Connection getConnection() throws SQLException {
    checkConnection("getConnection");
    return connection;
  }

  @Override
  public int getFetchDirection() throws SQLException {
    checkConnection("getFetchDirection");
    return ResultSet.FETCH_FORWARD;
  }

  @Override
  public void setFetchDirection(int direction) throws SQLException {
    checkConnection("setFetchDirection");
    if (direction != ResultSet.FETCH_FORWARD) {
      throw new SQLException(String.format(JdbcMessages.DIRECTION_NOT_SUPPORTED, direction));
    }
  }

  @Override
  public int getFetchSize() throws SQLException {
    checkConnection("getFetchSize");
    return fetchSize;
  }

  int getFetchSizeInternal() {
    return fetchSize;
  }

  @Override
  public void setFetchSize(int fetchSize) throws SQLException {
    checkConnection("setFetchSize");
    if (fetchSize < 0) {
      throw new SQLException(
          String.format(JdbcMessages.FETCH_SIZE_MUST_BE_NON_NEGATIVE, fetchSize));
    }
    this.fetchSize = fetchSize == 0 ? Config.DEFAULT_FETCH_SIZE : fetchSize;
  }

  @Override
  public ResultSet getGeneratedKeys() throws SQLException {
    throw unsupportedOperation("getGeneratedKeys", JdbcMessages.NOT_SUPPORT_GET_GENERATED_KEYS);
  }

  @Override
  public int getMaxFieldSize() throws SQLException {
    throw unsupportedOperation("getMaxFieldSize", JdbcMessages.NOT_SUPPORT_GET_MAX_FIELD_SIZE);
  }

  @Override
  public void setMaxFieldSize(int arg0) throws SQLException {
    throw unsupportedOperation("setMaxFieldSize", JdbcMessages.NOT_SUPPORT_GET_MAX_FIELD_SIZE);
  }

  @Override
  public int getMaxRows() throws SQLException {
    checkConnection("getMaxRows");
    return this.maxRows;
  }

  int getMaxRowsInternal() {
    return maxRows;
  }

  @Override
  public void setMaxRows(int num) throws SQLException {
    checkConnection("setMaxRows");
    if (num < 0) {
      throw new SQLException(String.format(JdbcMessages.MAX_ROWS_MUST_BE_NON_NEGATIVE, num));
    }
    this.maxRows = num;
  }

  @Override
  public boolean getMoreResults() throws SQLException {
    checkConnection("getMoreResults");
    closeCurrentResultSet();
    return false;
  }

  @Override
  public boolean getMoreResults(int arg0) throws SQLException {
    throw unsupportedOperation("getMoreResults", JdbcMessages.NOT_SUPPORT_GET_MORE_RESULTS);
  }

  @Override
  public int getQueryTimeout() throws SQLException {
    checkConnection("getQueryTimeout");
    return this.queryTimeout;
  }

  @Override
  public void setQueryTimeout(int seconds) throws SQLException {
    checkConnection("setQueryTimeout");
    if (seconds < 0) {
      throw new SQLException(
          String.format(JdbcMessages.QUERY_TIMEOUT_MUST_BE_NON_NEGATIVE, seconds));
    }
    this.queryTimeout = seconds;
  }

  @Override
  public ResultSet getResultSet() throws SQLException {
    checkConnection("getResultSet");
    return resultSet;
  }

  @Override
  public int getResultSetConcurrency() throws SQLException {
    throw unsupportedOperation(
        "getResultSetConcurrency", JdbcMessages.NOT_SUPPORT_GET_RESULT_SET_CONCURRENCY);
  }

  @Override
  public int getResultSetHoldability() throws SQLException {
    checkConnection("getResultSetHoldability");
    return ResultSet.HOLD_CURSORS_OVER_COMMIT;
  }

  @Override
  public int getResultSetType() throws SQLException {
    checkConnection("getResultSetType");
    return ResultSet.TYPE_FORWARD_ONLY;
  }

  @Override
  public int getUpdateCount() throws SQLException {
    checkConnection("getUpdateCount");
    return -1;
  }

  @Override
  public SQLWarning getWarnings() throws SQLException {
    checkConnection("getWarnings");
    return warningChain;
  }

  @Override
  public boolean isCloseOnCompletion() throws SQLException {
    throw unsupportedOperation(
        "isCloseOnCompletion", JdbcMessages.NOT_SUPPORT_IS_CLOSE_ON_COMPLETION);
  }

  @Override
  public boolean isClosed() {
    return isClosed || connection == null || connection.isClosed();
  }

  @Override
  public boolean isPoolable() throws SQLException {
    throw unsupportedOperation("isPoolable", JdbcMessages.NOT_SUPPORT_IS_POOLABLE);
  }

  @Override
  public void setPoolable(boolean arg0) throws SQLException {
    throw unsupportedOperation("setPoolable", JdbcMessages.NOT_SUPPORT_SET_POOLABLE);
  }

  @Override
  public void setCursorName(String arg0) throws SQLException {
    throw unsupportedOperation("setCursorName", JdbcMessages.NOT_SUPPORT_SET_CURSOR_NAME);
  }

  @Override
  public void setEscapeProcessing(boolean enable) throws SQLException {
    throw unsupportedOperation(
        "setEscapeProcessing", JdbcMessages.NOT_SUPPORT_SET_ESCAPE_PROCESSING);
  }

  protected void checkConnection(String action) throws SQLException {
    if (connection == null || connection.isClosed()) {
      throw new SQLException(String.format(JdbcMessages.CANNOT_AFTER_CONNECTION_CLOSED, action));
    }
    if (isClosed) {
      throw new SQLException(
          String.format(
              JdbcMessages.EXCEPTION_CANNOT_ARG_AFTER_STATEMENT_HAS_BEEN_CLOSED_A35AD40C, action));
    }
  }

  protected void closeCurrentResultSet() throws SQLException {
    if (resultSet != null) {
      resultSet.close();
      resultSet = null;
    }
    if (queryId != -1) {
      closeQueryOperation(queryId);
    }
  }

  protected static SQLException mergeSQLException(SQLException current, SQLException next) {
    if (current == null) {
      return next;
    }
    if (current != next) {
      current.addSuppressed(next);
    }
    return current;
  }

  protected SQLException closeQueryOperationOnResultSetCreationFailure(
      long queryIdToClose, Exception failure) {
    SQLException resultSetCreationException =
        failure instanceof SQLException
            ? (SQLException) failure
            : new SQLException(failure.getMessage(), failure);
    try {
      closeQueryOperation(queryIdToClose);
    } catch (SQLException closeException) {
      resultSetCreationException.addSuppressed(closeException);
    }
    return resultSetCreationException;
  }

  private void unregisterStatement() {
    if (connection != null) {
      connection.unregisterStatement(this);
    }
  }

  private SQLException unsupportedOperation(String action, String message) throws SQLException {
    checkConnection(action);
    return new SQLException(message);
  }

  private boolean reInit() throws SQLException {
    this.client = connection.getClient();
    this.sessionId = connection.getSessionId();
    try {
      this.stmtId = client.requestStatementId(sessionId);
      return true;
    } catch (Exception e) {
      throw new SQLException(
          JdbcMessages
              .EXCEPTION_CANNOT_GET_ID_STATEMENT_AFTER_RECONNECTING_PLEASE_CHECK_SERVER_STATUS_D4C1F67E,
          e);
    }
  }

  private void requestStmtId() throws SQLException {
    try {
      this.stmtId = client.requestStatementId(sessionId);
    } catch (TException e) {
      if (reConnect()) {
        try {
          this.stmtId = client.requestStatementId(sessionId);
        } catch (TException e2) {
          throw new SQLException(
              JdbcMessages
                  .EXCEPTION_CANNOT_GET_ID_STATEMENT_AFTER_RECONNECTING_PLEASE_CHECK_SERVER_STATUS_D4C1F67E,
              e2);
        }
      } else {
        throw new SQLException(
            JdbcMessages
                .EXCEPTION_CANNOT_GET_ID_STATEMENT_AFTER_RECONNECTING_PLEASE_CHECK_SERVER_STATUS_D4C1F67E,
            e);
      }
    }
  }

  private boolean reConnect() throws SQLException {
    boolean flag = connection.reconnect();
    flag = flag && reInit();
    return flag;
  }

  public long getSessionId() {
    return sessionId;
  }

  public long getStmtId() {
    return stmtId;
  }

  /** The fetch size to send with an execution request, capped by maxRows when that is set. */
  int getRequestFetchSize() {
    return maxRows != 0 && fetchSize > maxRows ? maxRows : fetchSize;
  }

  /** Lets {@link #cancel()} reach the server again; called when a new execution starts. */
  void clearCancelled() {
    isCancelled = false;
  }

  /** Records the server-side query of the latest execution, which {@link #cancel()} cancels. */
  void setQueryId(long queryId) {
    this.queryId = queryId;
  }

  public long getMilliSecond(long time) {
    return RpcUtils.getMilliSecond(time, connection.getTimeFactor());
  }

  public int getNanoSecond(long time) {
    return RpcUtils.getNanoSecond(time, connection.getTimeFactor());
  }

  public int getTimeFactor() {
    return connection.getTimeFactor();
  }

  public String getSqlDialect() {
    if (connection != null && StringUtils.isNotBlank(connection.getSqlDialect())) {
      return connection.getSqlDialect().toLowerCase();
    } else {
      return "tree";
    }
  }
}
