/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.rest.protocol.table.v1.impl;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.queryengine.common.SqlDialect;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.conf.rest.IoTDBRestServiceDescriptor;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.protocol.thrift.OperationType;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.analyze.QueryType;
import org.apache.iotdb.db.queryengine.plan.execution.ExecutionResult;
import org.apache.iotdb.db.queryengine.plan.execution.IQueryExecution;
import org.apache.iotdb.db.queryengine.plan.planner.LocalExecutionPlanner;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.Metadata;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.Insert;
import org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser;
import org.apache.iotdb.db.queryengine.plan.statement.StatementType;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertTabletStatement;
import org.apache.iotdb.db.utils.CommonUtils;
import org.apache.iotdb.db.utils.SetThreadName;
import org.apache.iotdb.rest.i18n.RestMessages;
import org.apache.iotdb.rest.protocol.handler.QueryRowLimitUtils;
import org.apache.iotdb.rest.protocol.handler.RestRequestLogUtils;
import org.apache.iotdb.rest.protocol.table.v1.NotFoundException;
import org.apache.iotdb.rest.protocol.table.v1.RestApiService;
import org.apache.iotdb.rest.protocol.table.v1.handler.ExceptionHandler;
import org.apache.iotdb.rest.protocol.table.v1.handler.ExecuteStatementHandler;
import org.apache.iotdb.rest.protocol.table.v1.handler.QueryDataSetHandler;
import org.apache.iotdb.rest.protocol.table.v1.handler.RequestValidationHandler;
import org.apache.iotdb.rest.protocol.table.v1.handler.StatementConstructionHandler;
import org.apache.iotdb.rest.protocol.table.v1.model.ExecutionStatus;
import org.apache.iotdb.rest.protocol.table.v1.model.InsertTabletRequest;
import org.apache.iotdb.rest.protocol.table.v1.model.SQL;
import org.apache.iotdb.rpc.TSStatusCode;

import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.SecurityContext;

import java.util.List;
import java.util.Optional;

public class RestApiServiceImpl extends RestApiService {
  private static final Coordinator COORDINATOR = Coordinator.getInstance();

  private static final SessionManager SESSION_MANAGER = SessionManager.getInstance();

  private static final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();

  private final int defaultQueryRowLimit;

  public RestApiServiceImpl() {
    defaultQueryRowLimit =
        QueryRowLimitUtils.normalizeRowSizeLimit(
            IoTDBRestServiceDescriptor.getInstance().getConfig().getRestQueryDefaultRowSizeLimit());
  }

  public Response executeQueryInternal(
      SQL sql, Statement statement, IClientSession clientSession, SqlParser relationSqlParser) {
    Long queryId = null;
    Throwable t = null;
    try {
      queryId = SESSION_MANAGER.requestQueryId();
      Metadata metadata = LocalExecutionPlanner.getInstance().metadata;

      ExecutionResult result =
          COORDINATOR.executeForTableModel(
              statement,
              relationSqlParser,
              clientSession,
              queryId,
              SESSION_MANAGER.getSessionInfo(SESSION_MANAGER.getCurrSession()),
              sql.getSql(),
              metadata,
              config.getQueryTimeoutThreshold(),
              true);
      if (result.status.code != TSStatusCode.SUCCESS_STATUS.getStatusCode()
          && result.status.code != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
        return Response.ok()
            .entity(
                new ExecutionStatus()
                    .code(result.status.getCode())
                    .message(result.status.getMessage()))
            .build();
      }
      IQueryExecution queryExecution = COORDINATOR.getQueryExecution(queryId);
      try (SetThreadName threadName = new SetThreadName(result.queryId.getId())) {
        Response res =
            QueryDataSetHandler.fillQueryDataSet(
                queryExecution,
                statement,
                QueryRowLimitUtils.resolveActualRowSizeLimit(
                    sql.getRowLimit(), defaultQueryRowLimit));
        if (queryExecution.getQueryType() == QueryType.READ_WRITE) {
          return responseGenerateHelper(result);
        }
        return res;
      }
    } catch (Exception e) {
      t = e;
      return Response.status(ExceptionHandler.getHttpStatus(e))
          .entity(
              ExceptionHandler.tryCatchException(
                  e,
                  sql == null ? null : sql.getSql(),
                  RestRequestLogUtils.getQueryIdForLog(queryId)))
          .build();
    } finally {
      if (queryId != null) {
        COORDINATOR.cleanupQueryExecution(queryId, t);
      }
    }
  }

  public Response executeQueryStatement(SQL sql, SecurityContext securityContext)
      throws NotFoundException {
    SqlParser relationSqlParser = new SqlParser();
    Statement statement = null;
    long startTime = System.nanoTime();
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSession();
      statement = createStatement(sql, clientSession, relationSqlParser);
      Response resp = validateStatement(statement, true);
      if (resp != null) {
        return resp;
      }

      return executeQueryInternal(sql, statement, clientSession, relationSqlParser);
    } catch (Exception e) {
      return Response.status(ExceptionHandler.getHttpStatus(e))
          .entity(ExceptionHandler.tryCatchException(e, sql == null ? null : sql.getSql(), null))
          .build();
    } finally {
      long costTime = System.nanoTime() - startTime;
      Optional.ofNullable(statement)
          .ifPresent(
              s ->
                  CommonUtils.addStatementExecutionLatency(
                      OperationType.EXECUTE_QUERY_STATEMENT, StatementType.QUERY.name(), costTime));
    }
  }

  @Override
  public Response insertTablet(
      InsertTabletRequest insertTabletRequest, SecurityContext securityContext)
      throws NotFoundException {
    Long queryId = null;
    long startTime = System.nanoTime();
    InsertTabletStatement insertTabletStatement = null;
    Throwable t = null;
    try {
      RequestValidationHandler.validateInsertTabletRequest(insertTabletRequest);
      insertTabletStatement =
          StatementConstructionHandler.constructInsertTabletStatement(insertTabletRequest);
      IClientSession clientSession = SESSION_MANAGER.getCurrSession();
      clientSession.setDatabaseName(insertTabletRequest.getDatabase());
      clientSession.setSqlDialect(SqlDialect.TABLE);
      queryId = SESSION_MANAGER.requestQueryId();
      Metadata metadata = LocalExecutionPlanner.getInstance().metadata;

      SqlParser relationSqlParser = new SqlParser();
      ExecutionResult result =
          COORDINATOR.executeForTableModel(
              insertTabletStatement,
              relationSqlParser,
              clientSession,
              queryId,
              SESSION_MANAGER.getSessionInfo(SESSION_MANAGER.getCurrSession()),
              "",
              metadata,
              config.getQueryTimeoutThreshold());

      return responseGenerateHelper(result);
    } catch (Exception e) {
      t = e;
      return Response.status(ExceptionHandler.getHttpStatus(e))
          .entity(
              ExceptionHandler.tryCatchException(
                  e,
                  insertTabletRequest == null
                      ? null
                      : RestRequestLogUtils.describeInsertTablet(
                          insertTabletRequest.getDatabase() + "." + insertTabletRequest.getTable(),
                          insertTabletRequest.getColumnNames(),
                          insertTabletRequest.getTimestamps()),
                  RestRequestLogUtils.getQueryIdForLog(queryId)))
          .build();
    } finally {
      long costTime = System.nanoTime() - startTime;
      Optional.ofNullable(insertTabletStatement)
          .ifPresent(
              s ->
                  CommonUtils.addStatementExecutionLatency(
                      OperationType.INSERT_TABLET, s.getType().name(), costTime));
      if (queryId != null) {
        COORDINATOR.cleanupQueryExecution(queryId, t);
      }
    }
  }

  @Override
  public Response executeNonQueryStatement(SQL sql, SecurityContext securityContext)
      throws NotFoundException {
    SqlParser relationSqlParser = new SqlParser();
    Long queryId = null;
    Statement statement = null;
    Throwable t = null;
    try {
      IClientSession clientSession = SESSION_MANAGER.getCurrSession();
      statement = createStatement(sql, clientSession, relationSqlParser);
      Response resp = validateStatement(statement, false);
      if (resp != null) {
        return resp;
      }

      if (statement instanceof Insert) {
        return executeQueryInternal(sql, statement, clientSession, relationSqlParser);
      }

      queryId = SESSION_MANAGER.requestQueryId();
      Metadata metadata = LocalExecutionPlanner.getInstance().metadata;
      ExecutionResult result =
          COORDINATOR.executeForTableModel(
              statement,
              relationSqlParser,
              clientSession,
              queryId,
              SESSION_MANAGER.getSessionInfo(SESSION_MANAGER.getCurrSession()),
              sql.getSql(),
              metadata,
              config.getQueryTimeoutThreshold(),
              false);
      if (result.status.code != TSStatusCode.SUCCESS_STATUS.getStatusCode()
          && result.status.code != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
        return Response.ok()
            .entity(
                new ExecutionStatus()
                    .code(result.status.getCode())
                    .message(result.status.getMessage()))
            .build();
      }
      return responseGenerateHelper(result);
    } catch (Exception e) {
      t = e;
      return Response.status(ExceptionHandler.getHttpStatus(e))
          .entity(
              ExceptionHandler.tryCatchException(
                  e,
                  sql == null ? null : sql.getSql(),
                  RestRequestLogUtils.getQueryIdForLog(queryId)))
          .build();
    } finally {
      if (queryId != null) {
        COORDINATOR.cleanupQueryExecution(queryId, t);
      }
    }
  }

  private Response responseGenerateHelper(ExecutionResult result) {
    if (result.status.code == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        || result.status.code == TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
      return Response.ok()
          .entity(
              new ExecutionStatus()
                  .code(TSStatusCode.SUCCESS_STATUS.getStatusCode())
                  .message(TSStatusCode.SUCCESS_STATUS.name()))
          .build();
    } else if (result.status.code == TSStatusCode.MULTIPLE_ERROR.getStatusCode()) {
      List<TSStatus> subStatus = result.status.getSubStatus();
      StringBuilder errMsg = new StringBuilder();
      for (TSStatus status : subStatus) {
        if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()
            && status.getCode() != TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
          errMsg.append(status.getMessage()).append("; ");
        }
      }
      return Response.ok()
          .entity(
              new ExecutionStatus()
                  .code(TSStatusCode.MULTIPLE_ERROR.getStatusCode())
                  .message(errMsg.toString()))
          .build();
    } else {
      return Response.ok()
          .entity(
              new ExecutionStatus()
                  .code(result.status.getCode())
                  .message(result.status.getMessage()))
          .build();
    }
  }

  private Statement createStatement(
      SQL sql, IClientSession clientSession, SqlParser relationSqlParser) {
    RequestValidationHandler.validateSQL(sql);
    if (sql.getDatabase() != null && !sql.getDatabase().isEmpty()) {
      clientSession.setDatabaseName(sql.getDatabase());
    }

    clientSession.setSqlDialect(SqlDialect.TABLE);
    return relationSqlParser.createStatement(
        sql.getSql(), clientSession.getZoneId(), clientSession);
  }

  private Response validateStatement(Statement statement, boolean userQuery) {
    if (statement == null) {
      return Response.ok()
          .entity(
              new org.apache.iotdb.rest.protocol.model.ExecutionStatus()
                  .code(TSStatusCode.SQL_PARSE_ERROR.getStatusCode())
                  .message(RestMessages.EXCEPTION_THIS_OPERATION_TYPE_IS_NOT_SUPPORTED_DD44BACE))
          .build();
    }
    boolean isQueryStmt = ExecuteStatementHandler.validateStatement(statement);

    if (userQuery == isQueryStmt) {
      return Response.ok()
          .entity(
              new org.apache.iotdb.rest.protocol.model.ExecutionStatus()
                  .code(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode())
                  .message(TSStatusCode.EXECUTE_STATEMENT_ERROR.name()))
          .build();
    }
    return null;
  }
}
