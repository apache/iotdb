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

package org.apache.iotdb.db.protocol.rest.handler;

import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.execution.IQueryExecution;

import java.util.List;
import java.util.function.Function;

/**
 * Builds the context (SQL statement or request summary, and queryId) attached to REST failure logs,
 * so that a failed REST request can be correlated with the offending SQL in the same way as
 * requests served by {@code ClientRPCServiceImpl}.
 */
public class RestRequestLogUtils {

  private RestRequestLogUtils() {}

  /**
   * Builds the message used to log a failed REST request.
   *
   * @param statusCode the status code returned to the client
   * @param requestContent the SQL statement or a concise request summary, may be null
   * @param queryId the queryId of the request, may be null if none has been allocated
   * @param reason the failure reason
   * @return the log message; only {@code reason} if neither request content nor queryId is known
   */
  public static String buildFailureMessage(
      int statusCode, String requestContent, String queryId, String reason) {
    if (requestContent == null && queryId == null) {
      return reason;
    }
    String content = requestContent == null ? "" : requestContent;
    if (queryId == null) {
      return String.format(
          DataNodeQueryMessages.LOG_STATUS_CODE_ARG_REST_REQUEST_ARG_FAILED_BECAUSE_ARG_AF21F9FC,
          statusCode,
          content,
          reason);
    }
    return String.format(
        DataNodeQueryMessages
            .LOG_STATUS_CODE_ARG_QUERYID_ARG_REST_REQUEST_ARG_FAILED_BECAUSE_ARG_63CE846C,
        statusCode,
        queryId,
        content,
        reason);
  }

  /**
   * Resolves the queryId to print in REST failure logs, i.e. the global queryId of the registered
   * query execution, which is also used as thread name, in {@code Coordinator} logs and in {@code
   * SHOW QUERIES}.
   *
   * <p>Returns null if the execution is not registered in {@code Coordinator} (e.g. writes, DDL, or
   * failures during analysis), so that the queryId is left out of the log. The numeric queryId
   * requested from {@code SessionManager} is never used as a fallback: it is a session-local
   * counter that does not appear in any other log, so it cannot be correlated with anything.
   *
   * @param queryId the numeric queryId requested from {@code SessionManager}, may be null
   * @return the global queryId for logging, or null if it is unknown
   */
  public static String getQueryIdForLog(Long queryId) {
    if (queryId == null) {
      return null;
    }
    return getQueryIdForLog(queryId, Coordinator.getInstance()::getQueryExecution);
  }

  @TestOnly
  static String getQueryIdForLog(
      Long queryId, Function<Long, IQueryExecution> queryExecutionGetter) {
    if (queryId == null) {
      return null;
    }
    IQueryExecution queryExecution = queryExecutionGetter.apply(queryId);
    return queryExecution != null ? queryExecution.getQueryId() : null;
  }

  /** Summarizes an insertTablet request without its values, e.g. for failure logs. */
  public static String describeInsertTablet(String target, List<?> columns, List<?> timestamps) {
    return "insertTablet(target="
        + target
        + ", columnCount="
        + sizeOf(columns)
        + ", rowCount="
        + sizeOf(timestamps)
        + ")";
  }

  /** Summarizes an insertRecords request without its values, e.g. for failure logs. */
  public static String describeInsertRecords(List<String> devices, List<?> timestamps) {
    String firstDevice = devices == null || devices.isEmpty() ? null : devices.get(0);
    return "insertRecords(firstDevice=" + firstDevice + ", rowCount=" + sizeOf(timestamps) + ")";
  }

  private static int sizeOf(List<?> list) {
    return list == null ? 0 : list.size();
  }
}
