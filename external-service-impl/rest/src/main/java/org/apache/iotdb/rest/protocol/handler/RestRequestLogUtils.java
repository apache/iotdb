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

package org.apache.iotdb.rest.protocol.handler;

import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.execution.IQueryExecution;
import org.apache.iotdb.rest.i18n.RestMessages;

import java.util.List;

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
          RestMessages.LOG_STATUS_CODE_ARG_REST_REQUEST_ARG_FAILED_BECAUSE_ARG_AF21F9FC,
          statusCode,
          content,
          reason);
    }
    return String.format(
        RestMessages.LOG_STATUS_CODE_ARG_QUERYID_ARG_REST_REQUEST_ARG_FAILED_BECAUSE_ARG_63CE846C,
        statusCode,
        queryId,
        content,
        reason);
  }

  /**
   * Resolves the queryId to print in REST failure logs. The global queryId of the query execution
   * (the one used as thread name and in {@code Coordinator} logs) is preferred when the execution
   * is still registered; otherwise the internal numeric id is used.
   *
   * @param queryId the internal numeric queryId requested from {@code SessionManager}, may be null
   * @return the queryId for logging, or null if no queryId has been allocated
   */
  public static String getQueryIdForLog(Long queryId) {
    if (queryId == null) {
      return null;
    }
    IQueryExecution queryExecution = Coordinator.getInstance().getQueryExecution(queryId);
    return queryExecution != null ? queryExecution.getQueryId() : String.valueOf(queryId);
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
