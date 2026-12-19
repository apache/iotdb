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

package org.apache.iotdb.rest.protocol.handler;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.db.protocol.thrift.OperationType;
import org.apache.iotdb.db.utils.ErrorHandlingUtils;
import org.apache.iotdb.rest.i18n.RestMessages;
import org.apache.iotdb.rpc.TSStatusCode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.regex.Pattern;

public final class RestQueryErrorHandler {
  private static final Logger LOGGER = LoggerFactory.getLogger(RestQueryErrorHandler.class);
  private static final int MAX_REQUEST_LENGTH = 1024;
  private static final Pattern SENSITIVE_SQL =
      Pattern.compile(
          "(?i)\\b(?:user|password|token|secret|access_key|secret_key|insert|values)\\b");

  private RestQueryErrorHandler() {}

  public static void logException(
      Logger logger, Exception e, int code, Long queryId, String request) {
    String message =
        queryId == null && request == null
            ? e.getMessage()
            : formatFailure(code, queryId, request, e.getMessage());
    ErrorHandlingUtils.logQueryException(logger, message, code, e);
  }

  /** A failed execution can return a status without throwing. Keep its cause for query cleanup. */
  public static IoTDBException logFailedStatus(TSStatus status, Long queryId, String request) {
    int code = status.getCode();
    if (code == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        || code == TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()) {
      return null;
    }
    ErrorHandlingUtils.logQueryException(
        LOGGER, formatFailure(code, queryId, request, status.getMessage()), code, null);
    return new IoTDBException(status.getMessage(), code);
  }

  private static String formatFailure(int code, Long queryId, String request, String reason) {
    String summary = singleLine(request);
    boolean sensitive = SENSITIVE_SQL.matcher(summary).find();
    // A failed write can include the rejected data in the status message.
    boolean write =
        OperationType.INSERT_RECORDS.getName().equals(request)
            || OperationType.INSERT_TABLET.getName().equals(request);
    return String.format(
        RestMessages.LOG_REST_REQUEST_FAILED_STATUSCODE_ARG_QUERYID_ARG_REQUEST_ARG_ARG_D912A323,
        code,
        queryId == null ? "-" : queryId,
        sensitive ? "..." : summary,
        sensitive || write ? "..." : singleLine(reason));
  }

  private static String singleLine(String value) {
    if (value == null) {
      return "-";
    }
    String summary =
        value.length() > MAX_REQUEST_LENGTH
            ? value.substring(0, MAX_REQUEST_LENGTH) + "..."
            : value;
    return summary.replace('\n', ' ').replace('\r', ' ');
  }
}
