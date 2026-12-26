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

package org.apache.iotdb.db.utils;

import org.apache.iotdb.calc.exception.QueryProcessException;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.QuerySchemaFetchFailedException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.utils.ErrorHandlingCommonUtils;
import org.apache.iotdb.commons.utils.RegexUtils;
import org.apache.iotdb.db.exception.BatchProcessException;
import org.apache.iotdb.db.exception.DatabaseNotReadyException;
import org.apache.iotdb.db.exception.QueryInBatchStatementException;
import org.apache.iotdb.db.exception.query.QueryTimeoutRuntimeException;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;
import org.apache.iotdb.db.protocol.thrift.OperationType;
import org.apache.iotdb.db.queryengine.plan.planner.exceptions.ReplicaSetUnreachableException;
import org.apache.iotdb.db.queryengine.plan.planner.exceptions.RootFIPlacementException;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.antlr.v4.runtime.misc.ParseCancellationException;
import org.apache.tsfile.exception.TsFileRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.ExecutionException;

import static org.apache.iotdb.commons.utils.StatusUtils.needRetry;
import static org.apache.iotdb.db.protocol.thrift.OperationType.DISPATCH_FRAGMENT_INSTANCE;

public class ErrorHandlingUtils {

  private ErrorHandlingUtils() {}

  private static final Logger LOGGER = LoggerFactory.getLogger(ErrorHandlingUtils.class);

  private static final String INFO_PARSING_SQL_ERROR =
      DataNodeMiscMessages.MESSAGE_ERROR_OCCURRED_WHILE_PARSING_SQL_TO_PHYSICAL_PLAN_COLON_5C9F2C59;
  private static final String INFO_QUERY_PROCESS_ERROR =
      DataNodeMiscMessages.MESSAGE_ERROR_OCCURRED_IN_READ_PROCESS_COLON_CD184195;
  private static final String INFO_NOT_ALLOWED_IN_BATCH_ERROR =
      DataNodeMiscMessages.MESSAGE_THE_READ_STATEMENT_IS_NOT_ALLOWED_IN_BATCH_COLON_D6A3D5EB;

  private static final String ERROR_OPERATION_LOG = DataNodeMiscMessages.ERROR_OPERATION_LOG;
  private static final String EXCEPTION_PATTERN =
      DataNodeMiscMessages
          .MESSAGE_LEFT_BRACKET_ARG_RIGHT_BRACKET_EXCEPTION_OCCURRED_COLON_ARG_FAILED_DOT_909D8FFA;

  public static TSStatus onNpeOrUnexpectedException(
      Exception e, String operation, TSStatusCode statusCode) {
    String message = String.format(EXCEPTION_PATTERN, statusCode, operation);
    if (e instanceof IOException || e instanceof NullPointerException) {
      LOGGER.error(ERROR_OPERATION_LOG, statusCode, operation, e);
    } else {
      LOGGER.warn(ERROR_OPERATION_LOG, statusCode, operation, e);
    }
    if (e instanceof SemanticException) {
      Throwable rootCause = ErrorHandlingCommonUtils.getRootCause(e);
      if (e.getCause() instanceof IoTDBException) {
        return RpcUtils.getStatus(
            ((IoTDBException) e.getCause()).getErrorCode(), rootCause.getMessage());
      }
      return RpcUtils.getStatus(TSStatusCode.SEMANTIC_ERROR, rootCause.getMessage());
    }
    TSStatus status = RpcUtils.getStatus(statusCode, message + e.getMessage());
    status.setNeedRetry(needRetry(status));
    return status;
  }

  public static TSStatus onNpeOrUnexpectedException(
      Exception e, OperationType operation, TSStatusCode statusCode) {
    return onNpeOrUnexpectedException(e, operation.getName(), statusCode);
  }

  public static TSStatus onThriftFrameOversizeException(Throwable t) {
    TSStatus status =
        new TSStatus(TSStatusCode.THRIFT_FRAME_OVERSIZE.getStatusCode()).setNeedRetry(false);
    String message =
        String.format(EXCEPTION_PATTERN, status, DISPATCH_FRAGMENT_INSTANCE)
            + ErrorHandlingCommonUtils.getRootCause(t).getMessage();
    LOGGER.warn(message);
    return status.setMessage(message);
  }

  public static TSStatus onQueryException(Exception e, String operation, TSStatusCode statusCode) {
    TSStatus status = tryCatchQueryException(e);
    if (status != null) {
      String message =
          String.format(
              DataNodeMiscMessages
                  .EXCEPTION_STATUS_CODE_ARG_QUERY_STATEMENT_ARG_FAILED_BECAUSE_ARG_3BC781BF,
              status.getCode(),
              operation,
              status.getMessage());
      logQueryException(LOGGER, message, status.getCode(), e);
      status.setNeedRetry(needRetry(status));
      return status;
    } else {
      return onNpeOrUnexpectedException(e, operation, statusCode);
    }
  }

  /** Logs expected query errors without stack traces and retains traces for unexpected errors. */
  public static void logQueryException(Logger logger, String message, int statusCode, Exception e) {
    // ignore logging sg not ready exception
    if (statusCode == TSStatusCode.STORAGE_ENGINE_NOT_READY.getStatusCode()) {
      return;
    }
    if (statusCode == TSStatusCode.SQL_PARSE_ERROR.getStatusCode()
        || statusCode == TSStatusCode.SEMANTIC_ERROR.getStatusCode()
        || statusCode == TSStatusCode.NO_PERMISSION.getStatusCode()
        || (statusCode >= TSStatusCode.LBAC_ACCESS_DENIED.getStatusCode()
            && statusCode <= TSStatusCode.INVALID_LABEL_VALUE.getStatusCode())
        || statusCode == TSStatusCode.ILLEGAL_PATH.getStatusCode()
        || statusCode == TSStatusCode.NUMERIC_VALUE_OUT_OF_RANGE.getStatusCode()
        || statusCode == TSStatusCode.DIVISION_BY_ZERO.getStatusCode()
        || statusCode == TSStatusCode.DATE_OUT_OF_RANGE.getStatusCode()
        || statusCode == TSStatusCode.TABLE_NOT_EXISTS.getStatusCode()
        || statusCode == TSStatusCode.TABLE_ALREADY_EXISTS.getStatusCode()
        || statusCode == TSStatusCode.COLUMN_NOT_EXISTS.getStatusCode()
        || statusCode == TSStatusCode.COLUMN_ALREADY_EXISTS.getStatusCode()
        || statusCode == TSStatusCode.UDF_LOAD_CLASS_ERROR.getStatusCode()
        || statusCode == TSStatusCode.PLAN_FAILED_NETWORK_PARTITION.getStatusCode()
        || statusCode == TSStatusCode.SYNC_CONNECTION_ERROR.getStatusCode()
        || statusCode == TSStatusCode.NO_AVAILABLE_REPLICA.getStatusCode()
        || statusCode == TSStatusCode.CANNOT_FETCH_FI_STATE.getStatusCode()
        || statusCode == TSStatusCode.QUERY_EXECUTION_MEMORY_NOT_ENOUGH.getStatusCode()
        || statusCode == TSStatusCode.EXECUTE_UDF_ERROR.getStatusCode()
        || statusCode == TSStatusCode.TEMPLATE_INCOMPATIBLE.getStatusCode()
        || statusCode == TSStatusCode.PATH_ALREADY_EXIST.getStatusCode()
        || statusCode == TSStatusCode.PIPE_NOT_EXIST_ERROR.getStatusCode()
        || statusCode == TSStatusCode.QUERY_TIMEOUT.getStatusCode()
        || statusCode == TSStatusCode.CANNOT_READ_TSFILE.getStatusCode()
        || statusCode == TSStatusCode.COPY_TO_WRITE_ERROR.getStatusCode()
        || statusCode == TSStatusCode.METADATA_LEASE_FENCED.getStatusCode()
        || statusCode == TSStatusCode.METADATA_LEASE_FENCED_RETRY_REQUIRED.getStatusCode()) {
      logger.info(message);
    } else {
      logger.warn(message, e);
    }
  }

  public static TSStatus onQueryException(Exception e, String operation) {
    return onQueryException(e, operation, TSStatusCode.INTERNAL_SERVER_ERROR);
  }

  public static TSStatus onQueryException(Exception e, OperationType operation) {
    return onQueryException(e, operation.getName());
  }

  private static TSStatus tryCatchQueryException(Exception e) {
    Throwable rootCause = ErrorHandlingCommonUtils.getRootCause(e);
    // ignore logging sg not ready exception
    if (rootCause instanceof DatabaseNotReadyException) {
      return RpcUtils.getStatus(TSStatusCode.STORAGE_ENGINE_NOT_READY, rootCause.getMessage());
    }

    Throwable t = e instanceof ExecutionException ? e.getCause() : e;
    if (t instanceof QueryTimeoutRuntimeException) {
      return RpcUtils.getStatus(TSStatusCode.QUERY_TIMEOUT, rootCause.getMessage());
    } else if (t instanceof ParseCancellationException) {
      return RpcUtils.getStatus(
          TSStatusCode.SQL_PARSE_ERROR, INFO_PARSING_SQL_ERROR + rootCause.getMessage());
    } else if (t instanceof QueryProcessException) {
      return RpcUtils.getStatus(
          TSStatusCode.QUERY_PROCESS_ERROR, INFO_QUERY_PROCESS_ERROR + rootCause.getMessage());
    } else if (t instanceof QueryInBatchStatementException) {
      return RpcUtils.getStatus(
          TSStatusCode.QUERY_NOT_ALLOWED, INFO_NOT_ALLOWED_IN_BATCH_ERROR + rootCause.getMessage());
    } else if (t instanceof RootFIPlacementException
        || t instanceof ReplicaSetUnreachableException
        || (t instanceof QuerySchemaFetchFailedException
            && ((QuerySchemaFetchFailedException) t).getErrorCode()
                != TSStatusCode.QUERY_EXECUTION_MEMORY_NOT_ENOUGH.getStatusCode())) {
      return RpcUtils.getStatus(TSStatusCode.PLAN_FAILED_NETWORK_PARTITION, rootCause.getMessage());
    } else if (t instanceof IoTDBException) {
      return Objects.nonNull(((IoTDBException) t).getStatus())
          ? ((IoTDBException) t).getStatus()
          : RpcUtils.getStatus(((IoTDBException) t).getErrorCode(), rootCause.getMessage());
    } else if (t instanceof TsFileRuntimeException) {
      return RpcUtils.getStatus(TSStatusCode.TSFILE_PROCESSOR_ERROR, rootCause.getMessage());
    } else if (t instanceof SemanticException) {
      if (t.getCause() instanceof IoTDBException) {
        return RpcUtils.getStatus(
            ((IoTDBException) t.getCause()).getErrorCode(), rootCause.getMessage());
      }
      // A SemanticException is reported as SEMANTIC_ERROR whatever code it carries, except
      // TABLE_IN_PRE_DELETE, which the client needs in order to tell a table that is being deleted
      // from an ordinary semantic error.
      if (((SemanticException) t).getErrorCode()
          == TSStatusCode.TABLE_IN_PRE_DELETE.getStatusCode()) {
        return RpcUtils.getStatus(TSStatusCode.TABLE_IN_PRE_DELETE, rootCause.getMessage());
      }
      return RpcUtils.getStatus(TSStatusCode.SEMANTIC_ERROR, rootCause.getMessage());
    } else if (t instanceof IoTDBRuntimeException) {
      return Objects.nonNull(((IoTDBRuntimeException) t).getStatus())
          ? ((IoTDBRuntimeException) t).getStatus()
          : RpcUtils.getStatus(((IoTDBRuntimeException) t).getErrorCode(), t.getMessage());
    }

    if (t instanceof RuntimeException && rootCause instanceof IoTDBException) {
      return RpcUtils.getStatus(
          ((IoTDBException) rootCause).getErrorCode(), rootCause.getMessage());
    }

    if (RegexUtils.isPatternAccessThresholdExceeded(rootCause)) {
      return RpcUtils.getStatus(TSStatusCode.SEMANTIC_ERROR, rootCause.getMessage());
    }

    return null;
  }

  public static TSStatus onNonQueryException(Exception e, String operation) {
    TSStatus status = tryCatchNonQueryException(e);
    if (status != null) {
      status.setNeedRetry(needRetry(status));
      return status;
    } else {
      return onNpeOrUnexpectedException(e, operation, TSStatusCode.INTERNAL_SERVER_ERROR);
    }
  }

  public static TSStatus onNonQueryException(Exception e, OperationType operation) {
    return onNonQueryException(e, operation.getName());
  }

  private static TSStatus tryCatchNonQueryException(Exception e) {
    String message =
        DataNodeMiscMessages.EXCEPTION_EXCEPTION_OCCURRED_WHILE_PROCESSING_NON_READ_2EEBCBDC;
    if (e instanceof BatchProcessException) {
      BatchProcessException batchException = (BatchProcessException) e;
      // ignore logging sg not ready exception
      for (TSStatus status : batchException.getFailingStatus()) {
        if (status.getCode() == TSStatusCode.STORAGE_ENGINE_NOT_READY.getStatusCode()) {
          return RpcUtils.getStatus(Arrays.asList(batchException.getFailingStatus()));
        }
      }
      LOGGER.warn(message, e);
      return RpcUtils.getStatus(Arrays.asList(batchException.getFailingStatus()));
    } else if (e instanceof IoTDBException) {
      Throwable rootCause = ErrorHandlingCommonUtils.getRootCause(e);
      // ignore logging sg not ready exception
      if (!(rootCause instanceof DatabaseNotReadyException)) {
        LOGGER.warn(message, e);
      }
      return RpcUtils.getStatus(((IoTDBException) e).getErrorCode(), rootCause.getMessage());
    }
    return null;
  }

  public static TSStatus onIoTDBException(Exception e, String operation, int errorCode) {
    TSStatusCode statusCode = TSStatusCode.representOf(errorCode);
    String message =
        String.format(
            DataNodeMiscMessages.EXCEPTION_ARG_EXCEPTION_OCCURRED_ARG_FAILED_ARG_16CE5428,
            statusCode,
            operation,
            e.getMessage());
    LOGGER.warn(ERROR_OPERATION_LOG, statusCode, operation, e);
    TSStatus status = RpcUtils.getStatus(errorCode, message);
    status.setNeedRetry(needRetry(status));
    return status;
  }

  public static TSStatus onIoTDBException(Exception e, OperationType operation, int errorCode) {
    return onIoTDBException(e, operation.getName(), errorCode);
  }
}
