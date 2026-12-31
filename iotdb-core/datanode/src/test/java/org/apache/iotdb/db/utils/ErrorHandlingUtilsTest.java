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
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.i18n.UtilMessages;
import org.apache.iotdb.db.exception.DatabaseNotReadyException;
import org.apache.iotdb.db.exception.metadata.PathNotExistException;
import org.apache.iotdb.db.protocol.thrift.OperationType;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;

import java.io.IOException;

import static org.apache.iotdb.db.utils.ErrorHandlingUtils.onIoTDBException;
import static org.apache.iotdb.db.utils.ErrorHandlingUtils.onNonQueryException;
import static org.apache.iotdb.db.utils.ErrorHandlingUtils.onNpeOrUnexpectedException;
import static org.apache.iotdb.db.utils.ErrorHandlingUtils.onQueryException;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class ErrorHandlingUtilsTest {

  @Test
  public void onNpeOrUnexpectedExceptionTest() {
    TSStatus status =
        onNpeOrUnexpectedException(
            new IOException("test-IOException"),
            OperationType.EXECUTE_STATEMENT,
            TSStatusCode.EXECUTE_STATEMENT_ERROR);
    assertEquals(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode(), status.getCode());

    status =
        onNpeOrUnexpectedException(
            new NullPointerException("test-NullPointerException"),
            OperationType.EXECUTE_STATEMENT,
            TSStatusCode.EXECUTE_STATEMENT_ERROR);
    assertEquals(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode(), status.getCode());

    status =
        onNpeOrUnexpectedException(
            new RuntimeException("test-RuntimeException"),
            OperationType.EXECUTE_STATEMENT,
            TSStatusCode.EXECUTE_STATEMENT_ERROR);
    assertEquals(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode(), status.getCode());
  }

  @Test
  public void onQueryExceptionTest() {
    TSStatus status =
        onQueryException(
            new DatabaseNotReadyException("test-DatabaseNotReadyException", 0),
            OperationType.EXECUTE_STATEMENT);
    assertEquals(TSStatusCode.STORAGE_ENGINE_NOT_READY.getStatusCode(), status.getCode());

    status =
        onQueryException(
            new SemanticException("test-SemanticException"), OperationType.EXECUTE_STATEMENT);
    assertEquals(TSStatusCode.SEMANTIC_ERROR.getStatusCode(), status.getCode());

    CommonConfig config = CommonDescriptor.getInstance().getConfig();
    boolean originalRetry = config.isRetryForUnknownErrors();
    NodeStatus originalStatus = config.getNodeStatus();
    try {
      config.setNodeStatus(NodeStatus.Running);
      config.setRetryForUnknownErrors(true);

      status =
          onQueryException(
              new IllegalStateException(
                  UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728),
              OperationType.EXECUTE_STATEMENT);
      assertEquals(TSStatusCode.SEMANTIC_ERROR.getStatusCode(), status.getCode());
      assertFalse(status.isNeedRetry());

      status =
          onQueryException(
              new IoTDBRuntimeException(
                  UtilMessages.EXCEPTION_PATTERN_ACCESS_THRESHOLD_EXCEEDED_8C31F728,
                  TSStatusCode.EXECUTE_UDF_ERROR.getStatusCode(),
                  true),
              OperationType.EXECUTE_STATEMENT);
      assertEquals(TSStatusCode.EXECUTE_UDF_ERROR.getStatusCode(), status.getCode());
      assertFalse(status.isNeedRetry());
    } finally {
      config.setRetryForUnknownErrors(originalRetry);
      config.setNodeStatus(originalStatus);
    }
  }

  @Test
  public void onNonQueryExceptionTest() {
    TSStatus status =
        onNonQueryException(
            new PathNotExistException("test-PathNotExistException"),
            OperationType.EXECUTE_STATEMENT);
    assertEquals(TSStatusCode.PATH_NOT_EXIST.getStatusCode(), status.getCode());
  }

  @Test
  public void onIoTDBExceptionTest() {
    TSStatus status =
        onIoTDBException(
            new QueryProcessException("test-QueryProcessException"),
            OperationType.EXECUTE_STATEMENT,
            TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
    assertEquals(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode(), status.getCode());
  }
}
