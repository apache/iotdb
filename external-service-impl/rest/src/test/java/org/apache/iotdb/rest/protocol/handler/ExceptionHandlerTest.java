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

import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.rest.i18n.RestMessages;
import org.apache.iotdb.rpc.TSStatusCode;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.antlr.v4.runtime.misc.ParseCancellationException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Collection;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

@RunWith(Parameterized.class)
public class ExceptionHandlerTest {
  @Parameterized.Parameters(name = "REST v{0}")
  public static Collection<Object[]> versions() {
    return Arrays.asList(new Object[][] {{1}, {2}});
  }

  private final int version;

  public ExceptionHandlerTest(int version) {
    this.version = version;
  }

  @Test
  public void testParseAndSemanticErrorsDoNotLogStackTraces() {
    assertException(
        new ParseCancellationException("invalid SQL"), TSStatusCode.SQL_PARSE_ERROR, Level.INFO);
    assertException(
        new SemanticException("invalid query"), TSStatusCode.SEMANTIC_ERROR, Level.INFO);
  }

  @Test
  public void testExpectedStatusCodesDoNotLogStackTraces() {
    for (TSStatusCode code :
        new TSStatusCode[] {
          TSStatusCode.SQL_PARSE_ERROR,
          TSStatusCode.SEMANTIC_ERROR,
          TSStatusCode.NO_PERMISSION,
          TSStatusCode.ILLEGAL_PATH,
          TSStatusCode.NUMERIC_VALUE_OUT_OF_RANGE,
          TSStatusCode.DIVISION_BY_ZERO,
          TSStatusCode.DATE_OUT_OF_RANGE,
          TSStatusCode.UDF_LOAD_CLASS_ERROR,
          TSStatusCode.PLAN_FAILED_NETWORK_PARTITION,
          TSStatusCode.SYNC_CONNECTION_ERROR,
          TSStatusCode.CANNOT_FETCH_FI_STATE,
          TSStatusCode.TEMPLATE_INCOMPATIBLE,
          TSStatusCode.PATH_ALREADY_EXIST,
          TSStatusCode.PIPE_NOT_EXIST_ERROR,
          TSStatusCode.QUERY_TIMEOUT,
          TSStatusCode.LBAC_ACCESS_DENIED,
          TSStatusCode.INVALID_LABEL_VALUE,
          TSStatusCode.TABLE_NOT_EXISTS,
          TSStatusCode.TABLE_ALREADY_EXISTS,
          TSStatusCode.COLUMN_NOT_EXISTS,
          TSStatusCode.COLUMN_ALREADY_EXISTS,
          TSStatusCode.NO_AVAILABLE_REPLICA,
          TSStatusCode.QUERY_EXECUTION_MEMORY_NOT_ENOUGH,
          TSStatusCode.EXECUTE_UDF_ERROR,
          TSStatusCode.CANNOT_READ_TSFILE,
          TSStatusCode.COPY_TO_WRITE_ERROR,
          TSStatusCode.METADATA_LEASE_FENCED,
          TSStatusCode.METADATA_LEASE_FENCED_RETRY_REQUIRED
        }) {
      assertException(
          new IoTDBException("expected failure", code.getStatusCode()), code, Level.INFO);
    }
  }

  @Test
  public void testUnexpectedErrorsKeepStackTraces() {
    assertException(
        new NullPointerException("unexpected failure"),
        TSStatusCode.INTERNAL_SERVER_ERROR,
        Level.WARN);
    assertException(
        new IoTDBException("query failure", TSStatusCode.QUERY_PROCESS_ERROR.getStatusCode()),
        TSStatusCode.QUERY_PROCESS_ERROR,
        Level.WARN);
  }

  @Test
  public void testStorageEngineNotReadyIsNotLogged() {
    assertException(
        new IoTDBException("not ready", TSStatusCode.STORAGE_ENGINE_NOT_READY.getStatusCode()),
        TSStatusCode.STORAGE_ENGINE_NOT_READY,
        null);
  }

  @Test
  public void testFailureLogContainsRequestContentAndQueryId() {
    String sql = "select s1 from root.sg.d1";
    String queryId = "20261219_102348_00012_1";
    IoTDBException unexpected =
        new IoTDBException("query failure", TSStatusCode.QUERY_PROCESS_ERROR.getStatusCode());
    assertException(
        unexpected,
        TSStatusCode.QUERY_PROCESS_ERROR,
        Level.WARN,
        sql,
        queryId,
        String.format(
            RestMessages
                .LOG_STATUS_CODE_ARG_QUERYID_ARG_REST_REQUEST_ARG_FAILED_BECAUSE_ARG_63CE846C,
            TSStatusCode.QUERY_PROCESS_ERROR.getStatusCode(),
            queryId,
            sql,
            unexpected.getMessage()));

    IoTDBException expected =
        new IoTDBException(
            "not enough memory", TSStatusCode.QUERY_EXECUTION_MEMORY_NOT_ENOUGH.getStatusCode());
    assertException(
        expected,
        TSStatusCode.QUERY_EXECUTION_MEMORY_NOT_ENOUGH,
        Level.INFO,
        sql,
        queryId,
        String.format(
            RestMessages
                .LOG_STATUS_CODE_ARG_QUERYID_ARG_REST_REQUEST_ARG_FAILED_BECAUSE_ARG_63CE846C,
            TSStatusCode.QUERY_EXECUTION_MEMORY_NOT_ENOUGH.getStatusCode(),
            queryId,
            sql,
            expected.getMessage()));
  }

  @Test
  public void testFailureLogWithoutQueryIdContainsRequestContent() {
    String sql = "select s1 from";
    ParseCancellationException exception = new ParseCancellationException("invalid SQL");
    assertException(
        exception,
        TSStatusCode.SQL_PARSE_ERROR,
        Level.INFO,
        sql,
        null,
        String.format(
            RestMessages.LOG_STATUS_CODE_ARG_REST_REQUEST_ARG_FAILED_BECAUSE_ARG_AF21F9FC,
            TSStatusCode.SQL_PARSE_ERROR.getStatusCode(),
            sql,
            exception.getMessage()));
  }

  private void assertException(Exception exception, TSStatusCode code, Level expectedLevel) {
    assertException(exception, code, expectedLevel, null, null, exception.getMessage());
  }

  private void assertException(
      Exception exception,
      TSStatusCode code,
      Level expectedLevel,
      String requestContent,
      String queryId,
      String expectedLogMessage) {
    Logger logger =
        (Logger)
            LoggerFactory.getLogger(
                version == 1
                    ? org.apache.iotdb.rest.protocol.v1.handler.ExceptionHandler.class
                    : org.apache.iotdb.rest.protocol.v2.handler.ExceptionHandler.class);
    Level originalLevel = logger.getLevel();
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    logger.setLevel(Level.INFO);
    try {
      if (version == 1) {
        org.apache.iotdb.rest.protocol.v1.model.ExecutionStatus response =
            org.apache.iotdb.rest.protocol.v1.handler.ExceptionHandler.tryCatchException(
                exception, requestContent, queryId);
        assertEquals(code.getStatusCode(), response.getCode().intValue());
        assertEquals(exception.getMessage(), response.getMessage());
      } else {
        org.apache.iotdb.rest.protocol.model.ExecutionStatus response =
            org.apache.iotdb.rest.protocol.v2.handler.ExceptionHandler.tryCatchException(
                exception, requestContent, queryId);
        assertEquals(code.getStatusCode(), response.getCode().intValue());
        assertEquals(exception.getMessage(), response.getMessage());
      }
      assertEquals(expectedLevel == null ? 0 : 1, appender.list.size());
      if (expectedLevel != null) {
        ILoggingEvent event = appender.list.get(0);
        assertEquals(expectedLevel, event.getLevel());
        assertEquals(expectedLogMessage, event.getFormattedMessage());
        if (expectedLevel == Level.INFO) {
          assertNull(event.getThrowableProxy());
        } else {
          assertNotNull(event.getThrowableProxy());
          assertEquals(exception.getClass().getName(), event.getThrowableProxy().getClassName());
        }
      }
    } finally {
      logger.detachAppender(appender);
      logger.setLevel(originalLevel);
      appender.stop();
    }
  }
}
