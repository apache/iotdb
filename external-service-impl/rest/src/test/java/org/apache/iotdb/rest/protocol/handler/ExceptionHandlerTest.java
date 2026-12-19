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
import static org.junit.Assert.assertTrue;

@RunWith(Parameterized.class)
public class ExceptionHandlerTest {
  @Parameterized.Parameters(name = "REST {0}")
  public static Collection<Object[]> versions() {
    return Arrays.asList(new Object[][] {{"v1"}, {"v2"}, {"table/v1"}});
  }

  private final String version;

  public ExceptionHandlerTest(String version) {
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
  public void testQueryContextStaysInLog() {
    assertException(
        new ParseCancellationException("invalid SQL"),
        TSStatusCode.SQL_PARSE_ERROR,
        Level.INFO,
        null,
        "select from root.sg");
    assertException(
        new IoTDBException("fetch failed", TSStatusCode.QUERY_PROCESS_ERROR.getStatusCode()),
        TSStatusCode.QUERY_PROCESS_ERROR,
        Level.WARN,
        42L,
        "select s1 from root.sg.d1");
  }

  private void assertException(Exception exception, TSStatusCode code, Level expectedLevel) {
    assertException(exception, code, expectedLevel, null, null);
  }

  private void assertException(
      Exception exception, TSStatusCode code, Level expectedLevel, Long queryId, String request) {
    Logger logger =
        (Logger)
            LoggerFactory.getLogger(
                switch (version) {
                  case "v1" -> org.apache.iotdb.rest.protocol.v1.handler.ExceptionHandler.class;
                  case "v2" -> org.apache.iotdb.rest.protocol.v2.handler.ExceptionHandler.class;
                  default -> org.apache.iotdb.rest.protocol.table.v1.handler.ExceptionHandler.class;
                });
    Level originalLevel = logger.getLevel();
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    logger.setLevel(Level.INFO);
    try {
      if ("v1".equals(version)) {
        org.apache.iotdb.rest.protocol.v1.model.ExecutionStatus response =
            request == null
                ? org.apache.iotdb.rest.protocol.v1.handler.ExceptionHandler.tryCatchException(
                    exception)
                : org.apache.iotdb.rest.protocol.v1.handler.ExceptionHandler.tryCatchException(
                    exception, queryId, request);
        assertEquals(code.getStatusCode(), response.getCode().intValue());
        assertEquals(exception.getMessage(), response.getMessage());
      } else {
        org.apache.iotdb.rest.protocol.model.ExecutionStatus response;
        if ("v2".equals(version)) {
          response =
              request == null
                  ? org.apache.iotdb.rest.protocol.v2.handler.ExceptionHandler.tryCatchException(
                      exception)
                  : org.apache.iotdb.rest.protocol.v2.handler.ExceptionHandler.tryCatchException(
                      exception, queryId, request);
        } else {
          response =
              request == null
                  ? org.apache.iotdb.rest.protocol.table.v1.handler.ExceptionHandler
                      .tryCatchException(exception)
                  : org.apache.iotdb.rest.protocol.table.v1.handler.ExceptionHandler
                      .tryCatchException(exception, queryId, request);
        }
        assertEquals(code.getStatusCode(), response.getCode().intValue());
        assertEquals(exception.getMessage(), response.getMessage());
      }
      assertEquals(expectedLevel == null ? 0 : 1, appender.list.size());
      if (expectedLevel != null) {
        ILoggingEvent event = appender.list.get(0);
        assertEquals(expectedLevel, event.getLevel());
        String message = event.getFormattedMessage();
        if (request == null) {
          assertEquals(exception.getMessage(), message);
        } else {
          assertTrue(message.contains("statusCode=" + code.getStatusCode()));
          assertTrue(message.contains("queryId=" + (queryId == null ? "-" : queryId)));
          assertTrue(message.contains(request));
          assertTrue(message.contains(exception.getMessage()));
        }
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
