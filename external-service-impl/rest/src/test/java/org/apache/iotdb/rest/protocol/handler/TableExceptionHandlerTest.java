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
import org.apache.iotdb.rest.i18n.RestMessages;
import org.apache.iotdb.rest.protocol.model.ExecutionStatus;
import org.apache.iotdb.rest.protocol.table.v1.handler.ExceptionHandler;
import org.apache.iotdb.rpc.TSStatusCode;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

public class TableExceptionHandlerTest {

  private static final String SQL = "select * from table1";
  private static final String QUERY_ID = "20261219_102348_00012_1";

  @Test
  public void testExpectedErrorLogsRequestContextWithoutStackTrace() {
    IllegalArgumentException exception = new IllegalArgumentException("invalid SQL");
    assertException(
        exception,
        TSStatusCode.SQL_PARSE_ERROR,
        Level.INFO,
        SQL,
        null,
        String.format(
            RestMessages.LOG_STATUS_CODE_ARG_REST_REQUEST_ARG_FAILED_BECAUSE_ARG_AF21F9FC,
            TSStatusCode.SQL_PARSE_ERROR.getStatusCode(),
            SQL,
            exception.getMessage()));
  }

  @Test
  public void testUnexpectedErrorLogsRequestContextAndQueryIdWithStackTrace() {
    IoTDBException exception =
        new IoTDBException("query failure", TSStatusCode.QUERY_PROCESS_ERROR.getStatusCode());
    assertException(
        exception,
        TSStatusCode.QUERY_PROCESS_ERROR,
        Level.WARN,
        SQL,
        QUERY_ID,
        String.format(
            RestMessages
                .LOG_STATUS_CODE_ARG_QUERYID_ARG_REST_REQUEST_ARG_FAILED_BECAUSE_ARG_63CE846C,
            TSStatusCode.QUERY_PROCESS_ERROR.getStatusCode(),
            QUERY_ID,
            SQL,
            exception.getMessage()));
  }

  @Test
  public void testStorageEngineNotReadyIsNotLogged() {
    assertException(
        new IoTDBException("not ready", TSStatusCode.STORAGE_ENGINE_NOT_READY.getStatusCode()),
        TSStatusCode.STORAGE_ENGINE_NOT_READY,
        null,
        SQL,
        QUERY_ID,
        null);
  }

  @Test
  public void testDescribeInsertRequests() {
    assertEquals(
        "insertTablet(target=db1.table1, columnCount=2, rowCount=3)",
        RestRequestLogUtils.describeInsertTablet(
            "db1.table1", Arrays.asList("tag1", "s1"), Arrays.asList(1L, 2L, 3L)));
    assertEquals(
        "insertTablet(target=root.sg.d1, columnCount=0, rowCount=0)",
        RestRequestLogUtils.describeInsertTablet("root.sg.d1", null, null));
    assertEquals(
        "insertRecords(firstDevice=root.sg.d1, rowCount=2)",
        RestRequestLogUtils.describeInsertRecords(
            Arrays.asList("root.sg.d1", "root.sg.d2"), Arrays.asList(1L, 2L)));
    assertEquals(
        "insertRecords(firstDevice=null, rowCount=0)",
        RestRequestLogUtils.describeInsertRecords(Collections.emptyList(), null));
  }

  private void assertException(
      Exception exception,
      TSStatusCode code,
      Level expectedLevel,
      String requestContent,
      String queryId,
      String expectedLogMessage) {
    Logger logger = (Logger) LoggerFactory.getLogger(ExceptionHandler.class);
    Level originalLevel = logger.getLevel();
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    logger.setLevel(Level.INFO);
    try {
      ExecutionStatus response =
          ExceptionHandler.tryCatchException(exception, requestContent, queryId);
      assertEquals(code.getStatusCode(), response.getCode().intValue());
      assertEquals(exception.getMessage(), response.getMessage());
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
