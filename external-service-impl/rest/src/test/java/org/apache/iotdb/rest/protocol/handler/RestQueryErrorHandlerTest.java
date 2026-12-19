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
import org.apache.iotdb.rpc.TSStatusCode;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class RestQueryErrorHandlerTest {
  private final Logger logger = (Logger) LoggerFactory.getLogger(RestQueryErrorHandler.class);
  private final ListAppender<ILoggingEvent> appender = new ListAppender<>();
  private Level previous;

  @Before
  public void setUp() {
    previous = logger.getLevel();
    appender.start();
    logger.addAppender(appender);
    logger.setLevel(Level.INFO);
  }

  @After
  public void tearDown() {
    logger.detachAppender(appender);
    logger.setLevel(previous);
    appender.stop();
  }

  @Test
  public void testSuccessfulStatusAndRedirection() {
    for (TSStatusCode code :
        new TSStatusCode[] {TSStatusCode.SUCCESS_STATUS, TSStatusCode.REDIRECTION_RECOMMEND}) {
      assertNull(
          RestQueryErrorHandler.logFailedStatus(
              new TSStatus(code.getStatusCode()), 1L, "insertRecords"));
    }
    assertTrue(appender.list.isEmpty());
  }

  @Test
  public void testFailedStatusReturnsCauseForCleanup() {
    int code = TSStatusCode.QUERY_TIMEOUT.getStatusCode();
    TSStatus status = new TSStatus(code).setMessage("timed out");
    IoTDBException failure = RestQueryErrorHandler.logFailedStatus(status, 7L, "FAST_LAST_QUERY");
    assertNotNull(failure);
    assertEquals(code, failure.getErrorCode());
    assertEquals("timed out", failure.getMessage());
    assertEquals(1, appender.list.size());
    ILoggingEvent event = appender.list.get(0);
    assertEquals(Level.INFO, event.getLevel());
    assertNull(event.getThrowableProxy());
    String message = event.getFormattedMessage();
    assertTrue(message.contains("FAST_LAST_QUERY"));
    assertTrue(message.contains("queryId=7"));
    assertTrue(message.contains("timed out"));
  }

  @Test
  public void testRequestIsBoundedAndSingleLine() {
    String request = "select s1\nfrom root.sg.d1\r\nwhere s1 in (" + "1,".repeat(600) + "99887766)";
    RestQueryErrorHandler.logFailedStatus(
        new TSStatus(TSStatusCode.SQL_PARSE_ERROR.getStatusCode()).setMessage("invalid SQL"),
        8L,
        request);
    assertEquals(1, appender.list.size());
    String message = appender.list.get(0).getFormattedMessage();
    assertTrue(message.contains("select s1 from root.sg.d1"));
    assertFalse(message.contains("\n"));
    assertFalse(message.contains("\r"));
    assertFalse(message.contains("99887766)"));
    assertTrue(message.contains("invalid SQL"));
  }

  @Test
  public void testWriteStatusDetailsAreKeptForCleanupOnly() {
    String reason = "type mismatch for sample_value";
    for (String request :
        new String[] {
          "insertTablet",
          "insertRecords",
          "INSERT INTO root.sg.d1(time,s1) VALUES (1,'sample_value')",
          "ALTER USER u SET PASSWORD 'sample_value'"
        }) {
      TSStatus status =
          new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode()).setMessage(reason);
      IoTDBException failure = RestQueryErrorHandler.logFailedStatus(status, 9L, request);
      assertEquals(reason, status.getMessage());
      assertEquals(reason, failure.getMessage());
    }
    assertEquals(4, appender.list.size());
    assertTrue(appender.list.get(0).getFormattedMessage().contains("insertTablet"));
    assertTrue(appender.list.get(1).getFormattedMessage().contains("insertRecords"));
    for (ILoggingEvent event : appender.list) {
      assertTrue(event.getFormattedMessage().contains("queryId=9"));
      assertFalse(event.getFormattedMessage().contains("sample_value"));
      assertNull(event.getThrowableProxy());
    }
  }

  @Test
  public void testSensitiveStatementsDoNotAddCredentialsOrValues() {
    for (String request :
        new String[] {
          "CREATE USER alice 'private_data'",
          "alter user alice set password 'private_data'",
          "insert into root.sg.d1(time,s1) values (1,'private_data')"
        }) {
      RestQueryErrorHandler.logFailedStatus(
          new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode()).setMessage("failed"),
          5L,
          request);
    }
    assertEquals(3, appender.list.size());
    for (ILoggingEvent event : appender.list) {
      assertFalse(event.getFormattedMessage().contains("private_data"));
      assertTrue(event.getFormattedMessage().contains("queryId=5"));
      assertNull(event.getThrowableProxy());
    }
  }
}
