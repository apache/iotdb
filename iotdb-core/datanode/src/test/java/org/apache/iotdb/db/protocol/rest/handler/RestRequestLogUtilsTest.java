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

import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.plan.execution.IQueryExecution;

import org.junit.Test;

import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

public class RestRequestLogUtilsTest {

  private static final String GLOBAL_QUERY_ID = "20261219_102348_00012_1";

  @Test
  public void testGetQueryIdForLogReturnsGlobalQueryIdOfRegisteredExecution() {
    AtomicReference<Long> requestedQueryId = new AtomicReference<>();
    assertEquals(
        GLOBAL_QUERY_ID,
        RestRequestLogUtils.getQueryIdForLog(
            12L,
            queryId -> {
              requestedQueryId.set(queryId);
              return queryExecutionWithId(GLOBAL_QUERY_ID);
            }));
    assertEquals(Long.valueOf(12L), requestedQueryId.get());
  }

  @Test
  public void testGetQueryIdForLogDoesNotFallBackToLocalQueryId() {
    // e.g. writes, DDL or analysis failures, whose executions are not registered in Coordinator
    assertNull(RestRequestLogUtils.getQueryIdForLog(12L, queryId -> null));
  }

  @Test
  public void testGetQueryIdForLogWithoutAllocatedQueryId() {
    assertNull(RestRequestLogUtils.getQueryIdForLog(null));
    assertNull(
        RestRequestLogUtils.getQueryIdForLog(
            null, queryId -> queryExecutionWithId(GLOBAL_QUERY_ID)));
  }

  @Test
  public void testBuildFailureMessage() {
    assertEquals("reason", RestRequestLogUtils.buildFailureMessage(301, null, null, "reason"));
    assertEquals(
        String.format(
            DataNodeQueryMessages.LOG_STATUS_CODE_ARG_REST_REQUEST_ARG_FAILED_BECAUSE_ARG_AF21F9FC,
            301,
            "select s1 from root.sg.d1",
            "reason"),
        RestRequestLogUtils.buildFailureMessage(301, "select s1 from root.sg.d1", null, "reason"));
    assertEquals(
        String.format(
            DataNodeQueryMessages
                .LOG_STATUS_CODE_ARG_QUERYID_ARG_REST_REQUEST_ARG_FAILED_BECAUSE_ARG_63CE846C,
            301,
            GLOBAL_QUERY_ID,
            "",
            "reason"),
        RestRequestLogUtils.buildFailureMessage(301, null, GLOBAL_QUERY_ID, "reason"));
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

  private static IQueryExecution queryExecutionWithId(String globalQueryId) {
    return (IQueryExecution)
        Proxy.newProxyInstance(
            IQueryExecution.class.getClassLoader(),
            new Class<?>[] {IQueryExecution.class},
            (proxy, method, args) -> {
              if ("getQueryId".equals(method.getName())) {
                return globalQueryId;
              }
              throw new UnsupportedOperationException(method.getName());
            });
  }
}
