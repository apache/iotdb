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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.db.queryengine.plan.relational.sql;

import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.protocol.session.InternalClientSession;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.Analysis;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.AnalyzerTest;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowCreateContinuousQuery;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowCreateTrigger;
import org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser;
import org.apache.iotdb.db.queryengine.plan.relational.sql.util.DataNodeSqlFormatter;

import org.junit.Before;
import org.junit.Test;

import java.time.ZoneId;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

public class ShowCreateTreeMetadataTest {

  private SqlParser sqlParser;
  private IClientSession clientSession;

  @Before
  public void setUp() {
    sqlParser = new SqlParser();
    clientSession = new InternalClientSession("testClient");
  }

  @Test
  public void testShowCreateTrigger() {
    assertRoundTrip(
        "show create trigger \"Trigger-\"\"1\"",
        new ShowCreateTrigger("Trigger-\"1"),
        "SHOW CREATE TRIGGER \"Trigger-\"\"1\"");
  }

  @Test
  public void testShowCreateContinuousQueryAliases() {
    assertRoundTrip(
        "SHOW CREATE CQ MyCq", new ShowCreateContinuousQuery("MyCq"), "SHOW CREATE CQ \"MyCq\"");
    assertRoundTrip(
        "show create continuous query \"My-CQ\"",
        new ShowCreateContinuousQuery("My-CQ"),
        "SHOW CREATE CQ \"My-CQ\"");
  }

  @Test
  public void testNonReservedKeywords() {
    for (String name :
        new String[] {"trigger", "TrIgGeR", "cq", "CQ", "continuous", "Continuous"}) {
      parse("CREATE DATABASE " + name);
      parse("CREATE TABLE " + name + " (" + name + " INT32 FIELD)");
      parse("SELECT " + name + " AS " + name + " FROM " + name + "." + name);
    }
  }

  private Statement parse(String sql) {
    return sqlParser.createStatement(sql, ZoneId.systemDefault(), clientSession);
  }

  private void assertRoundTrip(String sql, Statement expected, String formatted) {
    final Statement statement = parse(sql);
    assertEquals(expected, statement);
    assertEquals(formatted, DataNodeSqlFormatter.formatDataNodeSql(statement));
    assertEquals(statement, parse(formatted));
    final Analysis analysis =
        AnalyzerTest.analyzeSQL(
            sql,
            TestUtils.TEST_MATADATA,
            new MPPQueryContext(
                sql, new QueryId("show_create_metadata_test"), TestUtils.SESSION_INFO, null, null));
    assertNotNull(analysis);
  }
}
