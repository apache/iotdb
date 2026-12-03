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

package org.apache.iotdb.db.queryengine.plan.parser;

import org.apache.iotdb.db.queryengine.plan.statement.Statement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.ShowCreateContinuousQueryStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.ShowCreateFunctionStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.ShowCreateTriggerStatement;

import org.junit.Test;

import java.time.ZoneId;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class ShowCreateMetadataStatementTest {

  @Test
  public void testParseShowCreateFunction() {
    Statement statement =
        StatementGenerator.createStatement("SHOW CREATE FUNCTION `my-function`", ZoneId.of("UTC"));

    assertTrue(statement instanceof ShowCreateFunctionStatement);
    assertEquals("my-function", ((ShowCreateFunctionStatement) statement).getFunctionName());
  }

  @Test
  public void testParseShowCreateTrigger() {
    Statement statement =
        StatementGenerator.createStatement("SHOW CREATE TRIGGER `my-trigger`", ZoneId.of("UTC"));

    assertTrue(statement instanceof ShowCreateTriggerStatement);
    assertEquals("my-trigger", ((ShowCreateTriggerStatement) statement).getTriggerName());
  }

  @Test
  public void testParseShowCreateContinuousQueryAliases() {
    Statement cqStatement =
        StatementGenerator.createStatement("SHOW CREATE CQ cq1", ZoneId.of("UTC"));
    Statement continuousQueryStatement =
        StatementGenerator.createStatement("SHOW CREATE CONTINUOUS QUERY cq2", ZoneId.of("UTC"));

    assertTrue(cqStatement instanceof ShowCreateContinuousQueryStatement);
    assertEquals("cq1", ((ShowCreateContinuousQueryStatement) cqStatement).getCqId());
    assertTrue(continuousQueryStatement instanceof ShowCreateContinuousQueryStatement);
    assertEquals("cq2", ((ShowCreateContinuousQueryStatement) continuousQueryStatement).getCqId());
  }
}
