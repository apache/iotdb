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

package org.apache.iotdb.db.queryengine.plan.execution.config.metadata;

import org.apache.iotdb.common.rpc.thrift.Model;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.agent.plugin.meta.PipePluginMeta;
import org.apache.iotdb.commons.trigger.TriggerInformation;
import org.apache.iotdb.commons.udf.UDFInformation;
import org.apache.iotdb.db.queryengine.plan.parser.StatementGenerator;
import org.apache.iotdb.db.queryengine.plan.statement.Statement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.CreateFunctionStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.CreateTriggerStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.pipe.CreatePipePluginStatement;
import org.apache.iotdb.trigger.api.enums.FailureStrategy;
import org.apache.iotdb.trigger.api.enums.TriggerEvent;

import org.junit.Test;

import java.time.ZoneId;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class ShowCreateMetadataTaskTest {

  @Test
  public void testShowCreateFunctionQuotesForEachModel() {
    UDFInformation udfInformation =
        new UDFInformation(
            "my-function", "org.example.MyFunction", null, true, "my-function.jar", null);

    assertEquals(
        "CREATE FUNCTION `MY-FUNCTION` AS 'org.example.MyFunction' USING URI "
            + "'file:///opt/iotdb/udf/install/my-function.jar'",
        ShowCreateFunctionTask.getShowCreateFunctionSQL(
            udfInformation, Model.TREE, "file:///opt/iotdb/udf/install/my-function.jar"));
    assertEquals(
        "CREATE FUNCTION \"MY-FUNCTION\" AS 'org.example.MyFunction' USING URI "
            + "'file:///opt/iotdb/udf/install/my-function.jar'",
        ShowCreateFunctionTask.getShowCreateFunctionSQL(
            udfInformation, Model.TABLE, "file:///opt/iotdb/udf/install/my-function.jar"));
  }

  @Test
  public void testShowCreateTriggerIncludesSortedAttributesAndStoredJar() throws Exception {
    Map<String, String> attributes = new HashMap<>();
    attributes.put("z", "last");
    attributes.put("a", "first'value");
    attributes.put("UserName", "sample-user");
    attributes.put("Password", "sample-password");
    attributes.put("encrypted_password", "sample-encrypted-password");
    attributes.put("ssl.key-store-pwd", "sample-keystore-password");
    TriggerInformation triggerInformation =
        new TriggerInformation(
            new PartialPath("root.sg.d1.s1"),
            "my-trigger",
            "org.example.MyTrigger",
            true,
            "my-trigger.jar",
            attributes,
            TriggerEvent.AFTER_INSERT,
            null,
            false,
            null,
            FailureStrategy.OPTIMISTIC,
            "md5");

    assertEquals(
        "CREATE STATELESS TRIGGER `my-trigger` AFTER INSERT ON root.`sg`.`d1`.`s1` AS "
            + "'org.example.MyTrigger' USING URI "
            + "'file:///opt/iotdb/trigger/install/my-trigger.jar' WITH "
            + "(`Password`='******', `UserName`='******', `a`='first''value', "
            + "`encrypted_password`='******', `ssl.key-store-pwd`='******', `z`='last')",
        ShowCreateTriggerTask.getShowCreateTriggerSQL(
            triggerInformation, "file:///opt/iotdb/trigger/install/my-trigger.jar"));
  }

  @Test
  public void testShowCreatePipePluginOmitsURIAndCanBeParsed() throws Exception {
    PipePluginMeta pipePluginMeta =
        new PipePluginMeta("my-plugin", "org.example.MyPlugin", false, "my-plugin.jar", "md5");

    String treeSQL =
        ShowCreatePipePluginTask.getShowCreatePipePluginSQL(pipePluginMeta, Model.TREE);
    String tableSQL =
        ShowCreatePipePluginTask.getShowCreatePipePluginSQL(pipePluginMeta, Model.TABLE);

    assertEquals("CREATE PIPEPLUGIN `MY-PLUGIN` AS 'org.example.MyPlugin'", treeSQL);
    assertEquals("CREATE PIPEPLUGIN \"MY-PLUGIN\" AS 'org.example.MyPlugin'", tableSQL);

    Statement statement = StatementGenerator.createStatement(treeSQL, ZoneId.of("UTC"));
    assertTrue(statement instanceof CreatePipePluginStatement);
    assertNull(((CreatePipePluginStatement) statement).getUriString());
  }

  @Test
  public void testShowCreatePipePluginPreservesRemoteURI() {
    PipePluginMeta pipePluginMeta =
        new PipePluginMeta(
            "my-plugin",
            "org.example.MyPlugin",
            false,
            "my-plugin.jar",
            "md5",
            null,
            "https://example.com/my-plugin.jar");

    assertEquals(
        "CREATE PIPEPLUGIN `MY-PLUGIN` AS 'org.example.MyPlugin' USING URI "
            + "'https://example.com/my-plugin.jar'",
        ShowCreatePipePluginTask.getShowCreatePipePluginSQL(pipePluginMeta, Model.TREE));
    assertEquals(
        "CREATE PIPEPLUGIN \"MY-PLUGIN\" AS 'org.example.MyPlugin' USING URI "
            + "'https://example.com/my-plugin.jar'",
        ShowCreatePipePluginTask.getShowCreatePipePluginSQL(pipePluginMeta, Model.TABLE));
  }

  @Test
  public void testShowCreateFunctionAndTriggerSQLCanBeParsed() throws Exception {
    UDFInformation udfInformation =
        new UDFInformation("my-function", "org.example.MyFunction", null, true, "my.jar", null);
    String functionSQL =
        ShowCreateFunctionTask.getShowCreateFunctionSQL(
            udfInformation, Model.TREE, "file:///opt/iotdb/udf/install/my.jar");
    Statement functionStatement = StatementGenerator.createStatement(functionSQL, ZoneId.of("UTC"));
    assertTrue(functionStatement instanceof CreateFunctionStatement);

    Map<String, String> attributes = new HashMap<>();
    attributes.put("a", "first'value");
    PartialPath pathPattern = new PartialPath("root.`sg.a`.**");
    TriggerInformation triggerInformation =
        new TriggerInformation(
            pathPattern,
            "my-trigger",
            "org.example.MyTrigger",
            true,
            "my-trigger.jar",
            attributes,
            TriggerEvent.AFTER_INSERT,
            null,
            false,
            null,
            FailureStrategy.OPTIMISTIC,
            "md5");
    String triggerSQL =
        ShowCreateTriggerTask.getShowCreateTriggerSQL(
            triggerInformation, "file:///opt/iotdb/trigger/install/my-trigger.jar");
    Statement triggerStatement = StatementGenerator.createStatement(triggerSQL, ZoneId.of("UTC"));
    assertTrue(triggerStatement instanceof CreateTriggerStatement);
    assertArrayEquals(
        pathPattern.getNodes(),
        ((CreateTriggerStatement) triggerStatement).getPathPattern().getNodes());
    assertEquals(
        "first'value", ((CreateTriggerStatement) triggerStatement).getAttributes().get("a"));
  }

  @Test
  public void testShowCreateTriggerPreservesPartialWildcardPathPattern() throws Exception {
    PartialPath pathPattern = new PartialPath("root.sg.d*");
    TriggerInformation triggerInformation =
        new TriggerInformation(
            pathPattern,
            "my-trigger",
            "org.example.MyTrigger",
            true,
            "my-trigger.jar",
            new HashMap<>(),
            TriggerEvent.AFTER_INSERT,
            null,
            false,
            null,
            FailureStrategy.OPTIMISTIC,
            "md5");
    String triggerSQL =
        ShowCreateTriggerTask.getShowCreateTriggerSQL(
            triggerInformation, "file:///opt/iotdb/trigger/install/my-trigger.jar");

    assertTrue(triggerSQL.contains(" ON root.`sg`.d* AS "));
    Statement triggerStatement = StatementGenerator.createStatement(triggerSQL, ZoneId.of("UTC"));
    assertTrue(triggerStatement instanceof CreateTriggerStatement);
    assertArrayEquals(
        pathPattern.getNodes(),
        ((CreateTriggerStatement) triggerStatement).getPathPattern().getNodes());
  }

  @Test
  public void testShowCreateContinuousQueryKeepsOriginalSql() {
    String sql = "CREATE CQ cq1 BEGIN SELECT s1 INTO t1 FROM root.sg END";

    assertEquals(sql, ShowCreateContinuousQueryTask.getShowCreateContinuousQuerySQL(sql));
  }
}
