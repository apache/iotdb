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

package org.apache.iotdb.db.queryengine.plan.execution.config;

import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.SessionInfo;
import org.apache.iotdb.db.queryengine.plan.statement.StatementType;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.pipe.AlterPipeStatement;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;

import org.junit.Assert;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ConfigTaskVisitorTest {

  @Test
  public void testEmptyExtractorAlterDoesNotRebindSourceAuthentication() {
    final AlterPipeStatement statement = new AlterPipeStatement(StatementType.ALTER_PIPE);
    statement.setPipeName("pipe");
    statement.setExtractorAttributes(new HashMap<>());

    new ConfigTaskVisitor().visitAlterPipe(statement, createContext());

    Assert.assertTrue(statement.getExtractorAttributes().isEmpty());
  }

  @Test
  public void testPartialSourceAlterDoesNotReplaceStoredAuthenticationBeforeConfigNodeMerge() {
    final AlterPipeStatement statement = new AlterPipeStatement(StatementType.ALTER_PIPE);
    statement.setPipeName("pipe");
    statement.setExtractorAttributes(
        new HashMap<>(Map.of(PipeSourceConstant.SOURCE_PATH_KEY, "root.sg.**")));

    new ConfigTaskVisitor().visitAlterPipe(statement, createContext());

    Assert.assertEquals(
        Map.of(PipeSourceConstant.SOURCE_PATH_KEY, "root.sg.**"),
        statement.getExtractorAttributes());
    Assert.assertEquals(-1L, statement.getAlteringUserId());
    Assert.assertEquals("pipeOperator", statement.getAlteringUserName());
    Assert.assertEquals("client-host", statement.getAlteringCliHostname());
  }

  @Test
  public void testPartialSourceAlterRebindsInjectedIdentityToCurrentUser() {
    final Map<String, String> storedAttributes = new HashMap<>();
    storedAttributes.put(PipeSourceConstant.EXTRACTOR_IOTDB_USERNAME_KEY, "pipeCreator");
    storedAttributes.put(PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY, "old-secret");
    storedAttributes.put(PipeSourceConstant.SOURCE_PATH_KEY, "root.old.**");

    final Map<String, String> alterAttributes = new HashMap<>();
    alterAttributes.put(PipeSourceConstant.SOURCE_PATH_KEY, "root.sg.**");

    ConfigTaskVisitor.bindSourceAuthenticationToUser(
        alterAttributes, "pipeOperator", "client-host");
    new PipeParameters(storedAttributes)
        .addOrReplaceEquivalentAttributes(new PipeParameters(alterAttributes));

    final PipeParameters parameters = new PipeParameters(storedAttributes);
    Assert.assertEquals(
        "pipeOperator",
        parameters.getStringByKeys(
            PipeSourceConstant.EXTRACTOR_IOTDB_USER_KEY,
            PipeSourceConstant.SOURCE_IOTDB_USER_KEY,
            PipeSourceConstant.EXTRACTOR_IOTDB_USERNAME_KEY,
            PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY));
    Assert.assertEquals(
        "",
        parameters.getStringByKeys(
            PipeSourceConstant.EXTRACTOR_IOTDB_PASSWORD_KEY,
            PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY));
    Assert.assertTrue(
        parameters.getBooleanOrDefault(SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY, false));
    Assert.assertEquals(
        "root.sg.**", parameters.getStringByKeys(PipeSourceConstant.SOURCE_PATH_KEY));
  }

  @Test
  public void testExplicitSourceCredentialChangeReplacesStoredAliases() {
    final Map<String, String> storedAttributes = new HashMap<>();
    storedAttributes.put(PipeSourceConstant.EXTRACTOR_IOTDB_USER_KEY, "pipeCreator");
    storedAttributes.put(PipeSourceConstant.EXTRACTOR_IOTDB_USERNAME_KEY, "pipeCreator");
    storedAttributes.put(PipeSourceConstant.EXTRACTOR_IOTDB_PASSWORD_KEY, "old-secret");

    final Map<String, String> alterAttributes = new HashMap<>();
    ConfigTaskVisitor.bindExplicitSourceAuthentication(
        alterAttributes, "newSourceUser", "new-secret", "client-host");
    new PipeParameters(storedAttributes)
        .addOrReplaceEquivalentAttributes(new PipeParameters(alterAttributes));

    final PipeParameters parameters = new PipeParameters(storedAttributes);
    Assert.assertEquals(
        "newSourceUser",
        parameters.getStringByKeys(
            PipeSourceConstant.EXTRACTOR_IOTDB_USER_KEY,
            PipeSourceConstant.SOURCE_IOTDB_USER_KEY,
            PipeSourceConstant.EXTRACTOR_IOTDB_USERNAME_KEY,
            PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY));
    Assert.assertEquals(
        "new-secret",
        parameters.getStringByKeys(
            PipeSourceConstant.EXTRACTOR_IOTDB_PASSWORD_KEY,
            PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY));
    Assert.assertFalse(
        parameters.getBooleanOrDefault(SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY, true));
  }

  private MPPQueryContext createContext() {
    final MPPQueryContext context = mock(MPPQueryContext.class);
    final SessionInfo session = mock(SessionInfo.class);
    when(session.getUserName()).thenReturn("pipeOperator");
    when(context.getSession()).thenReturn(session);
    when(context.getClientHostName()).thenReturn("client-host");
    return context;
  }
}
