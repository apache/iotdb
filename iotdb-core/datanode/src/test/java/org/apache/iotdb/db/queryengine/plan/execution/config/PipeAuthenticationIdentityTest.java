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

import org.apache.iotdb.commons.audit.UserEntity;
import org.apache.iotdb.commons.pipe.agent.plugin.PipePluginAgent;
import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.plan.statement.StatementType;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.pipe.AlterPipeStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.pipe.CreatePipeStatement;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@RunWith(PowerMockRunner.class)
@PrepareForTest(AuthorityChecker.class)
public class PipeAuthenticationIdentityTest {

  @Test
  public void testModifiedCredentialsReplaceInjectedSuperUserId() {
    mockStatic(AuthorityChecker.class);
    when(AuthorityChecker.getUserId("thulab")).thenReturn(Optional.of(10001L));

    final Map<String, String> sourceAttributes = new HashMap<>();
    TableConfigTaskVisitor.checkAndEnrichSourceUser(
        "pipe", sourceAttributes, new UserEntity(0L, "root", "host"), false);

    final Map<String, String> sourceChanges = new HashMap<>();
    sourceChanges.put("username", "thulab");
    sourceChanges.put("password", "password");
    TableConfigTaskVisitor.markSourceAuthenticationAsExplicitIfNecessary(sourceChanges);
    new PipeParameters(sourceAttributes)
        .addOrReplaceEquivalentAttributes(new PipeParameters(sourceChanges));

    final Map<String, String> sinkAttributes = new HashMap<>();
    sinkAttributes.put(PipeSinkConstant.SINK_KEY, "write-back-sink");
    TableConfigTaskVisitor.checkAndEnrichSinkUser(
        "pipe", sinkAttributes, new UserEntity(0L, "root", "host"), false);

    final Map<String, String> sinkChanges = new HashMap<>();
    sinkChanges.put(PipeSinkConstant.CONNECTOR_IOTDB_USER_KEY, "thulab");
    sinkChanges.put(PipeSinkConstant.CONNECTOR_IOTDB_PASSWORD_KEY, "password");
    TableConfigTaskVisitor.markSinkAuthenticationAsExplicitIfNecessary(sinkChanges);
    new PipeParameters(sinkAttributes)
        .addOrReplaceEquivalentAttributes(new PipeParameters(sinkChanges));

    assertEquals("10001", sourceAttributes.get(PipeSourceConstant.SOURCE_IOTDB_USER_ID));
    assertEquals(
        Boolean.FALSE.toString(),
        sourceAttributes.get(SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY));
    assertEquals("10001", sinkAttributes.get(PipeSinkConstant.SINK_IOTDB_USER_ID));
    assertEquals(
        Boolean.FALSE.toString(),
        sinkAttributes.get(SystemConstant.SINK_AUTHENTICATION_INJECTED_KEY));
  }

  @Test
  public void testExplicitCredentialsUseTheirOwnUserIdOnCreateAndReplace() {
    mockStatic(AuthorityChecker.class);
    when(AuthorityChecker.getUserId("thulab")).thenReturn(Optional.of(10001L));

    for (final boolean isAlter : new boolean[] {false, true}) {
      final Map<String, String> sourceAttributes = new HashMap<>();
      sourceAttributes.put(PipeSourceConstant.EXTRACTOR_IOTDB_USER_KEY, "thulab");
      sourceAttributes.put(PipeSourceConstant.EXTRACTOR_IOTDB_PASSWORD_KEY, "password");
      TableConfigTaskVisitor.checkAndEnrichSourceUser(
          "pipe", sourceAttributes, new UserEntity(0L, "root", "host"), isAlter);

      final Map<String, String> sinkAttributes = new HashMap<>();
      sinkAttributes.put(PipeSinkConstant.SINK_KEY, "write-back-sink");
      sinkAttributes.put(PipeSinkConstant.SINK_IOTDB_USERNAME_KEY, "thulab");
      sinkAttributes.put(PipeSinkConstant.SINK_IOTDB_PASSWORD_KEY, "password");
      TableConfigTaskVisitor.checkAndEnrichSinkUser(
          "pipe", sinkAttributes, new UserEntity(0L, "root", "host"), isAlter);

      assertEquals("10001", sourceAttributes.get(PipeSourceConstant.SOURCE_IOTDB_USER_ID));
      assertEquals("10001", sinkAttributes.get(PipeSinkConstant.SINK_IOTDB_USER_ID));
    }
  }

  @Test
  public void testUserIdAliasesAreReplacedDuringAuthenticationEnrichment() {
    mockStatic(AuthorityChecker.class);
    when(AuthorityChecker.getUserId("thulab")).thenReturn(Optional.of(10001L));

    for (final String userIdKey :
        List.of(
            PipeSourceConstant.EXTRACTOR_IOTDB_USER_ID,
            PipeSourceConstant.SOURCE_IOTDB_USER_ID,
            "user-id")) {
      final Map<String, String> sourceAttributes = new HashMap<>();
      sourceAttributes.put(userIdKey, "0");
      sourceAttributes.put(PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY, "thulab");
      sourceAttributes.put(PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY, "password");
      TableConfigTaskVisitor.checkAndEnrichSourceUser(
          "pipe", sourceAttributes, new UserEntity(0L, "root", "host"), false);
      assertSingleUserIdAttribute(sourceAttributes, PipeSourceConstant.SOURCE_IOTDB_USER_ID);

      final Map<String, String> sourceChanges = new HashMap<>();
      sourceChanges.put(userIdKey, "0");
      sourceChanges.put(PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY, "thulab");
      sourceChanges.put(PipeSourceConstant.SOURCE_IOTDB_PASSWORD_KEY, "password");
      TableConfigTaskVisitor.markSourceAuthenticationAsExplicitIfNecessary(sourceChanges);
      assertSingleUserIdAttribute(sourceChanges, PipeSourceConstant.SOURCE_IOTDB_USER_ID);
    }

    for (final String userIdKey :
        List.of(
            PipeSinkConstant.CONNECTOR_IOTDB_USER_ID,
            PipeSinkConstant.SINK_IOTDB_USER_ID,
            "user-id")) {
      final Map<String, String> sinkAttributes = new HashMap<>();
      sinkAttributes.put(
          PipeSinkConstant.SINK_KEY, BuiltinPipePlugin.WRITE_BACK_SINK.getPipePluginName());
      sinkAttributes.put(userIdKey, "0");
      sinkAttributes.put(PipeSinkConstant.SINK_IOTDB_USERNAME_KEY, "thulab");
      sinkAttributes.put(PipeSinkConstant.SINK_IOTDB_PASSWORD_KEY, "password");
      TableConfigTaskVisitor.checkAndEnrichSinkUser(
          "pipe", sinkAttributes, new UserEntity(0L, "root", "host"), false);
      assertSingleUserIdAttribute(sinkAttributes, PipeSinkConstant.SINK_IOTDB_USER_ID);

      final Map<String, String> sinkChanges = new HashMap<>();
      sinkChanges.put(userIdKey, "0");
      sinkChanges.put(PipeSinkConstant.SINK_IOTDB_USERNAME_KEY, "thulab");
      sinkChanges.put(PipeSinkConstant.SINK_IOTDB_PASSWORD_KEY, "password");
      TableConfigTaskVisitor.markSinkAuthenticationAsExplicitIfNecessary(sinkChanges);
      assertSingleUserIdAttribute(sinkChanges, PipeSinkConstant.SINK_IOTDB_USER_ID);
    }
  }

  @Test
  public void testCreatePipeVisitorRecognizesTrimmedCaseVariantUsernameKeys() {
    mockStatic(AuthorityChecker.class);
    when(AuthorityChecker.getUserId("source-user")).thenReturn(Optional.of(10001L));
    when(AuthorityChecker.getUserId("sink-user")).thenReturn(Optional.of(10002L));

    final Map<String, String> sourceAttributes = new HashMap<>();
    sourceAttributes.put(" SOURCE ", BuiltinPipePlugin.IOTDB_SOURCE.getPipePluginName());
    sourceAttributes.put(" SOURCE.USERNAME ", "source-user");
    sourceAttributes.put(" SOURCE.PASSWORD ", "source-password");
    final Map<String, String> sinkAttributes = new HashMap<>();
    sinkAttributes.put(" SINK ", BuiltinPipePlugin.WRITE_BACK_SINK.getPipePluginName());
    sinkAttributes.put(" SINK.USERNAME ", "sink-user");
    sinkAttributes.put(" SINK.PASSWORD ", "sink-password");

    final CreatePipeStatement statement = new CreatePipeStatement(StatementType.CREATE_PIPE);
    statement.setPipeName("pipe");
    statement.setSourceAttributes(sourceAttributes);
    statement.setProcessorAttributes(new HashMap<>());
    statement.setSinkAttributes(sinkAttributes);

    final MPPQueryContext context = mock(MPPQueryContext.class);
    final SessionInfo sessionInfo = mock(SessionInfo.class);
    when(context.getUserId()).thenReturn(0L);
    when(context.getUsername()).thenReturn("session-user");
    when(context.getCliHostname()).thenReturn("session-host");
    when(context.getSession()).thenReturn(sessionInfo);
    when(sessionInfo.getUserEntity())
        .thenReturn(new UserEntity(0L, "session-user", "session-host"));

    new TreeConfigTaskVisitor().visitCreatePipe(statement, context);

    assertEquals("10001", sourceAttributes.get(PipeSourceConstant.SOURCE_IOTDB_USER_ID));
    assertEquals("10002", sinkAttributes.get(PipeSinkConstant.SINK_IOTDB_USER_ID));
    assertFalse(sourceAttributes.containsKey(PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY));
    assertFalse(sinkAttributes.containsKey(PipeSinkConstant.SINK_IOTDB_USERNAME_KEY));

    final PipeParameters normalizedSource =
        PipePluginAgent.normalizeSourceParameters(new PipeParameters(sourceAttributes));
    final PipeParameters normalizedSink =
        PipePluginAgent.normalizeSinkParameters(new PipeParameters(sinkAttributes));
    assertEquals(
        "source-user", normalizedSource.getString(PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY));
    assertEquals("sink-user", normalizedSink.getString(PipeSinkConstant.SINK_IOTDB_USERNAME_KEY));
  }

  @Test
  public void testAlterPipeVisitorRecognizesTrimmedCaseVariantCredentialsInModifyMode() {
    mockStatic(AuthorityChecker.class);
    when(AuthorityChecker.getUserId("SourceUser")).thenReturn(Optional.of(10001L));
    when(AuthorityChecker.getUserId("SinkUser")).thenReturn(Optional.of(10002L));

    final Map<String, String> sourceChanges = new HashMap<>();
    sourceChanges.put(" SOURCE.USERNAME ", "SourceUser");
    sourceChanges.put(" SOURCE.PASSWORD ", "source-password");
    final Map<String, String> sinkChanges = new HashMap<>();
    sinkChanges.put(" SINK.USERNAME ", "SinkUser");
    sinkChanges.put(" SINK.PASSWORD ", "sink-password");

    final AlterPipeStatement statement = new AlterPipeStatement(StatementType.ALTER_PIPE);
    statement.setPipeName("pipe");
    statement.setSourceAttributes(sourceChanges);
    statement.setProcessorAttributes(new HashMap<>());
    statement.setSinkAttributes(sinkChanges);
    statement.setReplaceAllSourceAttributes(false);
    statement.setReplaceAllSinkAttributes(false);
    final MPPQueryContext context = mock(MPPQueryContext.class);
    final SessionInfo sessionInfo = mock(SessionInfo.class);
    when(context.getSession()).thenReturn(sessionInfo);
    when(sessionInfo.getUserName()).thenReturn("session-user");

    new TreeConfigTaskVisitor().visitAlterPipe(statement, context);

    assertEquals("10001", sourceChanges.get(PipeSourceConstant.SOURCE_IOTDB_USER_ID));
    assertEquals("10002", sinkChanges.get(PipeSinkConstant.SINK_IOTDB_USER_ID));
    assertEquals(
        Boolean.FALSE.toString(),
        sourceChanges.get(SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY));
    assertEquals(
        Boolean.FALSE.toString(), sinkChanges.get(SystemConstant.SINK_AUTHENTICATION_INJECTED_KEY));
  }

  @Test
  public void testModifyModeLeavesCaseSensitivePluginOptionsUntouched() {
    final Map<String, String> options = Map.of("Option", "A", "option", "B");
    final Map<String, String> sourceChanges = new HashMap<>(options);
    final Map<String, String> sinkChanges = new HashMap<>(options);

    TableConfigTaskVisitor.markSourceAuthenticationAsExplicitIfNecessary(sourceChanges);
    TableConfigTaskVisitor.markSinkAuthenticationAsExplicitIfNecessary(sinkChanges);

    assertEquals(options, sourceChanges);
    assertEquals(options, sinkChanges);
  }

  @Test
  public void testPasswordOnlyModificationPreservesExistingUserId() {
    assertPasswordOnlyModificationPreservesExistingUserId("password", "password");
    assertPasswordOnlyModificationPreservesExistingUserId(
        " EXTRACTOR.PASSWORD ", " CONNECTOR.PASSWORD ");
  }

  private static void assertPasswordOnlyModificationPreservesExistingUserId(
      final String sourcePasswordKey, final String sinkPasswordKey) {
    final Map<String, String> sourceAttributes = new HashMap<>();
    sourceAttributes.put(PipeSourceConstant.SOURCE_IOTDB_USER_ID, "10001");
    final Map<String, String> sourceChanges = new HashMap<>();
    sourceChanges.put(sourcePasswordKey, "new-password");
    TableConfigTaskVisitor.markSourceAuthenticationAsExplicitIfNecessary(sourceChanges);
    new PipeParameters(sourceAttributes)
        .addOrReplaceEquivalentAttributes(new PipeParameters(sourceChanges));

    final Map<String, String> sinkAttributes = new HashMap<>();
    sinkAttributes.put(PipeSinkConstant.SINK_IOTDB_USER_ID, "10001");
    final Map<String, String> sinkChanges = new HashMap<>();
    sinkChanges.put(sinkPasswordKey, "new-password");
    TableConfigTaskVisitor.markSinkAuthenticationAsExplicitIfNecessary(sinkChanges);
    new PipeParameters(sinkAttributes)
        .addOrReplaceEquivalentAttributes(new PipeParameters(sinkChanges));

    assertEquals("10001", sourceAttributes.get(PipeSourceConstant.SOURCE_IOTDB_USER_ID));
    assertEquals("10001", sinkAttributes.get(PipeSinkConstant.SINK_IOTDB_USER_ID));
    assertEquals(
        Boolean.FALSE.toString(),
        sourceAttributes.get(SystemConstant.SOURCE_AUTHENTICATION_INJECTED_KEY));
    assertEquals(
        Boolean.FALSE.toString(),
        sinkAttributes.get(SystemConstant.SINK_AUTHENTICATION_INJECTED_KEY));
  }

  private static void assertSingleUserIdAttribute(
      final Map<String, String> attributes, final String expectedUserIdKey) {
    assertEquals("10001", attributes.get(expectedUserIdKey));
    assertEquals(
        1L,
        attributes.keySet().stream()
            .filter(key -> "user-id".equals(PipeParameters.KeyReducer.reduce(key)))
            .count());
  }
}
