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

package org.apache.iotdb.db.auth;

import org.apache.iotdb.commons.auth.entity.PrivilegeType;
import org.apache.iotdb.commons.auth.entity.User;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.db.queryengine.plan.relational.security.TreeAccessCheckContext;
import org.apache.iotdb.db.queryengine.plan.relational.security.TreeAccessCheckVisitor;
import org.apache.iotdb.db.queryengine.plan.statement.AuthorType;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.AlterTimeSeriesStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.CountLevelTimeSeriesStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.CountTimeSeriesStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.CreateTimeSeriesStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.DatabaseSchemaStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.DeleteTimeSeriesStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.template.ActivateTemplateStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.template.SetSchemaTemplateStatement;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.view.CreateLogicalViewStatement;
import org.apache.iotdb.db.queryengine.plan.statement.sys.AuthorStatement;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;

public class TreeAccessTest {

  @Before
  public void setup() {
    AuthorityChecker.getAuthorityFetcher().getAuthorCache().invalidAllCache();
  }

  @After
  public void teardown() {
    AuthorityChecker.getAuthorityFetcher().getAuthorCache().invalidAllCache();
  }

  @Test
  public void test1() {
    User mockUser = Mockito.mock(User.class);
    Mockito.when(mockUser.getName()).thenReturn("user1");
    Mockito.when(mockUser.getUserId()).thenReturn(10000L);
    Mockito.when(mockUser.checkSysPriGrantOpt(PrivilegeType.SYSTEM)).thenReturn(false);
    AuthorityChecker.getAuthorityFetcher()
        .getAuthorCache()
        .putUserCache(mockUser.getName(), mockUser);
    User mockUser2 = Mockito.mock(User.class);
    Mockito.when(mockUser2.getName()).thenReturn("user2");
    Mockito.when(mockUser2.getUserId()).thenReturn(10001L);
    AuthorityChecker.getAuthorityFetcher()
        .getAuthorCache()
        .putUserCache(mockUser.getName(), mockUser);
    AuthorityChecker.getAuthorityFetcher()
        .getAuthorCache()
        .putUserCache(mockUser2.getName(), mockUser2);
    TreeAccessCheckVisitor treeAccessCheckVisitor = new TreeAccessCheckVisitor();

    AuthorStatement authorStatement = new AuthorStatement(AuthorType.GRANT_USER);
    authorStatement.setPrivilegeList(new String[] {"SYSTEM"});
    authorStatement.setUserName("user2");
    authorStatement.setGrantOpt(true);
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        treeAccessCheckVisitor
            .visitAuthor(authorStatement, new TreeAccessCheckContext(10000L, "user1", ""))
            .getCode());
    Mockito.when(mockUser.checkSysPriGrantOpt(PrivilegeType.SYSTEM)).thenReturn(true);
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        treeAccessCheckVisitor
            .visitAuthor(authorStatement, new TreeAccessCheckContext(10000L, "user1", ""))
            .getCode());
  }

  @Test
  public void testCountTimeSeriesInternalDatabasePermission() throws Exception {
    User user = new User("user1", "password");
    AuthorityChecker.getAuthorityFetcher().getAuthorCache().putUserCache(user.getName(), user);
    TreeAccessCheckVisitor treeAccessCheckVisitor = new TreeAccessCheckVisitor();

    CountTimeSeriesStatement systemStatement =
        new CountTimeSeriesStatement(new PartialPath("root.__system.**"));
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        treeAccessCheckVisitor
            .visitCountTimeSeries(systemStatement, new TreeAccessCheckContext(10000L, "user1", ""))
            .getCode());

    user.grantSysPrivilege(PrivilegeType.SYSTEM, false);
    systemStatement = new CountTimeSeriesStatement(new PartialPath("root.__system.**"));
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        treeAccessCheckVisitor
            .visitCountTimeSeries(systemStatement, new TreeAccessCheckContext(10000L, "user1", ""))
            .getCode());
    Assert.assertEquals(
        Collections.singletonList(new PartialPath("root.__system.**")),
        systemStatement.getAuthorityScope().getAllPathPatterns());
    Assert.assertTrue(systemStatement.isCanSeeSystemDB());
    Assert.assertFalse(systemStatement.isCanSeeAuditDB());

    CountLevelTimeSeriesStatement systemLevelStatement =
        new CountLevelTimeSeriesStatement(new PartialPath("root.__system.**"), 1);
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        treeAccessCheckVisitor
            .visitCountLevelTimeSeries(
                systemLevelStatement, new TreeAccessCheckContext(10000L, "user1", ""))
            .getCode());
    Assert.assertEquals(
        Collections.singletonList(new PartialPath("root.__system.**")),
        systemLevelStatement.getAuthorityScope().getAllPathPatterns());
    Assert.assertTrue(systemLevelStatement.isCanSeeSystemDB());
    Assert.assertFalse(systemLevelStatement.isCanSeeAuditDB());

    CountTimeSeriesStatement auditStatement =
        new CountTimeSeriesStatement(new PartialPath("root.__audit.**"));
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        treeAccessCheckVisitor
            .visitCountTimeSeries(auditStatement, new TreeAccessCheckContext(10000L, "user1", ""))
            .getCode());

    user.grantSysPrivilege(PrivilegeType.AUDIT, false);
    auditStatement = new CountTimeSeriesStatement(new PartialPath("root.__audit.**"));
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        treeAccessCheckVisitor
            .visitCountTimeSeries(auditStatement, new TreeAccessCheckContext(10000L, "user1", ""))
            .getCode());
    Assert.assertTrue(auditStatement.isCanSeeAuditDB());
    Assert.assertFalse(auditStatement.isCanSeeSystemDB());
    Assert.assertEquals(
        Collections.singletonList(new PartialPath("root.__audit.**")),
        auditStatement.getAuthorityScope().getAllPathPatterns());

    CountLevelTimeSeriesStatement auditLevelStatement =
        new CountLevelTimeSeriesStatement(new PartialPath("root.__audit.**"), 1);
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        treeAccessCheckVisitor
            .visitCountLevelTimeSeries(
                auditLevelStatement, new TreeAccessCheckContext(10000L, "user1", ""))
            .getCode());
    Assert.assertTrue(auditLevelStatement.isCanSeeAuditDB());
    Assert.assertFalse(auditLevelStatement.isCanSeeSystemDB());
    Assert.assertEquals(
        Collections.singletonList(new PartialPath("root.__audit.**")),
        auditLevelStatement.getAuthorityScope().getAllPathPatterns());
  }

  @Test
  public void testCountTimeSeriesImplicitInternalDatabasePermission() throws Exception {
    User user = new User("user2", "password");
    AuthorityChecker.getAuthorityFetcher().getAuthorCache().putUserCache(user.getName(), user);
    TreeAccessCheckVisitor treeAccessCheckVisitor = new TreeAccessCheckVisitor();

    CountTimeSeriesStatement statement = new CountTimeSeriesStatement(new PartialPath("root.**"));
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        treeAccessCheckVisitor
            .visitCountTimeSeries(statement, new TreeAccessCheckContext(10000L, "user2", ""))
            .getCode());
    Assert.assertFalse(statement.isCanSeeSystemDB());
    Assert.assertFalse(statement.isCanSeeAuditDB());

    user.grantSysPrivilege(PrivilegeType.SYSTEM, false);
    statement = new CountTimeSeriesStatement(new PartialPath("root.**"));
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        treeAccessCheckVisitor
            .visitCountTimeSeries(statement, new TreeAccessCheckContext(10000L, "user2", ""))
            .getCode());
    Assert.assertTrue(statement.isCanSeeSystemDB());
    Assert.assertFalse(statement.isCanSeeAuditDB());
    Assert.assertTrue(
        statement
            .getAuthorityScope()
            .getAllPathPatterns()
            .contains(new PartialPath("root.__system.**")));

    user.grantSysPrivilege(PrivilegeType.AUDIT, false);
    statement = new CountTimeSeriesStatement(new PartialPath("root.**"));
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        treeAccessCheckVisitor
            .visitCountTimeSeries(statement, new TreeAccessCheckContext(10000L, "user2", ""))
            .getCode());
    Assert.assertTrue(statement.isCanSeeSystemDB());
    Assert.assertTrue(statement.isCanSeeAuditDB());
    Assert.assertTrue(
        statement
            .getAuthorityScope()
            .getAllPathPatterns()
            .contains(new PartialPath("root.__system.**")));
    Assert.assertTrue(
        statement
            .getAuthorityScope()
            .getAllPathPatterns()
            .contains(new PartialPath("root.__audit.**")));
  }

  @Test
  public void testUnsupportedAuditDatabaseWrite() throws Exception {
    TestTreeAccessCheckVisitor treeAccessCheckVisitor = new TestTreeAccessCheckVisitor();

    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        treeAccessCheckVisitor.checkUnsupportedAuditDatabaseWriteStatus(
            new TreeAccessCheckContext(
                AuthorityChecker.INTERNAL_AUDIT_USER_ID, AuthorityChecker.INTERNAL_AUDIT_USER, ""),
            new PartialPath("root.__audit")));
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        treeAccessCheckVisitor.checkUnsupportedAuditDatabaseWriteStatus(
            new TreeAccessCheckContext(10000L, "user1", ""), new PartialPath("root.__audit")));
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        treeAccessCheckVisitor.checkUnsupportedAuditDatabaseWriteStatus(
            new TreeAccessCheckContext(10000L, "user1", ""), new PartialPath("root.sg")));
  }

  @Test
  public void testSystemDatabaseWriteRequiresInternalCaller() throws Exception {
    final TreeAccessCheckVisitor visitor = new TreeAccessCheckVisitor();
    final TreeAccessCheckContext externalCaller =
        new TreeAccessCheckContext(
            AuthorityChecker.SUPER_USER_ID, AuthorityChecker.getSuperUserName(), "");
    final TreeAccessCheckContext internalCaller =
        new TreeAccessCheckContext(
                AuthorityChecker.SUPER_USER_ID, AuthorityChecker.getSuperUserName(), "")
            .setInternalDatabaseSession(true);

    final InsertStatement systemInsert = new InsertStatement();
    systemInsert.setDevice(new PartialPath("root.__system.d"));
    systemInsert.setMeasurementList(new String[] {"s"});
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        visitor.visitInsert(systemInsert, externalCaller).getCode());
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        visitor.visitInsert(systemInsert, internalCaller).getCode());

    final CreateTimeSeriesStatement systemCreate = new CreateTimeSeriesStatement();
    systemCreate.setPath(new MeasurementPath("root.__system.d.s"));
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        visitor.visitCreateTimeseries(systemCreate, externalCaller).getCode());
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        visitor.visitCreateTimeseries(systemCreate, internalCaller).getCode());

    final DeleteTimeSeriesStatement deleteTimeSeries =
        new DeleteTimeSeriesStatement(
            Collections.singletonList(new PartialPath("root.__system.**")));
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        visitor.visitDeleteTimeSeries(deleteTimeSeries, externalCaller).getCode());
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        visitor.visitDeleteTimeSeries(deleteTimeSeries, internalCaller).getCode());

    final AlterTimeSeriesStatement alterTimeSeries = new AlterTimeSeriesStatement();
    alterTimeSeries.setPath(new MeasurementPath("root.__system.d.s"));
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        visitor.visitAlterTimeSeries(alterTimeSeries, externalCaller).getCode());
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        visitor.visitAlterTimeSeries(alterTimeSeries, internalCaller).getCode());

    final ActivateTemplateStatement activateTemplate =
        new ActivateTemplateStatement(new PartialPath("root.__system.d"));
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        visitor.visitActivateTemplate(activateTemplate, internalCaller).getCode());

    final SetSchemaTemplateStatement setSchemaTemplate =
        new SetSchemaTemplateStatement("t", new PartialPath("root.__system"));
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        visitor.visitSetSchemaTemplate(setSchemaTemplate, externalCaller).getCode());
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        visitor.visitSetSchemaTemplate(setSchemaTemplate, internalCaller).getCode());

    final CreateLogicalViewStatement systemView = new CreateLogicalViewStatement();
    systemView.setTargetFullPaths(Collections.singletonList(new PartialPath("root.sg.v.s")));
    systemView.setSourceFullPaths(Collections.singletonList(new PartialPath("root.__system.d.s")));
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        visitor.visitCreateLogicalView(systemView, externalCaller).getCode());

    // The system database cannot be created through SQL.
    final DatabaseSchemaStatement systemDatabaseCreate =
        new DatabaseSchemaStatement(DatabaseSchemaStatement.DatabaseSchemaStatementType.CREATE);
    systemDatabaseCreate.setDatabasePath(new PartialPath("root.__system"));
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        visitor.visitSetDatabase(systemDatabaseCreate, externalCaller).getCode());

    final DatabaseSchemaStatement systemCaseVariantCreate =
        new DatabaseSchemaStatement(DatabaseSchemaStatement.DatabaseSchemaStatementType.CREATE);
    systemCaseVariantCreate.setDatabasePath(new PartialPath("root.__System"));
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        visitor.visitSetDatabase(systemCaseVariantCreate, externalCaller).getCode());

    // Writes to a normal database are unaffected.
    final InsertStatement normalInsert = new InsertStatement();
    normalInsert.setDevice(new PartialPath("root.sg.d"));
    normalInsert.setMeasurementList(new String[] {"s"});
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        visitor.visitInsert(normalInsert, externalCaller).getCode());
  }

  @Test
  public void testPathLogLimitDoesNotLimitPermissionCheck() throws Exception {
    final CommonConfig config = CommonDescriptor.getInstance().getConfig();
    final int oldSize = config.getPathLogMaxSize();
    final User user = new User("user1", "password");
    user.grantPathPrivilege(new PartialPath("root.db.device.s1"), PrivilegeType.WRITE_DATA, false);
    AuthorityChecker.getAuthorityFetcher().getAuthorCache().putUserCache(user.getName(), user);
    final List<PartialPath> checkedPaths =
        List.of(new PartialPath("root.db.device.s1"), new PartialPath("root.db.device.s2"));

    try {
      config.setPathLogMaxSize(1);
      Assert.assertEquals(
          TSStatusCode.NO_PERMISSION.getStatusCode(),
          TreeAccessCheckVisitor.checkTimeSeriesPermission(
                  new TreeAccessCheckContext(10000L, "user1", ""),
                  () -> checkedPaths,
                  PrivilegeType.WRITE_DATA)
              .getCode());
    } finally {
      config.setPathLogMaxSize(oldSize);
    }
  }

  private static class TestTreeAccessCheckVisitor extends TreeAccessCheckVisitor {

    private int checkUnsupportedAuditDatabaseWriteStatus(
        TreeAccessCheckContext context, PartialPath path) {
      return checkUnsupportedAuditDatabaseWrite(context, path).getCode();
    }
  }
}
