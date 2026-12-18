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

package org.apache.iotdb.db.schemaengine.template;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.consensus.ConfigRegionId;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.schema.template.Template;
import org.apache.iotdb.db.protocol.client.ConfigNodeClient;
import org.apache.iotdb.db.protocol.client.ConfigNodeClientManager;
import org.apache.iotdb.db.protocol.client.ConfigNodeInfo;
import org.apache.iotdb.db.protocol.thrift.OperationType;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.template.CreateSchemaTemplateStatement;
import org.apache.iotdb.db.utils.ErrorHandlingUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.thrift.TException;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.Pair;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.Collections;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

@RunWith(PowerMockRunner.class)
@PrepareForTest(ConfigNodeClientManager.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class ClusterTemplateManagerTest {

  @SuppressWarnings("unchecked")
  private static final IClientManager<ConfigRegionId, ConfigNodeClient> CLIENT_MANAGER =
      Mockito.mock(IClientManager.class);

  private ConfigNodeClient client;

  @Before
  public void setUp() throws Exception {
    Mockito.reset(CLIENT_MANAGER);
    client = Mockito.mock(ConfigNodeClient.class);
    PowerMockito.mockStatic(ConfigNodeClientManager.class);
    PowerMockito.when(ConfigNodeClientManager.getInstance()).thenReturn(CLIENT_MANAGER);
    Mockito.when(CLIENT_MANAGER.borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)).thenReturn(client);
  }

  @Test
  public void testGetTemplateRpcFailure() throws Exception {
    TException rpcFailure = new TException("connection refused");
    Mockito.when(client.getTemplate("test_template")).thenThrow(rpcFailure);

    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () -> ClusterTemplateManager.getInstance().getTemplate("test_template"));

    TSStatus status = assertRpcFailure(exception, rpcFailure, TSStatusCode.UNDEFINED_TEMPLATE);
    assertTrue(status.getMessage().contains("test_template"));
  }

  @Test
  public void testGetAllTemplatesRpcFailure() throws Exception {
    TException rpcFailure = new TException("connection refused");
    Mockito.when(client.getAllTemplates()).thenThrow(rpcFailure);

    RuntimeException exception =
        assertThrows(
            RuntimeException.class, () -> ClusterTemplateManager.getInstance().getAllTemplates());

    assertRpcFailure(exception, rpcFailure, TSStatusCode.UNDEFINED_TEMPLATE);
  }

  @Test
  public void testCreateTemplateRpcFailure() throws Exception {
    TException rpcFailure = new TException("connection refused");
    Mockito.when(client.createSchemaTemplate(Mockito.any())).thenThrow(rpcFailure);
    CreateSchemaTemplateStatement statement =
        new CreateSchemaTemplateStatement(
            "test_template",
            Collections.singletonList(Collections.singletonList("s")),
            Collections.singletonList(Collections.singletonList(TSDataType.INT32)),
            Collections.singletonList(Collections.singletonList(TSEncoding.PLAIN)),
            Collections.singletonList(Collections.singletonList(CompressionType.UNCOMPRESSED)),
            false);

    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () -> ClusterTemplateManager.getInstance().createSchemaTemplate(statement));

    TSStatus status = assertRpcFailure(exception, rpcFailure, TSStatusCode.CREATE_TEMPLATE_ERROR);
    assertTrue(status.getMessage().contains("test_template"));
  }

  @Test
  public void testCheckTemplateSetInfo() throws Exception {
    ClusterTemplateManager manager = new ClusterTemplateManager();
    Template template =
        new Template(
            "test_template",
            Collections.singletonList("s1"),
            Collections.singletonList(TSDataType.INT32),
            Collections.singletonList(TSEncoding.PLAIN),
            Collections.singletonList(CompressionType.UNCOMPRESSED));
    template.setId(1);
    PartialPath setPath = new PartialPath("root.db1.sg01.plant01");
    manager.addTemplateSetInfo(
        TemplateInternalRPCUtil.generateAddTemplateSetInfoBytes(template, setPath.getFullPath()));

    Pair<Template, PartialPath> onMount = manager.checkTemplateSetInfo(setPath);
    assertEquals(template.getId(), onMount.left.getId());
    assertEquals(setPath, onMount.right);
    Pair<Template, PartialPath> onDescendant =
        manager.checkTemplateSetInfo(new PartialPath("root.db1.sg01.plant01.d1"));
    assertEquals(template.getId(), onDescendant.left.getId());
    assertEquals(setPath, onDescendant.right);

    assertNull(manager.checkTemplateSetInfo(new PartialPath("root.db1.sg01")));
    assertNull(manager.checkTemplateSetInfo(new PartialPath("root.db1")));
    assertNull(manager.checkTemplateSetInfo(new PartialPath("root")));
    assertNull(manager.checkTemplateSetInfo(new PartialPath("root.db1.sg01.plant02.d1")));
    assertNull(manager.checkTemplateSetInfo(new PartialPath("root.db1.sg01.plant01_extra.d1")));
    assertNull(manager.checkTemplateSetInfo(new PartialPath("root.db2.sg01.plant01.d1")));

    // An ancestor is still a conflict when creating a measurement, not a template device.
    assertEquals(
        setPath,
        manager.checkTemplateSetAndPreSetInfo(new PartialPath("root.db1.sg01"), null).right);

    Template otherTemplate =
        new Template(
            "other_template",
            Collections.singletonList("s2"),
            Collections.singletonList(TSDataType.INT32),
            Collections.singletonList(TSEncoding.PLAIN),
            Collections.singletonList(CompressionType.UNCOMPRESSED));
    otherTemplate.setId(2);
    PartialPath otherSetPath = new PartialPath("root.db1.sg01.plant02");
    manager.addTemplateSetInfo(
        TemplateInternalRPCUtil.generateAddTemplateSetInfoBytes(
            otherTemplate, otherSetPath.getFullPath()));

    // A common ancestor must not pick either descendant's template.
    assertNull(manager.checkTemplateSetInfo(new PartialPath("root.db1.sg01")));
    assertEquals(
        otherTemplate.getId(),
        manager.checkTemplateSetInfo(new PartialPath("root.db1.sg01.plant02.d1")).left.getId());
    assertEquals(
        template.getId(),
        manager.checkTemplateSetInfo(new PartialPath("root.db1.sg01.plant01.d1")).left.getId());
  }

  @Test
  public void testCheckAllRelatedTemplateOnRootMountPoint() throws Exception {
    ClusterTemplateManager manager = new ClusterTemplateManager();
    Template template = createTemplate("root_template", 11, "s1");
    manager.addTemplateSetInfo(
        TemplateInternalRPCUtil.generateAddTemplateSetInfoBytes(template, "root"));

    // "root" is a legal mount point, so a fully concrete pattern must still find it on the fast
    // path (candidate prefixes root.db1.dev1, root.db1, root)
    assertEquals(1, manager.checkAllRelatedTemplate(new PartialPath("root.db1.dev1.s1")).size());
    // concrete prefix with a single trailing '*'
    assertEquals(1, manager.checkAllRelatedTemplate(new PartialPath("root.db1.dev1.*")).size());
    // patterns with a wildcard in the middle take the original scan
    assertEquals(1, manager.checkAllRelatedTemplate(new PartialPath("root.db1.*.s1")).size());
    assertEquals(1, manager.checkAllRelatedTemplate(new PartialPath("root.**.s1")).size());
    // a measurement that the template does not contain
    assertEquals(0, manager.checkAllRelatedTemplate(new PartialPath("root.db1.dev1.s2")).size());
    // outside the mounted subtree
    assertEquals(0, manager.checkAllRelatedTemplate(new PartialPath("root2.db1.dev1.s1")).size());
  }

  @Test
  public void testCheckAllRelatedTemplateFastAndSlowPathAgree() throws Exception {
    ClusterTemplateManager manager = new ClusterTemplateManager();
    Template databaseTemplate = createTemplate("database_template", 21, "s1");
    manager.addTemplateSetInfo(
        TemplateInternalRPCUtil.generateAddTemplateSetInfoBytes(databaseTemplate, "root.db1"));
    Template deviceTemplate = createTemplate("device_template", 22, "s2");
    manager.addTemplateSetInfo(
        TemplateInternalRPCUtil.generateAddTemplateSetInfoBytes(deviceTemplate, "root.db2.dev2"));
    // maxMountDepth is now 3, so only prefixes of length 3 or more may take the fast path

    assertEquals(1, manager.checkAllRelatedTemplate(new PartialPath("root.db1.dev1.s1")).size());
    assertEquals(1, manager.checkAllRelatedTemplate(new PartialPath("root.db1.*.s1")).size());
    assertEquals(1, manager.checkAllRelatedTemplate(new PartialPath("root.db2.dev2.s2")).size());
    assertEquals(1, manager.checkAllRelatedTemplate(new PartialPath("root.db2.*.s2")).size());
    assertEquals(1, manager.checkAllRelatedTemplate(new PartialPath("root.db1.dev1.*")).size());
    // concrete prefix shorter than maxMountDepth falls back to the original scan
    assertEquals(1, manager.checkAllRelatedTemplate(new PartialPath("root.db1.*")).size());
    assertEquals(1, manager.checkAllRelatedTemplate(new PartialPath("root.db2.*")).size());
    // a device of db2 with a measurement of db1's template is not covered by either template
    assertEquals(0, manager.checkAllRelatedTemplate(new PartialPath("root.db2.dev2.s1")).size());
  }

  @Test
  public void testCheckAllRelatedTemplateAfterUnset() throws Exception {
    ClusterTemplateManager manager = new ClusterTemplateManager();
    Template deviceTemplate = createTemplate("device_template", 31, "s1");
    manager.addTemplateSetInfo(
        TemplateInternalRPCUtil.generateAddTemplateSetInfoBytes(deviceTemplate, "root.db1.dev1"));
    assertEquals(1, manager.checkAllRelatedTemplate(new PartialPath("root.db1.dev1.s1")).size());

    manager.invalidateTemplateSetInfo(
        TemplateInternalRPCUtil.generateInvalidateTemplateSetInfoBytes(31, "root.db1.dev1"));
    assertEquals(0, manager.checkAllRelatedTemplate(new PartialPath("root.db1.dev1.s1")).size());

    // maxMountDepth deliberately does not shrink on unset; a shallower mount point added later
    // must still be found and must not leave a stale entry behind
    Template databaseTemplate = createTemplate("database_template", 32, "s2");
    manager.addTemplateSetInfo(
        TemplateInternalRPCUtil.generateAddTemplateSetInfoBytes(databaseTemplate, "root.db2"));
    assertEquals(1, manager.checkAllRelatedTemplate(new PartialPath("root.db2.dev1.s2")).size());
    assertEquals(1, manager.checkAllRelatedTemplate(new PartialPath("root.db2.dev1.*")).size());
    assertEquals(0, manager.checkAllRelatedTemplate(new PartialPath("root.db2.dev1.s1")).size());
  }

  private static Template createTemplate(String name, int id, String measurement)
      throws IllegalPathException {
    Template template =
        new Template(
            name,
            Collections.singletonList(measurement),
            Collections.singletonList(TSDataType.INT32),
            Collections.singletonList(TSEncoding.PLAIN),
            Collections.singletonList(CompressionType.UNCOMPRESSED));
    template.setId(id);
    return template;
  }

  private static TSStatus assertRpcFailure(
      RuntimeException exception, TException rpcFailure, TSStatusCode statusCode) {
    TSStatus status =
        ErrorHandlingUtils.onQueryException(exception, OperationType.EXECUTE_STATEMENT);
    assertEquals(statusCode.getStatusCode(), status.getCode());
    assertTrue(status.getMessage().contains("ConfigNode"));
    assertTrue(status.getMessage().contains("connection refused"));
    assertEquals(1, exception.getCause().getSuppressed().length);
    assertSame(rpcFailure, exception.getCause().getSuppressed()[0]);
    return status;
  }
}
