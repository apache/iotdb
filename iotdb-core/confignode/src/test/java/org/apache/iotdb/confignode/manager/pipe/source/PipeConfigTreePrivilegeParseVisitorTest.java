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

package org.apache.iotdb.confignode.manager.pipe.source;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.audit.UserEntity;
import org.apache.iotdb.commons.auth.entity.PrivilegeType;
import org.apache.iotdb.commons.auth.entity.PrivilegeUnion;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.exception.auth.AccessDeniedException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.path.PathPatternTree;
import org.apache.iotdb.commons.pipe.datastructure.pattern.IoTDBTreePattern;
import org.apache.iotdb.commons.schema.template.Template;
import org.apache.iotdb.commons.utils.StatusUtils;
import org.apache.iotdb.confignode.consensus.request.ConfigPhysicalPlan;
import org.apache.iotdb.confignode.consensus.request.ConfigPhysicalPlanType;
import org.apache.iotdb.confignode.consensus.request.write.auth.AuthorTreePlan;
import org.apache.iotdb.confignode.consensus.request.write.database.DatabaseSchemaPlan;
import org.apache.iotdb.confignode.consensus.request.write.database.SetTTLPlan;
import org.apache.iotdb.confignode.consensus.request.write.pipe.payload.PipeAlterEncodingCompressorPlan;
import org.apache.iotdb.confignode.consensus.request.write.pipe.payload.PipeDeactivateTemplatePlan;
import org.apache.iotdb.confignode.consensus.request.write.pipe.payload.PipeDeleteLogicalViewPlan;
import org.apache.iotdb.confignode.consensus.request.write.pipe.payload.PipeDeleteTimeSeriesPlan;
import org.apache.iotdb.confignode.consensus.request.write.template.CreateSchemaTemplatePlan;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.PermissionManager;
import org.apache.iotdb.confignode.manager.pipe.event.PipeConfigRegionWritePlanEvent;
import org.apache.iotdb.confignode.manager.schema.ClusterSchemaManager;
import org.apache.iotdb.confignode.rpc.thrift.TDatabaseSchema;
import org.apache.iotdb.confignode.rpc.thrift.TGetPathsSetTemplatesResp;
import org.apache.iotdb.confignode.rpc.thrift.TPermissionInfoResp;
import org.apache.iotdb.confignode.service.ConfigNode;
import org.apache.iotdb.db.exception.StorageEngineException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.WriteProcessException;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.stream.Collectors;

public class PipeConfigTreePrivilegeParseVisitorTest {
  private static final UserEntity FAKE_USER_ENTITY = new UserEntity(0L, "", "");
  private final PipeConfigTreePrivilegeParseVisitor skipVisitor =
      new PipeConfigTreePrivilegeParseVisitor(true);
  private final PipeConfigTreePrivilegeParseVisitor throwVisitor =
      new PipeConfigTreePrivilegeParseVisitor(false);

  private ConfigNode oldInstance;
  private final TestPermissionManager permissionManager = new TestPermissionManager();

  @Before
  public void setUp()
      throws IOException, WriteProcessException, MetadataException, InterruptedException {
    oldInstance = ConfigNode.getInstance();
    ConfigNode.setInstance(new ConfigNode());
    final ConfigManager configManager = new ConfigManager();
    configManager.setPermissionManager(permissionManager);
    ConfigNode.getInstance().setConfigManager(configManager);
  }

  @After
  public void tearDown() throws IOException, StorageEngineException {
    ConfigNode.setInstance(oldInstance);
  }

  @Test
  public void testCanReadSysSchema() {
    permissionManager.setUserPrivilege(
        (userName, privilegeUnion) -> privilegeUnion.getPrivilegeType() == PrivilegeType.SYSTEM);
    Assert.assertTrue(skipVisitor.canReadSysSchema("root.db", FAKE_USER_ENTITY, true));

    permissionManager.setUserPrivilege(
        (userName, privilegeUnion) ->
            privilegeUnion.getPrivilegeType() == PrivilegeType.READ_SCHEMA
                && privilegeUnion.getPaths().stream().allMatch(path -> path.equals("root.db")));
    Assert.assertTrue(skipVisitor.canReadSysSchema("root.db", FAKE_USER_ENTITY, true));
    Assert.assertFalse(skipVisitor.canReadSysSchema("root.db", FAKE_USER_ENTITY, false));
    Assert.assertTrue(
        throwVisitor
            .visitCreateDatabase(
                new DatabaseSchemaPlan(
                    ConfigPhysicalPlanType.CreateDatabase, new TDatabaseSchema("root.db1")),
                FAKE_USER_ENTITY)
            .isEmpty());

    permissionManager.setUserPrivilege(
        (userName, privilegeUnion) ->
            privilegeUnion.getPrivilegeType() == PrivilegeType.READ_SCHEMA
                && privilegeUnion.getPaths().stream().allMatch(path -> path.equals("root.db.**")));
    Assert.assertTrue(skipVisitor.canReadSysSchema("root.db", FAKE_USER_ENTITY, true));
    Assert.assertTrue(skipVisitor.canReadSysSchema("root.db", FAKE_USER_ENTITY, false));
  }

  @Test
  public void testAuthPrivilege() {
    permissionManager.setUserPrivilege(
        (userName, privilegeUnion) ->
            privilegeUnion.getPrivilegeType() == PrivilegeType.MANAGE_USER);
    Assert.assertFalse(
        skipVisitor
            .visitGrantUser(new AuthorTreePlan(ConfigPhysicalPlanType.GrantUser), FAKE_USER_ENTITY)
            .isEmpty());
    Assert.assertFalse(
        skipVisitor
            .visitRevokeUser(
                new AuthorTreePlan(ConfigPhysicalPlanType.RevokeUser), FAKE_USER_ENTITY)
            .isEmpty());
    Assert.assertTrue(
        skipVisitor
            .visitGrantRole(new AuthorTreePlan(ConfigPhysicalPlanType.GrantRole), FAKE_USER_ENTITY)
            .isEmpty());
    Assert.assertTrue(
        skipVisitor
            .visitRevokeRole(
                new AuthorTreePlan(ConfigPhysicalPlanType.RevokeRole), FAKE_USER_ENTITY)
            .isEmpty());

    permissionManager.setUserPrivilege((userName, privilegeUnion) -> false);
    AuthorTreePlan plan = new AuthorTreePlan(ConfigPhysicalPlanType.GrantUser);
    plan.setUserName("");
    Assert.assertFalse(skipVisitor.visitGrantUser(plan, FAKE_USER_ENTITY).isEmpty());
    Assert.assertFalse(skipVisitor.visitRevokeUser(plan, FAKE_USER_ENTITY).isEmpty());
    plan.setUserName("another");
    Assert.assertTrue(skipVisitor.visitGrantUser(plan, FAKE_USER_ENTITY).isEmpty());
    Assert.assertTrue(skipVisitor.visitRevokeUser(plan, FAKE_USER_ENTITY).isEmpty());

    permissionManager.setUserPrivilege(
        (userName, privilegeUnion) ->
            privilegeUnion.getPrivilegeType() == PrivilegeType.MANAGE_ROLE);
    Assert.assertTrue(
        skipVisitor
            .visitGrantUser(new AuthorTreePlan(ConfigPhysicalPlanType.GrantUser), FAKE_USER_ENTITY)
            .isEmpty());
    Assert.assertTrue(
        skipVisitor
            .visitRevokeUser(
                new AuthorTreePlan(ConfigPhysicalPlanType.RevokeUser), FAKE_USER_ENTITY)
            .isEmpty());
    Assert.assertFalse(
        skipVisitor
            .visitGrantRole(new AuthorTreePlan(ConfigPhysicalPlanType.GrantRole), FAKE_USER_ENTITY)
            .isEmpty());
    Assert.assertFalse(
        skipVisitor
            .visitRevokeRole(
                new AuthorTreePlan(ConfigPhysicalPlanType.RevokeRole), FAKE_USER_ENTITY)
            .isEmpty());

    permissionManager.setUserPrivilege((userName, privilegeUnion) -> false);
    plan = new AuthorTreePlan(ConfigPhysicalPlanType.GrantUser);
    plan.setRoleName("");
    Assert.assertFalse(skipVisitor.visitGrantRole(plan, FAKE_USER_ENTITY).isEmpty());
    Assert.assertFalse(skipVisitor.visitRevokeRole(plan, FAKE_USER_ENTITY).isEmpty());
    plan.setRoleName("another");
    Assert.assertTrue(skipVisitor.visitGrantRole(plan, FAKE_USER_ENTITY).isEmpty());
    Assert.assertTrue(skipVisitor.visitRevokeRole(plan, FAKE_USER_ENTITY).isEmpty());
  }

  @Test
  public void testPatternRelatedPrivilege() throws IOException {
    final PartialPath matchedPath =
        new PartialPath(new String[] {"root", "db", "device", "measurement"});
    final PartialPath unmatchedPath =
        new PartialPath(new String[] {"root", "db", "device2", "measurement"});
    final PartialPath intersectPath =
        new PartialPath(new String[] {"root", "*", "device", "measurement"});

    final PathPatternTree originalTree = new PathPatternTree();
    originalTree.appendPathPattern(matchedPath);
    originalTree.appendPathPattern(unmatchedPath);
    originalTree.constructTree();
    final ByteBuffer buffer = originalTree.serialize();

    Assert.assertEquals(
        Collections.singletonList(matchedPath),
        PathPatternTree.deserialize(
                ((PipeDeleteTimeSeriesPlan)
                        skipVisitor
                            .visitPipeDeleteTimeSeries(
                                new PipeDeleteTimeSeriesPlan(buffer), FAKE_USER_ENTITY)
                            .get(0))
                    .getPatternTreeBytes())
            .getAllPathPatterns());
    Assert.assertEquals(
        Collections.singletonList(matchedPath),
        PathPatternTree.deserialize(
                ((PipeDeleteLogicalViewPlan)
                        skipVisitor
                            .visitPipeDeleteLogicalView(
                                new PipeDeleteLogicalViewPlan(buffer), FAKE_USER_ENTITY)
                            .get(0))
                    .getPatternTreeBytes())
            .getAllPathPatterns());
    Assert.assertEquals(
        Collections.singletonList(matchedPath),
        PathPatternTree.deserialize(
                ((PipeAlterEncodingCompressorPlan)
                        skipVisitor
                            .visitPipeAlterEncodingCompressor(
                                new PipeAlterEncodingCompressorPlan(
                                    buffer, (byte) 0, (byte) 0, false),
                                FAKE_USER_ENTITY)
                            .get(0))
                    .getPatternTreeBytes())
            .getAllPathPatterns());
    Assert.assertThrows(
        AccessDeniedException.class,
        () ->
            throwVisitor.visitPipeDeleteTimeSeries(
                new PipeDeleteTimeSeriesPlan(buffer), FAKE_USER_ENTITY));
    Assert.assertThrows(
        AccessDeniedException.class,
        () ->
            throwVisitor.visitPipeDeleteLogicalView(
                new PipeDeleteLogicalViewPlan(buffer), FAKE_USER_ENTITY));
    Assert.assertThrows(
        AccessDeniedException.class,
        () ->
            throwVisitor.visitPipeAlterEncodingCompressor(
                new PipeAlterEncodingCompressorPlan(buffer, (byte) 0, (byte) 0, false),
                FAKE_USER_ENTITY));

    Assert.assertEquals(
        Collections.singleton(matchedPath),
        ((PipeDeactivateTemplatePlan)
                skipVisitor
                    .visitPipeDeactivateTemplate(
                        new PipeDeactivateTemplatePlan(
                            new HashMap<PartialPath, List<Template>>() {
                              {
                                put(intersectPath, Collections.singletonList(new Template()));
                                put(unmatchedPath, Collections.singletonList(new Template()));
                              }
                            }),
                        FAKE_USER_ENTITY)
                    .get(0))
            .getTemplateSetInfo()
            .keySet());

    Assert.assertArrayEquals(
        new String[] {"root", "db", "device", "measurement"},
        ((SetTTLPlan)
                skipVisitor
                    .visitTTL(
                        new SetTTLPlan(new String[] {"root", "*", "device", "measurement"}, 100),
                        FAKE_USER_ENTITY)
                    .get(0))
            .getPathPattern());
    Assert.assertTrue(
        skipVisitor
            .visitTTL(
                new SetTTLPlan(new String[] {"root", "db2", "device", "measurement"}, 100),
                FAKE_USER_ENTITY)
            .isEmpty());
  }

  @Test
  public void testTTLTrimToNarrowerAuthorizedPath() {
    final SetTTLPlan trimmedPlan =
        (SetTTLPlan)
            skipVisitor
                .visitTTL(new SetTTLPlan(new String[] {"root", "db", "**"}, 100), FAKE_USER_ENTITY)
                .get(0);

    Assert.assertArrayEquals(
        new String[] {"root", "db", "device", "**"}, trimmedPlan.getPathPattern());
    Assert.assertEquals(100, trimmedPlan.getTTL());
  }

  @Test
  public void testTTLTransfersMultipleAuthorizedPaths() {
    permissionManager.setAuthorizedPaths(
        List.of(
            new PartialPath(new String[] {"root", "db", "device1"}),
            new PartialPath(new String[] {"root", "db", "device2"})));
    final SetTTLPlan plan = new SetTTLPlan(new String[] {"root", "db", "**"}, 100);
    final List<ConfigPhysicalPlan> plans = skipVisitor.visitTTL(plan, FAKE_USER_ENTITY);

    Assert.assertEquals(2, plans.size());
    Assert.assertEquals(
        new HashSet<>(Arrays.asList("root.db.device1", "root.db.device2")),
        plans.stream()
            .map(parsedPlan -> String.join(".", ((SetTTLPlan) parsedPlan).getPathPattern()))
            .collect(Collectors.toSet()));
    plans.forEach(parsedPlan -> Assert.assertEquals(100, ((SetTTLPlan) parsedPlan).getTTL()));
    Assert.assertThrows(
        AccessDeniedException.class, () -> throwVisitor.visitTTL(plan, FAKE_USER_ENTITY));
  }

  @Test
  public void testTTLTrimsDatabaseCompatibilityPath() {
    for (final long ttl : new long[] {100, -1}) {
      final SetTTLPlan plan = new SetTTLPlan(new String[] {"root", "db"}, ttl);
      plan.setDataBase(true);
      final List<ConfigPhysicalPlan> plans = skipVisitor.visitTTL(plan, FAKE_USER_ENTITY);

      Assert.assertEquals(1, plans.size());
      final SetTTLPlan trimmed = (SetTTLPlan) plans.get(0);
      Assert.assertArrayEquals(
          new String[] {"root", "db", "device", "**"}, trimmed.getPathPattern());
      Assert.assertEquals(ttl, trimmed.getTTL());
      Assert.assertFalse(trimmed.isDataBase());
      Assert.assertThrows(
          AccessDeniedException.class, () -> throwVisitor.visitTTL(plan, FAKE_USER_ENTITY));
      Assert.assertArrayEquals(new String[] {"root", "db"}, plan.getPathPattern());
      Assert.assertTrue(plan.isDataBase());
    }
  }

  @Test
  public void testTTLRetainsFullyAuthorizedDatabasePlan() {
    permissionManager.setAuthorizedPaths(
        Collections.singletonList(new PartialPath(new String[] {"root", "db", "**"})));
    final SetTTLPlan plan = new SetTTLPlan(new String[] {"root", "db"}, 100);
    plan.setDataBase(true);

    for (final PipeConfigTreePrivilegeParseVisitor visitor : List.of(skipVisitor, throwVisitor)) {
      Assert.assertEquals(
          Collections.singletonList(plan), visitor.visitTTL(plan, FAKE_USER_ENTITY));
    }
  }

  @Test
  public void testTTLDeduplicatesOverlappingAuthorizations() {
    permissionManager.setAuthorizedPaths(
        List.of(
            new PartialPath(new String[] {"root", "db", "device", "**"}),
            new PartialPath(new String[] {"root", "db", "device", "s1"})));
    final List<ConfigPhysicalPlan> plans =
        skipVisitor.visitTTL(
            new SetTTLPlan(new String[] {"root", "db", "**"}, 100), FAKE_USER_ENTITY);

    Assert.assertEquals(1, plans.size());
    Assert.assertArrayEquals(
        new String[] {"root", "db", "device", "**"}, ((SetTTLPlan) plans.get(0)).getPathPattern());
  }

  @Test
  public void testTTLSkipsAncestorOfAuthorizedPath() {
    final SetTTLPlan plan = new SetTTLPlan(new String[] {"root", "db"}, 100);

    Assert.assertTrue(skipVisitor.visitTTL(plan, FAKE_USER_ENTITY).isEmpty());
    Assert.assertThrows(
        AccessDeniedException.class, () -> throwVisitor.visitTTL(plan, FAKE_USER_ENTITY));
  }

  @Test
  public void testTTLWithFullPathAuthorization() {
    final String[] path = new String[] {"root", "db", "device"};
    permissionManager.setAuthorizedPaths(Collections.singletonList(new PartialPath(path)));
    final SetTTLPlan plan = new SetTTLPlan(path, 100);

    for (final PipeConfigTreePrivilegeParseVisitor visitor : List.of(skipVisitor, throwVisitor)) {
      final SetTTLPlan authorizedPlan =
          (SetTTLPlan) visitor.visitTTL(plan, FAKE_USER_ENTITY).get(0);
      Assert.assertArrayEquals(path, authorizedPlan.getPathPattern());
      Assert.assertEquals(100, authorizedPlan.getTTL());
    }
  }

  @Test
  public void testTTLExactPathCoveredByMultiLevelWildcardGrant() {
    permissionManager.setAuthorizedPaths(
        Collections.singletonList(new PartialPath(new String[] {"root", "db", "**"})));
    final SetTTLPlan plan = new SetTTLPlan(new String[] {"root", "db"}, 100);

    final List<ConfigPhysicalPlan> plans = skipVisitor.visitTTL(plan, FAKE_USER_ENTITY);

    Assert.assertEquals(1, plans.size());
    Assert.assertArrayEquals(
        new String[] {"root", "db"}, ((SetTTLPlan) plans.get(0)).getPathPattern());
  }

  @Test
  public void testAuthenticatedSourceCanTransferUnboundSchemaTemplate() throws Exception {
    final ConfigNode oldConfigNode = ConfigNode.getInstance();
    try {
      final ConfigNode configNode = Mockito.mock(ConfigNode.class);
      final ConfigManager configManager = Mockito.mock(ConfigManager.class);
      final PermissionManager permissionManager = Mockito.mock(PermissionManager.class);
      final ClusterSchemaManager schemaManager = Mockito.mock(ClusterSchemaManager.class);
      final TGetPathsSetTemplatesResp response =
          new TGetPathsSetTemplatesResp()
              .setStatus(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()))
              .setPathList(Collections.emptyList());
      Mockito.when(configNode.getConfigManager()).thenReturn(configManager);
      Mockito.when(configManager.getPermissionManager()).thenReturn(permissionManager);
      Mockito.when(configManager.getClusterSchemaManager()).thenReturn(schemaManager);
      Mockito.when(
              permissionManager.checkUserPrivileges(
                  Mockito.anyString(), Mockito.any(PrivilegeUnion.class)))
          .thenReturn(
              new TPermissionInfoResp(new TSStatus(TSStatusCode.NO_PERMISSION.getStatusCode())));
      Mockito.when(
              schemaManager.getPathsSetTemplate(
                  Mockito.eq("template_name"), Mockito.any(PathPatternTree.class)))
          .thenReturn(response);
      ConfigNode.setInstance(configNode);

      final CreateSchemaTemplatePlan plan = createSchemaTemplatePlan();
      final UserEntity sourceUser = new UserEntity(1L, "pipe_source_user", "");
      Assert.assertEquals(
          Collections.singletonList(plan), skipVisitor.visitCreateSchemaTemplate(plan, sourceUser));
      Assert.assertTrue(skipVisitor.visitCreateSchemaTemplate(plan, null).isEmpty());
    } finally {
      ConfigNode.setInstance(oldConfigNode);
    }
  }

  @Test
  public void testSourcePrivilegeTrimDoesNotFallbackToTableDefaultForTreePlan() throws Exception {
    final PipeConfigRegionWritePlanEvent unauthorizedTreeEvent =
        new PipeConfigRegionWritePlanEvent(
            new SetTTLPlan(new String[] {"root", "db2", "device", "measurement"}, 100), false);

    final TestIoTDBConfigRegionSource skipSource = new TestIoTDBConfigRegionSource(true);
    Assert.assertTrue(skipSource.trimRealtimeEventByPrivilege(unauthorizedTreeEvent).isEmpty());

    final PipeConfigRegionWritePlanEvent trimmedTreeEvent =
        (PipeConfigRegionWritePlanEvent)
            skipSource
                .trimRealtimeEventByPrivilege(
                    new PipeConfigRegionWritePlanEvent(
                        new SetTTLPlan(new String[] {"root", "*", "device", "measurement"}, 100),
                        false))
                .get(0);
    Assert.assertArrayEquals(
        new String[] {"root", "db", "device", "measurement"},
        ((SetTTLPlan) trimmedTreeEvent.getConfigPhysicalPlan()).getPathPattern());

    final TestIoTDBConfigRegionSource throwSource = new TestIoTDBConfigRegionSource(false);
    Assert.assertThrows(
        AccessDeniedException.class,
        () -> throwSource.trimRealtimeEventByPrivilege(unauthorizedTreeEvent));
  }

  @Test
  public void testSourceTransfersAllAuthorizedTTLPlans() throws Exception {
    permissionManager.setAuthorizedPaths(
        List.of(
            new PartialPath(new String[] {"root", "db", "device1"}),
            new PartialPath(new String[] {"root", "db", "device2"})));
    final TestIoTDBConfigRegionSource source = new TestIoTDBConfigRegionSource(true);
    Assert.assertEquals(
        2,
        source
            .trimRealtimeEventByPrivilege(
                new PipeConfigRegionWritePlanEvent(
                    new SetTTLPlan(new String[] {"root", "db", "**"}, 100), false))
            .size());
  }

  @Test
  public void testSourceTrimsDatabaseTTLAfterPipePattern() throws Exception {
    final SetTTLPlan plan = new SetTTLPlan(new String[] {"root", "db"}, 100);
    plan.setDataBase(true);
    final ConfigPhysicalPlan parsedPlan =
        IoTDBConfigRegionSource.TREE_PATTERN_PARSE_VISITOR
            .visitTTL(plan, new IoTDBTreePattern("root.**"))
            .orElseThrow(AssertionError::new);
    Assert.assertTrue(((SetTTLPlan) parsedPlan).isDataBase());
    final PipeConfigRegionWritePlanEvent trimmed =
        (PipeConfigRegionWritePlanEvent)
            new TestIoTDBConfigRegionSource(true)
                .trimRealtimeEventByPrivilege(new PipeConfigRegionWritePlanEvent(parsedPlan, false))
                .get(0);
    Assert.assertArrayEquals(
        new String[] {"root", "db", "device", "**"},
        ((SetTTLPlan) trimmed.getConfigPhysicalPlan()).getPathPattern());
    Assert.assertFalse(((SetTTLPlan) trimmed.getConfigPhysicalPlan()).isDataBase());
  }

  private static class TestIoTDBConfigRegionSource extends IoTDBConfigRegionSource {

    private TestIoTDBConfigRegionSource(final boolean skip)
        throws NoSuchFieldException, IllegalAccessException {
      userEntity = new UserEntity(0L, "", "");
      skipIfNoPrivileges = skip;

      final Field visitorField =
          IoTDBConfigRegionSource.class.getDeclaredField("treePrivilegeParseVisitor");
      visitorField.setAccessible(true);
      visitorField.set(this, new PipeConfigTreePrivilegeParseVisitor(skip));
    }
  }

  private static CreateSchemaTemplatePlan createSchemaTemplatePlan() throws Exception {
    return new CreateSchemaTemplatePlan(
        new Template(
                "template_name",
                Collections.singletonList("s1"),
                Collections.singletonList(TSDataType.INT32),
                Collections.singletonList(TSEncoding.RLE),
                Collections.singletonList(CompressionType.SNAPPY))
            .serialize()
            .array());
  }

  private static class TestPermissionManager extends PermissionManager {

    private BiFunction<String, PrivilegeUnion, Boolean> checkUserPrivileges =
        (userName, privilegeUnion) -> true;
    private List<PartialPath> authorizedPaths =
        Collections.singletonList(new PartialPath(new String[] {"root", "db", "device", "**"}));

    public TestPermissionManager() {
      super(null, null);
    }

    @Override
    public TPermissionInfoResp checkUserPrivileges(
        final String username, final PrivilegeUnion union) {
      return checkUserPrivileges.apply(username, union)
          ? new TPermissionInfoResp(StatusUtils.OK)
          : new TPermissionInfoResp(new TSStatus(TSStatusCode.NO_PERMISSION.getStatusCode()));
    }

    private void setUserPrivilege(
        final BiFunction<String, PrivilegeUnion, Boolean> checkUserPrivileges) {
      this.checkUserPrivileges = checkUserPrivileges;
    }

    @Override
    public PathPatternTree fetchRawAuthorizedPTree(
        final String userName, final PrivilegeType type) {
      final PathPatternTree tree = new PathPatternTree();
      authorizedPaths.forEach(tree::appendPathPattern);
      tree.constructTree();
      return tree;
    }

    private void setAuthorizedPaths(final List<PartialPath> authorizedPaths) {
      this.authorizedPaths = authorizedPaths;
    }

    @Override
    public TPermissionInfoResp checkRoleOfUser(String username, String rolename) {
      return Objects.equals(username, rolename)
          ? new TPermissionInfoResp(StatusUtils.OK)
          : new TPermissionInfoResp(new TSStatus(TSStatusCode.USER_NOT_HAS_ROLE.getStatusCode()));
    }
  }
}
