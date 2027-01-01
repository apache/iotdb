/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.pipe.source.schemaregion;

import org.apache.iotdb.commons.audit.IAuditEntity;
import org.apache.iotdb.commons.exception.auth.AccessDeniedException;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.PlanVisitor;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalDeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.CreateOrUpdateTableDeviceNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.CreateOrUpdateTableDeviceVariantNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableDeviceAttributeUpdateNode;
import org.apache.iotdb.db.storageengine.dataregion.modification.TableDeletionEntry;

import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

public class PipePlanTablePrivilegeParseVisitor
    implements PlanVisitor<Optional<PlanNode>, IAuditEntity> {

  private final boolean skip;

  public PipePlanTablePrivilegeParseVisitor() {
    this(true);
  }

  public PipePlanTablePrivilegeParseVisitor(final boolean skip) {
    this.skip = skip;
  }

  @Override
  public Optional<PlanNode> visitPlan(final PlanNode node, final IAuditEntity auditEntity) {
    return Optional.of(node);
  }

  @Override
  public Optional<PlanNode> visitCreateOrUpdateTableDevice(
      final CreateOrUpdateTableDeviceNode node, final IAuditEntity auditEntity) {
    return AuthorityChecker.getAccessControl()
            .checkCanSelectFromTable4Pipe(
                auditEntity.getUsername(),
                new QualifiedObjectName(node.getDatabase(), node.getTableName()),
                auditEntity)
        ? Optional.of(node)
        : Optional.empty();
  }

  @Override
  public Optional<PlanNode> visitCreateOrUpdateTableDeviceVariant(
      final CreateOrUpdateTableDeviceVariantNode node, final IAuditEntity auditEntity) {
    return AuthorityChecker.getAccessControl()
            .checkCanSelectFromTable4Pipe(
                auditEntity.getUsername(),
                new QualifiedObjectName(node.getDatabase(), node.getTableName()),
                auditEntity)
        ? Optional.of(node)
        : Optional.empty();
  }

  @Override
  public Optional<PlanNode> visitTableDeviceAttributeUpdate(
      final TableDeviceAttributeUpdateNode node, final IAuditEntity auditEntity) {
    return AuthorityChecker.getAccessControl()
            .checkCanSelectFromTable4Pipe(
                auditEntity.getUsername(),
                new QualifiedObjectName(node.getDatabase(), node.getTableName()),
                auditEntity)
        ? Optional.of(node)
        : Optional.empty();
  }

  @Override
  public Optional<PlanNode> visitDeleteData(
      final RelationalDeleteDataNode node, final IAuditEntity auditEntity) {
    final List<TableDeletionEntry> modEntries =
        node.getModEntries().stream()
            .filter(
                entry ->
                    AuthorityChecker.getAccessControl()
                        .checkCanSelectFromTable4Pipe(
                            auditEntity.getUsername(),
                            new QualifiedObjectName(node.getDatabaseName(), entry.getTableName()),
                            auditEntity))
            .collect(Collectors.toList());
    if (!skip && modEntries.size() != node.getModEntries().size()) {
      throw new AccessDeniedException(
          DataNodePipeMessages.NOT_HAS_PRIVILEGE_TO_TRANSFER_EVENT + node);
    }
    return !modEntries.isEmpty()
        ? Optional.of(
            new RelationalDeleteDataNode(node.getPlanNodeId(), modEntries, node.getDatabaseName()))
        : Optional.empty();
  }
}
