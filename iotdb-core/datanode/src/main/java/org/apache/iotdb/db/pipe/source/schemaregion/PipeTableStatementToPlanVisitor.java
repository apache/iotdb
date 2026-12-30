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

import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Node;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.CreateOrUpdateTableDeviceNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.CreateOrUpdateTableDeviceVariantNode;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.AstVisitor;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.CreateOrUpdateDevice;

public class PipeTableStatementToPlanVisitor implements AstVisitor<PlanNode, Void> {
  @Override
  public PlanNode visitNode(final Node node, final Void context) {
    throw new UnsupportedOperationException(
        String.format(
            DataNodePipeMessages
                .PIPE_EXCEPTION_PIPESTATEMENTTOPLANVISITOR_DOES_NOT_SUPPORT_VISITING_GENERAL_590C6BD7,
            node));
  }

  @Override
  public PlanNode visitCreateOrUpdateDevice(final CreateOrUpdateDevice node, final Void context) {
    return node.hasVariantBinding()
        ? new CreateOrUpdateTableDeviceVariantNode(
            new PlanNodeId(""),
            node.getDatabase(),
            node.getTable(),
            node.getDeviceIdList(),
            node.getAttributeNameList(),
            node.getAttributeValueList(),
            node.getVariantColumnNum(),
            node.getVariantColumnNames(),
            node.getVariantColumnTypeList())
        : new CreateOrUpdateTableDeviceNode(
            new PlanNodeId(""),
            node.getDatabase(),
            node.getTable(),
            node.getDeviceIdList(),
            node.getAttributeNameList(),
            node.getAttributeValueList());
  }
}
