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

package org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema;

import org.apache.iotdb.commons.consensus.ConsensusGroupId;
import org.apache.iotdb.commons.consensus.SchemaRegionId;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.read.TableDeviceSourceNode;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.TableDeviceSchemaFetcher;
import org.apache.iotdb.db.schemaengine.SchemaEngine;
import org.apache.iotdb.db.schemaengine.schemaregion.ISchemaRegion;

public class TableSchemaQuerySuccessfulCallbackVisitor
    extends AbstractTableSchemaQueryAttributeSecurityVisitor<Void> {
  private final long invalidationVersion;

  public TableSchemaQuerySuccessfulCallbackVisitor(long invalidationVersion) {
    this.invalidationVersion = invalidationVersion;
  }

  public static long getLocalInvalidationVersion(ConsensusGroupId groupId) {
    if (groupId instanceof SchemaRegionId regionId) {
      ISchemaRegion region = SchemaEngine.getInstance().getSchemaRegion(regionId);
      if (region != null) {
        return region.getAttributeInvalidationVersion();
      }
    }
    return Long.MIN_VALUE;
  }

  @Override
  protected Void visitTableDeviceSourceNode(
      final TableDeviceSourceNode node, final ConsensusGroupId context) {
    TableDeviceSchemaFetcher.getInstance()
        .getAttributeGuard()
        .addFetchedRegion(context.getId(), invalidationVersion);
    return null;
  }
}
