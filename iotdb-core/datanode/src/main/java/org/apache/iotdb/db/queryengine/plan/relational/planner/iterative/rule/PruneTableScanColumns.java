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

package org.apache.iotdb.db.queryengine.plan.relational.planner.iterative.rule;

import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.TableScanNode;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ColumnSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.Metadata;
import org.apache.iotdb.db.queryengine.plan.relational.planner.SymbolsExtractor;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.AggregationTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.DeviceTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.ExternalTsFileScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.InformationSchemaTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.TreeAlignedDeviceViewScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.TreeDeviceViewScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.TreeNonAlignedDeviceViewScanNode;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static java.util.Objects.requireNonNull;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.node.Patterns.tableScan;

/** This is a special case of PushProjectionIntoTableScan that performs only column pruning. */
public class PruneTableScanColumns extends ProjectOffPushDownRule<TableScanNode> {
  private final Metadata metadata;

  public PruneTableScanColumns(Metadata metadata) {
    super(tableScan());
    this.metadata =
        requireNonNull(metadata, DataNodeQueryMessages.EXCEPTION_METADATA_IS_NULL_6F8F9BA0);
  }

  @Override
  protected Optional<PlanNode> pushDownProjectOff(
      Context context, TableScanNode node, Set<Symbol> referencedOutputs) {
    return pruneColumns(node, referencedOutputs);
  }

  public static Optional<PlanNode> pruneColumns(TableScanNode node, Set<Symbol> referencedOutputs) {
    if (node instanceof AggregationTableScanNode) {
      return Optional.empty();
    }
    // Every selected tree measurement contributes rows (timestamp union or longest series),
    // even for count(*) or a projection that only references another measurement.
    if (node instanceof ExternalTsFileScanNode external && external.isTreeDeviceScan()) {
      return Optional.empty();
    }
    if (node instanceof TreeDeviceViewScanNode && referencedOutputs.isEmpty()) {
      return Optional.empty();
    }
    List<Symbol> newOutputs = new ArrayList<>();
    Map<Symbol, ColumnSchema> newAssignments = new LinkedHashMap<>();
    for (Symbol symbol : node.getOutputSymbols()) {
      if (referencedOutputs.contains(symbol)) {
        newOutputs.add(symbol);
        newAssignments.put(symbol, node.getAssignments().get(symbol));
      }
    }
    if (newOutputs.size() == node.getOutputSymbols().size()) {
      return Optional.empty();
    }

    // add entry in PushDownPredicate
    if (node.getPushDownPredicate() != null) {
      SymbolsExtractor.extractUnique(node.getPushDownPredicate())
          .forEach(symbol -> newAssignments.put(symbol, node.getAssignments().get(symbol)));
    }

    if (node instanceof DeviceTableScanNode) {
      DeviceTableScanNode deviceTableScanNode = (DeviceTableScanNode) node;
      // add time entry if TimePredicate exists
      deviceTableScanNode
          .getTimePredicate()
          .ifPresent(
              timePredicate ->
                  SymbolsExtractor.extractUnique(timePredicate)
                      .forEach(
                          symbol -> newAssignments.put(symbol, node.getAssignments().get(symbol))));

      if (node instanceof TreeAlignedDeviceViewScanNode) {
        TreeAlignedDeviceViewScanNode treeDeviceViewScanNode =
            (TreeAlignedDeviceViewScanNode) deviceTableScanNode;
        TreeAlignedDeviceViewScanNode prunedNode =
            new TreeAlignedDeviceViewScanNode(
                deviceTableScanNode.getPlanNodeId(),
                deviceTableScanNode.getQualifiedObjectName(),
                newOutputs,
                newAssignments,
                deviceTableScanNode.getDeviceEntries(),
                deviceTableScanNode.getTagAndAttributeIndexMap(),
                deviceTableScanNode.getScanOrder(),
                deviceTableScanNode.getTimePredicate().orElse(null),
                deviceTableScanNode.getPushDownPredicate(),
                deviceTableScanNode.getPushDownLimit(),
                deviceTableScanNode.getPushDownOffset(),
                deviceTableScanNode.isPushLimitToEachDevice(),
                deviceTableScanNode.containsNonAlignedDevice(),
                treeDeviceViewScanNode.getTreeDBName(),
                treeDeviceViewScanNode.getMeasurementColumnNameMap());
        prunedNode.setRegionReplicaSet(deviceTableScanNode.getRegionReplicaSet());
        return Optional.of(deviceTableScanNode.copyDeviceEntryDataSetTo(prunedNode));
      } else if (node instanceof TreeNonAlignedDeviceViewScanNode) {
        TreeNonAlignedDeviceViewScanNode treeDeviceViewScanNode =
            (TreeNonAlignedDeviceViewScanNode) deviceTableScanNode;
        TreeNonAlignedDeviceViewScanNode prunedNode =
            new TreeNonAlignedDeviceViewScanNode(
                deviceTableScanNode.getPlanNodeId(),
                deviceTableScanNode.getQualifiedObjectName(),
                newOutputs,
                newAssignments,
                deviceTableScanNode.getDeviceEntries(),
                deviceTableScanNode.getTagAndAttributeIndexMap(),
                deviceTableScanNode.getScanOrder(),
                deviceTableScanNode.getTimePredicate().orElse(null),
                deviceTableScanNode.getPushDownPredicate(),
                deviceTableScanNode.getPushDownLimit(),
                deviceTableScanNode.getPushDownOffset(),
                deviceTableScanNode.isPushLimitToEachDevice(),
                deviceTableScanNode.containsNonAlignedDevice(),
                treeDeviceViewScanNode.getTreeDBName(),
                treeDeviceViewScanNode.getMeasurementColumnNameMap());
        prunedNode.setRegionReplicaSet(deviceTableScanNode.getRegionReplicaSet());
        return Optional.of(deviceTableScanNode.copyDeviceEntryDataSetTo(prunedNode));
      } else if (node instanceof TreeDeviceViewScanNode) {
        TreeDeviceViewScanNode treeDeviceViewScanNode =
            (TreeDeviceViewScanNode) deviceTableScanNode;
        TreeDeviceViewScanNode prunedNode =
            new TreeDeviceViewScanNode(
                deviceTableScanNode.getPlanNodeId(),
                deviceTableScanNode.getQualifiedObjectName(),
                newOutputs,
                newAssignments,
                deviceTableScanNode.getDeviceEntries(),
                deviceTableScanNode.getTagAndAttributeIndexMap(),
                deviceTableScanNode.getScanOrder(),
                deviceTableScanNode.getTimePredicate().orElse(null),
                deviceTableScanNode.getPushDownPredicate(),
                deviceTableScanNode.getPushDownLimit(),
                deviceTableScanNode.getPushDownOffset(),
                deviceTableScanNode.isPushLimitToEachDevice(),
                deviceTableScanNode.containsNonAlignedDevice(),
                treeDeviceViewScanNode.getTreeDBName(),
                treeDeviceViewScanNode.getMeasurementColumnNameMap());
        prunedNode.setRegionReplicaSet(deviceTableScanNode.getRegionReplicaSet());
        return Optional.of(deviceTableScanNode.copyDeviceEntryDataSetTo(prunedNode));
      } else if (node instanceof ExternalTsFileScanNode externalTsFileScanNode) {
        ExternalTsFileScanNode prunedNode =
            new ExternalTsFileScanNode(
                deviceTableScanNode.getPlanNodeId(),
                deviceTableScanNode.getQualifiedObjectName(),
                newOutputs,
                newAssignments,
                deviceTableScanNode.getPushDownPredicate(),
                deviceTableScanNode.getPushDownLimit(),
                deviceTableScanNode.getPushDownOffset(),
                deviceTableScanNode.getTimePredicate().orElse(null),
                deviceTableScanNode.getScanOrder(),
                deviceTableScanNode.isPushLimitToEachDevice(),
                deviceTableScanNode.getTagAndAttributeIndexMap(),
                externalTsFileScanNode.getExternalTsFileQueryResource(),
                externalTsFileScanNode.getDeviceEntryIndexes(),
                externalTsFileScanNode.getDeviceTaskPartitionIndex(),
                externalTsFileScanNode.getSchemaFilter());
        prunedNode.setRegionReplicaSet(deviceTableScanNode.getRegionReplicaSet());
        return Optional.of(deviceTableScanNode.copyDeviceEntryDataSetTo(prunedNode));
      } else {
        DeviceTableScanNode prunedNode =
            new DeviceTableScanNode(
                deviceTableScanNode.getPlanNodeId(),
                deviceTableScanNode.getQualifiedObjectName(),
                newOutputs,
                newAssignments,
                deviceTableScanNode.getDeviceEntries(),
                deviceTableScanNode.getTagAndAttributeIndexMap(),
                deviceTableScanNode.getScanOrder(),
                deviceTableScanNode.getTimePredicate().orElse(null),
                deviceTableScanNode.getPushDownPredicate(),
                deviceTableScanNode.getPushDownLimit(),
                deviceTableScanNode.getPushDownOffset(),
                deviceTableScanNode.isPushLimitToEachDevice(),
                deviceTableScanNode.containsNonAlignedDevice());
        prunedNode.setRegionReplicaSet(deviceTableScanNode.getRegionReplicaSet());
        return Optional.of(deviceTableScanNode.copyDeviceEntryDataSetTo(prunedNode));
      }
    } else if (node instanceof InformationSchemaTableScanNode) {
      // For the convenience of process in execution stage, column-prune for
      // InformationSchemaTableScanNode is
      // not supported now.
      return Optional.empty();
    } else {
      throw new UnsupportedOperationException(
          String.format(
              DataNodeQueryMessages.QUERY_EXCEPTION_UNKNOWN_TABLESCANNODE_TYPE_S_6246EF1E,
              node.getClass().getSimpleName()));
    }
  }
}
