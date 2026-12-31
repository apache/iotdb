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

import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.IPlanVisitor;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeType;
import org.apache.iotdb.db.queryengine.plan.analyze.IAnalysis;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.PlanVisitor;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.WritePlanNode;
import org.apache.iotdb.db.schemaengine.schemaregion.SchemaRegionPlanType;
import org.apache.iotdb.db.schemaengine.schemaregion.SchemaRegionPlanVisitor;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * {@link CreateOrUpdateTableDeviceNode} extended with VARIANT column bindings. It is a separate
 * plan node type so that the serialization of {@link CreateOrUpdateTableDeviceNode} stays
 * byte-compatible with older versions: this node is only produced when the request binds variant
 * types, which requires a table with VARIANT columns that cannot exist before every DataNode is
 * upgraded.
 */
public class CreateOrUpdateTableDeviceVariantNode extends CreateOrUpdateTableDeviceNode {

  // Total number of VARIANT columns of the table, needed to initialize the variant types array of
  // a newly created device
  private final int variantColumnNum;

  // VARIANT column names in TsTable variant column order, aligned with variantColumnNum
  private final List<String> variantColumnNames;

  // For each device in deviceIdList, the concrete types to bind aligned with variantColumnNames; a
  // null element means no binding for that column, and a null array means no binding at all
  private final List<TSDataType[]> variantColumnTypeList;

  public static final CreateOrUpdateTableDeviceVariantNode MOCK_INSTANCE =
      new CreateOrUpdateTableDeviceVariantNode(
          new PlanNodeId(""),
          null,
          null,
          null,
          null,
          null,
          0,
          Collections.emptyList(),
          Collections.emptyList());

  public CreateOrUpdateTableDeviceVariantNode(
      final PlanNodeId id,
      final String database,
      final String tableName,
      final List<Object[]> deviceIdList,
      final List<String> attributeNameList,
      final List<Object[]> attributeValueList,
      final int variantColumnNum,
      final List<String> variantColumnNames,
      final List<TSDataType[]> variantColumnTypeList) {
    super(id, database, tableName, deviceIdList, attributeNameList, attributeValueList);
    this.variantColumnNum = variantColumnNum;
    this.variantColumnNames =
        Objects.isNull(variantColumnNames) ? Collections.emptyList() : variantColumnNames;
    this.variantColumnTypeList =
        Objects.isNull(variantColumnTypeList) ? Collections.emptyList() : variantColumnTypeList;
  }

  public CreateOrUpdateTableDeviceVariantNode(
      final PlanNodeId id,
      final TRegionReplicaSet regionReplicaSet,
      final String database,
      final String tableName,
      final List<Object[]> deviceIdList,
      final List<String> attributeNameList,
      final List<Object[]> attributeValueList,
      final int variantColumnNum,
      final List<String> variantColumnNames,
      final List<TSDataType[]> variantColumnTypeList) {
    super(
        id,
        regionReplicaSet,
        database,
        tableName,
        deviceIdList,
        attributeNameList,
        attributeValueList);
    this.variantColumnNum = variantColumnNum;
    this.variantColumnNames =
        Objects.isNull(variantColumnNames) ? Collections.emptyList() : variantColumnNames;
    this.variantColumnTypeList =
        Objects.isNull(variantColumnTypeList) ? Collections.emptyList() : variantColumnTypeList;
  }

  @Override
  public PlanNodeType getType() {
    return PlanNodeType.CREATE_OR_UPDATE_TABLE_DEVICE_VARIANT;
  }

  public int getVariantColumnNum() {
    return variantColumnNum;
  }

  public List<String> getVariantColumnNames() {
    return variantColumnNames;
  }

  public List<TSDataType[]> getVariantColumnTypeList() {
    return variantColumnTypeList;
  }

  @Override
  public PlanNode clone() {
    return new CreateOrUpdateTableDeviceVariantNode(
        id,
        regionReplicaSet,
        database,
        tableName,
        deviceIdList,
        attributeNameList,
        attributeValueList,
        variantColumnNum,
        variantColumnNames,
        variantColumnTypeList);
  }

  @Override
  protected void serializeAttributes(final ByteBuffer byteBuffer) {
    PlanNodeType.CREATE_OR_UPDATE_TABLE_DEVICE_VARIANT.serialize(byteBuffer);
    writeAttributes(byteBuffer);
    writeVariantAttributes(byteBuffer);
  }

  @Override
  protected void serializeAttributes(final DataOutputStream stream) throws IOException {
    PlanNodeType.CREATE_OR_UPDATE_TABLE_DEVICE_VARIANT.serialize(stream);
    writeAttributes(stream);
    writeVariantAttributes(stream);
  }

  private void writeVariantAttributes(final ByteBuffer byteBuffer) {
    ReadWriteIOUtils.write(variantColumnNum, byteBuffer);
    ReadWriteIOUtils.write(variantColumnNames.size(), byteBuffer);
    for (final String variantColumnName : variantColumnNames) {
      ReadWriteIOUtils.write(variantColumnName, byteBuffer);
    }
    for (int i = 0; i < getDeviceIdList().size(); i++) {
      final TSDataType[] variantColumnTypes =
          i < variantColumnTypeList.size() ? variantColumnTypeList.get(i) : null;
      for (int j = 0; j < variantColumnNum; j++) {
        final TSDataType variantColumnType =
            Objects.nonNull(variantColumnTypes) && j < variantColumnTypes.length
                ? variantColumnTypes[j]
                : null;
        ReadWriteIOUtils.write(
            Objects.isNull(variantColumnType) ? (byte) -1 : variantColumnType.getType(),
            byteBuffer);
      }
    }
  }

  private void writeVariantAttributes(final DataOutputStream stream) throws IOException {
    ReadWriteIOUtils.write(variantColumnNum, stream);
    ReadWriteIOUtils.write(variantColumnNames.size(), stream);
    for (final String variantColumnName : variantColumnNames) {
      ReadWriteIOUtils.write(variantColumnName, stream);
    }
    for (int i = 0; i < getDeviceIdList().size(); i++) {
      final TSDataType[] variantColumnTypes =
          i < variantColumnTypeList.size() ? variantColumnTypeList.get(i) : null;
      for (int j = 0; j < variantColumnNum; j++) {
        final TSDataType variantColumnType =
            Objects.nonNull(variantColumnTypes) && j < variantColumnTypes.length
                ? variantColumnTypes[j]
                : null;
        ReadWriteIOUtils.write(
            Objects.isNull(variantColumnType) ? (byte) -1 : variantColumnType.getType(), stream);
      }
    }
  }

  public static CreateOrUpdateTableDeviceVariantNode deserialize(final ByteBuffer buffer) {
    final CommonAttributes attributes = readAttributes(buffer);
    final int variantColumnNum = ReadWriteIOUtils.readInt(buffer);
    final int variantColumnNameNum = ReadWriteIOUtils.readInt(buffer);
    final List<String> variantColumnNames = new ArrayList<>(variantColumnNameNum);
    for (int i = 0; i < variantColumnNameNum; i++) {
      variantColumnNames.add(ReadWriteIOUtils.readString(buffer));
    }
    final List<TSDataType[]> variantColumnTypeList =
        new ArrayList<>(attributes.deviceIdList.size());
    for (int i = 0; i < attributes.deviceIdList.size(); i++) {
      final TSDataType[] variantColumnTypes = new TSDataType[variantColumnNum];
      for (int j = 0; j < variantColumnNum; j++) {
        final byte typeCode = ReadWriteIOUtils.readByte(buffer);
        variantColumnTypes[j] = typeCode < 0 ? null : TSDataType.getTsDataType(typeCode);
      }
      variantColumnTypeList.add(variantColumnTypes);
    }
    final PlanNodeId planNodeId = PlanNodeId.deserialize(buffer);
    return new CreateOrUpdateTableDeviceVariantNode(
        planNodeId,
        attributes.database,
        attributes.tableName,
        attributes.deviceIdList,
        attributes.attributeNameList,
        attributes.attributeValueList,
        variantColumnNum,
        variantColumnNames,
        variantColumnTypeList);
  }

  @Override
  public List<WritePlanNode> splitByPartition(final IAnalysis analysis) {
    final Map<TRegionReplicaSet, List<Integer>> splitMap = partitionDeviceIndices(analysis);
    final List<WritePlanNode> result = new ArrayList<>(splitMap.size());
    for (final Map.Entry<TRegionReplicaSet, List<Integer>> entry : splitMap.entrySet()) {
      final List<Object[]> subDeviceIdList = new ArrayList<>(entry.getValue().size());
      final List<Object[]> subAttributeValueList = new ArrayList<>(entry.getValue().size());
      final List<TSDataType[]> subVariantColumnTypeList = new ArrayList<>(entry.getValue().size());
      for (final Integer index : entry.getValue()) {
        subDeviceIdList.add(deviceIdList.get(index));
        subAttributeValueList.add(attributeValueList.get(index));
        subVariantColumnTypeList.add(
            index < variantColumnTypeList.size() ? variantColumnTypeList.get(index) : null);
      }
      result.add(
          new CreateOrUpdateTableDeviceVariantNode(
              getPlanNodeId(),
              entry.getKey(),
              database,
              tableName,
              subDeviceIdList,
              attributeNameList,
              subAttributeValueList,
              variantColumnNum,
              variantColumnNames,
              subVariantColumnTypeList));
    }
    return result;
  }

  @Override
  public <R, C> R accept(final IPlanVisitor<R, C> visitor, C context) {
    return ((PlanVisitor<R, C>) visitor).visitCreateOrUpdateTableDeviceVariant(this, context);
  }

  @Override
  public boolean equals(final Object o) {
    if (!super.equals(o)) {
      return false;
    }
    final CreateOrUpdateTableDeviceVariantNode node = (CreateOrUpdateTableDeviceVariantNode) o;
    return variantColumnNum == node.variantColumnNum
        && Objects.equals(variantColumnNames, node.variantColumnNames)
        && variantColumnTypeListEquals(variantColumnTypeList, node.variantColumnTypeList);
  }

  private static boolean variantColumnTypeListEquals(
      final List<TSDataType[]> left, final List<TSDataType[]> right) {
    if (left.size() != right.size()) {
      return false;
    }
    for (int i = 0; i < left.size(); i++) {
      if (!Arrays.equals(left.get(i), right.get(i))) {
        return false;
      }
    }
    return true;
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        super.hashCode(),
        variantColumnNum,
        variantColumnNames,
        variantColumnTypeList.stream().map(Arrays::hashCode).collect(Collectors.toList()));
  }

  @Override
  public SchemaRegionPlanType getPlanType() {
    return SchemaRegionPlanType.CREATE_TABLE_DEVICE_VARIANT;
  }

  @Override
  public <R, C> R accept(final SchemaRegionPlanVisitor<R, C> visitor, final C context) {
    return visitor.visitCreateOrUpdateTableDeviceVariant(this, context);
  }
}
