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

package org.apache.iotdb.db.queryengine.plan.relational.sql.ast;

import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.AstMemoryEstimationHelper;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IAstVisitor;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Node;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.RamUsageEstimator;

import javax.annotation.Nonnull;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.iotdb.db.storageengine.dataregion.memtable.DeviceIDFactory.truncateTailingNull;

public class CreateOrUpdateDevice extends Statement {
  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(CreateOrUpdateDevice.class);

  private final String database;

  private final String table;

  private final List<Object[]> deviceIdList;

  private final List<String> attributeNameList;

  private final List<Object[]> attributeValueList;

  // Total number of VARIANT columns of the table, needed to initialize the variant types array of
  // a newly created device
  private final int variantColumnNum;

  // VARIANT column names in TsTable variant column order, aligned with variantColumnNum
  private final List<String> variantColumnNames;

  // Variant binding payload: for each device, the concrete types to bind aligned with the table's
  // VARIANT columns in TsTable order; a null element means no binding for that column
  private final List<TSDataType[]> variantColumnTypeList;

  // The attributeValueList can be shorter than the "attributeNameList"
  // Which means that the missing attribute values at tail are all "null"s
  public CreateOrUpdateDevice(
      final String database,
      final String table,
      final @Nonnull List<Object[]> deviceIdList,
      final List<String> attributeNameList,
      final @Nonnull List<Object[]> attributeValueList) {
    this(
        database,
        table,
        deviceIdList,
        attributeNameList,
        attributeValueList,
        0,
        Collections.emptyList(),
        Collections.emptyList());
  }

  public CreateOrUpdateDevice(
      final String database,
      final String table,
      final @Nonnull List<Object[]> deviceIdList,
      final List<String> attributeNameList,
      final @Nonnull List<Object[]> attributeValueList,
      final int variantColumnNum,
      final List<TSDataType[]> variantColumnTypeList) {
    this(
        database,
        table,
        deviceIdList,
        attributeNameList,
        attributeValueList,
        variantColumnNum,
        Collections.emptyList(),
        variantColumnTypeList);
  }

  public CreateOrUpdateDevice(
      final String database,
      final String table,
      final @Nonnull List<Object[]> deviceIdList,
      final List<String> attributeNameList,
      final @Nonnull List<Object[]> attributeValueList,
      final int variantColumnNum,
      final List<String> variantColumnNames,
      final List<TSDataType[]> variantColumnTypeList) {
    super(null);
    this.database = database;
    this.table = table;
    // Truncate the tailing null
    this.deviceIdList = truncateTailingNull(deviceIdList);
    this.attributeNameList = attributeNameList;
    this.attributeValueList = attributeValueList;
    this.variantColumnNum = variantColumnNum;
    this.variantColumnNames = variantColumnNames;
    this.variantColumnTypeList = variantColumnTypeList;
  }

  public String getDatabase() {
    return database;
  }

  public String getTable() {
    return table;
  }

  public List<Object[]> getDeviceIdList() {
    return deviceIdList;
  }

  public List<String> getAttributeNameList() {
    return attributeNameList;
  }

  public List<Object[]> getAttributeValueList() {
    return attributeValueList;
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
  public <R, C> R accept(final IAstVisitor<R, C> visitor, final C context) {
    return ((AstVisitor<R, C>) visitor).visitCreateOrUpdateDevice(this, context);
  }

  @Override
  public List<? extends Node> getChildren() {
    return Collections.emptyList();
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    final CreateOrUpdateDevice that = (CreateOrUpdateDevice) o;
    return Objects.equals(database, that.database)
        && Objects.equals(table, that.table)
        && deviceIdList.size() == that.deviceIdList.size()
        && IntStream.range(0, deviceIdList.size())
            .allMatch(i -> Arrays.equals(deviceIdList.get(i), that.deviceIdList.get(i)))
        && Objects.equals(attributeNameList, that.attributeNameList)
        && attributeValueList.size() == that.attributeValueList.size()
        && IntStream.range(0, attributeValueList.size())
            .allMatch(i -> Arrays.equals(attributeValueList.get(i), that.attributeValueList.get(i)))
        && variantColumnNum == that.variantColumnNum
        && Objects.equals(variantColumnNames, that.variantColumnNames)
        && variantColumnTypeList.size() == that.variantColumnTypeList.size()
        && IntStream.range(0, variantColumnTypeList.size())
            .allMatch(
                i ->
                    Arrays.equals(variantColumnTypeList.get(i), that.variantColumnTypeList.get(i)));
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        database,
        table,
        deviceIdList.stream().map(Arrays::hashCode).collect(Collectors.toList()),
        attributeNameList,
        attributeValueList.stream().map(Arrays::hashCode).collect(Collectors.toList()),
        variantColumnNum,
        variantColumnNames,
        variantColumnTypeList.stream().map(Arrays::hashCode).collect(Collectors.toList()));
  }

  @Override
  public String toString() {
    return "CreateOrUpdateDevice{"
        + "database='"
        + database
        + '\''
        + ", table='"
        + table
        + '\''
        + ", deviceIdList="
        + deviceIdList
        + ", attributeNameList="
        + attributeNameList
        + ", attributeValueList="
        + attributeValueList
        + ", variantColumnNum="
        + variantColumnNum
        + ", variantColumnNames="
        + variantColumnNames
        + ", variantColumnTypeList="
        + variantColumnTypeList
        + '}';
  }

  @Override
  public long ramBytesUsed() {
    long size = INSTANCE_SIZE;
    size += AstMemoryEstimationHelper.getEstimatedSizeOfNodeLocation(getLocationInternal());
    size += RamUsageEstimator.sizeOf(database);
    size += RamUsageEstimator.sizeOf(table);
    size += AstMemoryEstimationHelper.getEstimatedSizeOfObjectArrayList(deviceIdList);
    size += AstMemoryEstimationHelper.getEstimatedSizeOfStringList(attributeNameList);
    size += AstMemoryEstimationHelper.getEstimatedSizeOfObjectArrayList(attributeValueList);
    size += AstMemoryEstimationHelper.getEstimatedSizeOfStringList(variantColumnNames);
    size += RamUsageEstimator.shallowSizeOf(variantColumnTypeList);
    for (final TSDataType[] variantColumnTypes : variantColumnTypeList) {
      if (Objects.nonNull(variantColumnTypes)) {
        size +=
            RamUsageEstimator.shallowSizeOf(variantColumnTypes)
                + (long) variantColumnTypes.length * RamUsageEstimator.NUM_BYTES_OBJECT_REF;
      }
    }
    return size;
  }
}
