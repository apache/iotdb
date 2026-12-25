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

import org.apache.iotdb.calc.exception.QueryProcessException;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IAstVisitor;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.Metadata;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.TableDeviceSchemaValidator;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertTabletStatement;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.VariantArray;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class InsertTablet extends WrappedInsertStatement {

  // Device order is shared by IDs, attribute values and VARIANT type arrays.
  private Map<IDeviceID, TSDataType[]> devices;
  private List<TSDataType[]> typesByDevice = List.of();
  private BitSet rejectedRows;
  private final List<Integer> variantColumns = new ArrayList<>();

  public InsertTablet(InsertTabletStatement insertTabletStatement, MPPQueryContext context) {
    super(insertTabletStatement, context);
  }

  @Override
  public <R, C> R accept(IAstVisitor<R, C> visitor, C context) {
    return ((AstVisitor<R, C>) visitor).visitInsertTablet(this, context);
  }

  @Override
  public InsertTabletStatement getInnerTreeStatement() {
    return ((InsertTabletStatement) super.getInnerTreeStatement());
  }

  @Override
  public void updateAfterSchemaValidation(MPPQueryContext context) throws QueryProcessException {
    getInnerTreeStatement().updateAfterSchemaValidation(context);
  }

  @Override
  public String getTableName() {
    return getInnerTreeStatement().getDevicePath().getFullPath();
  }

  @Override
  public List<Object[]> getDeviceIdList() {
    prepareDevices();
    List<Object[]> deviceIdList = new ArrayList<>(devices.size());
    for (IDeviceID deviceID : devices.keySet()) {
      Object[] segments = deviceID.getSegments();
      if (Objects.nonNull(super.getInnerTreeStatement().getMeasurementSchemas())
          && Arrays.stream(super.getInnerTreeStatement().getMeasurementSchemas())
              .anyMatch(
                  schema -> Objects.nonNull(schema) && schema.getType() == TSDataType.OBJECT)) {
        TableDeviceSchemaValidator.checkObject4DeviceId(segments);
      }
      deviceIdList.add(Arrays.copyOfRange(segments, 1, segments.length));
    }
    return deviceIdList;
  }

  @Override
  public List<String> getAttributeColumnNameList() {
    final InsertTabletStatement insertTabletStatement = getInnerTreeStatement();
    return insertTabletStatement.getAttributeColumnNameList();
  }

  @Override
  public List<Object[]> getAttributeValueList() {
    prepareDevices();
    final InsertTabletStatement insertTabletStatement = getInnerTreeStatement();
    final List<Integer> attrColumnIndices = insertTabletStatement.getAttrColumnIndices();

    final Map<IDeviceID, Object[]> deviceID2AttributeValues = new LinkedHashMap<>(devices.size());
    for (final IDeviceID deviceID : devices.keySet()) {
      deviceID2AttributeValues.put(deviceID, new Object[attrColumnIndices.size()]);
    }

    for (int rowIndex = 0; rowIndex < insertTabletStatement.getRowCount(); rowIndex++) {
      if (rejectedRows != null && rejectedRows.get(rowIndex)) {
        continue;
      }
      final Object[] attrValues =
          deviceID2AttributeValues.get(insertTabletStatement.getTableDeviceID(rowIndex));
      for (int attrColNum = 0; attrColNum < attrColumnIndices.size(); attrColNum++) {
        final int columnIndex = attrColumnIndices.get(attrColNum);
        final Object[] columns = insertTabletStatement.getColumns();
        if (!insertTabletStatement.isNull(rowIndex, columnIndex)
            && columns != null
            && columnIndex >= 0
            && columnIndex < columns.length
            && columns[columnIndex] instanceof Object[]) {
          final Object[] columnValues = (Object[]) columns[columnIndex];
          if (rowIndex < columnValues.length) {
            attrValues[attrColNum] = columnValues[rowIndex];
          }
        }
      }
    }

    return new ArrayList<>(deviceID2AttributeValues.values());
  }

  @Override
  public List<String> getVariantColumnNameList() {
    prepareDevices();
    return variantColumns.stream().map(i -> getInnerTreeStatement().getMeasurements()[i]).toList();
  }

  @Override
  public List<TSDataType[]> getVariantColumnTypeList() {
    prepareDevices();
    return typesByDevice;
  }

  @Override
  public void setVariantColumnType(int deviceIndex, int variantColumnIndex, TSDataType boundType) {
    typesByDevice.get(deviceIndex)[variantColumnIndex] = boundType;
  }

  @Override
  public void validateVariantValues() {
    if (!variantColumns.isEmpty()) {
      rejectedRows = getInnerTreeStatement().validateVariantTypes(variantColumns, devices);
    }
  }

  @Override
  public void validateDeviceSchema(Metadata metadata, MPPQueryContext context) {
    prepareDevices();
    metadata.validateDeviceSchema(this, context);
    if (!variantColumns.isEmpty()) {
      getInnerTreeStatement().bindVariantTypes(variantColumns, devices, rejectedRows);
    }
  }

  // TAG positions and device IDs are final only after table schema validation.
  private void prepareDevices() {
    if (devices != null) {
      return;
    }
    InsertTabletStatement tablet = getInnerTreeStatement();
    for (int i = 0; i < tablet.getColumns().length; i++) {
      if (tablet.getColumns()[i] instanceof VariantArray) {
        variantColumns.add(i);
      }
    }

    devices = new LinkedHashMap<>(tablet.getRowCount());
    for (int row = 0; row < tablet.getRowCount(); row++) {
      IDeviceID device = tablet.getTableDeviceID(row);
      if (variantColumns.isEmpty()) {
        devices.put(device, null);
        continue;
      }
      TSDataType[] types =
          devices.computeIfAbsent(device, key -> new TSDataType[variantColumns.size()]);
      for (int c = 0; c < types.length; c++) {
        int index = variantColumns.get(c);
        if (types[c] == null && !tablet.isNull(row, index)) {
          types[c] = ((VariantArray) tablet.getColumns()[index]).getValueType(row);
        }
      }
    }
    if (!variantColumns.isEmpty()) {
      typesByDevice = List.copyOf(devices.values());
    }
    if (devices.size() == 1) {
      tablet.setSingleDevice();
    }
  }
}
