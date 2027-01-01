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

package org.apache.iotdb.db.queryengine.plan.relational.metadata;

import org.apache.iotdb.db.i18n.DataNodeQueryMessages;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.Binary;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;

import static org.apache.tsfile.utils.ReadWriteIOUtils.readByte;
import static org.apache.tsfile.utils.ReadWriteIOUtils.readInt;
import static org.apache.tsfile.utils.ReadWriteIOUtils.readString;
import static org.apache.tsfile.utils.ReadWriteIOUtils.write;

/**
 * {@link AlignedDeviceEntry} that also carries the actual VARIANT column types of the device.
 *
 * <p>{@code variantColumnTypes} aligns with the {@code variantColumns} passed to {@code
 * Metadata.indexScan} by position. Each element is the device-level actual type of that VARIANT
 * column: the uniform scalar type tag when every value in the device has that type, the VARIANT tag
 * when the device mixes types, or {@link TSDataType#UNKNOWN} when it cannot be resolved.
 *
 * <p>Wire format (ordinal stays right after the attributes so generic deserialization can dispatch
 * on it): {@code [deviceID][attrs][VARIANT_ALIGNED ordinal][variantCount][name][type tag]...}.
 */
public final class VariantAlignedDeviceEntry extends AlignedDeviceEntry {

  // Column names parallel to variantColumnTypes so a reader can resolve a column by name without
  // depending on the request order of the producing scan.
  private final String[] variantColumnNames;

  // Directly holds the type enums; the serialized form uses one byte per type tag.
  private final TSDataType[] variantColumnTypes;

  public VariantAlignedDeviceEntry(
      final IDeviceID deviceID,
      final Binary[] attributeColumnValues,
      final String[] variantColumnNames,
      final TSDataType[] variantColumnTypes) {
    super(deviceID, attributeColumnValues);
    this.variantColumnNames = variantColumnNames;
    this.variantColumnTypes = variantColumnTypes;
  }

  public String[] getVariantColumnNames() {
    return variantColumnNames;
  }

  /**
   * Returns the device-level actual type of the named VARIANT column, or {@code null} when the
   * device entry does not carry that column.
   */
  public TSDataType findVariantColumnType(final String columnName) {
    for (int i = 0; i < variantColumnNames.length; i++) {
      if (variantColumnNames[i].equals(columnName)) {
        return variantColumnTypes[i];
      }
    }
    return null;
  }

  public TSDataType[] getVariantColumnTypes() {
    return variantColumnTypes;
  }

  public TSDataType getVariantColumnType(final int variantColumnIndex) {
    if (variantColumnIndex < 0 || variantColumnIndex >= variantColumnTypes.length) {
      throw new IllegalArgumentException(
          String.format(
              DataNodeQueryMessages.EXCEPTION_VARIANT_COLUMN_INDEX_OUT_OF_RANGE_ARG_8DF49927,
              variantColumnIndex));
    }
    return variantColumnTypes[variantColumnIndex];
  }

  public boolean hasVariantColumnType(final int variantColumnIndex) {
    return variantColumnIndex >= 0
        && variantColumnIndex < variantColumnTypes.length
        && variantColumnTypes[variantColumnIndex] != null;
  }

  @Override
  public void serialize(final ByteBuffer byteBuffer) {
    deviceID.serialize(byteBuffer);
    write(attributeColumnValues.length, byteBuffer);
    for (final Binary value : attributeColumnValues) {
      serializeBinary(byteBuffer, value);
    }
    write(DeviceEntryType.VARIANT_ALIGNED.ordinal(), byteBuffer);
    write(variantColumnTypes.length, byteBuffer);
    for (int i = 0; i < variantColumnTypes.length; i++) {
      write(variantColumnNames[i], byteBuffer);
      write(variantColumnTypes[i].getType(), byteBuffer);
    }
  }

  @Override
  public void serialize(final DataOutputStream stream) throws IOException {
    deviceID.serialize(stream);
    write(attributeColumnValues.length, stream);
    for (final Binary value : attributeColumnValues) {
      serializeBinary(stream, value);
    }
    write(DeviceEntryType.VARIANT_ALIGNED.ordinal(), stream);
    write(variantColumnTypes.length, stream);
    for (int i = 0; i < variantColumnTypes.length; i++) {
      write(variantColumnNames[i], stream);
      write(variantColumnTypes[i].getType(), stream);
    }
  }

  static VariantAlignedDeviceEntry deserialize(
      final IDeviceID deviceID, final Binary[] attributeColumnValues, final ByteBuffer byteBuffer) {
    int count = readInt(byteBuffer);
    final String[] variantColumnNames = new String[count];
    final TSDataType[] variantColumnTypes = new TSDataType[count];
    for (int i = 0; i < count; i++) {
      variantColumnNames[i] = readString(byteBuffer);
      variantColumnTypes[i] = TSDataType.deserialize(readByte(byteBuffer));
    }
    return new VariantAlignedDeviceEntry(
        deviceID, attributeColumnValues, variantColumnNames, variantColumnTypes);
  }
}
